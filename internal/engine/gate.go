package engine

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
)

const (
	preflightTimeout = 30 * time.Second
	cancelLook       = time.Second
)

type gate struct {
	store *lease.Store
	waits func(l lease.Lease, until time.Time)
	turn  chan struct{} // one placement at a time, so waiters don't crowd the disk

	mu     sync.Mutex
	notify chan struct{}
	known  admission
}

func newGate(s *lease.Store, waits func(l lease.Lease, until time.Time)) *gate {
	return &gate{store: s, waits: waits, turn: make(chan struct{}, 1), notify: make(chan struct{}), known: admission{}}
}

func (g *gate) wake() {
	g.mu.Lock()
	defer g.mu.Unlock()
	close(g.notify)
	g.notify = make(chan struct{})
}

func (g *gate) lane(p Profile) lane {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.known.lane(p)
}

func (g *gate) limits(p Profile) lease.Limits {
	g.mu.Lock()
	defer g.mu.Unlock()
	return limitsFor(p, g.known[p.Provider.Traits().Account].info)
}

func (g *gate) apply(p Profile, ev gateEvent) (cool time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	ev.now, ev.jitter = time.Now(), rand.N(time.Second)
	return g.known.apply(p, ev)
}

func (g *gate) tell(ctx context.Context, p Profile, ev gateEvent) {
	defer g.wake()
	cool := g.apply(p, ev)
	if cool.IsZero() {
		return
	}
	ctx, cancel := detached(ctx, nil, lockLimit)
	defer cancel()
	// A lost cooldown only costs one more refused call.
	_ = g.store.Cool(ctx, p.Provider.Traits().Account, lease.AccountLane, cool)
}

func (g *gate) cause(p Profile) error {
	if l := g.lane(p); l.state == laneDead {
		return l.err
	}
	return nil
}

func (g *gate) check(ctx context.Context, p Profile) (provider.AccountInfo, error) {
	short, cancel := context.WithTimeout(ctx, preflightTimeout)
	defer cancel()
	asked := time.Now()
	info, err := p.Provider.Preflight(short)
	if err == nil {
		err = g.store.SeeStarts(short, p.Provider.Traits().Account, info.Starts, asked)
	}
	return info, g.learn(ctx, p, info, err)
}

func (g *gate) learn(ctx context.Context, p Profile, info provider.AccountInfo, err error) error {
	ev := gateEvent{kind: preflightPassed}
	if err == nil {
		ev.info, err = &info, impossible(p, limitsFor(p, info))
	}
	if err != nil {
		ev.kind, ev.err = preflightRefused, err
	}
	g.tell(ctx, p, ev)
	return err
}

func (g *gate) checked(p Profile) bool { return g.lane(p).state != laneUnchecked }

func (g *gate) refuse(ctx context.Context, p Profile, err error) {
	g.tell(ctx, p, gateEvent{kind: preflightRefused, err: err})
}

func (g *gate) report(ctx context.Context, p Profile, err error) {
	ev := gateEvent{kind: callPassed}
	if err != nil {
		ev = gateEvent{kind: callFailed, err: err}
	}
	g.tell(ctx, p, ev)
}

type offer struct {
	held   *lease.Held
	p      Profile
	causes []error
	opens  time.Time
	window time.Time // when a full window of starts has room again
	full   bool
	stuck  int
	taken  int // lanes that only open sessions fill
}

func (g *gate) look(ctx context.Context, profiles []Profile, draft lease.Lease, ttl time.Duration) (offer, error) {
	var o offer
	sooner := func(old, t time.Time) time.Time {
		if old.IsZero() || t.Before(old) {
			return t
		}
		return old
	}
	soon := func(t time.Time, window bool) {
		o.opens = sooner(o.opens, t)
		if window {
			o.window = sooner(o.window, t)
		}
	}
	for _, p := range profiles {
		l := g.lane(p)
		if l.state == laneDead {
			o.causes = append(o.causes, fmt.Errorf("%s: %w", p.Name, l.err))
			continue
		}
		t := p.Provider.Traits()
		l2 := draft
		l2.ID, l2.Account, l2.Profile, l2.AwakeMiB, l2.Posture = provider.NewLeaseID(), t.Account, p.Name, t.AwakeMiB, t.Posture
		l2.Expires = time.Now().Add(ttl).UTC().Truncate(time.Second)
		switch l.state {
		case laneUnchecked:
			continue
		case laneCooldown, laneReask:
			b, err := g.store.Backlog(ctx, l2, g.limits(p))
			switch {
			case err != nil:
				return o, fmt.Errorf("look at the slots: %w", err)
			case l.hopeless(b):
				o.stuck++
				g.apply(p, gateEvent{kind: debtStays})
			case b.Occupied:
				o.taken++
			default:
				soon(l.again, l.state == laneReask)
			}
			continue
		}
		held, denied, err := g.store.Reserve(ctx, l2, g.limits(p))
		switch {
		case err != nil:
			return o, fmt.Errorf("reserve a lease: %w", err)
		case denied == nil:
			o.held, o.p = held, p
			return o, nil
		case denied.Stuck: // comes first, because no cooldown brings a slot back
			o.stuck++
		case denied.Occupied: // nor does one end a session
			o.taken++
		case denied.Ask:
			g.apply(p, gateEvent{kind: windowFilled, again: denied.RetryAt})
			soon(denied.RetryAt, true)
		case !denied.RetryAt.IsZero():
			soon(denied.RetryAt, denied.Reason != lease.ReasonCooldown)
		default:
			o.full = true
		}
	}
	return o, nil
}

func (g *gate) owed(ctx context.Context, profiles []Profile, draft lease.Lease) bool {
	for _, p := range profiles {
		t := p.Provider.Traits()
		draft.Account, draft.Profile, draft.AwakeMiB = t.Account, p.Name, t.AwakeMiB
		b, err := g.store.Backlog(ctx, draft, g.limits(p))
		if err == nil && (b.Blocked || b.Debt && g.lane(p).blameless()) {
			return true
		}
	}
	return false
}

func crowded(err error) bool {
	if err == nil {
		return false
	}
	kind := provider.AsFault(err).Kind
	return kind == provider.FaultCapacity || kind == provider.FaultRateLimited
}

func (g *gate) recheck(ctx context.Context, profiles []Profile) (asked bool) {
	for _, p := range profiles {
		if g.lane(p).due(time.Now()) && ctx.Err() == nil {
			asked = true
			_, _ = g.check(ctx, p)
		}
	}
	return asked
}

func (g *gate) place(ctx context.Context, profiles []Profile, draft lease.Lease, ttl time.Duration) (*lease.Held, Profile, error) {
	select {
	case g.turn <- struct{}{}:
		defer func() { <-g.turn }()
	case <-ctx.Done():
		return nil, Profile{}, ctx.Err()
	}
	for told := false; ; {
		if g.store.WaveCanceled(draft.Wave) {
			return nil, Profile{}, errCanceled
		}
		g.mu.Lock()
		changed := g.notify // taken before the look, so no wakeup is lost
		g.mu.Unlock()
		o, err := g.look(ctx, profiles, draft, ttl)
		if err != nil || o.held != nil {
			return o.held, o.p, err
		}
		if len(o.causes)+o.stuck+o.taken == len(profiles) {
			// A refusal of the account doesn't make its old sandboxes go away.
			if o.stuck > 0 || g.owed(ctx, profiles, draft) {
				o.causes = append(o.causes, errStuck)
			} else if o.taken > 0 {
				o.causes = append(o.causes, errOccupied)
			}
			return nil, Profile{}, &noCapacity{errors.Join(o.causes...)}
		}
		if g.recheck(ctx, profiles) {
			continue
		}
		if !told && !o.window.IsZero() {
			told = true
			g.waits(draft, o.window)
		}
		wait := cancelLook
		if !o.opens.IsZero() {
			wait = min(wait, max(time.Until(o.opens), time.Millisecond))
		}
		if o.full {
			// Another process may hold the slots. It can't use our channel, so
			// look again after a short random pause.
			wait = min(wait, 250*time.Millisecond+rand.N(750*time.Millisecond))
		}
		t := time.NewTimer(wait)
		select {
		case <-changed:
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return nil, Profile{}, ctx.Err()
		}
		t.Stop()
	}
}

type noCapacity struct{ err error }

func (n *noCapacity) Error() string { return "no account can take the job: " + n.err.Error() }

func (n *noCapacity) Unwrap() error { return n.err }

func (g *gate) release(ctx context.Context, h *lease.Held) error {
	err := h.Release(ctx)
	g.wake()
	return err
}

func (g *gate) free(ctx context.Context, h *lease.Held) {
	ctx, cancel := detached(ctx, nil, lockLimit)
	defer cancel()
	if err := h.FreeSlot(ctx); err == nil {
		g.wake()
	}
}
