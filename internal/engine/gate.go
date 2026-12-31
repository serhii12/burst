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
	cancelLook       = time.Second // how often a waiter looks for a cancel marker
)

// gate decides which profile takes the next lease. The numbers live on disk in
// the Store. The gate adds what only this process knows about each lane.
type gate struct {
	store *lease.Store
	turn  chan struct{} // one placement at a time, so waiters don't crowd the disk

	mu     sync.Mutex
	notify chan struct{}
	known  admission
}

func newGate(s *lease.Store) *gate {
	return &gate{store: s, turn: make(chan struct{}, 1), notify: make(chan struct{}), known: admission{}}
}

// wake tells every waiter to look again.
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

// tell applies ev, lets other processes know of a cooldown and wakes the waiters.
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

// cause returns why nothing in this process can open p any more, or nil.
func (g *gate) cause(p Profile) error {
	if l := g.lane(p); l.state == laneDead {
		return l.err
	}
	return nil
}

// check asks the cloud whether p may work, and opens or closes its lane.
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

// learn stores the answer of a preflight. The result also covers a demand that
// the cloud doesn't check, but that could never be met.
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

// checked reports whether this process knows anything about p yet.
func (g *gate) checked(p Profile) bool { return g.lane(p).state != laneUnchecked }

// refuse closes the lane of p after a preflight that failed.
func (g *gate) refuse(ctx context.Context, p Profile, err error) {
	g.tell(ctx, p, gateEvent{kind: preflightRefused, err: err})
}

// report learns from the result of a provider call. nil clears the backoff.
func (g *gate) report(ctx context.Context, p Profile, err error) {
	ev := gateEvent{kind: callPassed}
	if err != nil {
		ev = gateEvent{kind: callFailed, err: err}
	}
	g.tell(ctx, p, ev)
}

// offer is the answer of one look at all profiles.
type offer struct {
	held   *lease.Held
	p      Profile
	causes []error   // profiles that are out for good
	opens  time.Time // the first moment at which time alone helps
	full   bool      // a release can help
	stuck  int       // full profiles whose slots nobody alive can give back
}

// look tries to reserve a lease on the first profile that has room.
func (g *gate) look(ctx context.Context, profiles []Profile, draft lease.Lease, ttl time.Duration) (offer, error) {
	var o offer
	soon := func(t time.Time) {
		if o.opens.IsZero() || t.Before(o.opens) {
			o.opens = t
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
		l2.ID, l2.Account, l2.Profile, l2.AwakeMiB = provider.NewLeaseID(), t.Account, p.Name, t.AwakeMiB
		l2.Expires = time.Now().Add(ttl).UTC().Truncate(time.Second)
		switch l.state {
		case laneUnchecked:
			continue // recheck asks about it now
		case laneCooldown, laneReask:
			b, err := g.store.Backlog(ctx, l2, g.limits(p))
			switch {
			case err != nil:
				return o, fmt.Errorf("look at the slots: %w", err)
			case l.hopeless(b):
				o.stuck++
				g.apply(p, gateEvent{kind: debtStays}) // the cloud isn't asked again for nothing
			default:
				soon(l.again)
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
		case denied.Ask:
			g.apply(p, gateEvent{kind: windowFilled, again: denied.RetryAt})
			soon(denied.RetryAt)
		case !denied.RetryAt.IsZero():
			soon(denied.RetryAt)
		default:
			o.full = true
		}
	}
	return o, nil
}

// owed reports whether old sandboxes that nobody deletes keep a refused profile
// from its slot, here or, when the cloud calls itself full, over there.
func (g *gate) owed(ctx context.Context, profiles []Profile, draft lease.Lease) bool {
	for _, p := range profiles {
		t := p.Provider.Traits()
		draft.Account, draft.Profile, draft.AwakeMiB = t.Account, p.Name, t.AwakeMiB
		b, err := g.store.Backlog(ctx, draft, g.limits(p))
		if err == nil && (b.Blocked || b.Debt && blameless(g.cause(p))) {
			return true
		}
	}
	return false
}

// blameless reports whether cause leaves it open that a debt keeps the profile shut.
func blameless(cause error) bool { return cause == nil || crowded(cause) }

// crowded reports a refusal for lack of room, which an old sandbox can cause.
func crowded(err error) bool {
	if err == nil {
		return false
	}
	kind := provider.AsFault(err).Kind
	return kind == provider.FaultCapacity || kind == provider.FaultRateLimited
}

// recheck asks again about each closed lane whose time has come.
func (g *gate) recheck(ctx context.Context, profiles []Profile) (asked bool) {
	for _, p := range profiles {
		if g.lane(p).due(time.Now()) && ctx.Err() == nil {
			asked = true
			_, _ = g.check(ctx, p) // the lane remembers the answer
		}
	}
	return asked
}

// place reserves a lease. It waits while a release, a cooldown or a new check can
// help, and fails when nothing in this process can change the answer any more.
func (g *gate) place(ctx context.Context, profiles []Profile, draft lease.Lease, ttl time.Duration) (*lease.Held, Profile, error) {
	select {
	case g.turn <- struct{}{}:
		defer func() { <-g.turn }()
	case <-ctx.Done():
		return nil, Profile{}, ctx.Err()
	}
	for {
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
		if len(o.causes)+o.stuck == len(profiles) {
			// A refusal of the account doesn't make its old sandboxes go away.
			if o.stuck > 0 || g.owed(ctx, profiles, draft) {
				o.causes = append(o.causes, errStuck)
			}
			return nil, Profile{}, &noCapacity{errors.Join(o.causes...)}
		}
		if g.recheck(ctx, profiles) {
			continue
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

// Error implements error.
func (n *noCapacity) Error() string { return "no account can take the job: " + n.err.Error() }

// Unwrap returns the causes.
func (n *noCapacity) Unwrap() error { return n.err }

// release gives a slot back and wakes the waiters.
func (g *gate) release(ctx context.Context, h *lease.Held) error {
	err := h.Release(ctx)
	g.wake()
	return err
}

// free gives the slot of a deleted sandbox back before the lease is released.
func (g *gate) free(ctx context.Context, h *lease.Held) {
	ctx, cancel := detached(ctx, nil, lockLimit)
	defer cancel()
	if err := h.FreeSlot(ctx); err == nil { // Release tries again after an error
		g.wake()
	}
}
