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
	memoryMarginMiB  = 2048
	preflightTimeout = 30 * time.Second
	maxRechecks      = 5           // preflights in a row that may fail without a clear reason, or next to a debt
	cancelLook       = time.Second // how often a waiter looks for a cancel marker
)

// gate decides which profile takes the next lease. The numbers live on disk in
// the Store. The gate adds what only this process knows about each lane.
type gate struct {
	store *lease.Store
	turn  chan struct{} // one placement at a time, so waiters don't crowd the disk

	mu      sync.Mutex
	notify  chan struct{}
	dead    map[string]error // lane key to cause
	strike  map[string]int
	account map[provider.AccountKey]provider.AccountInfo
	lanes   map[string]*lane // by profile name
}

// lane is the admission of one profile. It is closed until a preflight says yes,
// so a check that never ran or never ended can't lead to a paid create.
type lane struct {
	open  bool
	err   error     // of the last preflight
	again time.Time // when to ask next
	fails int       // in a row, without a deadline from the cloud
	noes  int       // in a row, of any kind
}

func newGate(s *lease.Store) *gate {
	return &gate{
		store: s, turn: make(chan struct{}, 1), notify: make(chan struct{}),
		dead: map[string]error{}, strike: map[string]int{}, account: map[provider.AccountKey]provider.AccountInfo{}, lanes: map[string]*lane{},
	}
}

func accountLane(k provider.AccountKey) string { return "a:" + k.String() }
func profileLane(p Profile) string             { return "p:" + p.Name }

// wake tells every waiter to look again.
func (g *gate) wake() {
	g.mu.Lock()
	defer g.mu.Unlock()
	close(g.notify)
	g.notify = make(chan struct{})
}

func (g *gate) cause(p Profile) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.dead[accountLane(p.Provider.Traits().Account)]; err != nil {
		return err
	}
	return g.dead[profileLane(p)]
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
	if err == nil {
		g.mu.Lock()
		g.account[p.Provider.Traits().Account] = info
		g.lanes[p.Name] = &lane{open: true}
		g.mu.Unlock()
		err = g.impossible(p)
	}
	if err != nil {
		g.refuse(ctx, p, err)
	}
	g.wake()
	return err
}

// known reports whether p was ever checked by this process.
func (g *gate) known(p Profile) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.lanes[p.Name] != nil
}

// refuse closes the lane of p. A clear reason closes it for this process. A
// passing one sets the time of the next look, never before the cloud wants it.
func (g *gate) refuse(ctx context.Context, p Profile, err error) {
	f, now := provider.AsFault(err), time.Now()
	g.mu.Lock()
	l := g.lanes[p.Name]
	if l == nil {
		l = &lane{}
		g.lanes[p.Name] = l
	}
	l.open, l.err = false, err
	l.noes++
	if f.Wait(now) == 0 {
		l.fails++
	}
	l.again = now.Add(max(f.Wait(now), time.Second<<min(l.fails, 6)))
	final := l.fails >= maxRechecks
	switch f.Kind {
	case provider.FaultRetryable, provider.FaultCapacity, provider.FaultRateLimited, provider.FaultCanceled:
	case provider.FaultAuth, provider.FaultFunds: // report closes the account
	default:
		final = true
	}
	if final && g.dead[profileLane(p)] == nil {
		g.dead[profileLane(p)] = err
	}
	g.mu.Unlock()
	g.report(ctx, p, err)
}

// impossible finds a demand that no release can ever meet, such as a machine
// with more RAM than the whole account may keep awake.
func (g *gate) impossible(p Profile) error {
	t, lim := p.Provider.Traits(), g.limits(p)
	if lim.MemoryMiB > 0 && t.AwakeMiB > lim.MemoryMiB {
		return provider.Reject(provider.FaultConfig, t.Provider, "preflight", "one machine needs %d MiB of awake RAM, the account allows %d after the safety margin, choose a smaller --size", t.AwakeMiB, lim.MemoryMiB)
	}
	return nil
}

func (g *gate) limits(p Profile) lease.Limits {
	g.mu.Lock()
	defer g.mu.Unlock()
	info := g.account[p.Provider.Traits().Account]
	lim := lease.Limits{
		MaxLive: p.Account.MaxLive, ProfileMaxLive: p.MaxLive,
		PerMinute: tighter(p.Account.PerMinute, info.Starts.PerMinute), PerHour: tighter(p.Account.PerHour, info.Starts.PerHour), PerDay: tighter(p.Account.PerDay, info.Starts.PerDay),
	}
	if info.MemoryLimitMiB > 0 {
		lim.MemoryMiB = max(info.MemoryLimitMiB-memoryMarginMiB, 1)
	}
	return lim
}

// tighter returns the smaller of two caps, where zero means no cap.
func tighter(a, b int) int {
	if a <= 0 || b > 0 && b < a {
		return max(b, 0)
	}
	return a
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
		if err := g.cause(p); err != nil {
			o.causes = append(o.causes, fmt.Errorf("%s: %w", p.Name, err))
			continue
		}
		t := p.Provider.Traits()
		l2 := draft
		l2.ID, l2.Account, l2.Profile, l2.AwakeMiB = provider.NewLeaseID(), t.Account, p.Name, t.AwakeMiB
		l2.Expires = time.Now().Add(ttl).UTC().Truncate(time.Second)
		if l := g.lane(p); !l.open {
			stuck, err := g.hopeless(ctx, l, l2, g.limits(p))
			switch {
			case err != nil:
				return o, fmt.Errorf("look at the slots: %w", err)
			case stuck:
				o.stuck++
				g.giveUp(p, l)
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
			g.shut(p, denied.RetryAt)
			soon(denied.RetryAt)
		case !denied.RetryAt.IsZero():
			soon(denied.RetryAt)
		default:
			o.full = true
		}
	}
	return o, nil
}

// lane returns the state of p. A profile that was never checked is due now.
func (g *gate) lane(p Profile) lane {
	g.mu.Lock()
	defer g.mu.Unlock()
	if l := g.lanes[p.Name]; l != nil {
		return *l
	}
	return lane{}
}

// shut closes the lane of p until the cloud has been asked again at t.
func (g *gate) shut(p Profile, t time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.lanes[p.Name] = &lane{again: t}
}

// owed reports whether old sandboxes that nobody deletes keep a refused profile
// from its slot, here or, when the cloud calls itself full, over there.
func (g *gate) owed(ctx context.Context, profiles []Profile, draft lease.Lease) bool {
	for _, p := range profiles {
		t := p.Provider.Traits()
		draft.Account, draft.Profile, draft.AwakeMiB = t.Account, p.Name, t.AwakeMiB
		b, err := g.store.Backlog(ctx, draft, g.limits(p))
		if err == nil && (b.Blocked || b.Debt && (g.cause(p) == nil || crowded(g.cause(p)))) {
			return true
		}
	}
	return false
}

// crowded reports a refusal for lack of room, which an old sandbox can cause.
func crowded(err error) bool {
	if err == nil {
		return false
	}
	kind := provider.AsFault(err).Kind
	return kind == provider.FaultCapacity || kind == provider.FaultRateLimited
}

// hopeless reports whether no time can open a closed lane for draft, because old
// sandboxes that nobody deletes hold its slots here or, it seems, in the cloud.
func (g *gate) hopeless(ctx context.Context, l lane, draft lease.Lease, lim lease.Limits) (bool, error) {
	if l.again.IsZero() {
		return false, nil // the first preflight is still to come
	}
	b, err := g.store.Backlog(ctx, draft, lim)
	return b.Blocked || b.Debt && l.err != nil && l.noes >= maxRechecks, err
}

// giveUp ends a lane that an old debt has kept shut for too long. The cloud isn't
// asked about it again, however long another lane goes on waiting.
func (g *gate) giveUp(p Profile, l lane) {
	if l.err == nil || l.noes < maxRechecks {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if key := profileLane(p); g.dead[key] == nil {
		g.dead[key] = fmt.Errorf("%w: %w", errStuck, l.err)
	}
}

// recheck asks again about each closed lane whose time has come.
func (g *gate) recheck(ctx context.Context, profiles []Profile) (asked bool) {
	for _, p := range profiles {
		l := g.lane(p)
		if due := !l.open && !time.Now().Before(l.again); due && g.cause(p) == nil && ctx.Err() == nil {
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

// report learns from the result of a provider call. nil clears the backoff.
func (g *gate) report(ctx context.Context, p Profile, err error) {
	defer g.wake()
	account, profile := accountLane(p.Provider.Traits().Account), profileLane(p)
	if err == nil {
		g.mu.Lock()
		delete(g.strike, account)
		g.mu.Unlock()
		return
	}
	f := provider.AsFault(err)
	switch f.Kind {
	case provider.FaultAuth, provider.FaultFunds:
		g.mu.Lock()
		g.dead[account] = err
		g.mu.Unlock()
	case provider.FaultConfig, provider.FaultIsolation:
		g.mu.Lock()
		g.dead[profile] = err
		g.mu.Unlock()
	case provider.FaultRateLimited, provider.FaultCapacity:
		g.mu.Lock()
		n := min(g.strike[account], 6)
		g.strike[account]++
		g.mu.Unlock()
		now := time.Now()
		back := time.Second<<n + rand.N(time.Second)
		until := now.Add(max(f.Wait(now), back))
		ctx, cancel := detached(ctx, nil, lockLimit)
		defer cancel()
		// A lost cooldown only costs one more refused call.
		_ = g.store.Cool(ctx, p.Provider.Traits().Account, lease.AccountLane, until)
	}
}
