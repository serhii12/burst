package engine

import (
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
)

const (
	memoryMarginMiB = 2048
	maxRechecks     = 5 // preflights in a row that may fail without a clear reason, or next to a debt
)

// laneState is how far this process may use one profile. Only an open lane takes a lease, so
// a check that never ran or never ended can't lead to a paid create. Dead is for good.
type laneState uint8

const (
	laneUnchecked laneState = iota // due for its first preflight
	laneOpen
	laneCooldown // refused, to be asked again
	laneReask    // other hosts have filled a window, so the cloud must be asked again
	laneDead
)

// accountState covers all lanes of an account at once. Dead is for good here too.
type accountState uint8

const (
	accountAlive accountState = iota
	accountDead
)

// gateEventKind is what the gate can hear about a profile.
type gateEventKind uint8

const (
	preflightPassed gateEventKind = iota
	preflightRefused
	callPassed
	callFailed
	windowFilled // by other hosts, says the Store
	debtStays    // old sandboxes hold the slots, and nobody deletes them
)

type gateEvent struct {
	kind   gateEventKind
	now    time.Time
	err    error                 // of a refusal or a failed call
	info   *provider.AccountInfo // nil when the cloud has told nothing
	again  time.Time             // of windowFilled
	jitter time.Duration
}

// lane is the admission of one profile.
type lane struct {
	state    laneState
	err      error     // of the last refusal, or why the lane is dead
	again    time.Time // when to ask next, in laneCooldown and laneReask
	silent   int       // refusals since it was open that named no time
	refusals int       // since it was open, of any kind, because a debt must end each wait
	worn     bool      // dead with its account, but tired before, so a debt may have closed it first
}

// after returns the lane as it stands after ev.
func (l lane) after(ev gateEvent) lane {
	if l.state == laneDead {
		return l
	}
	switch ev.kind {
	case preflightPassed:
		return lane{state: laneOpen}
	case preflightRefused:
		return l.refused(ev)
	case callFailed:
		switch provider.AsFault(ev.err).Kind {
		case provider.FaultConfig, provider.FaultIsolation:
			return lane{state: laneDead, err: ev.err}
		}
	case windowFilled:
		if l.state == laneOpen {
			return lane{state: laneReask, again: ev.again}
		}
	case debtStays:
		if l.tired() {
			return lane{state: laneDead, err: fmt.Errorf("%w: %w", errStuck, l.err)}
		}
	}
	return l
}

// refused closes the lane. A clear reason closes it for good. A passing one sets the time
// of the next preflight, never before the cloud wants it.
func (l lane) refused(ev gateEvent) lane {
	f := provider.AsFault(ev.err)
	l.state, l.err = laneCooldown, ev.err
	l.refusals++
	if f.Wait(ev.now) == 0 {
		l.silent++
	}
	l.again = ev.now.Add(max(f.Wait(ev.now), time.Second<<min(l.silent, 6)))
	passing := false
	switch f.Kind {
	case provider.FaultRetryable, provider.FaultCapacity, provider.FaultRateLimited, provider.FaultCanceled:
		passing = l.silent < maxRechecks
	}
	if !passing {
		return lane{state: laneDead, err: ev.err}
	}
	return l
}

// tired reports whether the cloud has refused so often that an old debt explains it.
func (l lane) tired() bool { return l.state == laneCooldown && l.refusals >= maxRechecks }

// blameless reports whether it is open that a debt keeps the profile shut.
func (l lane) blameless() bool { return l.state != laneDead || l.worn || crowded(l.err) }

// due reports whether the cloud should be asked now.
func (l lane) due(now time.Time) bool {
	switch l.state {
	case laneUnchecked:
		return true
	case laneCooldown, laneReask:
		return !now.Before(l.again)
	}
	return false
}

// hopeless reports whether no time can open the lane, because of the old sandboxes in b.
// Before its first preflight nobody knows.
func (l lane) hopeless(b lease.Backlog) bool {
	return l.state != laneUnchecked && (b.Blocked || b.Debt && l.tired())
}

// tenancy is one account with the lanes that share it. A dead one keeps only the lanes that a
// debt has closed or may have closed, so none of them can be open.
type tenancy struct {
	state   accountState
	err     error // why it is dead
	info    provider.AccountInfo
	strikes int // refused calls since the last good one
	lanes   map[string]lane
}

// lane returns the state of a profile. A dead account answers for all of its profiles, but it
// doesn't hide that an old sandbox may still exist.
func (t tenancy) lane(profile string) lane {
	if _, owes := t.lanes[profile]; t.state == accountDead && !owes {
		return lane{state: laneDead, err: t.err}
	}
	return t.lanes[profile]
}

// after returns the account as it stands when ev has happened to one of its profiles. Until
// cool no process may start anything on it. Zero asks for no rest.
func (t tenancy) after(profile string, ev gateEvent) (next tenancy, cool time.Time) {
	if ev.info != nil {
		t.info = *ev.info
	}
	if ev.kind == callPassed {
		t.strikes = 0
	}
	if ev.err != nil {
		f := provider.AsFault(ev.err)
		switch f.Kind {
		case provider.FaultRateLimited, provider.FaultCapacity:
			cool = ev.now.Add(max(f.Wait(ev.now), time.Second<<min(t.strikes, 6)+ev.jitter))
			t.strikes++
		case provider.FaultAuth, provider.FaultFunds:
			if t.state == accountAlive {
				t.state, t.err, t.lanes = accountDead, ev.err, owing(t.lanes, ev.err)
			}
		}
	}
	if t.state == accountAlive {
		lanes := maps.Clone(t.lanes)
		if lanes == nil {
			lanes = map[string]lane{}
		}
		lanes[profile] = lanes[profile].after(ev)
		t.lanes = lanes
	}
	return t, cool
}

// owing returns the lanes that an old debt has closed for good, or was about to. Only the gate can
// tell whether there is one, so the second kind dies with the cause of its account.
func owing(lanes map[string]lane, cause error) map[string]lane {
	out := map[string]lane{}
	for profile, l := range lanes {
		switch {
		case l.state == laneDead && errors.Is(l.err, errStuck):
			out[profile] = l
		case l.tired():
			out[profile] = lane{state: laneDead, err: cause, worn: true}
		}
	}
	return out
}

// admission is all that this process knows, by account.
type admission map[provider.AccountKey]tenancy

func (a admission) lane(p Profile) lane {
	return a[p.Provider.Traits().Account].lane(p.Name)
}

func (a admission) apply(p Profile, ev gateEvent) (cool time.Time) {
	k := p.Provider.Traits().Account
	a[k], cool = a[k].after(p.Name, ev)
	return cool
}

// limitsFor joins the caps of the config with those that the cloud has published.
func limitsFor(p Profile, info provider.AccountInfo) lease.Limits {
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

// impossible finds a demand that no release can ever meet, such as a machine
// with more RAM than the whole account may keep awake.
func impossible(p Profile, lim lease.Limits) error {
	t := p.Provider.Traits()
	if lim.MemoryMiB > 0 && t.AwakeMiB > lim.MemoryMiB {
		return provider.Reject(provider.FaultConfig, t.Provider, "preflight", "one machine needs %d MiB of awake RAM, the account allows %d after the safety margin, choose a smaller --size", t.AwakeMiB, lim.MemoryMiB)
	}
	return nil
}
