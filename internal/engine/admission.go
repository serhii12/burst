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
	maxRechecks     = 5
)

type laneState uint8

const (
	laneUnchecked laneState = iota
	laneOpen
	laneCooldown
	laneReask
	laneDead
)

type accountState uint8

const (
	accountAlive accountState = iota
	accountDead
)

type gateEventKind uint8

const (
	preflightPassed gateEventKind = iota
	preflightRefused
	callPassed
	callFailed
	windowFilled
	debtStays
)

type gateEvent struct {
	kind   gateEventKind
	now    time.Time
	err    error
	info   *provider.AccountInfo
	again  time.Time
	jitter time.Duration
}

type lane struct {
	state    laneState
	err      error
	again    time.Time
	silent   int
	refusals int
	worn     bool // dead with its account, but tired before, so a debt may have closed it first
}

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

func (l lane) tired() bool { return l.state == laneCooldown && l.refusals >= maxRechecks }

func (l lane) blameless() bool { return l.state != laneDead || l.worn || crowded(l.err) }

func (l lane) due(now time.Time) bool {
	switch l.state {
	case laneUnchecked:
		return true
	case laneCooldown, laneReask:
		return !now.Before(l.again)
	}
	return false
}

func (l lane) hopeless(b lease.Backlog) bool {
	return l.state != laneUnchecked && (b.Blocked || b.Debt && l.tired())
}

type tenancy struct {
	state   accountState
	err     error
	info    provider.AccountInfo
	strikes int
	lanes   map[string]lane
}

func (t tenancy) lane(profile string) lane {
	if _, owes := t.lanes[profile]; t.state == accountDead && !owes {
		return lane{state: laneDead, err: t.err}
	}
	return t.lanes[profile]
}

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

type admission map[provider.AccountKey]tenancy

func (a admission) lane(p Profile) lane {
	return a[p.Provider.Traits().Account].lane(p.Name)
}

func (a admission) apply(p Profile, ev gateEvent) (cool time.Time) {
	k := p.Provider.Traits().Account
	a[k], cool = a[k].after(p.Name, ev)
	return cool
}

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

func tighter(a, b int) int {
	if a <= 0 || b > 0 && b < a {
		return max(b, 0)
	}
	return a
}

func impossible(p Profile, lim lease.Limits) error {
	t := p.Provider.Traits()
	if lim.MemoryMiB > 0 && t.AwakeMiB > lim.MemoryMiB {
		return provider.Reject(provider.FaultConfig, t.Provider, "preflight", "one machine needs %d MiB of awake RAM, the account allows %d after the safety margin, choose a smaller --size", t.AwakeMiB, lim.MemoryMiB)
	}
	return nil
}
