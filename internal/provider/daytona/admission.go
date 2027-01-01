package daytona

import (
	"net/http"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

const maxAdmitted = 4096

type admissionStage uint8

const (
	admissionShut  admissionStage = iota // no look has found it ready, or a later one found a flaw
	admissionOpen                        // only a look that has passed the whole gate leads here
	admissionEnded                       // somebody has asked to delete it, and nothing leads out of here
)

// The number of an admission grows with each change. What was checked under one number never counts
// for a later one.
type admission struct {
	stage  admissionStage
	number uint64
	until  time.Time
	since  time.Time
	client *guest
}

type barred string

func (b barred) Error() string { return string(b) }

const (
	barredShut    = barred("not_admitted")
	barredEnded   = barred("sandbox_ended")
	barredRevoked = barred("approval_revoked")
	barredExpired = barred("approval_expired")
)

func (b barred) fault(op string) *provider.Fault {
	kind := provider.FaultIsolation
	if b == barredEnded {
		kind = provider.FaultInactive
	}
	return &provider.Fault{Kind: kind, Effect: provider.EffectRejected, Provider: name, Op: op, Code: string(b)}
}

// glance comes before the first request of a look, so that admit can tell what has changed since.
func (a *Adapter) glance(id string) (number uint64, ended bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.changes, a.admitted[id].stage == admissionEnded
}

// admit refuses a look that began before another one found a flaw.
func (a *Adapter) admit(id string, seen uint64, until time.Time) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	adm := a.admitted[id]
	switch {
	case adm.stage == admissionEnded, adm.stage == admissionShut && adm.number > seen:
		return false
	case adm.stage == admissionShut:
		a.changes++
		adm = admission{stage: admissionOpen, number: a.changes}
	}
	adm.until, adm.since = until, time.Now()
	a.keep(id, adm)
	return true
}

func (a *Adapter) evict(id string) { a.shut(id, admissionShut) }

func (a *Adapter) end(id string) { a.shut(id, admissionEnded) }

func (a *Adapter) shut(id string, stage admissionStage) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.admitted[id].stage == admissionEnded {
		stage = admissionEnded
	}
	a.changes++
	a.keep(id, admission{stage: stage, number: a.changes, since: time.Now()})
}

// keep runs under the lock. What gets no command goes first, and then what has been here the longest.
func (a *Adapter) keep(id string, adm admission) {
	if _, known := a.admitted[id]; !known && len(a.admitted) >= maxAdmitted {
		oldest := ""
		for other, x := range a.admitted {
			y := a.admitted[oldest]
			if spare := x.stage != admissionOpen; oldest == "" || spare && y.stage == admissionOpen || spare == (y.stage != admissionOpen) && x.since.Before(y.since) {
				oldest = other
			}
		}
		delete(a.admitted, oldest)
	}
	a.admitted[id] = adm
}

// approved wants an open admission that lasts for some time. Number 0 takes any.
func (a *Adapter) approved(id string, number uint64, least time.Duration) (admission, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	adm := a.admitted[id]
	left := time.Until(adm.until)
	switch {
	case adm.stage == admissionEnded:
		return admission{}, barredEnded
	case number != 0 && (adm.stage != admissionOpen || adm.number != number):
		return admission{}, barredRevoked
	case adm.stage != admissionOpen:
		return admission{}, barredShut
	case left <= 0 || left < least:
		return admission{}, barredExpired
	}
	return adm, nil
}

func (a *Adapter) lend(id string, number uint64, g *guest) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if adm := a.admitted[id]; adm.stage == admissionOpen && adm.number == number {
		adm.client = g
		a.admitted[id] = adm
	}
}

func (a *Adapter) drop(id string, g *guest) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if adm := a.admitted[id]; g != nil && adm.client == g {
		adm.client = nil
		a.admitted[id] = adm
	}
}

// A request can stand in the line of the Pacer for long, so the last look is on the wire itself.
type checkpoint struct {
	wire http.RoundTripper
	pass func() error
}

func (a *Adapter) checkpoint(id string, number uint64) checkpoint {
	return checkpoint{wire: a.c.Transport, pass: func() error {
		_, err := a.approved(id, number, tokenLeast*time.Second)
		return err
	}}
}

func (c checkpoint) RoundTrip(r *http.Request) (*http.Response, error) {
	if err := c.pass(); err != nil {
		if r.Body != nil {
			r.Body.Close()
		}
		return nil, err
	}
	return c.wire.RoundTrip(r)
}
