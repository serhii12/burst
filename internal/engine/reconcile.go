package engine

import (
	"slices"

	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
)

// reapAction is the word of the report for one decision.
type reapAction string

const (
	actKeep        reapAction = "keep"
	actDelete      reapAction = "delete"
	actWouldDelete reapAction = "would_delete"
	actPending     reapAction = "pending"
	actFailed      reapAction = "failed"
	actAlert       reapAction = "alert"
	actClose       reapAction = "close"
)

// sweepStage is one part of the sweep of an account. No stage takes the time of the one
// before it, and every look that can find a copy comes before the next request.
type sweepStage uint8

const (
	sweepScan        sweepStage = iota // list everything and decide about each row
	sweepRecall                        // only learn which sandboxes the leases tell of
	sweepLocal                         // decide about the leases that no row has shown
	sweepFollow                        // go on with the receipts that no row has shown
	sweepGlance                        // one short look at all hidden sandboxes at once
	sweepAsk                           // send the requests that are due
	sweepSearch                        // look at the hidden sandboxes one by one
	sweepGlanceAgain                   // at those without a turn
	sweepAskAgain                      // for those that the search has proven
	sweepProve                         // wait for the ends, and leave the rest to the next sweep
	sweepDone
)

// after gives the order. A broken scan says nothing about a lease, but the receipts go on.
func (s sweepStage) after(complete, stateless bool) sweepStage {
	switch s {
	case sweepScan:
		switch {
		case !complete:
			return sweepFollow
		case stateless:
			return sweepRecall
		}
		return sweepLocal
	case sweepRecall, sweepLocal:
		return sweepFollow
	case sweepFollow:
		return sweepGlance
	case sweepGlance:
		return sweepAsk
	case sweepAsk:
		return sweepSearch
	case sweepSearch:
		return sweepGlanceAgain
	case sweepGlanceAgain:
		return sweepAskAgain
	case sweepAskAgain:
		return sweepProve
	}
	return sweepDone
}

// scanState is what the rows of one scan say about a lease.
type scanState uint8

const (
	scanAbsent  scanState = iota // no row names it, which proves nothing
	scanEnded                    // one proven row, whose sandbox is gone
	scanUnique                   // one proven row
	scanTainted                  // nobody can say which sandbox is its own. There is no way back
)

type scanEvent uint8

const (
	rowProven scanEvent = iota
	rowEnded            // proven, and gone
	rowUnproven
	copyKnown // from a lease, a receipt or an answer
)

type scanKey struct {
	state scanState
	event scanEvent
}

// after lets only the first row of a lease count for something. A second one of whatever kind,
// or one without a proof, taints the lease.
func (s scanState) after(ev scanEvent) scanState {
	switch (scanKey{s, ev}) {
	case scanKey{scanAbsent, rowProven}:
		return scanUnique
	case scanKey{scanAbsent, rowEnded}:
		return scanEnded
	}
	return scanTainted
}

// census is everything that one sweep knows about who has which sandbox.
type census struct {
	leases   map[string]scanState
	signed   map[string][]provider.Sandbox // the proven rows, by lease
	order    []string                      // of the leases in signed
	owner    map[string]string             // remote ID of each unique row to the lease in its labels
	banned   map[string]struct{}           // remote IDs that nobody may touch
	carriers map[string][]string           // remote IDs that ever counted for a lease, by lease: rows, receipts and answers
	hinted   map[string]struct{}           // leases that a row without a proof names, whose sandbox is gone
}

func newCensus() census {
	return census{leases: map[string]scanState{}, signed: map[string][]provider.Sandbox{}, owner: map[string]string{}, banned: map[string]struct{}{}, carriers: map[string][]string{}, hinted: map[string]struct{}{}}
}

// see takes one row whose labels carry a valid proof.
func (c *census) see(sb provider.Sandbox) {
	id, ev := sb.Owner.Lease, rowProven
	if sb.Phase == provider.PhaseGone {
		ev = rowEnded
	}
	if c.signed[id] == nil {
		c.order = append(c.order, id)
	}
	c.signed[id] = append(c.signed[id], sb)
	c.leases[id] = c.leases[id].after(ev)
	c.witness(id, sb.ID)
}

// distrust taints a lease because of a sandbox, which may have no ID.
func (c *census) distrust(id, leaseID string, ev scanEvent) {
	c.leases[leaseID] = c.leases[leaseID].after(ev)
	if id != "" {
		c.banned[id] = struct{}{}
	}
}

func (c *census) isBanned(id string) bool {
	_, banned := c.banned[id]
	return banned
}

// witness notes a sandbox that has carried the proof of a lease, in whatever phase, or that
// only named it and is gone.
func (c *census) witness(leaseID, id string) {
	if !slices.Contains(c.carriers[leaseID], id) {
		c.carriers[leaseID] = append(c.carriers[leaseID], id)
	}
}

// hint notes a row that names a lease without a proof, and whose sandbox is gone. Alone it may be the
// end of that sandbox. Next to a proven row it is a second one, even with the same remote ID.
func (c *census) hint(leaseID, id string) {
	c.hinted[leaseID] = struct{}{}
	c.witness(leaseID, id)
}

func (c *census) isHinted(leaseID string) bool {
	_, hinted := c.hinted[leaseID]
	return hinted
}

// rival reports whether another sandbox of the lease is known than this one. One of the two is
// a copy, and nobody can say which. l is the lease on this machine, if there is one.
func (c *census) rival(l lease.Lease, leaseID, id string) bool {
	if l.RemoteID != "" && !l.Phase.Terminal() && l.RemoteID != id {
		return true
	}
	return slices.ContainsFunc(c.carriers[leaseID], func(other string) bool { return other != id })
}

// leaseView is what the reaper finds when it tries to take the lease of a row.
type leaseView uint8

const (
	leaseUnasked leaseView = iota
	leaseMissing           // another host has it
	leaseUnreadable
	leaseBusy // a living process holds it
	leaseTaken
)

// rowFacts is all that counts for the sandbox of a unique row.
type rowFacts struct {
	copied    bool // another sandbox of the lease is known, or another row without a proof
	removing  bool
	unhealthy bool
	expired   bool
	stateless bool
	view      leaseView
	phase     lease.Phase // of a taken lease
	idle      bool        // it was left alone for longer than a collect may take
}

// verdict decides about one row. The first reason that holds wins. No action means that the
// answer depends on the lease.
func (f rowFacts) verdict() (reapAction, string) {
	switch {
	case f.copied:
		return actAlert, "duplicate_lease"
	case f.removing:
		return actPending, "removing"
	case f.unhealthy:
		return actDelete, "unhealthy"
	case f.stateless && f.expired:
		return actDelete, "expired"
	case f.stateless:
		return actKeep, "active_foreign"
	case f.view == leaseUnasked:
		return "", ""
	case f.view != leaseTaken && f.expired: // the expiry beats a live holder and a foreign host
		return actDelete, "expired"
	case f.view == leaseMissing:
		return actKeep, "other_host"
	case f.view == leaseUnreadable:
		return actKeep, "unreadable_lease"
	case f.view == leaseBusy:
		return actKeep, "live_holder"
	}
	if why := fate(f.phase, f.expired, f.idle); why != "" {
		return actDelete, why
	}
	return actKeep, "collect_grace"
}

// fate says why the sandbox of a lease without a process must go, or "" while a
// collect may still come.
func fate(p lease.Phase, expired, idle bool) string {
	switch {
	case expired:
		return "expired"
	case p == lease.Deleting || p.Terminal():
		return "finish_delete"
	case p == lease.Creating || p == lease.Reserved:
		return "abandoned_create"
	case idle:
		return "orphaned"
	}
	return ""
}

// localVerdict is what happens to a lease that no row has shown.
type localVerdict uint8

const (
	localSkip    localVerdict = iota
	localAstray               // its sandbox belongs to another lease by now
	localAbandon              // it never had one
	localQueue                // the cloud must say what became of its sandbox
)

type localFacts struct {
	phase     lease.Phase
	named     bool // it knows its sandbox
	elsewhere bool // a row shows that sandbox with the labels of another lease
	dry       bool
	damaged   bool // some receipt can't be read, and it may be the one of this lease
	young     bool // a create request may still turn into a sandbox
}

func (f localFacts) verdict() localVerdict {
	switch {
	case f.phase.Terminal(): // it ended since the listing
		return localSkip
	case f.named && f.elsewhere:
		return localAstray
	case f.dry:
		return localSkip
	case f.named:
		return localQueue
	case f.damaged:
		return localSkip
	case f.phase != lease.Reserved && f.phase != lease.Creating:
		return localQueue
	case f.young: // only a clean scan after the expiry proves that there is no sandbox
		return localSkip
	}
	return localAbandon
}
