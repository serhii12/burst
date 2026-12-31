package engine

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
)

const (
	callLimit  = 12 * time.Second        // for one request, so a hanging one can't eat the sweep
	scoutLimit = 2500 * time.Millisecond // for all short looks before a request together
	scouts     = 16                      // of them at once
	maxAsks    = 3                       // delete requests for one sandbox in one sweep
)

// removal is one sandbox on its way out. Its lease or a receipt has it on the
// disk before the cloud hears of it, and until the sandbox is surely gone.
type removal struct {
	ref    provider.Ref // with the operation, once the cloud has named one
	lease  string
	reason string
	done   string      // the word for its end, delete or close
	held   *lease.Held // nil without a lease here
	slip   bool        // a receipt is on the disk

	state    deletionState
	unlisted bool // the scan didn't show it
	frozen   bool // the scan forbids its deletion, so only its end counts
	brief    bool // one look per sweep is enough
	seen     bool // somebody has asked about it in this sweep

	last  time.Time // when an earlier sweep tried it, zero for never
	asked time.Time // of its receipt
	asks  int
	quiet time.Time // the cloud wants no call before this
	err   error     // why the last request failed
	disk  error     // a note that couldn't be written, but that the disk can do without
}

// hold ties r to the lease that it ends.
func (r *removal) hold(held *lease.Held) {
	l := held.Lease()
	r.held, r.ref, r.last = held, l.Ref(), l.Looked
	if l.Phase == lease.Deleting {
		r.last = latest(l.Updated, l.Looked)
	}
}

// enter sets the first state. A deletion that an earlier pass has started goes on.
func (r *removal) enter(s deletionState) {
	if r.state = s; r.ref.DeleteOp != "" {
		r.state = delRunning
	}
}

func latest(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// remove works through the queue in three steps, and no step takes the time of the
// one before it: requests for what the scan has proven, hidden sandboxes, proofs.
func (s *sweep) remove(ctx context.Context) {
	rand.Shuffle(len(s.queue), func(i, j int) { s.queue[i], s.queue[j] = s.queue[j], s.queue[i] })
	slices.SortStableFunc(s.queue, func(a, b *removal) int { return a.last.Compare(b.last) })
	s.scout(ctx, s.queue) // a hidden copy must show up before the first request, not after it
	open := slices.DeleteFunc(s.queue, func(r *removal) bool {
		return ctx.Err() == nil && r.state == delDue && s.ask(ctx, r)
	})
	open = s.search(ctx, open)
	// A look can be slow too, so the order must not favor the same ones each time.
	rand.Shuffle(len(open), func(i, j int) { open[i], open[j] = open[j], open[i] })
	end := time.Now().Add(reapConfirm)
	for wait := 250 * time.Millisecond; len(open) > 0; wait = min(wait*2, 3*time.Second) {
		first := wait == 250*time.Millisecond // everybody gets one look, however long the round takes
		if !first && time.Now().Add(wait).After(end) || sleep(ctx, wait) != nil {
			break
		}
		open = slices.DeleteFunc(open, func(r *removal) bool { return ctx.Err() == nil && s.step(ctx, r) })
	}
	for _, r := range open {
		s.postpone(ctx, r)
	}
}

// scout looks at all hidden sandboxes that nobody has asked about yet, if a request is about
// to leave. They share one short time, so those without an answer hold up nothing.
func (s *sweep) scout(ctx context.Context, open []*removal) {
	if !slices.ContainsFunc(open, func(r *removal) bool { return r.state == delDue }) {
		return
	}
	ids := s.leased
	s.leased = nil
	for _, r := range open {
		if r.unlisted && !r.seen {
			r.seen = true
			ids = append(ids, r.ref.ID)
		}
	}
	limit := scoutLimit
	if end, ok := ctx.Deadline(); ok {
		limit = min(limit, time.Until(end)/4)
	}
	short, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	answers := make([]provider.Observation, len(ids))
	turns := make(chan struct{}, scouts)
	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Go(func() {
			select {
			case turns <- struct{}{}:
				answers[i], _ = look(short, s.p, provider.Ref{ID: id}) // no answer is no evidence
				<-turns
			case <-short.Done():
			}
		})
	}
	wg.Wait()
	for i, id := range ids {
		s.learn(id, answers[i])
	}
}

// learn notes the lease that an answer about a sandbox proves, whatever else it says. Each
// answer of a sweep comes by here before the next request leaves.
func (s *sweep) learn(id string, obs provider.Observation) {
	if s.e.prove(s.key, obs.Owner) == nil {
		s.witness(obs.Owner.Lease, id)
	}
}

// search looks for the hidden sandboxes, the longest untried first. Then it asks for the
// deletion of those that are due, when each look had its chance to find a copy.
func (s *sweep) search(ctx context.Context, open []*removal) []*removal {
	first := true
	open = slices.DeleteFunc(open, func(r *removal) bool {
		if r.state != delHidden || ctx.Err() != nil {
			return false
		}
		limit := callLimit
		if end, ok := ctx.Deadline(); ok {
			limit = min(limit, time.Until(end)/2)
		}
		if limit < callLimit && !first {
			return false // the next sweep begins with this one, and the proofs get the time
		}
		first = false
		return s.vet(ctx, r, limit)
	})
	s.scout(ctx, open) // some had no turn, or only their operation is known
	return slices.DeleteFunc(open, func(r *removal) bool {
		return ctx.Err() == nil && r.state == delDue && s.ask(ctx, r)
	})
}

// tried notes the turn of r. A lost note only costs the others some patience.
func (s *sweep) tried(r *removal) {
	if r.held != nil {
		_ = r.held.Looked(time.Now())
		return
	}
	_ = s.e.store.KeepReceipt(lease.Receipt{Account: s.key, RemoteID: r.ref.ID, DeleteOp: r.ref.DeleteOp, Lease: r.lease, Asked: r.asked, Looked: time.Now().UTC().Round(0)})
}

// vet asks the cloud about a sandbox that the scan didn't show. Being off a list
// proves nothing: only its own labels allow a deletion. True ends the removal.
func (s *sweep) vet(ctx context.Context, r *removal, limit time.Duration) bool {
	s.tried(r)
	r.seen = true
	short, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	obs, err := look(short, s.p, provider.Ref{ID: r.ref.ID})
	s.learn(r.ref.ID, obs)
	ev := lookEvent(obs, err, false, short.Err() != nil)
	switch {
	case ev == evAbsent:
		if r.held != nil {
			r.done, r.reason = "close", "gone"
		}
		return s.settle(ctx, r, ev, nil)
	case ev == evForeign, err != nil && obs.Owner == (provider.Owner{}):
		return s.settle(ctx, r, ev, err)
	case r.frozen:
		return s.settle(ctx, r, evLookSilent, nil)
	case s.foreign(r, obs.Owner):
		s.release(ctx, r.held)
		return true
	case obs.Phase == provider.PhaseRemoving:
		return s.settle(ctx, r, evLookRunning, nil)
	case !s.out.ListOK: // after a broken scan nothing is deleted, a twin may hide in the gap
		return s.settle(ctx, r, evLookSilent, nil)
	case r.held == nil:
		return s.settle(ctx, r, evProven, nil)
	}
	r.reason = s.fate(r.held.Lease(), time.Now().After(obs.Owner.Expires.Add(s.o.Skew)))
	if r.reason == "" && obs.Unhealthy {
		r.reason = "unhealthy"
	}
	if r.reason == "" {
		s.note("keep", "collect_grace", r.ref.ID, r.lease)
		s.release(ctx, r.held)
		return true
	}
	return s.settle(ctx, r, evProven, nil)
}

// foreign reports whether a live sandbox doesn't belong to r by its labels, or not
// for sure. It is never touched, but the lease that once had it stays open.
func (s *sweep) foreign(r *removal, o provider.Owner) bool {
	switch {
	case s.e.prove(s.key, o) != nil || r.held != nil && o.Lease == r.lease && s.e.owns(r.held.Lease(), o) != nil:
		s.note("alert", "unverified", r.ref.ID, r.lease)
	case s.twin(o.Lease, r.ref.ID):
		s.distrust(r.ref.ID, o.Lease, "duplicate_lease")
	case o.Lease != r.lease:
		s.note("alert", "other_lease", r.ref.ID, o.Lease)
	default:
		return false
	}
	s.out.Debt++
	return true
}

// settle moves r on by one event and writes down what the next sweep must know. It reports
// whether r has its end in this sweep, and books that. Only a proof counts as done.
func (s *sweep) settle(ctx context.Context, r *removal, ev deletionEvent, err error) bool {
	at := r.state.after(ev)
	r.state = at.next
	switch at.next {
	case delGone:
		s.finish(ctx, r, at)
		return true
	case delUntried:
		s.note("pending", "out_of_time", r.ref.ID, r.lease)
		s.release(ctx, r.held)
		return true
	case delForgotten:
		r.ref.DeleteOp = ""
	}
	if diskErr := s.write(r, at, err); diskErr != nil { // the next sweep knows the sandbox, but must ask again
		r.disk = errors.Join(r.disk, fmt.Errorf("the state of the deletion of sandbox %s is not on the disk: %w", provider.SafeCode(r.ref.ID), diskErr))
	}
	if !at.next.ended() {
		return false
	}
	if r.disk != nil {
		s.error(r.disk)
	}
	switch {
	case at.next == delDisputed: // it says nothing about this sandbox, so nobody touches either of them
		s.error(err)
		s.note("alert", "unverified", r.ref.ID, r.lease)
		s.out.Debt++
	case at.next == delPending || ev == evTimeUp && at.next == delForgotten:
		s.judge(ctx, errRemoving, r.done, r.reason, r.ref.ID, r.lease)
	default:
		s.judge(ctx, err, r.done, r.reason, r.ref.ID, r.lease)
	}
	s.release(ctx, r.held)
	return true
}

// ask writes the intent down and sends one request. Without the note nothing
// leaves, because a lost reply would make the sandbox invisible for good.
func (s *sweep) ask(ctx context.Context, r *removal) bool {
	if s.twin(r.lease, r.ref.ID) { // a copy may have shown up since the decision or the last request
		s.distrust(r.ref.ID, r.lease, "duplicate_lease")
		s.out.Debt++
		s.release(ctx, r.held)
		return true
	}
	if r.asks == 0 {
		if err := s.intend(r); err != nil {
			s.judge(ctx, fmt.Errorf("sandbox %s stays until its deletion can be written down: %w", provider.SafeCode(r.ref.ID), err), r.done, r.reason, r.ref.ID, r.lease)
			s.release(ctx, r.held)
			return true
		}
	}
	r.asks++
	short, cancel := context.WithTimeout(ctx, callLimit)
	defer cancel()
	obs, err := s.p.Delete(short, r.ref, fmt.Sprintf("%s-r%d-%d", r.lease, time.Now().Unix()/60, r.asks))
	obs, err = about(r.ref, obs, err)
	s.learn(r.ref.ID, obs)
	ev := askEvent(obs, err)
	switch r.err = err; ev {
	case evAskFailed:
		r.quiet = time.Now().Add(max(provider.AsFault(err).Wait(time.Now()), time.Duration(r.asks)*time.Second))
	case evAskTaken:
		r.ref.DeleteOp = obs.Ref.DeleteOp
	}
	return s.settle(ctx, r, ev, err)
}

func (s *sweep) intend(r *removal) error {
	if r.held == nil {
		return s.keep(r)
	}
	if r.held.Lease().RemoteID != r.ref.ID {
		if err := r.held.Apply(lease.RemoteNamed{ID: r.ref.ID}); err != nil {
			return err
		}
	}
	// The lease on the disk names the sandbox by now, so this one may fail.
	r.disk = s.e.intend(r.held, closing(r.held.Lease(), r.reason))
	return nil
}

// write puts a step on the disk, into the lease or else into the receipt. When both know
// the operation, both must forget it, or the next sweep finds it again.
func (s *sweep) write(r *removal, at deletionStep, cause error) error {
	var err error
	if r.held != nil {
		err = record(r.held, at, r.ref.DeleteOp, cause, closing(r.held.Lease(), r.reason))
	}
	if at.note == noteRuns && r.held == nil || at.note == noteForget && r.slip {
		err = errors.Join(err, s.keep(r))
	}
	return err
}

// keep stores what is known about the request of r in a receipt.
func (s *sweep) keep(r *removal) error {
	err := s.e.store.KeepReceipt(lease.Receipt{Account: s.key, RemoteID: r.ref.ID, DeleteOp: r.ref.DeleteOp, Lease: r.lease, Asked: time.Now().UTC().Round(0)})
	r.slip = r.slip || err == nil
	return err
}

// step moves r on by one request. True ends the removal for this sweep.
func (s *sweep) step(ctx context.Context, r *removal) bool {
	switch {
	case time.Now().Before(r.quiet) || r.state == delHidden: // nobody has looked for it yet
		return false
	case r.state == delDue || r.state == delFailing:
		return r.asks < maxAsks && s.ask(ctx, r)
	}
	short, cancel := context.WithTimeout(ctx, callLimit)
	defer cancel()
	obs, err := look(short, s.p, provider.Ref{ID: r.ref.ID, DeleteOp: r.ref.DeleteOp})
	s.learn(r.ref.ID, obs)
	ev := lookEvent(obs, err, r.asks > 0 || r.ref.DeleteOp != "", short.Err() != nil)
	if ev == evLookSilent {
		r.quiet = time.Now().Add(provider.AsFault(err).Wait(time.Now()))
	}
	return s.settle(ctx, r, ev, err) || r.brief && s.postpone(ctx, r)
}

// postpone hands r over to the next sweep. It always returns true.
func (s *sweep) postpone(ctx context.Context, r *removal) bool {
	return s.settle(ctx, r, evTimeUp, r.err)
}

// owed says why the receipt of r must stay although the sandbox is gone, or "". Its lease may have
// no other memory of the sandbox, and only a complete scan lets the lease take it over.
func (s *sweep) owed(r *removal) string {
	if !s.out.ListOK {
		return "broken_scan"
	}
	l, err := s.e.store.Get(r.lease)
	switch {
	case errors.Is(err, lease.ErrNotFound): // another host has it
		return ""
	case err != nil:
		return "unreadable_lease"
	case l.Phase != lease.Creating || l.RemoteID != "":
		return ""
	}
	open, _ := s.e.store.Receipts() // the last one of several is enough
	if slices.ContainsFunc(open, func(o lease.Receipt) bool {
		return o.Account == s.key && o.Lease == r.lease && o.RemoteID != r.ref.ID
	}) {
		return ""
	}
	return "unsettled_lease"
}

// finish books a sandbox that is surely gone. The receipt of its lease goes last, when nobody
// needs it any more. Until then the next sweep hands it to the lease.
func (s *sweep) finish(ctx context.Context, r *removal, at deletionStep) {
	var err error
	if r.held == nil {
		if why := s.owed(r); why != "" {
			s.note("pending", why, r.ref.ID, r.lease)
			return
		}
	} else {
		story := closing(r.held.Lease(), r.reason)
		if r.held.Lease().RemoteID == "" { // only the scan knew it, and the lease must remember
			err = r.held.Apply(lease.RemoteNamed{ID: r.ref.ID})
		}
		if err == nil && r.held.Lease().Phase != lease.Deleting { // nothing was asked for, or the disk refused that note
			err = s.e.intend(r.held, story)
		}
		if err == nil {
			err = record(r.held, at, "", nil, story)
		}
	}
	if r.slip && err == nil {
		err = s.e.store.DropReceipt(lease.Receipt{Account: s.key, RemoteID: r.ref.ID, Lease: r.lease})
	}
	s.judge(ctx, err, r.done, r.reason, r.ref.ID, r.lease)
	s.release(ctx, r.held)
}

// look asks about one sandbox. An unknown sandbox is gone. An unknown operation
// says nothing about its sandbox, so that one is asked about next.
func look(ctx context.Context, p provider.Provider, ref provider.Ref) (provider.Observation, error) {
	obs, err := inspect(ctx, p, ref)
	switch {
	case err == nil || provider.AsFault(err).Kind != provider.FaultGone:
		return obs, err
	case ref.DeleteOp != "" || ref.CreateOp != "":
		return look(ctx, p, provider.Ref{ID: ref.ID})
	}
	return provider.Observation{Ref: ref, Phase: provider.PhaseGone}, nil
}
