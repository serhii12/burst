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

	stray  bool // the scan didn't show it, so the cloud must say whose it is first
	frozen bool // the scan forbids its deletion, so only its end counts
	taken  bool // the cloud works on it, only the proof is missing
	brief  bool // one look per sweep is enough
	seen   bool // somebody has asked about it in this sweep
	awake  bool // the last look showed it alive, although a deletion should run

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
		return ctx.Err() == nil && !r.stray && !r.taken && s.ask(ctx, r)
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
	if !slices.ContainsFunc(open, func(r *removal) bool { return !r.stray && !r.taken && r.asks == 0 }) {
		return
	}
	ids := s.leased
	s.leased = nil
	for _, r := range open {
		if r.stray && !r.seen {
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
		if !r.stray || r.taken || ctx.Err() != nil {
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
		return ctx.Err() == nil && !r.stray && !r.taken && r.asks == 0 && s.ask(ctx, r)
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
	switch {
	case err == nil && obs.Phase == provider.PhaseGone:
		if r.held != nil {
			r.done, r.reason = "close", "gone"
		}
		s.finish(ctx, r, lease.EvidenceNotFound)
		return true
	case errors.Is(err, errForeign):
		return s.disown(ctx, r, err)
	case err != nil && obs.Owner == (provider.Owner{}):
		if transient(err) || short.Err() != nil {
			err = errRemoving
		}
		return s.leave(ctx, r, err)
	case r.frozen:
		return s.leave(ctx, r, errRemoving)
	case s.foreign(r, obs.Owner):
		s.release(ctx, r.held)
		return true
	case obs.Phase == provider.PhaseRemoving:
		r.taken = true
		return false
	case !s.out.ListOK: // after a broken scan nothing is deleted, a twin may hide in the gap
		return s.leave(ctx, r, errRemoving)
	case r.held == nil:
		r.stray = false
		return false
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
	r.stray = false
	return false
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

// disown books an answer that names another sandbox. It says nothing about this
// one, so nobody touches either of them. It always returns true.
func (s *sweep) disown(ctx context.Context, r *removal, err error) bool {
	s.error(err)
	s.note("alert", "unverified", r.ref.ID, r.lease)
	s.out.Debt++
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
			return s.leave(ctx, r, fmt.Errorf("sandbox %s stays until its deletion can be written down: %w", provider.SafeCode(r.ref.ID), err))
		}
	}
	r.asks++
	short, cancel := context.WithTimeout(ctx, callLimit)
	defer cancel()
	obs, err := s.p.Delete(short, r.ref, fmt.Sprintf("%s-r%d-%d", r.lease, time.Now().Unix()/60, r.asks))
	obs, err = about(r.ref, obs, err)
	s.learn(r.ref.ID, obs)
	switch {
	case errors.Is(err, errForeign):
		return s.disown(ctx, r, err)
	case err == nil && obs.Phase == provider.PhaseGone, err != nil && provider.AsFault(err).Kind == provider.FaultGone:
		s.finish(ctx, r, lease.EvidenceProvider)
		return true
	case err != nil:
		r.err, r.quiet = err, time.Now().Add(max(provider.AsFault(err).Wait(time.Now()), time.Duration(r.asks)*time.Second))
		return false
	}
	r.taken, r.err, r.ref.DeleteOp = true, nil, obs.Ref.DeleteOp
	if err := s.write(r); err != nil { // the next sweep knows the sandbox, but must ask again
		r.disk = errors.Join(r.disk, fmt.Errorf("the deletion %s of sandbox %s is not on the disk: %w", provider.SafeCode(r.ref.DeleteOp), provider.SafeCode(r.ref.ID), err))
	}
	return false
}

func (s *sweep) intend(r *removal) error {
	if r.held == nil {
		return s.write(r)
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

// write stores what is known about the request of r.
func (s *sweep) write(r *removal) error {
	switch {
	case r.held == nil:
	case r.taken:
		return runs(r.held, r.ref.DeleteOp, closing(r.held.Lease(), r.reason))
	case r.held.Lease().Phase == lease.Deleting:
		return r.held.Apply(lease.DeletionBlocked{Forget: true})
	default:
		return nil // nobody has asked through this lease, so it has nothing to forget
	}
	err := s.e.store.KeepReceipt(lease.Receipt{Account: s.key, RemoteID: r.ref.ID, DeleteOp: r.ref.DeleteOp, Lease: r.lease, Asked: time.Now().UTC().Round(0)})
	r.slip = r.slip || err == nil
	return err
}

// step moves r on by one request. True ends the removal for this sweep.
func (s *sweep) step(ctx context.Context, r *removal) bool {
	switch {
	case time.Now().Before(r.quiet) || r.stray && !r.taken: // or nobody has looked for it yet
		return false
	case !r.taken:
		return r.asks < maxAsks && s.ask(ctx, r)
	}
	short, cancel := context.WithTimeout(ctx, callLimit)
	defer cancel()
	obs, err := look(short, s.p, provider.Ref{ID: r.ref.ID, DeleteOp: r.ref.DeleteOp})
	s.learn(r.ref.ID, obs)
	r.awake = false
	switch {
	case err == nil && obs.Phase == provider.PhaseGone:
		proof := lease.EvidenceOperation
		if r.asks == 0 && r.ref.DeleteOp == "" {
			proof = lease.EvidenceNotFound // somebody else deleted it
		}
		s.finish(ctx, r, proof)
		return true
	case errors.Is(err, errForeign):
		return s.disown(ctx, r, err)
	case err != nil && obs.Phase == provider.PhaseFailed:
		s.forget(r)
		return s.leave(ctx, r, err)
	case err != nil && (transient(err) || short.Err() != nil):
		r.quiet = time.Now().Add(provider.AsFault(err).Wait(time.Now()))
	case err != nil:
		return s.leave(ctx, r, err)
	default:
		r.awake = obs.Phase != provider.PhaseRemoving && obs.Phase != provider.PhaseUnknown
	}
	if r.brief {
		s.postpone(ctx, r)
	}
	return r.brief
}

// forget drops an operation that will never finish. The sandbox stays on the
// disk, so the next sweep looks at it and asks again.
func (s *sweep) forget(r *removal) {
	r.taken, r.ref.DeleteOp = false, ""
	r.disk = errors.Join(r.disk, s.write(r))
}

// postpone hands r over to the next sweep.
func (s *sweep) postpone(ctx context.Context, r *removal) {
	switch {
	case r.taken && r.awake:
		s.forget(r)
		s.leave(ctx, r, errRemoving)
	case r.taken:
		s.leave(ctx, r, errRemoving)
	case r.err != nil:
		if r.held != nil {
			r.disk = errors.Join(r.disk, refused(r.held, r.err, closing(r.held.Lease(), r.reason)))
		}
		s.leave(ctx, r, r.err)
	default: // its turn never came
		s.note("pending", "out_of_time", r.ref.ID, r.lease)
		s.release(ctx, r.held)
	}
}

// leave books a removal that this sweep couldn't finish. It always returns true.
func (s *sweep) leave(ctx context.Context, r *removal, err error) bool {
	if r.disk != nil {
		s.error(r.disk)
	}
	s.judge(ctx, err, r.done, r.reason, r.ref.ID, r.lease)
	s.release(ctx, r.held)
	return true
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
func (s *sweep) finish(ctx context.Context, r *removal, proof lease.Evidence) {
	var err error
	if r.held == nil {
		if why := s.owed(r); why != "" {
			s.note("pending", why, r.ref.ID, r.lease)
			return
		}
	}
	if r.held != nil {
		story := closing(r.held.Lease(), r.reason)
		if r.held.Lease().RemoteID == "" { // only the scan knew it, and the lease must remember
			err = r.held.Apply(lease.RemoteNamed{ID: r.ref.ID})
		}
		if err == nil && r.held.Lease().Phase != lease.Deleting { // nothing was asked for, or the disk refused that note
			err = s.e.intend(r.held, story)
		}
		if err == nil {
			err = bury(r.held, proof, story)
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
