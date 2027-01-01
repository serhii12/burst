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
	callLimit   = 12 * time.Second
	glanceLimit = 2500 * time.Millisecond
	glances     = 16
	maxAsks     = 3
)

type removal struct {
	ref    provider.Ref
	lease  string
	reason string
	done   reapAction
	held   *lease.Held
	busy   lease.Lease // instead of held, when its holder lives on after the expiry
	slip   bool

	state    deletionState
	unlisted bool
	frozen   bool
	brief    bool
	seen     bool

	last  time.Time
	asked time.Time
	asks  int
	quiet time.Time
	err   error
	disk  error
}

func (r *removal) hold(held *lease.Held) {
	l := held.Lease()
	r.held, r.ref, r.last = held, l.Ref(), l.Looked
	if l.Phase == lease.Deleting {
		r.last = latest(l.Updated, l.Looked)
	}
}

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

func (s *sweep) arrange() {
	rand.Shuffle(len(s.queue), func(i, j int) { s.queue[i], s.queue[j] = s.queue[j], s.queue[i] })
	slices.SortStableFunc(s.queue, func(a, b *removal) int { return a.last.Compare(b.last) })
}

func (s *sweep) request(ctx context.Context) {
	s.queue = slices.DeleteFunc(s.queue, func(r *removal) bool {
		return ctx.Err() == nil && r.state == delDue && s.ask(ctx, r)
	})
}

func (s *sweep) prove(ctx context.Context) {
	open := s.queue
	// A look can be slow too, so the order must not favor the same ones each time.
	rand.Shuffle(len(open), func(i, j int) { open[i], open[j] = open[j], open[i] })
	end := time.Now().Add(reapConfirm)
	for wait := 250 * time.Millisecond; len(open) > 0; wait = min(wait*2, 3*time.Second) {
		first := wait == 250*time.Millisecond
		if !first && time.Now().Add(wait).After(end) || sleep(ctx, wait) != nil {
			break
		}
		open = slices.DeleteFunc(open, func(r *removal) bool { return ctx.Err() == nil && s.step(ctx, r) })
	}
	for _, r := range open {
		s.postpone(ctx, r)
	}
}

func (s *sweep) glance(ctx context.Context) {
	if !slices.ContainsFunc(s.queue, func(r *removal) bool { return r.state == delDue }) {
		return
	}
	ids := s.leased
	s.leased = nil
	for _, r := range s.queue {
		if r.unlisted && !r.seen {
			r.seen = true
			ids = append(ids, r.ref.ID)
		}
	}
	limit := glanceLimit
	if end, ok := ctx.Deadline(); ok {
		limit = min(limit, time.Until(end)/4)
	}
	short, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	answers := make([]provider.Observation, len(ids))
	turns := make(chan struct{}, glances)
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

func (s *sweep) learn(id string, obs provider.Observation) {
	if s.e.prove(s.key, obs.Owner) == nil {
		s.seen.witness(obs.Owner.Lease, id)
	}
}

func (s *sweep) search(ctx context.Context) {
	first := true
	s.queue = slices.DeleteFunc(s.queue, func(r *removal) bool {
		if r.state != delHidden || ctx.Err() != nil {
			return false
		}
		limit := callLimit
		if end, ok := ctx.Deadline(); ok {
			limit = min(limit, time.Until(end)/2)
		}
		if limit < callLimit && !first {
			return false
		}
		first = false
		return s.vet(ctx, r, limit)
	})
}

func (s *sweep) tried(r *removal) {
	if r.held != nil {
		_ = r.held.Looked(time.Now())
		return
	}
	if r.busy.ID != "" {
		_ = s.e.store.MarkLooked(r.lease, time.Now())
	}
	if !r.slip {
		return // a receipt would allow a deletion before the labels do
	}
	_ = s.e.store.KeepReceipt(lease.Receipt{Account: s.key, RemoteID: r.ref.ID, DeleteOp: r.ref.DeleteOp, Lease: r.lease, Asked: r.asked, Looked: time.Now().UTC().Round(0)})
}

// Being off a list proves nothing: only its own labels allow a deletion.
func (s *sweep) vet(ctx context.Context, r *removal, limit time.Duration) bool {
	s.tried(r)
	r.seen = true
	short, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	obs, err := look(short, s.p, provider.Ref{ID: r.ref.ID})
	s.learn(r.ref.ID, obs)
	ev := lookEvent(obs, err, short.Err() != nil)
	switch {
	case ev == evLookGone && r.busy.ID != "" && !r.slip:
		return true // its holder will find out
	case ev == evLookGone:
		if r.held != nil {
			r.done, r.reason = actClose, "gone"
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
	l := r.held.Lease()
	r.reason = fate(l.Phase, time.Now().After(obs.Owner.Expires.Add(s.o.Skew)), s.idle(l), l.Kind, !l.OpenedAt.IsZero())
	if r.reason == "" && obs.Unhealthy {
		r.reason = "unhealthy"
	}
	if r.reason == "" {
		s.note(actKeep, grace(l.Kind), r.ref.ID, r.lease)
		s.release(ctx, r.held)
		return true
	}
	return s.settle(ctx, r, evProven, nil)
}

func (s *sweep) foreign(r *removal, o provider.Owner) bool {
	l := r.busy
	if r.held != nil {
		l = r.held.Lease()
	}
	early := r.busy.ID != "" && !time.Now().After(o.Expires.Add(s.o.Skew)) // only the expiry beats a live holder
	switch {
	case s.e.prove(s.key, o) != nil || l.ID != "" && o.Lease == r.lease && (early || s.e.owns(l, o) != nil):
		s.note(actAlert, "unverified", r.ref.ID, r.lease)
	case s.twin(o.Lease, r.ref.ID):
		s.distrust(r.ref.ID, o.Lease, "duplicate_lease", copyKnown)
	case o.Lease != r.lease:
		s.note(actAlert, "other_lease", r.ref.ID, o.Lease)
	default:
		return false
	}
	s.out.Debt++
	return true
}

func (s *sweep) settle(ctx context.Context, r *removal, ev deletionEvent, err error) bool {
	at := r.state.after(ev)
	r.state = at.next
	switch at.next {
	case delGone:
		s.finish(ctx, r, at)
		return true
	case delUntried:
		s.note(actPending, "out_of_time", r.ref.ID, r.lease)
		s.release(ctx, r.held)
		return true
	case delGivenUp, delIgnored:
		r.ref.DeleteOp = ""
	}
	if diskErr := s.write(r, at, err); diskErr != nil {
		r.disk = errors.Join(r.disk, fmt.Errorf("the state of the deletion of sandbox %s is not on the disk: %w", provider.SafeCode(r.ref.ID), diskErr))
	}
	if !at.next.ended() {
		return false
	}
	if r.disk != nil {
		s.error(r.disk)
	}
	switch at.next {
	case delDisputed:
		s.error(err)
		s.note(actAlert, "unverified", r.ref.ID, r.lease)
		s.out.Debt++
	case delPending, delIgnored:
		s.judge(ctx, errRemoving, r.done, r.reason, r.ref.ID, r.lease)
	default:
		s.judge(ctx, err, r.done, r.reason, r.ref.ID, r.lease)
	}
	s.release(ctx, r.held)
	return true
}

// Without the note nothing leaves, because a lost reply would make the sandbox invisible for good.
func (s *sweep) ask(ctx context.Context, r *removal) bool {
	if s.twin(r.lease, r.ref.ID) { // a copy may have shown up since the decision or the last request
		s.copied(r.ref.ID, r.lease)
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

// When both the lease and the receipt know the operation, both must forget it, or the next sweep
// finds it again.
func (s *sweep) write(r *removal, at deletionStep, cause error) error {
	var err error
	if r.held != nil && at.note != noteNothing && r.held.Lease().RemoteID == "" && r.ref.ID != "" {
		err = r.held.Apply(lease.RemoteNamed{ID: r.ref.ID})
	}
	if r.held != nil && err == nil {
		err = record(r.held, at, r.ref.DeleteOp, cause, closing(r.held.Lease(), r.reason))
	}
	if at.note == noteRuns && r.held == nil || at.note == noteForget && r.slip {
		err = errors.Join(err, s.keep(r))
	}
	return err
}

func (s *sweep) keep(r *removal) error {
	err := s.e.store.KeepReceipt(lease.Receipt{Account: s.key, RemoteID: r.ref.ID, DeleteOp: r.ref.DeleteOp, Lease: r.lease, Asked: time.Now().UTC().Round(0)})
	r.slip = r.slip || err == nil
	return err
}

func (s *sweep) step(ctx context.Context, r *removal) bool {
	switch {
	case time.Now().Before(r.quiet) || r.state == delHidden:
		return false
	case r.state == delDue || r.state == delFailing:
		return r.asks < maxAsks && s.ask(ctx, r)
	}
	short, cancel := context.WithTimeout(ctx, callLimit)
	defer cancel()
	obs, err := look(short, s.p, provider.Ref{ID: r.ref.ID, DeleteOp: r.ref.DeleteOp})
	s.learn(r.ref.ID, obs)
	ev := lookEvent(obs, err, short.Err() != nil)
	if ev == evLookSilent {
		r.quiet = time.Now().Add(provider.AsFault(err).Wait(time.Now()))
	}
	return s.settle(ctx, r, ev, err) || r.brief && s.postpone(ctx, r)
}

func (s *sweep) postpone(ctx context.Context, r *removal) bool {
	return s.settle(ctx, r, evTimeUp, r.err)
}

// The lease may have no other memory of the sandbox, and only a complete scan lets it take that
// over.
func (s *sweep) owed(r *removal) string {
	if !s.out.ListOK {
		return "broken_scan"
	}
	l, err := s.e.store.Get(r.lease)
	switch {
	case errors.Is(err, lease.ErrNotFound):
		return ""
	case err != nil:
		return "unreadable_lease"
	case l.Phase != lease.Creating || l.RemoteID != "":
		return ""
	}
	open, _ := s.e.store.Receipts()
	if slices.ContainsFunc(open, func(o lease.Receipt) bool {
		return o.Account == s.key && o.Lease == r.lease && o.RemoteID != r.ref.ID
	}) {
		return ""
	}
	return "unsettled_lease"
}

// The receipt goes last. Until then the next sweep can hand it to the lease.
func (s *sweep) finish(ctx context.Context, r *removal, at deletionStep) {
	var err error
	if r.held == nil {
		if why := s.owed(r); why != "" {
			s.note(actPending, why, r.ref.ID, r.lease)
			return
		}
	} else {
		story := closing(r.held.Lease(), r.reason)
		if r.held.Lease().RemoteID == "" {
			err = r.held.Apply(lease.RemoteNamed{ID: r.ref.ID})
		}
		if err == nil && r.held.Lease().Phase != lease.Deleting {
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

// An unknown sandbox is gone. An unknown operation says nothing about its sandbox, so that one is
// asked about next.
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
