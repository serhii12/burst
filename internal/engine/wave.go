package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/serhii12/burst/internal/guest"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
)

const uploadsAtOnce = 4

// WaveSpec is a set of tasks on one source.
type WaveSpec struct {
	Source          Source
	Tasks           []Task
	Profiles        []string // names in order, empty means all
	Size            provider.Size
	TTL             time.Duration
	Parallel        int
	MaxAttempts     int
	RetryAfterStart bool
	SkipOnCancel    bool            // no collection after a cancel
	Abort           <-chan struct{} // closed by the second signal
}

type ticket struct{ index, attempt int }

// Wave runs every task and returns one Result per task, in order. The end of ctx
// stops, collects and deletes what runs. Wave returns after its last worker.
func (e *Engine) Wave(ctx context.Context, w WaveSpec) ([]Result, error) {
	if len(w.Tasks) == 0 {
		return nil, errors.New("the wave has no task")
	}
	if w.Size == provider.SizeUnset {
		return nil, errors.New("the wave has no machine size")
	}
	profiles, err := e.eligible(w.Profiles, w.TTL, w.Source.Manifest.Bytes)
	if err != nil {
		return nil, err
	}
	e.ask(ctx, slices.DeleteFunc(slices.Clone(profiles), e.gate.checked))
	results := make([]Result, len(w.Tasks))
	queue := make(chan ticket, len(w.Tasks)) // room for all, so a retry never blocks
	for i := range w.Tasks {
		queue <- ticket{i, 1}
	}
	upload := make(chan struct{}, uploadsAtOnce)
	var mu sync.Mutex
	open := len(w.Tasks)
	var wg sync.WaitGroup
	for range min(max(w.Parallel, 1), len(w.Tasks)) {
		wg.Go(func() {
			for t := range queue {
				res := e.attempt(ctx, w, profiles, t, upload)
				again := res.retry || w.RetryAfterStart && res.started && retryLate(res)
				if again && t.attempt < max(w.MaxAttempts, 1) && ctx.Err() == nil && !e.store.WaveCanceled(w.Source.Wave) {
					e.emit("retry", res.Lease, "attempt %d of %d", t.attempt+1, w.MaxAttempts)
					queue <- ticket{t.index, t.attempt + 1}
					continue
				}
				res.Index = t.index
				mu.Lock()
				results[t.index] = res
				if open--; open == 0 {
					close(queue)
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return results, nil
}

// retryLate covers the opt-in retry after the start. Only a lost sandbox
// counts, and only when it is surely gone. An exit code is a result.
func retryLate(r Result) bool {
	return !r.Lease.Debt() && (r.Lease.Outcome == lease.OutcomeLost || r.Lease.Outcome == lease.OutcomeInfraFailed)
}

func (e *Engine) attempt(ctx context.Context, w WaveSpec, profiles []Profile, t ticket, upload chan struct{}) Result {
	task := w.Tasks[t.index]
	draft := lease.Lease{
		Wave: w.Source.Wave, Name: task.Name, Pool: e.pool, Repo: w.Source.Repo,
		NoPatch: task.NoPatch, NeedPatch: task.NeedPatch, AllowBinary: task.AllowBinary, Reports: task.Reports,
	}
	held, p, err := e.gate.place(ctx, profiles, draft, w.TTL)
	if err != nil {
		draft.Outcome, draft.Detail = lease.OutcomeInfraFailed, Printable(err.Error())
		if ctx.Err() != nil || errors.Is(err, errCanceled) {
			draft.Outcome, draft.Detail = lease.OutcomeCanceled, "canceled before it started"
		}
		return Result{Lease: draft, Err: err}
	}
	r := newRun(e, held, p, w.Source)
	r.abort, r.upload, r.noSave = w.Abort, upload, w.SkipOnCancel
	res := r.job(ctx, task, w.Size, w.TTL, t.attempt)
	if !res.started && crowded(res.Err) && e.gate.owed(ctx, []Profile{p}, draft) {
		res.Err = errors.Join(res.Err, errStuck) // old sandboxes may fill the account
	}
	return res
}

// Collect finishes a lease whose process is gone, also when src has no manifest
// any more. wait keeps trying while another process still holds the lease.
func (e *Engine) Collect(ctx context.Context, abort <-chan struct{}, id string, src Source, wait bool) (Result, error) {
	var held *lease.Held
	for {
		h, ok, err := e.store.TryAcquire(id)
		if err != nil {
			return Result{}, err
		}
		if ok {
			held = h
			break
		}
		if !wait {
			return Result{}, lease.ErrBusy
		}
		if err := sleep(ctx, time.Second); err != nil {
			return Result{}, err
		}
	}
	defer e.letGo(ctx, held)
	l := held.Lease()
	r := newRun(e, held, Profile{}, src)
	r.abort, r.outcome, r.exit, r.detail, r.seq = abort, l.Outcome, l.Exit, l.Detail, time.Now().UnixMilli()
	if !l.Phase.Terminal() && l.Phase != lease.Reserved {
		found := false
		for _, p := range e.profiles {
			if p.Name == l.Profile && p.Provider.Traits().Account == l.Account {
				r.p, found = p, true
			}
		}
		if !found {
			return Result{Lease: l}, fmt.Errorf("lease %s needs the profile %q on %s, which the config no longer has", id, l.Profile, l.Account)
		}
		if l.RemoteID != "" {
			var err error
			short, cancel := detached(ctx, abort, cleanupLimit)
			r.claim, err = e.vet(short, r.p.Provider, l, vetTries)
			cancel()
			if errors.Is(err, errForeign) {
				e.emit("alert", l, "%v", err)
			}
			if err != nil {
				return Result{Lease: l}, err
			}
		}
	}
	if l.Phase.Terminal() && l.Unreviewed {
		r.outcome, r.detail = lease.OutcomeOK, "" // only the review is missing
	}
	var err error
	switch l.Phase {
	case lease.Reserved:
		r.end(lease.OutcomeInfraFailed, "the controller stopped before the create request")
		err = r.abandon()
	case lease.Creating:
		if l.RemoteID == "" {
			err = r.settle(ctx, &provider.Fault{Kind: provider.FaultRetryable, Op: "create", Code: "controller_died"})
			if r.held.Lease().Debt() && r.held.Lease().RemoteID == "" {
				return Result{Lease: r.held.Lease(), Err: err}, nil
			}
		}
		r.end(lease.OutcomeInfraFailed, "the controller stopped during the create request")
	case lease.Ready:
		r.end(lease.OutcomeInfraFailed, "the controller stopped before the job started")
	case lease.Running, lease.Collecting:
		r.resume(ctx, l)
	}
	r.finish(ctx)
	return Result{Lease: r.held.Lease(), Err: err}, nil
}

func (r *run) resume(ctx context.Context, l lease.Lease) {
	r.guest = guest.New(r.exec, l.WorkDir, l.GuestUser)
	switch {
	case l.Phase == lease.Running && r.halted(ctx) != nil:
		r.stop(ctx, lease.OutcomeCanceled, "canceled") // it may run or not, but nothing starts now
	case l.Phase == lease.Running:
		r.outcome = lease.OutcomeNone
		// The start may never have happened. Starting twice is safe.
		err := r.guest.Start(ctx)
		if err == nil {
			err = r.follow(ctx, l.Expires)
		}
		if err != nil {
			r.fail(ctx, err)
		}
	case r.outcome != lease.OutcomeNone: // the lease remembers how the work ended
	default:
		if res, err := r.guest.Poll(ctx, l.LogOffset); err != nil || !res.Done {
			r.end(lease.OutcomeInfraFailed, "the exit code of the job is unknown")
		} else {
			r.exited(res)
		}
	}
	if r.outcome != lease.OutcomeLost {
		r.collect(ctx)
	}
}
