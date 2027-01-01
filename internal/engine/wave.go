package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/serhii12/burst/internal/guest"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
)

const (
	uploadsAtOnce   = 4
	downloadsAtOnce = 4
	reviewsAtOnce   = 2
)

type WaveSpec struct {
	Source          Source
	Tasks           []Task
	Profiles        []string
	Size            provider.Size
	TTL             time.Duration
	Parallel        int
	MaxAttempts     int
	RetryAfterStart bool
	SkipOnCancel    bool
	Abort           <-chan struct{}
	// OnResult hears of each task once, as soon as its sandbox is settled. Many goroutines call it.
	OnResult func(Result)
}

type slots struct{ upload, download, review chan struct{} }

type ticket struct{ index, attempt int }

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
	if w.RetryAfterStart && profiles[0].posture() != provider.PostureStrict {
		return nil, errPaysTwice
	}
	// The list only helps a viewer, so a wave goes on without it.
	if err := e.store.PostJobs(rosterOf(w, profiles)); err != nil {
		e.emit("warning", lease.Lease{}, "no viewer can show the queued jobs: %v", err)
	}
	e.ask(ctx, slices.DeleteFunc(slices.Clone(profiles), e.gate.checked))
	results := make([]Result, len(w.Tasks))
	queue := make(chan ticket, len(w.Tasks)) // room for all, so a retry never blocks
	for i := range w.Tasks {
		queue <- ticket{i, 1}
	}
	turns := slots{make(chan struct{}, uploadsAtOnce), make(chan struct{}, downloadsAtOnce), make(chan struct{}, reviewsAtOnce)}
	var mu sync.Mutex
	open := len(w.Tasks)
	var wg sync.WaitGroup
	for range min(max(w.Parallel, 1), len(w.Tasks)) {
		wg.Go(func() {
			for t := range queue {
				res := e.attempt(ctx, w, profiles, t, turns)
				again := res.again == retryFree || res.again == retryWanted && w.RetryAfterStart
				if again && t.attempt < max(w.MaxAttempts, 1) && ctx.Err() == nil && !e.store.WaveCanceled(w.Source.Wave) {
					e.emit("retry", res.Lease, "attempt %d of %d", t.attempt+1, w.MaxAttempts)
					queue <- ticket{t.index, t.attempt + 1}
					continue
				}
				res.Index = t.index
				if w.OnResult != nil {
					w.OnResult(res)
				}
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

func rosterOf(w WaveSpec, profiles []Profile) lease.Roster {
	r := lease.Roster{Wave: w.Source.Wave, Parallel: min(max(w.Parallel, 1), len(w.Tasks)), Posture: profiles[0].posture()}
	for _, p := range profiles {
		r.Profiles = append(r.Profiles, p.Name)
	}
	for i, t := range w.Tasks {
		name := strings.Join(strings.Fields(Printable(t.Name)), " ")
		r.Jobs = append(r.Jobs, lease.Job{Index: i, Name: name, TimeoutNS: int64(t.Job.Timeout)})
	}
	return r
}

func (e *Engine) attempt(ctx context.Context, w WaveSpec, profiles []Profile, t ticket, turns slots) Result {
	task := w.Tasks[t.index]
	draft := lease.Lease{
		Wave: w.Source.Wave, Name: task.Name, Index: &t.index, Pool: e.pool, Repo: w.Source.Repo,
		NoPatch: task.NoPatch, NeedPatch: task.NeedPatch, AllowBinary: task.AllowBinary, Reports: task.Reports,
		MaxReport: task.MaxReport, Size: w.Size, TimeoutNS: int64(task.Job.Timeout),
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
	r.abort, r.turns, r.noSave, r.lull = w.Abort, turns, w.SkipOnCancel, lullOf(min(w.Parallel, len(w.Tasks)))
	res := r.job(ctx, task, w.Size, w.TTL, t.attempt)
	if !res.started && crowded(res.Err) && e.gate.owed(ctx, []Profile{p}, draft) {
		res.Err = errors.Join(res.Err, errStuck)
	}
	return res
}

func (e *Engine) Collect(ctx context.Context, abort <-chan struct{}, id string, src Source, wait bool) (Result, error) {
	var held *lease.Held
	if l, err := e.store.Get(id); err != nil {
		return Result{}, err
	} else if l.Kind == lease.KindSession {
		return Result{}, ErrSession
	}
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
	r.abort, r.state, r.seq = abort, resumed(l), time.Now().UnixMilli()
	var seen vetResult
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
			seen, err = e.vet(short, r.p.Provider, l, vetTries)
			r.claim = seen.claim
			cancel()
			if errors.Is(err, errForeign) {
				e.emit("alert", l, "%v", err)
			}
			if err != nil {
				return Result{Lease: l}, err
			}
		}
	}
	if why := stoppedAt(l.Phase); why != "" {
		r.end(lease.OutcomeInfraFailed, "%s", why)
	}
	var err error
	switch {
	case l.Phase == lease.Reserved:
		err = r.abandon()
	case l.Phase == lease.Creating && l.RemoteID == "":
		err = r.settle(ctx, &provider.Fault{Kind: provider.FaultRetryable, Op: "create", Code: "controller_died"})
		if r.held.Lease().Debt() && r.held.Lease().RemoteID == "" {
			return Result{Lease: r.held.Lease(), Err: err}, nil
		}
	case !r.state.started:
	case r.p.posture() != l.Posture:
		r.state = r.state.distrusted(verdictOn(lease.OutcomeInfraFailed, "the posture of profile %s has changed since the sandbox was made, so nothing runs there", l.Profile))
	case seen.usable():
		r.resume(ctx, l)
	case seen.lost():
		r.end(lease.OutcomeLost, "sandbox is %s", seen.phase)
	case seen.cause != nil: // no command may run without the isolation, but the sandbox still goes
		r.end(lease.OutcomeInfraFailed, "%v", seen.cause)
	default:
		r.end(lease.OutcomeInfraFailed, "sandbox is %s", seen.phase)
	}
	r.finish(ctx)
	return Result{Lease: r.held.Lease(), Err: err}, nil
}

func (r *run) resume(ctx context.Context, l lease.Lease) {
	r.guest = guest.New(r.exec, l.WorkDir, l.GuestUser)
	if l.Posture != provider.PostureStrict {
		if err := r.guest.AgentScan(ctx, l.Posture, r.p.Provider.Traits().Secrets); err != nil {
			r.fail(ctx, err)
			r.state = r.state.barren()
			return
		}
	}
	switch {
	case r.state.stage == stageStarting:
		// The start is never sent again, because nobody can tell whether the first one still arrives.
		r.state = r.state.repeated()
		if err := r.follow(ctx, true); err != nil {
			r.fail(ctx, err)
		}
	case r.state.work.Outcome != lease.OutcomeNone:
	default:
		if res, err := r.guest.Poll(ctx, l.LogOffset); err != nil || !res.Done {
			r.end(lease.OutcomeInfraFailed, "the exit code of the job is unknown")
		} else {
			r.state = r.state.ended(workOf(res))
		}
	}
	if r.state.collects() {
		r.collect(ctx)
	}
}
