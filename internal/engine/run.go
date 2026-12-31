package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/guest"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/patch"
	"github.com/serhii12/burst/internal/provider"
)

const (
	maxReport = 64 << 20
	execTries = 4
	fileTries = 3
)

// run is the life of one lease in this process.
type run struct {
	e      *Engine
	held   *lease.Held
	p      Profile
	src    Source
	abort  <-chan struct{}
	upload chan struct{} // bounds uploads across the wave
	noSave bool          // skip collection after a cancel

	seq     int64
	guest   *guest.Guest
	outcome lease.Outcome
	exit    *int
	detail  string
	lines   []byte // log bytes after the last newline

	quiet   time.Time // the cloud wants no call before this
	tries   int       // of one command
	closing bool      // past the job: a cancel must not stop the cleanup
	claim   claim
}

// claim is what the cloud itself has said about the sandbox of a lease. Without its
// word, no command runs in the sandbox and no request deletes it.
type claim uint8

const (
	unproven claim = iota
	ours           // it has the exact labels and the proof
	absent         // it's gone
)

func newRun(e *Engine, held *lease.Held, p Profile, src Source) *run {
	return &run{e: e, held: held, p: p, src: src, tries: execTries}
}

func (r *run) end(o lease.Outcome, format string, args ...any) {
	if r.outcome == lease.OutcomeNone || r.outcome == lease.OutcomeOK {
		r.outcome, r.detail = o, clip(Printable(fmt.Sprintf(format, args...)))
	}
}

func clip(s string) string {
	if len(s) > 1000 {
		return s[:1000]
	}
	return s
}

// canceled reports whether somebody left a marker for this lease or its wave.
func (r *run) canceled() bool {
	l := r.held.Lease()
	return r.e.store.CancelRequested(l.ID) || r.e.store.WaveCanceled(l.Wave)
}

// halted is asked before each step that costs money or changes the sandbox.
func (r *run) halted(ctx context.Context) error {
	if ctx.Err() != nil {
		return provider.AsFault(ctx.Err())
	}
	if !r.closing && r.canceled() {
		return errCanceled
	}
	return nil
}

// guarded lets the Adapter ask halted once more when the turn of a request has
// come. A cancel then stops what still waits, and nothing that has left.
func (r *run) guarded(ctx context.Context) context.Context {
	return provider.WithHalt(ctx, func() error { return r.halted(ctx) })
}

// nap sleeps for d. It wakes early after a cancel, and the caller must look.
func (r *run) nap(ctx context.Context, d time.Duration) error {
	for end := time.Now().Add(d); ; {
		left := time.Until(end)
		if left <= 0 || r.halted(ctx) != nil {
			return ctx.Err()
		}
		if err := sleep(ctx, min(left, cancelLook)); err != nil {
			return err
		}
	}
}

// call runs one provider request and repeats it after a transient failure. The
// deadline that the cloud gives is a floor for the wait and is never cut short.
func (r *run) call(ctx context.Context, tries int, do func() error) error {
	for try := 1; ; try++ {
		if err := r.hold(ctx); err != nil {
			return err
		}
		err := do()
		if err == nil {
			return nil
		}
		f := provider.AsFault(err)
		if f.Code == provider.CodeTooLate {
			return errLate
		}
		r.heed(ctx, f, time.Duration(try)*500*time.Millisecond)
		again := transient(err) || f.Kind == provider.FaultCanceled && ctx.Err() == nil
		if !again || try >= tries {
			return err
		}
	}
}

// heed keeps the deadline of f and tells the gate what concerns the account.
func (r *run) heed(ctx context.Context, f *provider.Fault, least time.Duration) {
	switch f.Kind {
	case provider.FaultAuth, provider.FaultFunds, provider.FaultRateLimited, provider.FaultCapacity:
		r.e.gate.report(ctx, r.p, f)
	}
	now := time.Now()
	if until := now.Add(max(f.Wait(now), least)); until.After(r.quiet) {
		r.quiet = until
	}
}

// hold waits until the cloud takes calls again. When that is too late for the
// sandbox or for ctx, it says so at once.
func (r *run) hold(ctx context.Context) error {
	switch r.claim {
	case ours:
	case absent:
		return &provider.Fault{Kind: provider.FaultGone, Effect: provider.EffectRejected, Code: "sandbox_gone"}
	default:
		return &provider.Fault{Kind: provider.FaultIsolation, Effect: provider.EffectRejected, Err: errForeign}
	}
	last := r.held.Lease().Expires.Add(-execMargin)
	for {
		if err := r.halted(ctx); err != nil {
			return err
		}
		if time.Until(last) < time.Second {
			return errLate
		}
		left := time.Until(r.quiet)
		if left <= 0 {
			return nil
		}
		if end, ok := ctx.Deadline(); r.quiet.After(last) || ok && r.quiet.After(end) {
			return &provider.Fault{Kind: provider.FaultRateLimited, Effect: provider.EffectRejected, Code: "cloud_wants_a_pause", RetryAt: r.quiet}
		}
		_ = sleep(ctx, min(left, time.Second)) // the top of the loop sees the end of ctx
	}
}

// exec is the only way from the engine to Provider.Exec. Each try gets a new call
// ID, which is safe because each guest script may run twice.
func (r *run) exec(ctx context.Context, script string, limit time.Duration) (provider.ExecResult, error) {
	var res provider.ExecResult
	err := r.call(ctx, r.tries, func() error {
		l := r.held.Lease()
		r.seq++
		cmd := provider.Command{CallID: fmt.Sprintf("%s-%d", l.ID, r.seq), Script: script, Timeout: min(limit, time.Until(l.Expires)-execMargin, provider.MaxExecTimeout)}
		ctx, cancel := context.WithTimeout(ctx, cmd.Timeout+30*time.Second)
		defer cancel()
		var err error
		res, err = r.p.Provider.Exec(r.guarded(ctx), l.Ref(), cmd)
		return err
	})
	return res, err
}

func transient(err error) bool {
	switch provider.AsFault(err).Kind {
	case provider.FaultRetryable, provider.FaultRateLimited, provider.FaultCapacity:
		return true
	}
	return false
}

// job runs one task from the create request to the reviewed patch.
func (r *run) job(ctx context.Context, t Task, size provider.Size, ttl time.Duration, attempt int) Result {
	defer r.e.letGo(ctx, r.held)
	started := false
	err := r.create(ctx, size, ttl, attempt)
	if err == nil {
		err = r.prepare(ctx, t)
	}
	if err == nil {
		started, err = r.launch(ctx, t)
	}
	if err != nil {
		r.fail(ctx, err)
	}
	if started && r.outcome != lease.OutcomeLost {
		r.collect(ctx)
	}
	canceled := ctx.Err() != nil || r.canceled()
	r.finish(ctx)
	return Result{Lease: r.held.Lease(), Err: err, started: started, retry: !started && err != nil && !canceled && retryStart(err) && !r.held.Lease().Debt()}
}

// launch starts the job and follows it. From the phase "running" on the job may
// have run, so nobody retries by default.
func (r *run) launch(ctx context.Context, t Task) (started bool, err error) {
	if err := r.halted(ctx); err != nil {
		return false, err
	}
	if err := r.held.Apply(lease.JobBegins{MaxLog: t.Job.MaxLog}); err != nil {
		return false, err
	}
	if err := r.halted(ctx); err != nil { // the marker may have come during the write
		return false, err
	}
	if err := r.guest.Start(ctx); err != nil {
		return true, err
	}
	r.e.emit("started", r.held.Lease(), "")
	return true, r.follow(ctx, time.Now().Add(t.Job.Timeout+90*time.Second))
}

// retryStart reports whether another try can go better, on this account later
// or on another profile now.
func retryStart(err error) bool {
	switch provider.AsFault(err).Kind {
	case provider.FaultTerminal, provider.FaultGone, provider.FaultInactive:
		return false
	}
	return true
}

// fail turns an error into an outcome.
func (r *run) fail(ctx context.Context, err error) {
	kind := provider.AsFault(err).Kind
	switch {
	case ctx.Err() != nil || errors.Is(err, errCanceled) || r.canceled():
		r.end(lease.OutcomeCanceled, "canceled")
	case errors.Is(err, errLate):
		r.end(lease.OutcomeExpired, "%v", err)
	case kind == provider.FaultGone || kind == provider.FaultInactive:
		r.end(lease.OutcomeLost, "%v", err)
	default:
		r.end(lease.OutcomeInfraFailed, "%v", err)
	}
}

// learn stores new remote IDs before anything else happens. A crash after this
// line can always find the sandbox again.
func (r *run) learn(ref provider.Ref) error {
	l := r.held.Lease()
	if (ref.ID == "" || ref.ID == l.RemoteID) && (ref.CreateOp == "" || ref.CreateOp == l.CreateOp) {
		return nil
	}
	return r.held.Apply(lease.RemoteNamed{ID: ref.ID, CreateOp: ref.CreateOp})
}

// create sends one create request and waits until the sandbox is ready.
func (r *run) create(ctx context.Context, size provider.Size, ttl time.Duration, attempt int) error {
	l, p := r.held.Lease(), r.p.Provider
	owner, err := r.e.keys.Sign(provider.Owner{Provider: l.Account.Provider, AccountID: l.Account.AccountID, Pool: r.e.pool, Lease: l.ID, Expires: l.Expires})
	if err != nil {
		return err
	}
	if err := r.held.Apply(lease.CreateBegins{Attempt: attempt, Key: fmt.Sprintf("%s-%d", l.ID, attempt)}); err != nil {
		return err
	}
	if err := r.halted(ctx); err != nil {
		return errors.Join(err, r.forgetStart(ctx), r.abandon()) // nothing was sent
	}
	r.e.emit("creating", r.held.Lease(), "")
	short, cancel := context.WithTimeout(ctx, r.p.BootTimeout)
	defer cancel()
	obs, err := p.Create(r.guarded(short), provider.Spec{Owner: owner, Attempt: attempt, Size: size, TTL: ttl})
	if noteErr := r.learn(obs.Ref); noteErr != nil {
		return errors.Join(err, noteErr) // finish still deletes: the ID is in memory
	}
	if err != nil {
		r.e.gate.report(ctx, r.p, err)
		return r.settle(ctx, err)
	}
	return r.boot(ctx, owner)
}

// boot waits until the sandbox is ready and proves that it is ours.
func (r *run) boot(ctx context.Context, owner provider.Owner) error {
	limited, cancel := context.WithTimeout(ctx, r.p.BootTimeout)
	defer cancel()
	unready := func(code string, err error) error {
		return &provider.Fault{Kind: provider.FaultRetryable, Effect: provider.EffectAccepted, Op: "create", Code: code, Err: err}
	}
	for wait := 250 * time.Millisecond; ; wait = min(wait*2, 3*time.Second) {
		if err := r.halted(ctx); err != nil {
			return err
		}
		pause := wait
		obs, err := inspect(r.guarded(limited), r.p.Provider, r.held.Lease().Ref())
		r.weigh(obs, err)
		switch {
		case err != nil && obs.Phase == provider.PhaseFailed:
			// The create itself failed. Its key replays that for ever, so only a
			// new lease helps. finish removes what the reply had named.
			r.e.gate.report(ctx, r.p, err)
			return r.settle(ctx, err)
		case err == nil:
			if err := r.learn(obs.Ref); err != nil {
				return err
			}
			switch obs.Phase {
			case provider.PhaseReady:
				if obs.Owner != owner {
					return provider.AsFault(r.isolation(ctx, "the sandbox has the labels of another owner"))
				}
				r.e.gate.report(ctx, r.p, nil)
				return r.held.Apply(lease.BootEnds{WorkDir: obs.Ref.WorkDir})
			case provider.PhasePending, provider.PhaseUnknown:
			default:
				return unready("boot_"+obs.Phase.String(), errors.New(Printable(obs.Reason)))
			}
		case limited.Err() != nil: // the sleep below tells why
		case transient(err):
			f := provider.AsFault(err)
			r.heed(ctx, f, 0)
			pause = max(wait, f.Wait(time.Now()))
		default:
			r.e.gate.report(ctx, r.p, err)
			return err
		}
		if r.nap(limited, pause) != nil && ctx.Err() == nil {
			return unready("boot_timeout", fmt.Errorf("not ready after %s", r.p.BootTimeout))
		}
	}
}

func (r *run) isolation(ctx context.Context, text string) error {
	f := &provider.Fault{Kind: provider.FaultIsolation, Effect: provider.EffectAccepted, Provider: r.p.Provider.Traits().Provider, Op: "create", Err: errors.New(text)}
	r.e.gate.report(ctx, r.p, f)
	return f
}

// settle decides what a failed create left behind. A definite refusal closes
// the lease. Anything else is looked up first, and never retried blindly.
func (r *run) settle(ctx context.Context, cause error) error {
	l, f := r.held.Lease(), provider.AsFault(cause)
	if l.RemoteID != "" {
		return cause // finish deletes it
	}
	if f.Effect == provider.EffectRejected {
		if f.Status == 0 {
			// The request never left this machine, so it is no start.
			if err := r.forgetStart(ctx); err != nil {
				cause = errors.Join(cause, err)
			}
		}
		return errors.Join(cause, r.abandon())
	}
	look, cancel := detached(ctx, r.abort, cleanupLimit)
	defer cancel()
	for try := range 2 { // the second look covers a list that lags behind
		if try > 0 && sleep(look, 2*time.Second) != nil {
			break
		}
		sb, found, err := provider.Find(look, r.p.Provider, r.e.pool, l.ID)
		if err == nil && found {
			err = r.e.owns(l, sb.Owner) // a raw label proves nothing
		}
		if err != nil {
			// Unknown. The lease stays open and keeps its slot until reap knows.
			return &provider.Fault{Kind: provider.FaultTerminal, Op: "create", Code: "unresolved_create", Err: errors.Join(cause, err)}
		}
		if found {
			return errors.Join(cause, r.learn(provider.Ref{ID: sb.ID}))
		}
	}
	if _, damage := r.e.store.Owes(l.ID); damage != nil || look.Err() != nil || time.Until(l.Expires) < workMargin {
		// Close to the expiry a reaper may delete the sandbox and free the
		// idempotency key at the same moment. Leave the verdict to reap.
		return &provider.Fault{Kind: provider.FaultTerminal, Op: "create", Code: "unresolved_create", Err: cause}
	}
	return errors.Join(cause, r.abandon())
}

func (r *run) forgetStart(ctx context.Context) error {
	ctx, cancel := detached(ctx, nil, lockLimit)
	defer cancel()
	return r.e.store.ForgetStart(ctx, r.held.Lease())
}

func (r *run) abandon() error {
	if open, _ := r.e.store.Owes(r.held.Lease().ID); open { // so it had a sandbox after all
		return errOwed
	}
	return r.held.Apply(lease.NothingCreated{Work: r.work()})
}

// prepare probes the sandbox and uploads the source and the job.
func (r *run) prepare(ctx context.Context, t Task) error {
	r.guest = guest.New(r.exec, r.held.Lease().WorkDir, "")
	minFree := max(r.src.Manifest.Bytes*8, 512<<20) >> 10
	probe, err := r.guest.Probe(ctx, guest.ProbeOptions{User: r.p.GuestUser, Tools: r.p.Tools, WaitDocker: r.p.WaitDocker, MinFreeKiB: minFree})
	if err != nil {
		if k := provider.AsFault(err).Kind; k == provider.FaultConfig || k == provider.FaultIsolation {
			r.e.gate.report(ctx, r.p, err)
		}
		return err
	}
	if err := r.held.Note(true, func(l *lease.Lease) { l.WorkDir, l.GuestUser = probe.WorkDir, probe.User }); err != nil {
		return err
	}
	files, err := r.guest.JobFiles(t.Job, probe.HasTimeout)
	if err != nil {
		return err
	}
	select {
	case r.upload <- struct{}{}:
		defer func() { <-r.upload }()
	case <-ctx.Done():
		return ctx.Err()
	}
	r.e.emit("uploading", r.held.Lease(), "%d bytes", r.src.Manifest.Bytes)
	tar, err := r.e.store.Disk().Open(r.src.Manifest.TarPath(r.src.Dir))
	if err != nil {
		return fmt.Errorf("open source: %w", err)
	}
	defer tar.Close()
	if err := r.put(ctx, guest.SourceFile, tar, r.src.Manifest.Bytes); err != nil {
		return err
	}
	if err := r.put(ctx, guest.ScriptFile, bytes.NewReader(files.Script), int64(len(files.Script))); err != nil {
		return err
	}
	if files.Env != nil {
		if err := r.put(ctx, guest.EnvFile, bytes.NewReader(files.Env), int64(len(files.Env))); err != nil {
			return err
		}
	}
	return r.guest.Unpack(ctx, r.src.Manifest.SHA256, r.src.Manifest.BaseTree, r.src.Manifest.ObjectFormat)
}

func (r *run) put(ctx context.Context, name string, data io.ReaderAt, size int64) error {
	l := r.held.Lease()
	ctx, cancel := context.WithDeadline(ctx, l.Expires.Add(-execMargin))
	defer cancel()
	return r.call(ctx, fileTries, func() error { return r.p.Provider.Put(r.guarded(ctx), l.Ref(), l.WorkDir+"/"+name, data, size) })
}

// get downloads one file whose size the guest has announced.
func (r *run) get(ctx context.Context, name string, w io.Writer, size int64) (int64, error) {
	l := r.held.Lease()
	return r.p.Provider.Get(r.guarded(ctx), l.Ref(), l.WorkDir+"/"+name, w, size)
}

// follow copies the log until the job ends, the user cancels, or time is up.
func (r *run) follow(ctx context.Context, hang time.Time) error {
	l := r.held.Lease()
	log, offset, err := r.e.store.Disk().Append(r.e.store.Path(l.ID, "out.log"))
	if err != nil {
		return fmt.Errorf("open job log: %w", err)
	}
	defer log.Close()
	noted, pause := time.Now(), time.Second
	r.tries = 1 // this loop repeats by itself, and looks for a cancel in between
	defer func() {
		r.tries = execTries
		r.logLines(nil)
		_ = r.held.Note(false, func(l *lease.Lease) { l.LogOffset = offset }) // the file is the truth
	}()
	for {
		switch {
		case r.halted(ctx) != nil:
			r.stop(ctx, lease.OutcomeCanceled, "canceled")
			return nil
		case time.Until(l.Expires) < workMargin:
			r.stop(ctx, lease.OutcomeExpired, "the job used up its ttl")
			return nil
		case time.Now().After(hang):
			r.stop(ctx, lease.OutcomeInfraFailed, "the job wrapper ignored its own timeout")
			return nil
		}
		if d := time.Until(r.quiet); d > 0 {
			_ = sleep(ctx, min(d, time.Second)) // the top of the loop sees the end of ctx
			continue
		}
		res, err := r.guest.Poll(ctx, offset)
		if err != nil {
			f := provider.AsFault(err)
			switch {
			case ctx.Err() != nil || errors.Is(err, errCanceled) || errors.Is(err, errLate):
				continue // the next turn stops the job
			case transient(err) || f.Kind == provider.FaultCanceled:
				// The network or the cloud is away. The job isn't. Keep asking
				// until the time is up.
				r.heed(ctx, f, 5*time.Second)
				continue
			}
			return err
		}
		if _, err := log.Write(res.Output); err != nil {
			return fmt.Errorf("write job log: %w", err)
		}
		offset += int64(len(res.Output))
		r.logLines(res.Output)
		switch {
		case res.Lost:
			return &provider.Fault{Kind: provider.FaultTerminal, Op: "exec", Code: "wrapper_lost", Err: errors.New("the job wrapper died, maybe the sandbox ran out of memory")}
		case offset < res.Size: // more is waiting
		case res.Done:
			r.exited(res)
			return nil
		case res.Dropped > 0:
			r.stop(ctx, lease.OutcomeLogOverflow, overflow)
			return nil
		}
		if offset < res.Size {
			continue // more is waiting
		}
		if len(res.Output) > 0 {
			pause = time.Second
		} else {
			pause = min(pause*3/2, 5*time.Second)
		}
		if time.Since(noted) > 5*time.Second {
			noted = time.Now()
			_ = r.held.Note(false, func(l *lease.Lease) { l.LogOffset = offset })
		}
		_ = sleep(ctx, pause) // the top of the loop sees the end of ctx
	}
}

const overflow = "the log went over its limit, the rest was cut"

// exited reads the end of a job out of res.
func (r *run) exited(res guest.PollResult) {
	r.exit = &res.Exit
	switch {
	case res.Dropped > 0:
		r.end(lease.OutcomeLogOverflow, "%s (%d bytes)", overflow, res.Dropped)
	case res.Exit != 0:
		r.end(lease.OutcomeJobFailed, "exit %d", res.Exit)
	default:
		r.end(lease.OutcomeOK, "")
	}
}

// logLines emits whole lines, so that a UTF-8 character is never cut in two.
func (r *run) logLines(b []byte) {
	r.lines = append(r.lines, b...)
	cut := bytes.LastIndexByte(r.lines, '\n') + 1
	if b == nil || len(r.lines) > 64<<10 {
		cut = len(r.lines)
	}
	if cut > 0 {
		r.e.emit("log", r.held.Lease(), "%s", r.lines[:cut])
		r.lines = append(r.lines[:0], r.lines[cut:]...)
	}
}

func (r *run) stop(ctx context.Context, o lease.Outcome, text string) {
	r.end(o, "%s", text)
	r.closing = true
	ctx, cancel := detached(ctx, r.abort, 30*time.Second)
	defer cancel()
	if err := r.guest.Stop(ctx); err != nil {
		r.e.emit("warning", r.held.Lease(), "stop: %v", err) // the delete ends it anyway
	}
}

// collect brings the patch and the reports home while the sandbox still lives.
func (r *run) collect(ctx context.Context) {
	r.closing = true
	l := r.held.Lease()
	if l.NoPatch && len(l.Reports) == 0 || r.noSave && r.outcome == lease.OutcomeCanceled || time.Until(l.Expires) < collectMargin {
		return
	}
	limit := time.Until(l.Expires) - execMargin
	if ctx.Err() != nil {
		var cancel context.CancelFunc
		ctx, cancel = detached(ctx, r.abort, min(limit, cleanupLimit))
		defer cancel()
	} else {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, limit) // a stuck download must not outlive the sandbox
		defer cancel()
	}
	if l.Phase == lease.Running {
		// A crash from here on must not forget how the work ended.
		if err := r.held.Apply(lease.JobEnds{Work: r.work()}); err != nil {
			r.end(lease.OutcomeInfraFailed, "%v", err)
			return
		}
	}
	r.e.emit("collecting", l, "")
	if err := r.export(ctx, l); err != nil {
		if refused, ok := errors.AsType[*patchError](err); ok {
			r.end(lease.OutcomePatchRejected, "%v", refused)
			return
		}
		r.end(lease.OutcomeInfraFailed, "collect: %v", err)
		r.e.emit("warning", l, "collect: %v", err) // the outcome may already say more
	}
}

func (r *run) work() lease.Work {
	return lease.Work{Outcome: r.outcome, Exit: r.exit, Detail: r.detail}
}

// patchError is a patch problem that the job caused.
type patchError struct{ text string }

// Error implements error.
func (p *patchError) Error() string { return p.text }

func (r *run) export(ctx context.Context, l lease.Lease) error {
	if r.src.Manifest.BaseTree == "" {
		return errors.New("the manifest of the wave is gone, so no patch can be made")
	}
	ex, err := r.guest.Export(ctx, guest.ExportOptions{
		BaseTree: r.src.Manifest.BaseTree, Patch: !l.NoPatch, AllowBinary: l.AllowBinary, Reports: l.Reports,
		MaxPatch: r.e.policy.MaxBytes, MaxReport: maxReport,
	})
	if err != nil {
		if f := provider.AsFault(err); f.Code == "export_failed" {
			return &patchError{f.Error()}
		}
		return err
	}
	if err := r.held.Note(true, func(l *lease.Lease) { l.Skipped = ex.Skipped }); err != nil {
		return err
	}
	var problem error
	switch {
	case l.NoPatch:
	case ex.Overflow:
		problem = &patchError{fmt.Sprintf("the patch has %d bytes, limit is %d", ex.PatchBytes, r.e.policy.MaxBytes)}
	case ex.PatchBytes == 0 && l.NeedPatch:
		problem = &patchError{"the job changed nothing, but a patch is required"}
	default:
		err := r.call(ctx, fileTries, func() error {
			_, err := patch.Receive(ctx, func(ctx context.Context, w io.Writer) (int64, error) {
				return r.get(ctx, guest.PatchFile, w, ex.PatchBytes)
			}, r.e.store.Path(l.ID), r.e.policy.MaxBytes, ex.SHA256, ex.PatchBytes)
			return err
		})
		if err != nil {
			return err
		}
		if err := r.held.Apply(lease.PatchReceived{SHA256: ex.SHA256, Bytes: ex.PatchBytes}); err != nil {
			return err
		}
	}
	if ex.ReportSize != 0 {
		if err := r.report(ctx, l, ex.ReportSize); err != nil {
			r.e.emit("warning", l, "report: %v", err)
		}
	}
	return problem
}

func (r *run) report(ctx context.Context, l lease.Lease, size int64) error {
	if size < 0 {
		return fmt.Errorf("larger than %d bytes", maxReport)
	}
	tmp, err := os.CreateTemp(r.e.store.Path(l.ID), ".report-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	err = r.call(ctx, fileTries, func() error {
		if _, err := tmp.Seek(0, io.SeekStart); err != nil {
			return err
		}
		n, err := r.get(ctx, guest.ReportFile, tmp, size)
		if err == nil && n != size {
			err = &provider.Fault{Kind: provider.FaultRetryable, Op: "get", Code: "short_read"}
		}
		return err
	})
	if err != nil {
		return err
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		return err
	}
	dir := r.e.store.Path(l.ID, "report")
	if err := errors.Join(os.RemoveAll(dir), os.Mkdir(dir, 0o700)); err != nil {
		return err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	if _, err := fsx.ExtractTar(root, tmp, fsx.ExtractLimits{MaxFiles: 5000, MaxFileBytes: maxReport, MaxTotalBytes: maxReport}); err != nil {
		return err
	}
	return r.held.Note(true, func(l *lease.Lease) { l.Report = true })
}

// finish deletes the sandbox first and reviews the patch after, so nobody pays
// for a machine that waits for a review.
func (r *run) finish(ctx context.Context) {
	r.closing = true
	if l := r.held.Lease(); l.RemoteID != "" && !l.Phase.Terminal() {
		clean, cancel := detached(ctx, r.abort, cleanupLimit+confirmLimit)
		switch err := r.clean(clean); {
		case errors.Is(err, errForeign):
			r.e.emit("alert", r.held.Lease(), "%v", err)
		case err != nil:
			r.e.emit("cleanup_failed", r.held.Lease(), "%v", err)
		}
		cancel()
		r.e.gate.free(ctx, r.held)
	} else if !l.Phase.Terminal() || l.Outcome == lease.OutcomeNone { // else it's final, unless a review changes it
		if err := r.held.Apply(lease.OutcomeKnown{Work: r.work()}); err != nil {
			r.e.emit("warning", l, "%v", err)
		}
	}
	r.review(ctx)
	r.e.emit("finished", r.held.Lease(), "%s", r.held.Lease().Detail)
}

// clean deletes the sandbox after one more look at its labels. The proof from the boot
// counts only during an outage. Any answer that proves nothing wins over it.
func (r *run) clean(ctx context.Context) error {
	if r.claim != absent {
		tries := vetTries
		if r.claim == ours {
			tries = 1
		}
		seen, err := r.e.vet(ctx, r.p.Provider, r.held.Lease(), tries)
		if err != nil && (r.claim != ours || errors.Is(err, errForeign)) {
			return errors.Join(err, r.held.Apply(lease.OutcomeKnown{Work: r.work()}))
		}
		if err == nil {
			r.claim = seen
		}
	}
	return r.e.remove(ctx, r.held, r.p.Provider, r.claim, r.work())
}

// review judges the patch offline. It never touches the user's repo.
func (r *run) review(ctx context.Context) {
	l := r.held.Lease()
	if l.PatchSHA == "" || l.Verdict != "" {
		return
	}
	if ctx.Err() != nil {
		var cancel context.CancelFunc
		ctx, cancel = detached(ctx, r.abort, cleanupLimit)
		defer cancel()
	}
	file := r.e.store.Path(l.ID, l.PatchSHA+".patch")
	v, err := patch.Inspect(ctx, file, r.src.base(), r.e.policy, l.Skipped)
	if err == nil {
		err = v.Save(r.e.store.Path(l.ID, "verdict.json"))
	}
	if err != nil {
		r.e.emit("warning", l, "review: %v", err)
		v.Level = "" // no verdict: collect can review again
	}
	unreviewed := err != nil && r.outcome == lease.OutcomeOK
	if v.Level == patch.Reject || err != nil {
		r.end(lease.OutcomePatchRejected, "the patch didn't pass the review")
	}
	if err := r.held.Apply(lease.ReviewEnds{Verdict: v.Level, Outcome: r.outcome, Detail: r.detail, Unreviewed: unreviewed}); err != nil {
		r.e.emit("warning", l, "%v", err)
	}
	if r.e.patchDir != "" && l.PatchBytes > 0 && err == nil {
		if err := copyPatch(ctx, file, r.e.patchDir, l.ID, v.Level == patch.Reject); err != nil {
			r.e.emit("warning", l, "copy patch: %v", err)
		}
	}
}

func copyPatch(ctx context.Context, file, dir, id string, rejected bool) error {
	in, err := os.Open(file)
	if err != nil {
		return err
	}
	defer in.Close()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	name := id + ".patch"
	if rejected {
		name = id + ".rejected.quarantine"
	}
	return fsx.WriteAtomicFrom(filepath.Join(dir, name), fsx.Stoppable(ctx, in), 0o600, true)
}

// remove deletes the sandbox of a held lease and waits for the proof, all within
// ctx. A local disk error never stops the delete, a missing claim does.
func (e *Engine) remove(ctx context.Context, h *lease.Held, p provider.Provider, c claim, work lease.Work) error {
	if c == unproven {
		return errForeign
	}
	_ = e.intend(h, work) // each note below repeats this one, if the disk refused it
	if c == absent {
		return bury(h, lease.EvidenceNotFound, work)
	}
	ref := h.Lease().Ref()
	obs, evidence := provider.Observation{Ref: ref, Phase: provider.PhaseRemoving}, lease.EvidenceProvider
	var err error
	if ref.DeleteOp == "" {
		if obs, err = deleteOnce(ctx, p, ref, h.Lease().ID+"-d"); err != nil {
			return errors.Join(err, refused(h, err, work))
		}
	}
	if obs.Phase != provider.PhaseGone {
		evidence = lease.EvidenceOperation
		diskErr := runs(h, obs.Ref.DeleteOp, work)
		if obs, err = confirm(ctx, p, obs.Ref, confirmLimit); err != nil {
			if errors.Is(err, errRemoving) {
				return errors.Join(err, diskErr)
			}
			return errors.Join(err, stalled(h, obs.Phase == provider.PhaseFailed, work))
		}
	}
	return bury(h, evidence, work)
}

// intend puts a deletion on the disk before the cloud hears of it.
func (e *Engine) intend(h *lease.Held, work lease.Work) error {
	err := h.Apply(lease.DeletionBegins{Work: work})
	e.emit("deleting", h.Lease(), "")
	return err
}

// begun notes ev, and before it the begin of the deletion if the disk has refused that one.
func begun(h *lease.Held, work lease.Work, ev func(lease.Lease) lease.Event) error {
	if h.Lease().Phase != lease.Deleting {
		if err := h.Apply(lease.DeletionBegins{Work: work}); err != nil {
			return err
		}
	}
	return h.Apply(ev(h.Lease()))
}

// runs stores the operation that the cloud works on.
func runs(h *lease.Held, op string, work lease.Work) error {
	return begun(h, work, func(lease.Lease) lease.Event { return lease.DeletionRuns{Op: op} })
}

// refused stores why a delete request failed.
func refused(h *lease.Held, cause error, work lease.Work) error {
	return begun(h, work, func(l lease.Lease) lease.Event {
		return lease.DeletionBlocked{Detail: clip(l.Detail + " delete: " + Printable(cause.Error()))}
	})
}

// stalled stores that a deletion doesn't go on. One that failed for good is forgotten.
func stalled(h *lease.Held, failed bool, work lease.Work) error {
	return begun(h, work, func(lease.Lease) lease.Event { return lease.DeletionBlocked{Forget: failed} })
}

// bury ends the lease of a sandbox that is surely gone.
func bury(h *lease.Held, proof lease.Evidence, work lease.Work) error {
	return begun(h, work, func(lease.Lease) lease.Event { return lease.DeletionProven{Evidence: proof, Work: work} })
}

// outage reports whether the cloud gave no answer about the sandbox. One word about it,
// next to whatever error, is an answer.
func outage(obs provider.Observation, err error) bool {
	obs.Ref = provider.Ref{} // it only repeats the question
	return err != nil && obs == (provider.Observation{}) && provider.AsFault(err).Outage()
}

// weigh reads the claim out of one answer. Only an outage leaves it as it was.
func (r *run) weigh(obs provider.Observation, err error) {
	switch {
	case r.e.owns(r.held.Lease(), obs.Owner) == nil:
		r.claim = ours
	case !outage(obs, err):
		r.claim = unproven
	}
}

const vetTries = 3

// vet asks the cloud whose the sandbox of a lease is, in whatever phase it may be.
// An error with errForeign means that nobody here may touch it.
func (e *Engine) vet(ctx context.Context, p provider.Provider, l lease.Lease, tries int) (claim, error) {
	for try := 1; ; try++ {
		short, cancel := context.WithTimeout(ctx, callLimit)
		obs, err := look(short, p, provider.Ref{ID: l.RemoteID})
		late := short.Err() != nil
		cancel()
		switch {
		case err == nil && obs.Phase == provider.PhaseGone:
			return absent, nil
		case err == nil || obs.Owner != (provider.Owner{}):
			if err := e.owns(l, obs.Owner); err != nil {
				return unproven, fmt.Errorf("sandbox %s stays untouched, %w: %w", provider.SafeCode(l.RemoteID), errForeign, err)
			}
			return ours, nil
		case errors.Is(err, errForeign):
			return unproven, fmt.Errorf("sandbox %s stays untouched: %w", provider.SafeCode(l.RemoteID), err)
		case (transient(err) || late) && try < tries && rest(ctx, max(provider.AsFault(err).Wait(time.Now()), time.Duration(try)*time.Second)):
		case !outage(obs, err):
			return unproven, fmt.Errorf("sandbox %s stays untouched, %w: %w", provider.SafeCode(l.RemoteID), errForeign, err)
		default:
			return unproven, fmt.Errorf("whose is sandbox %s: %w", provider.SafeCode(l.RemoteID), err)
		}
	}
}

// rest sleeps for d. It reports false, and at once, when ctx ends before that.
func rest(ctx context.Context, d time.Duration) bool {
	if end, ok := ctx.Deadline(); ok && time.Until(end) < d {
		return false
	}
	return sleep(ctx, d) == nil
}

// deleteOnce asks for the deletion of one sandbox, with some patience for a cloud
// that is away. After the end of ctx it sends nothing.
func deleteOnce(ctx context.Context, p provider.Provider, ref provider.Ref, key string) (provider.Observation, error) {
	ctx, cancel := context.WithTimeout(ctx, cleanupLimit)
	defer cancel()
	for try := 1; ; try++ {
		if ctx.Err() != nil {
			return provider.Observation{Ref: ref}, provider.AsFault(ctx.Err())
		}
		obs, err := p.Delete(ctx, ref, fmt.Sprintf("%s%d", key, try))
		if obs, err = about(ref, obs, err); err == nil || try >= 3 || errors.Is(err, errForeign) {
			return obs, err
		}
		if !rest(ctx, max(provider.AsFault(err).Wait(time.Now()), time.Duration(try+1)*time.Second)) {
			return obs, err
		}
	}
}

// confirm waits for the proof of a deletion. Without it the answer is errRemoving,
// which is a debt and no success.
func confirm(ctx context.Context, p provider.Provider, ref provider.Ref, patience time.Duration) (provider.Observation, error) {
	ctx, cancel := context.WithTimeout(ctx, patience)
	defer cancel()
	last := provider.Observation{Ref: ref, Phase: provider.PhaseRemoving}
	pause := time.Duration(0) // that the cloud asked for, never cut short
	for wait := 250 * time.Millisecond; ; wait = min(wait*2, 3*time.Second) {
		if sleep(ctx, max(wait, pause)) != nil {
			return last, errRemoving
		}
		pause = 0
		next, err := look(ctx, p, ref)
		switch {
		case err == nil && next.Phase == provider.PhaseGone:
			return next, nil
		case err != nil && ctx.Err() == nil && transient(err):
			pause = provider.AsFault(err).Wait(time.Now())
		case err != nil && ctx.Err() == nil:
			return next, err
		}
	}
}
