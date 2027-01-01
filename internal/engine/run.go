package engine

import (
	"bytes"
	"cmp"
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
	"github.com/serhii12/burst/internal/source"
)

const (
	defaultReport = 64 << 20
	MaxReport     = 256 << 20
	execTries     = 4
	fileTries     = 3
	wrapperGrace  = 90 * time.Second
	reviewLimit   = time.Hour
	startGrace    = 10 * time.Second
	briefLull     = 5 * time.Second
	longLull      = 15 * time.Second
)

// lullOf keeps 50 quiet jobs at 200 polls a minute, which the rate limits of the clouds allow.
func lullOf(parallel int) time.Duration {
	return min(max(briefLull*time.Duration(parallel)/10, briefLull), longLull)
}

type run struct {
	e      *Engine
	held   *lease.Held
	p      Profile
	src    Source
	abort  <-chan struct{}
	turns  slots
	noSave bool
	lull   time.Duration

	state runState
	seq   int64
	guest *guest.Guest
	lines []byte
	quiet time.Time
	claim claim
}

// Without the word of the cloud, no command runs in the sandbox and no request deletes it.
type claim uint8

const (
	unproven claim = iota
	ours
	absent
)

func newRun(e *Engine, held *lease.Held, p Profile, src Source) *run {
	return &run{e: e, held: held, p: p, src: src, lull: briefLull}
}

// turn waits for a slot. A cancel wins over a free one, so nothing canceled takes the turn of others.
func (r *run) turn(ctx context.Context, free chan struct{}) error {
	for {
		if err := r.halted(ctx); err != nil {
			return err
		}
		look := time.NewTimer(cancelLook)
		select {
		case free <- struct{}{}:
			look.Stop()
			if err := r.halted(ctx); err != nil {
				<-free
				return err
			}
			return nil
		case <-look.C:
		case <-ctx.Done():
			look.Stop()
		}
	}
}

// save does work in a slot that a cancel must not lose. One that comes in the queue only means that
// the wait goes on with the short time of a cleanup.
func (r *run) save(ctx context.Context, free chan struct{}, limit time.Duration, do func(ctx context.Context) error) error {
	end := time.Now().Add(limit)
	for {
		live := ctx.Err() == nil
		canceled, err := r.saveOnce(ctx, free, time.Until(end), do)
		if !canceled || !live {
			return err
		}
	}
}

func (r *run) saveOnce(ctx context.Context, free chan struct{}, limit time.Duration, do func(ctx context.Context) error) (queued bool, err error) {
	short, cancel := context.WithTimeout(ctx, limit)
	if ctx.Err() != nil {
		cancel()
		short, cancel = detached(ctx, r.abort, min(limit, cleanupLimit))
	}
	defer cancel()
	if free != nil {
		if err := r.turn(short, free); err != nil {
			return ctx.Err() != nil, err
		}
		defer func() { <-free }()
	}
	return false, do(short)
}

func (r *run) enter(to runStage) { r.state = r.state.enter(to) }

func verdictOn(o lease.Outcome, format string, args ...any) lease.Work {
	return lease.Work{Outcome: o, Detail: clip(Printable(fmt.Sprintf(format, args...)))}
}

func (r *run) end(o lease.Outcome, format string, args ...any) {
	r.state = r.state.ended(verdictOn(o, format, args...))
}

func clip(s string) string {
	if len(s) > 1000 {
		return s[:1000]
	}
	return s
}

func (r *run) canceled() bool {
	l := r.held.Lease()
	return r.e.store.CancelRequested(l.ID) || r.e.store.WaveCanceled(l.Wave)
}

func (r *run) halted(ctx context.Context) error {
	if ctx.Err() != nil {
		return provider.AsFault(ctx.Err())
	}
	if r.state.stage.cancelable() && r.canceled() {
		return errCanceled
	}
	return nil
}

// A cancel stops what still waits for its turn, and nothing that has left.
func (r *run) guarded(ctx context.Context) context.Context {
	return provider.WithHalt(ctx, func() error { return r.halted(ctx) })
}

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

// The deadline that the cloud gives is a floor for the wait and is never cut short.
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

// A new call ID for each try is safe, because each guest script may run twice.
func (r *run) exec(ctx context.Context, script string, limit time.Duration) (provider.ExecResult, error) {
	return r.execTimes(ctx, script, limit, r.state.stage.tries())
}

func (r *run) execOnce(ctx context.Context, script string, limit time.Duration) (provider.ExecResult, error) {
	return r.execTimes(ctx, script, limit, 1)
}

func (r *run) execTimes(ctx context.Context, script string, limit time.Duration, tries int) (provider.ExecResult, error) {
	var res provider.ExecResult
	err := r.call(ctx, tries, func() error {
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

func (r *run) job(ctx context.Context, t Task, size provider.Size, ttl time.Duration, attempt int) Result {
	defer r.e.letGo(ctx, r.held)
	err := r.create(ctx, size, ttl, attempt)
	if err == nil {
		r.enter(stagePreparing)
		err = r.prepare(ctx, t)
	}
	if err == nil {
		err = r.launch(ctx, t)
	}
	if err != nil {
		r.fail(ctx, err)
	}
	if r.state.collects() {
		r.collect(ctx)
	}
	canceled := ctx.Err() != nil || r.canceled()
	r.finish(ctx)
	return Result{Lease: r.held.Lease(), Err: err, started: r.state.started, again: r.state.retry(err, canceled, r.held.Lease().Debt())}
}

// From the phase "running" on the job may have run, so nobody retries by default.
func (r *run) launch(ctx context.Context, t Task) error {
	if err := r.halted(ctx); err != nil {
		return err
	}
	until := time.Now().Add(t.Job.Timeout)
	if last := r.held.Lease().Expires.Add(-workMargin); last.Before(until) {
		until = last
	}
	if err := r.held.Apply(lease.JobBegins{MaxLog: t.Job.MaxLog, Until: until}); err != nil {
		return err
	}
	if err := r.halted(ctx); err != nil { // the marker may have come during the write
		return err
	}
	r.enter(stageStarting)
	if err := r.guest.Start(ctx); err != nil {
		return err
	}
	r.confirm()
	r.e.emit("started", r.held.Lease(), "")
	return r.follow(ctx, false)
}

// Without the note a later collect only looks for the wrapper itself, so a disk error stops no job.
func (r *run) confirm() {
	if err := r.held.Apply(lease.StartConfirmed{}); err != nil {
		r.e.emit("warning", r.held.Lease(), "%v", err)
	}
}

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

// New remote IDs are stored before anything else happens, so that a crash can always find the
// sandbox again.
func (r *run) learn(ref provider.Ref) error {
	l := r.held.Lease()
	if (ref.ID == "" || ref.ID == l.RemoteID) && (ref.CreateOp == "" || ref.CreateOp == l.CreateOp) {
		return nil
	}
	return r.held.Apply(lease.RemoteNamed{ID: ref.ID, CreateOp: ref.CreateOp})
}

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
		return errors.Join(err, r.forgetStart(ctx), r.abandon())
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
		case limited.Err() != nil:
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

// A definite refusal closes the lease. Anything else is looked up first, and never retried blindly.
func (r *run) settle(ctx context.Context, cause error) error {
	l, f := r.held.Lease(), provider.AsFault(cause)
	if l.RemoteID != "" {
		return cause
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
	if open, _ := r.e.store.Owes(l.ID); open {
		cause = errors.Join(cause, errOwed)
	}
	// A list can lag for longer than that. Only a reap after the expiry proves that there is nothing.
	return &provider.Fault{Kind: provider.FaultTerminal, Op: "create", Code: "unresolved_create", Err: cause}
}

func (r *run) forgetStart(ctx context.Context) error {
	ctx, cancel := detached(ctx, nil, lockLimit)
	defer cancel()
	return r.e.store.ForgetStart(ctx, r.held.Lease())
}

func (r *run) abandon() error {
	if open, _ := r.e.store.Owes(r.held.Lease().ID); open {
		return errOwed
	}
	return r.held.Apply(lease.NothingCreated{Work: r.state.work})
}

func (r *run) survey(ctx context.Context) (guest.ProbeResult, error) {
	r.guest = guest.New(r.exec, r.held.Lease().WorkDir, "")
	minFree := max(r.src.Manifest.Bytes*8, 512<<20) >> 10
	probe, err := r.guest.Probe(ctx, guest.ProbeOptions{User: r.p.GuestUser, Tools: r.p.Tools, WaitDocker: r.p.WaitDocker, MinFreeKiB: minFree})
	if posture := r.held.Lease().Posture; err == nil && posture != provider.PostureStrict {
		err = r.guest.AgentScan(ctx, posture, r.p.Provider.Traits().Secrets)
	}
	if err != nil {
		if k := provider.AsFault(err).Kind; k == provider.FaultConfig || k == provider.FaultIsolation {
			r.e.gate.report(ctx, r.p, err)
		}
		return probe, err
	}
	return probe, r.held.Probed(probe.WorkDir, probe.User)
}

func (r *run) prepare(ctx context.Context, t Task) error {
	probe, err := r.survey(ctx)
	if err != nil {
		return err
	}
	files, err := r.guest.JobFiles(t.Job, probe.HasTimeout)
	if err != nil {
		return err
	}
	if err := r.turn(ctx, r.turns.upload); err != nil {
		return err
	}
	defer func() { <-r.turns.upload }()
	if err := r.sendSource(ctx); err != nil {
		return err
	}
	if err := r.sendScript(ctx, files); err != nil {
		return err
	}
	return r.guest.Unpack(ctx, r.src.Manifest.SHA256, r.src.Manifest.BaseTree, r.src.Manifest.ObjectFormat)
}

func (r *run) sendSource(ctx context.Context) error {
	r.e.emit("uploading", r.held.Lease(), "%d bytes", r.src.Manifest.Bytes)
	tar, err := r.e.store.Disk().Open(r.src.Manifest.TarPath(r.src.Dir))
	if err != nil {
		return fmt.Errorf("open source: %w", err)
	}
	defer tar.Close()
	return r.put(ctx, guest.SourceFile, tar, r.src.Manifest.Bytes)
}

func (r *run) sendScript(ctx context.Context, files guest.Files) error {
	if err := r.put(ctx, guest.ScriptFile, bytes.NewReader(files.Script), int64(len(files.Script))); err != nil || files.Env == nil {
		return err
	}
	return r.put(ctx, guest.EnvFile, bytes.NewReader(files.Env), int64(len(files.Env)))
}

func (r *run) put(ctx context.Context, name string, data io.ReaderAt, size int64) error {
	l := r.held.Lease()
	ctx, cancel := context.WithDeadline(ctx, l.Expires.Add(-execMargin))
	defer cancel()
	return r.call(ctx, fileTries, func() error { return r.p.Provider.Put(r.guarded(ctx), l.Ref(), l.WorkDir+"/"+name, data, size) })
}

func (r *run) get(ctx context.Context, name string, w io.Writer, size int64) (int64, error) {
	l := r.held.Lease()
	return r.p.Provider.Get(r.guarded(ctx), l.Ref(), l.WorkDir+"/"+name, w, size)
}

// A cold collect doesn't know whether the start ever arrived, and nobody waits for it, so it gives
// the wrapper no time beyond the deadline and the start only a short grace.
func (r *run) follow(ctx context.Context, cold bool) error {
	l := r.held.Lease()
	hang, grace, proven := l.RunUntil.Add(wrapperGrace), wrapperGrace, true
	if cold {
		hang, grace, proven = l.RunUntil, startGrace, l.StartAck
	}
	if l.RunUntil.IsZero() { // an older version didn't write it down
		hang = l.Expires
	}
	log, err := openLog(r.e.store.Disk(), r.e.store.Path(l.ID, "out.log"), l.Posture)
	if err != nil {
		return fmt.Errorf("open job log: %w", err)
	}
	defer log.file.Close()
	began, noted, pause := time.Now(), time.Now(), time.Second
	var busy, blind, last bool // what the last look found, whether it failed, and whether it counts as one after hang
	r.enter(stageFollowing)
	defer func() {
		if rest, err := log.flush(); err == nil {
			r.logLines(rest, false)
		}
		r.logLines(nil, true)
		_ = r.held.Logged(log.read) // the file is the truth
	}()
	for {
		w := watch{halted: r.halted(ctx) != nil, left: time.Until(l.Expires), quiet: time.Until(r.quiet)}
		w.unproven = !proven && time.Since(began) >= startGrace
		w.overdue = !time.Now().Before(hang) && (last || w.quiet > 0) && (busy || blind && time.Since(began) >= grace)
		switch next, work := w.next(); next {
		case followStop:
			r.stop(ctx, work)
			return nil
		case followWait:
			_ = sleep(ctx, min(w.quiet, time.Second))
			continue
		case followUnproven:
			r.state = r.state.barren()
			return &provider.Fault{Kind: provider.FaultTerminal, Op: "exec", Code: "start_unconfirmed", Err: errors.New("the controller died before the start of the job was confirmed")}
		}
		until := l.Expires
		switch now := time.Now(); {
		case !proven:
			until = began.Add(startGrace)
		case cold:
			until = now.Add(max(hang.Sub(now), 0) + startGrace)
		}
		last = !time.Now().Before(hang)
		short, cancel := context.WithDeadline(ctx, until)
		res, err := r.guest.Poll(short, log.read)
		cancel()
		if blind = err != nil; blind {
			f := provider.AsFault(err)
			switch {
			case ctx.Err() != nil || errors.Is(err, errCanceled) || errors.Is(err, errLate):
				continue
			case transient(err) || f.Kind == provider.FaultCanceled:
				// The network or the cloud is away. The job isn't. Keep asking
				// until the time is up.
				r.heed(ctx, f, 5*time.Second)
				continue
			}
			return err
		}
		text, err := log.write(res.Output)
		if err != nil {
			return fmt.Errorf("write job log: %w", err)
		}
		r.logLines(text, false)
		next, work := heard(res, log.read)
		switch next {
		case followLost:
			return &provider.Fault{Kind: provider.FaultTerminal, Op: "exec", Code: "wrapper_lost", Err: errors.New("the job wrapper died, maybe the sandbox ran out of memory")}
		case followAbsent:
			if proven {
				return &provider.Fault{Kind: provider.FaultTerminal, Op: "exec", Code: "wrapper_lost", Err: errors.New("the job wrapper left no trace")}
			}
			_ = r.nap(ctx, time.Second)
			continue
		case followEnded:
			r.state = r.state.ended(work)
			return nil
		case followStop:
			r.stop(ctx, work)
			return nil
		}
		if busy, proven = !res.Done, true; !l.StartAck {
			r.confirm()
			l.StartAck = true
		}
		last = !time.Now().Before(hang) // a slow look that ends after hang is the last one too
		if next == followMore {
			continue
		}
		if len(res.Output) > 0 {
			pause = time.Second
		} else {
			pause = min(pause*3/2, r.lull)
		}
		if time.Since(noted) > 5*time.Second {
			noted = time.Now()
			_ = r.held.Logged(log.read)
		}
		_ = r.nap(ctx, min(pause, time.Until(hang)))
	}
}

// jobLog keeps a token out of the file, so the file can be shorter than what was read of the sandbox.
type jobLog struct {
	file   *fsx.File
	redact source.Redactor
	login  bool // of a person, so a whole line goes with each token
	lines  source.LineRedactor
	read   int64
	skip   int64 // what the file already has of the text that comes again
}

// An untouched file is as long as what was read. After a redaction only the whole log tells where the
// file ends, so it is read again.
func openLog(disk fsx.Disk, path string, p provider.Posture) (*jobLog, error) {
	file, size, err := disk.Append(path)
	if err != nil {
		return nil, err
	}
	j := &jobLog{file: file, read: size, login: p == provider.PostureAgentLogin}
	if size == 0 {
		return j, nil
	}
	if j.login { // the file can end inside a line, and its rest alone would hide no token
		j.read, j.skip = 0, size
		return j, nil
	}
	old, err := disk.Open(path)
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	defer old.Close()
	var seen source.Redactor
	in, piece := io.NewSectionReader(old, 0, size), make([]byte, 64<<10)
	for {
		n, err := in.Read(piece)
		seen.Push(piece[:n])
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, errors.Join(err, file.Close())
		}
	}
	if !seen.Untouched() {
		j.read, j.skip = 0, size
	}
	return j, nil
}

func (j *jobLog) write(b []byte) ([]byte, error) {
	text := j.redact.Push(b)
	if j.login {
		text = j.lines.Push(text)
	}
	text, err := j.save(text)
	if err == nil {
		j.read += int64(len(b))
	}
	return text, err
}

func (j *jobLog) flush() ([]byte, error) {
	text := j.redact.Flush()
	if j.login {
		text = append(j.lines.Push(text), j.lines.Flush()...)
	}
	return j.save(text)
}

func (j *jobLog) save(text []byte) ([]byte, error) {
	known := min(j.skip, int64(len(text)))
	j.skip -= known
	text = text[known:]
	if _, err := j.file.Write(text); err != nil {
		j.redact, j.lines = source.Redactor{}, source.LineRedactor{} // nothing may follow a gap
		return nil, err
	}
	return text, nil
}

// Only whole lines go out, so that a UTF-8 character is never cut in two.
func (r *run) logLines(b []byte, flush bool) {
	r.lines = append(r.lines, b...)
	cut := bytes.LastIndexByte(r.lines, '\n') + 1
	if flush || len(r.lines) > 64<<10 {
		cut = len(r.lines)
	}
	if cut > 0 {
		r.e.emit("log", r.held.Lease(), "%s", r.lines[:cut])
		r.lines = append(r.lines[:0], r.lines[cut:]...)
	}
}

func (r *run) stop(ctx context.Context, why lease.Work) {
	r.state = r.state.ended(why)
	r.enter(stageStopping)
	ctx, cancel := detached(ctx, r.abort, 30*time.Second)
	defer cancel()
	if err := r.guest.Stop(ctx); err != nil {
		r.e.emit("warning", r.held.Lease(), "stop: %v", err)
	}
}

func (r *run) collect(ctx context.Context) {
	r.enter(stageCollecting)
	l := r.held.Lease()
	if l.NoPatch && len(l.Reports) == 0 || r.noSave && r.state.work.Outcome == lease.OutcomeCanceled || time.Until(l.Expires) < collectMargin {
		return
	}
	if l.Phase == lease.Running {
		// A crash from here on must not forget how the work ended.
		if err := r.held.Apply(lease.JobEnds{Work: r.state.work}); err != nil {
			r.end(lease.OutcomeInfraFailed, "%v", err)
			return
		}
	}
	limit := time.Until(l.Expires) - execMargin // neither the queue nor a stuck download may outlive the sandbox
	err := r.save(ctx, r.turns.download, limit, func(ctx context.Context) error {
		r.e.emit("collecting", l, "")
		return r.export(ctx, l)
	})
	if err != nil {
		if refused, ok := errors.AsType[*patchError](err); ok {
			r.end(lease.OutcomePatchRejected, "%v", refused)
		} else {
			r.end(lease.OutcomeInfraFailed, "collect: %v", err)
			r.e.emit("warning", l, "collect: %v", err)
		}
		// An earlier patch may be here, and after a crash its review must not hide this failure.
		if err := r.held.Apply(lease.OutcomeKnown{Work: r.state.work}); err != nil {
			r.e.emit("warning", l, "%v", err)
		}
	}
}

type patchError struct{ text string }

func (p *patchError) Error() string { return p.text }

func (r *run) export(ctx context.Context, l lease.Lease) error {
	if r.src.Manifest.BaseTree == "" {
		return errors.New("the manifest of the wave is gone, so no patch can be made")
	}
	ex, err := r.guest.Export(ctx, guest.ExportOptions{
		BaseTree: r.src.Manifest.BaseTree, Patch: !l.NoPatch, AllowBinary: l.AllowBinary, Reports: l.Reports,
		MaxPatch: r.e.policy.MaxBytes, MaxReport: reportLimit(l),
	})
	if err != nil {
		if f := provider.AsFault(err); f.Code == "export_failed" {
			return &patchError{f.Error()}
		}
		return err
	}
	if err := r.held.LeftOut(ex.Skipped); err != nil {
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
		if err := r.held.Apply(lease.PatchReceived{SHA256: ex.SHA256, Bytes: ex.PatchBytes, Work: r.state.work}); err != nil {
			return err
		}
		r.state.work = r.held.Lease().Work()
	}
	if ex.ReportSize != 0 {
		if err := r.report(ctx, l, ex.ReportSize); err != nil {
			r.e.emit("warning", l, "report: %v", err)
		}
	}
	return problem
}

func reportLimit(l lease.Lease) int64 { return min(cmp.Or(l.MaxReport, defaultReport), MaxReport) }

func (r *run) report(ctx context.Context, l lease.Lease, size int64) error {
	limit := reportLimit(l)
	if size < 0 || size > limit { // the guest names the size, and a hostile one names any
		return fmt.Errorf("larger than %d bytes", limit)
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
		n, err := r.get(ctx, guest.ReportFile, tmp, min(size, limit))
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
	if _, err := fsx.ExtractTar(root, tmp, fsx.ExtractLimits{MaxFiles: 5000, MaxFileBytes: limit, MaxTotalBytes: limit}); err != nil {
		return err
	}
	return r.held.Reported()
}

// The delete comes first, so nobody pays for a machine that waits for a review.
func (r *run) finish(ctx context.Context) {
	r.enter(stageDeleting)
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
	} else if !l.Phase.Terminal() || l.Outcome == lease.OutcomeNone {
		if err := r.held.Apply(lease.OutcomeKnown{Work: r.state.work}); err != nil {
			r.e.emit("warning", l, "%v", err)
		}
	}
	r.enter(stageReviewing)
	r.review(ctx)
	r.enter(stageDone)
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
			return errors.Join(err, r.held.Apply(lease.OutcomeKnown{Work: r.state.work}))
		}
		if err == nil {
			r.claim = seen.claim
		}
	}
	return r.e.remove(ctx, r.held, r.p.Provider, r.claim, r.state.work)
}

func (r *run) review(ctx context.Context) {
	l := r.held.Lease()
	if l.PatchSHA == "" || l.Verdict != "" {
		return
	}
	file := r.e.store.Path(l.ID, l.PatchSHA+".patch")
	var v patch.Verdict
	err := r.save(ctx, r.turns.review, reviewLimit, func(ctx context.Context) (err error) {
		if v, err = r.inspect(ctx, l, file); err != nil {
			return err
		}
		if err = v.Save(r.e.store.Path(l.ID, "verdict.json")); err != nil || r.e.patchDir == "" || l.PatchBytes == 0 {
			return err
		}
		if err := copyPatch(ctx, file, r.e.patchDir, l.ID, v.Level == patch.Reject); err != nil {
			r.e.emit("warning", l, "copy patch: %v", err)
		}
		return nil
	})
	if err != nil {
		r.e.emit("warning", l, "review: %v", err)
		v.Level = "" // no verdict: collect can review again
	}
	var end lease.ReviewEnds
	r.state, end = r.state.reviewed(v.Level)
	if err := r.held.Apply(end); err != nil {
		r.e.emit("warning", l, "%v", err)
	}
}

func (r *run) inspect(ctx context.Context, l lease.Lease, file string) (patch.Verdict, error) {
	rule, hit, err := PatchHoldsToken(ctx, l.Posture, file) // first, because a broken review must not hide a token
	if err != nil {
		return patch.Verdict{}, err
	}
	if hit {
		return patch.Verdict{
			Version: 1, SHA256: l.PatchSHA, Bytes: l.PatchBytes, PolicyHash: r.e.policy.Hash(), Level: patch.Reject,
			Files: []patch.File{}, Findings: []patch.Finding{{Level: patch.Reject, Rule: "secret:" + rule}},
		}, nil
	}
	return patch.Inspect(ctx, file, r.src.base(), r.e.policy, l.Skipped)
}

func PatchHoldsToken(ctx context.Context, p provider.Posture, file string) (string, bool, error) {
	switch p {
	case provider.PostureStrict:
		return source.FileHoldsPortToken(ctx, file)
	case provider.PostureAgentLogin:
		return source.FileHoldsLogin(ctx, file)
	}
	return source.FileHoldsToken(ctx, file)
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

func outage(obs provider.Observation, err error) bool {
	obs.Ref = provider.Ref{}
	return err != nil && obs == (provider.Observation{}) && provider.AsFault(err).Outage()
}

func (r *run) weigh(obs provider.Observation, err error) {
	switch {
	case r.e.owns(r.held.Lease(), obs.Owner) == nil:
		r.claim = ours
	case !outage(obs, err):
		r.claim = unproven
	}
}

const vetTries = 3

type vetResult struct {
	claim claim
	phase provider.Phase
	cause error
}

func (v vetResult) usable() bool {
	return v.claim == ours && v.cause == nil && v.phase == provider.PhaseReady
}

func (v vetResult) lost() bool {
	return v.claim == absent || v.cause == nil && v.phase == provider.PhaseInactive
}

func (e *Engine) vet(ctx context.Context, p provider.Provider, l lease.Lease, tries int) (vetResult, error) {
	for try := 1; ; try++ {
		short, cancel := context.WithTimeout(ctx, callLimit)
		obs, err := look(short, p, provider.Ref{ID: l.RemoteID})
		late := short.Err() != nil
		cancel()
		switch {
		case err == nil && obs.Phase == provider.PhaseGone:
			return vetResult{claim: absent, phase: obs.Phase}, nil
		case err == nil || obs.Owner != (provider.Owner{}):
			if err := e.owns(l, obs.Owner); err != nil {
				return vetResult{}, fmt.Errorf("sandbox %s stays untouched, %w: %w", provider.SafeCode(l.RemoteID), errForeign, err)
			}
			return vetResult{claim: ours, phase: obs.Phase, cause: err}, nil
		case errors.Is(err, errForeign):
			return vetResult{}, fmt.Errorf("sandbox %s stays untouched: %w", provider.SafeCode(l.RemoteID), err)
		case (transient(err) || late) && try < tries && rest(ctx, max(provider.AsFault(err).Wait(time.Now()), time.Duration(try)*time.Second)):
		case !outage(obs, err):
			return vetResult{}, fmt.Errorf("sandbox %s stays untouched, %w: %w", provider.SafeCode(l.RemoteID), errForeign, err)
		default:
			return vetResult{}, fmt.Errorf("whose is sandbox %s: %w", provider.SafeCode(l.RemoteID), err)
		}
	}
}

func rest(ctx context.Context, d time.Duration) bool {
	if end, ok := ctx.Deadline(); ok && time.Until(end) < d {
		return false
	}
	return sleep(ctx, d) == nil
}
