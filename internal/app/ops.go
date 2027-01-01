package app

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"text/tabwriter"
	"time"

	"github.com/serhii12/burst/internal/engine"
	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/patch"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/source"
)

func pick(s *lease.Store, pos []string, wave string, all bool) ([]lease.Lease, error) {
	named := len(pos)
	if wave != "" {
		named++
	}
	if all {
		named++
	}
	if len(pos) > 1 || named != 1 {
		return nil, badUsage("name one lease, or use --wave ID")
	}
	if len(pos) == 1 {
		l, err := find(s, pos[0])
		if err != nil {
			return nil, err
		}
		return []lease.Lease{l}, nil
	}
	leases, err := s.List()
	var out []lease.Lease
	for _, l := range leases {
		if all || l.Wave == wave {
			out = append(out, l)
		}
	}
	return out, err
}

func find(s *lease.Store, id string) (lease.Lease, error) {
	l, err := s.Get(id)
	if errors.Is(err, lease.ErrNotFound) {
		err = refuse(codeNotFound, "burst status", err)
	}
	return l, err
}

func (a *app) status(ctx context.Context, args []string) (int, error) {
	f := a.flags("status")
	wave := f.String("wave", "", "only this wave")
	pos, _, err := a.parse(ctx, f, args)
	if err != nil {
		return 0, err
	}
	c, s, err := a.load(ctx, runsJobs)
	if err != nil {
		return 0, err
	}
	leases, err := pick(s, pos, *wave, *wave == "" && len(pos) == 0)
	if leases == nil && err != nil {
		return 0, err
	}
	a.remember(c.readable())
	for i, l := range leases {
		leases[i] = a.shown(l)
	}
	if a.json {
		for _, l := range leases {
			if damage := recordable(l); damage != nil {
				err = errors.Join(err, damage)
				continue
			}
			line(a, statusOf(l))
		}
		return engine.ExitOK, err
	}
	if len(pos) == 1 {
		l := leases[0]
		a.printf("%s\n  phase %s, expires %s\n  files: %s\n", describe(l), l.Phase, l.Expires.Local().Format(time.DateTime), s.Path(l.ID))
		return engine.ExitOK, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	w := tabwriter.NewWriter(a.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "LEASE\tTASK\tPROFILE\tPHASE\tOUTCOME\tCLEANUP\tEXPIRES")
	for _, l := range leases {
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n", l.ID, engine.Printable(l.Name), l.Profile, l.Phase, l.Outcome, l.Cleanup, l.Expires.Local().Format("01-02 15:04"))
	}
	return engine.ExitOK, errors.Join(w.Flush(), err)
}

func jobOnly(l lease.Lease) error {
	if l.Kind != lease.KindSession {
		return nil
	}
	return refuse(codeUsage, "burst down "+l.ID, fmt.Errorf("lease %s: %w. End it with: burst down %s", l.ID, engine.ErrSession, l.ID))
}

func (a *app) cancel(ctx context.Context, args []string) (int, error) {
	f := a.flags("cancel")
	wave := f.String("wave", "", "every job of this wave")
	all := f.Bool("all", false, "every job")
	pos, _, err := a.parse(ctx, f, args)
	if err != nil {
		return 0, err
	}
	_, s, err := a.load(ctx, runsJobs)
	if err != nil {
		return 0, err
	}
	leases, listErr := pick(s, pos, *wave, *all)
	if leases == nil && listErr != nil {
		return 0, listErr
	}
	// The marker of the wave also stops its jobs that have no lease yet.
	waves := []string{*wave}
	if *wave == "" {
		waves = nil
	}
	if *all {
		if waves, err = s.LiveWaves(); err != nil {
			return 0, err
		}
	}
	errs := []error{listErr}
	for _, w := range waves {
		if err := s.CancelWave(w); errors.Is(err, lease.ErrNotFound) && len(leases) == 0 {
			return 0, refuse(codeNotFound, "burst status", err)
		} else if err != nil {
			errs = append(errs, err)
			continue
		}
		a.errorf("wave %s: cancel requested", w)
	}
	for _, l := range leases {
		session := l.Kind == lease.KindSession
		if l.Phase.Terminal() || session && *all {
			continue
		}
		if session && !l.OpenedAt.IsZero() {
			return 0, jobOnly(l)
		}
		if err := s.RequestCancel(l.ID); err != nil {
			errs = append(errs, err)
			continue
		}
		if h, free, err := s.TryAcquire(l.ID); err == nil && free {
			now := h.Lease()
			errs = append(errs, h.Release(ctx))
			switch {
			case session && now.Phase.Terminal():
				continue
			case session && !now.OpenedAt.IsZero(): // it opened just before the marker
				return 0, jobOnly(now)
			case session:
				a.errorf("%s has no running process. End it with: burst down %s", l.ID, l.ID)
				continue
			}
			a.errorf("%s has no running process. Finish it with: burst collect %s", l.ID, l.ID)
			continue
		}
		a.errorf("%s: cancel requested", l.ID)
	}
	return engine.ExitOK, errors.Join(errs...)
}

func waveSource(ctx context.Context, s *lease.Store, l lease.Lease) (engine.Source, error) {
	dir := s.WaveDir(l.Wave)
	m, err := source.Load(ctx, dir)
	return engine.Source{Wave: l.Wave, Dir: dir, Repo: l.Repo, Manifest: m}, err
}

func (a *app) collect(ctx context.Context, args []string) (int, error) {
	f := a.flags("collect")
	wait := f.Bool("wait", false, "wait for a process that still holds the lease")
	out := f.String("out", "", "copy the results into this directory")
	pos, _, err := a.parse(ctx, f, args)
	if err != nil {
		return 0, err
	}
	if len(pos) != 1 {
		return 0, badUsage("want: burst collect LEASE [--wait] [--out DIR]")
	}
	if err := a.allowed(ctx, "--out", *out); err != nil {
		return 0, err
	}
	c, store, err := a.load(ctx, runsJobs)
	if err != nil {
		return 0, err
	}
	l, err := find(store, pos[0])
	if err != nil {
		return 0, err
	}
	if err := jobOnly(l); err != nil {
		return 0, err
	}
	usual, _ := provider.ParseSize(c.Defaults.Size) // an older version didn't write the size down
	rd, err := a.assemble(c, store, cmp.Or(l.Size, usual), runsJobs)
	if err != nil {
		return 0, err
	}
	if err := recordable(a.shown(l)); a.json && err != nil {
		if l.Debt() {
			return engine.ExitDebt, err
		}
		return 0, err
	}
	// Without its export no patch can come home, but the machine must still go.
	src, srcErr := waveSource(ctx, rd.store, l)
	if srcErr != nil {
		a.errorf("warning: %v", srcErr)
	}
	res, err := rd.engine.Collect(ctx, a.Abort, l.ID, src, *wait)
	if errors.Is(err, lease.ErrBusy) {
		return 0, refuse(codeBusy, "burst collect "+l.ID+" --wait", fmt.Errorf("%w, use --wait", err))
	}
	if err != nil {
		if res.Lease.ID != "" && res.Lease.Debt() {
			return engine.ExitDebt, err
		}
		return engine.ExitInfra, err
	}
	results := []engine.Result{res}
	code := engine.ExitCode(results, ctx.Err() != nil)
	var copyErr error
	if *out != "" {
		// The results are home already, so an interrupt must not lose the copy.
		if copyErr = copyBundle(context.WithoutCancel(ctx), rd.store.Path(l.ID), *out); copyErr != nil {
			code, copyErr = combineExit(code, engine.ExitInfra), &codedError{codeInfra, "burst status " + l.ID, copyErr}
		}
	}
	a.tell(res, nil)
	return a.summary(ctx, l.Wave, res.Debt(), code, copyErr), copyErr
}

func copyBundle(ctx context.Context, from, to string) error {
	if err := os.MkdirAll(to, 0o700); err != nil {
		return err
	}
	src, err := os.OpenRoot(from)
	if err != nil {
		return err
	}
	defer src.Close()
	dst, err := os.OpenRoot(to)
	if err != nil {
		return err
	}
	defer dst.Close()
	return fs.WalkDir(src.FS(), ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return dst.MkdirAll(p, 0o700)
		}
		if p == "lock" || p == "cancel" || !d.Type().IsRegular() {
			return nil
		}
		in, err := src.Open(p)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := dst.OpenFile(p, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return err
		}
		_, err = io.Copy(out, fsx.Stoppable(ctx, in))
		return errors.Join(err, out.Close())
	})
}

func (a *app) apply(ctx context.Context, args []string) (int, error) {
	var allow list
	f := a.flags("apply")
	check := f.Bool("check", false, "change nothing, only say what would happen")
	force := f.Bool("force", false, "accept the warnings")
	threeWay := f.Bool("3way", false, "merge when your tree has moved on")
	repo := f.String("repo", "", "working tree, by default the one that the job started from")
	f.Var(&allow, "allow-path", "accept this exact protected path (repeat)")
	pos, _, err := a.parse(ctx, f, args)
	if err != nil {
		return 0, err
	}
	if len(pos) != 1 {
		return 0, badUsage("want: burst apply LEASE [--check] [--force] [--3way] [--allow-path P]")
	}
	c, s, err := a.load(ctx, runsJobs)
	if err != nil {
		return 0, err
	}
	l, err := find(s, pos[0])
	if err != nil {
		return 0, err
	}
	if err := jobOnly(l); err != nil {
		return 0, err
	}
	if l.PatchSHA == "" {
		return 0, refuse(codeUsage, "burst status "+l.ID, fmt.Errorf("lease %s has no patch", l.ID))
	}
	if *repo == "" {
		*repo = l.Repo
	}
	dir, err := a.repo(ctx, *repo)
	if err != nil {
		return 0, refuse(codeUsage, "", err)
	}
	src, err := waveSource(ctx, s, l)
	if err != nil {
		return 0, err
	}
	verdict, err := patch.LoadVerdict(ctx, s.Path(l.ID, "verdict.json"))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return 0, err
	}
	pol := c.patchPolicy()
	pol.AllowPath = allow
	// A new policy reviews the patch again, and knows nothing of tokens.
	if rule, hit, err := engine.PatchHoldsToken(ctx, l.Posture, s.Path(l.ID, l.PatchSHA+".patch")); err != nil {
		return 0, err
	} else if hit {
		return engine.ExitJobFailed, fmt.Errorf("the patch holds a secret (%s): %w", rule, patch.ErrRefused)
	}
	verdict, err = patch.Apply(ctx, patch.ApplyOptions{
		Repo: dir, File: s.Path(l.ID, l.PatchSHA+".patch"), Verdict: verdict, Policy: pol, Skipped: l.Skipped,
		Base:  patch.Base{Tree: src.Manifest.BaseTree, ObjectFormat: src.Manifest.ObjectFormat, Objects: source.ObjectsPath(src.Dir)},
		Force: *force, Check: *check, ThreeWay: *threeWay,
	})
	if a.json {
		line(a, verdictOf(verdict))
	} else {
		for _, x := range verdict.Findings {
			hint := ""
			if x.Override {
				hint = fmt.Sprintf(" (open it with --allow-path %q)", x.Path)
			}
			a.errorf("%s: %s %q%s", x.Level, x.Rule, x.Path, hint)
		}
	}
	if err != nil {
		return engine.ExitJobFailed, err
	}
	verb := "applied to"
	if *check {
		verb = "fits"
	}
	a.errorf("%d files, patch %s %s. Nothing is staged.", len(verdict.Files), verb, dir)
	return engine.ExitOK, nil
}

func (a *app) reap(ctx context.Context, args []string) (int, error) {
	f := a.flags("reap")
	dry := f.Bool("dry-run", false, "delete nothing")
	stateless := f.Bool("stateless", false, "settle no local lease, for a host that runs no jobs")
	quiet := f.Bool("quiet", false, "print only problems")
	if pos, _, err := a.parse(ctx, f, args); err != nil {
		return 0, err
	} else if len(pos) > 0 {
		return 0, badUsage("reap takes no argument")
	}
	a.mute = a.json
	u := runsJobs
	if *stateless {
		u = reaperOnly
	}
	rd, err := a.start(ctx, provider.SizeUnset, u)
	if err != nil {
		return 0, err
	}
	rep, err := rd.engine.Reap(ctx, engine.ReapOptions{
		Stateless: *stateless, DryRun: *dry, Skew: time.Duration(rd.c.Reap.Skew), OrphanGrace: time.Duration(rd.c.Reap.OrphanGrace),
		CreateGrace: time.Duration(rd.c.Reap.CreateGrace), PerAccount: time.Duration(rd.c.Reap.PerAccount),
	})
	code := rep.ExitCode()
	if a.json {
		line(a, rep)
	} else {
		if rep.Busy && !*quiet {
			a.errorf("another reap is running")
		}
		for _, acc := range rep.Accounts {
			for _, it := range acc.Items {
				if it.Action == "alert" || it.Action == "failed" || !*quiet {
					a.errorf("%s: %s %s %s (lease %s)", acc.Account, it.Action, it.Reason, it.ID, it.Lease)
				}
			}
			for _, msg := range acc.Errors {
				a.errorf("%s: %s", acc.Account, msg)
			}
			if !*quiet {
				a.errorf("%s: %d seen, %d kept, %d deleted, %d pending, %d failed, %d alerts", acc.Account, acc.Seen, acc.Kept, acc.Deleted, acc.Pending, acc.Failed, acc.Alerts)
			}
		}
	}
	if err = errors.Join(rd.partial, err); err != nil {
		return combineExit(code, engine.ExitJobFailed), err
	}
	return code, nil
}

func (a *app) prune(ctx context.Context, args []string) (int, error) {
	older := span(14 * 24 * time.Hour)
	f := a.flags("prune")
	f.Var(&older, "older", "age of the finished leases to remove")
	if pos, _, err := a.parse(ctx, f, args); err != nil {
		return 0, err
	} else if len(pos) > 0 {
		return 0, badUsage("prune takes no argument")
	}
	_, s, err := a.load(ctx, runsJobs)
	if err != nil {
		return 0, err
	}
	n, err := s.Prune(ctx, time.Duration(older))
	a.errorf("removed %d leases and %d waves", n.Leases, n.Waves)
	return engine.ExitOK, err
}

func privateFile(ctx context.Context, path string, data []byte) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	f, err := fsx.CreateExclusive(path, 0o600)
	if errors.Is(err, fs.ErrExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	_, err = f.Write(data)
	return true, errors.Join(err, fsx.SyncFile(f), f.Close(), fsx.SyncDir(filepath.Dir(path)))
}
