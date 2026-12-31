package app

import (
	"bufio"
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/serhii12/burst/internal/engine"
	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/gitx"
	"github.com/serhii12/burst/internal/guest"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/patch"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/source"
)

const (
	maxJobs    = 10000
	maxJobLine = 32 << 10
	setupTime  = 5 * time.Minute // of the TTL, for boot, upload and collection

	codeExport = "export" // the tree is to blame, and no command of burst can repair it
)

// jobFlags are the flags that run and wave share.
type jobFlags struct {
	repo, profiles, size, patch, setup, envFile string
	ttl, timeout                                span
	noPatch, binary, late, ignored, strict      bool
	skipOnCancel                                bool
	attempts                                    int
	maxLog                                      int64
	include, report                             list
}

func (j *jobFlags) register(f *flag.FlagSet) {
	f.StringVar(&j.repo, "repo", ".", "top directory of the Git working tree")
	f.StringVar(&j.profiles, "profile", "", "profiles to use, in order: a,b")
	f.Var(&j.ttl, "ttl", "hard life of each sandbox, such as 45m")
	f.Var(&j.timeout, "timeout", "time limit of each job, such as 30m")
	f.StringVar(&j.size, "size", "", "machine size: s, m or l")
	f.BoolVar(&j.noPatch, "no-patch", false, "only verify, bring no patch home")
	f.StringVar(&j.patch, "patch", "", "auto, always (an empty patch fails) or never")
	f.BoolVar(&j.binary, "allow-binary", false, "accept binary changes in the patch")
	f.BoolVar(&j.late, "retry-after-start", false, "retry when a sandbox is lost while the job runs")
	f.BoolVar(&j.skipOnCancel, "no-collect-on-cancel", false, "don't bring a patch home after a cancel")
	f.StringVar(&j.setup, "setup", "", "bash command before the job")
	f.StringVar(&j.envFile, "env-file", "", "file with KEY=VALUE lines for the job")
	f.Var(&j.include, "include", "untracked path to send too (repeat)")
	f.BoolVar(&j.ignored, "include-ignored", false, "let --include name an ignored path")
	f.BoolVar(&j.strict, "strict", false, "fail when a submodule is left out")
	f.Var(&j.report, "report", "file or directory to bring home (repeat)")
	f.IntVar(&j.attempts, "attempts", 0, "tries per job before it starts")
	f.Int64Var(&j.maxLog, "max-log", 0, "log limit of each job in bytes")
}

func (a *app) run(ctx context.Context, args []string) (int, error) {
	var j jobFlags
	f := a.flags("run")
	j.register(f)
	name := f.String("name", "", "name of the job in the output")
	pos, cmd, err := a.parse(ctx, f, args)
	if err != nil {
		return 0, err
	}
	if len(pos) > 0 || len(cmd) == 0 {
		return 0, badUsage("want: burst run [flags] -- CMD...")
	}
	return a.jobs(ctx, j, 1, func(base engine.Task) ([]engine.Task, error) {
		base.Name, base.Job.Argv = *name, cmd
		return []engine.Task{base}, nil
	})
}

func (a *app) wave(ctx context.Context, args []string) (int, error) {
	var j jobFlags
	f := a.flags("wave")
	j.register(f)
	parallel := f.Int("parallel", 0, "sandboxes at once")
	file := f.String("jobs", "", "file with one JSON job per line, - for stdin")
	shards := f.Int("shards", 0, "run CMD this many times, {i} is 1 to M and {n} is M")
	pos, cmd, err := a.parse(ctx, f, args)
	if err != nil {
		return 0, err
	}
	if len(pos) > 0 || (*file == "") == (*shards == 0) || (*shards > 0) != (len(cmd) > 0) || *parallel < 0 || *shards < 0 || *shards > maxJobs {
		return 0, badUsage("want: burst wave [flags] (--jobs FILE | --shards M -- CMD...)")
	}
	return a.jobs(ctx, j, *parallel, func(base engine.Task) ([]engine.Task, error) {
		if *file != "" {
			return a.readJobs(ctx, *file, base)
		}
		var out []engine.Task
		for i := 1; i <= *shards; i++ {
			t := base
			r := strings.NewReplacer("{i}", strconv.Itoa(i), "{n}", strconv.Itoa(*shards))
			t.Name, t.Job.Argv, t.Job.Setup = fmt.Sprintf("shard-%d", i), nil, r.Replace(base.Job.Setup)
			for _, arg := range cmd {
				t.Job.Argv = append(t.Job.Argv, r.Replace(arg))
			}
			out = append(out, t)
		}
		return out, nil
	})
}

// jobLine is one line of a jobs file.
type jobLine struct {
	Name    string   `json:"name"`
	Argv    []string `json:"argv"`
	Command string   `json:"command"`
	Setup   string   `json:"setup"`
	Timeout duration `json:"timeout"`
	Reports []string `json:"reports"`
	NoPatch *bool    `json:"no_patch"`
}

func (a *app) readJobs(ctx context.Context, name string, base engine.Task) ([]engine.Task, error) {
	in := a.Stdin
	if name != "-" {
		if err := a.policy.checkPath(ctx, "--jobs", name); err != nil {
			return nil, err
		}
		f, err := os.Open(name)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		in = fsx.Stoppable(ctx, f)
	}
	var out []engine.Task
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 0, 4096), maxJobLine)
	for n := 1; sc.Scan(); n++ {
		if len(strings.TrimSpace(sc.Text())) == 0 {
			continue
		}
		var l jobLine
		if err := strict(sc.Bytes(), &l); err != nil {
			return nil, fmt.Errorf("%s:%d: %w", name, n, err)
		}
		t := base
		t.Name, t.Job.Argv, t.Job.Command = l.Name, l.Argv, l.Command
		if t.Name == "" {
			t.Name = fmt.Sprintf("job-%d", n)
		}
		if l.Setup != "" {
			t.Job.Setup = l.Setup
		}
		if l.Timeout > 0 {
			t.Job.Timeout = time.Duration(l.Timeout)
		}
		if l.NoPatch != nil {
			t.NoPatch = *l.NoPatch
			t.NeedPatch = t.NeedPatch && !t.NoPatch
		}
		t.Reports = append(append([]string{}, base.Reports...), l.Reports...)
		if out = append(out, t); len(out) > maxJobs {
			return nil, fmt.Errorf("%s has more than %d jobs", name, maxJobs)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w (a line may have %d bytes)", name, err, maxJobLine)
	}
	return out, nil
}

// jobs is the common path of run and wave. Everything that needs no network is
// checked first, then the chosen accounts are asked, then money is spent.
func (a *app) jobs(ctx context.Context, j jobFlags, parallel int, tasks func(engine.Task) ([]engine.Task, error)) (int, error) {
	c, store, err := a.load(ctx, runsJobs)
	if err != nil {
		return 0, err
	}
	size, ok := provider.ParseSize(cmp.Or(j.size, c.Defaults.Size))
	if !ok {
		return 0, badUsage("--size must be s, m or l")
	}
	rd, err := a.assemble(c, store, size, runsJobs)
	if err != nil {
		return 0, err
	}
	if rd.partial != nil {
		return 0, &usageError{rd.partial}
	}
	all, ttl, err := a.plan(ctx, j, rd, tasks)
	if err != nil {
		return 0, &usageError{coded(codeUsage, "", err)}
	}
	w := engine.WaveSpec{
		Tasks: all, Size: size, TTL: ttl, Parallel: cmp.Or(parallel, c.Defaults.Parallel), MaxAttempts: cmp.Or(j.attempts, c.Defaults.MaxAttempts),
		RetryAfterStart: j.late, SkipOnCancel: j.skipOnCancel, Abort: a.Abort,
	}
	if j.profiles != "" {
		w.Profiles = strings.Split(j.profiles, ",")
	}
	if err := rd.engine.Check(w.Profiles, ttl, 0); err != nil {
		return 0, &usageError{err}
	}
	repo, err := a.repo(ctx, j.repo)
	if err != nil {
		return 0, &usageError{coded(codeExport, "", err)}
	}
	for _, p := range j.include {
		if err := a.policy.checkPath(ctx, "--include", filepath.Join(repo, p)); err != nil {
			return 0, &usageError{err}
		}
	}
	src, unlock, err := a.export(ctx, repo, j, rd)
	if err != nil {
		if ctx.Err() != nil {
			return engine.ExitInterrupted, err
		}
		return 0, &usageError{coded(codeExport, "", err)}
	}
	defer unlock()
	if err := rd.engine.Check(w.Profiles, ttl, src.Manifest.Bytes); err != nil {
		return 0, &usageError{coded(codeExport, "", err)} // the first check was fine, so it's the size
	}
	for _, r := range rd.engine.Preflight(ctx, w.Profiles) {
		for _, text := range r.Info.Warnings {
			a.errorf("warning: %s: %s", r.Profile, text)
		}
		if r.Err != nil {
			a.errorf("warning: %s gets no job for now: %v", r.Profile, r.Err)
		}
	}
	w.Source = src
	results, err := rd.engine.Wave(ctx, w)
	if err != nil {
		return 0, &usageError{err}
	}
	code := engine.ExitCode(results, ctx.Err() != nil)
	a.summary(src.Wave, results, code)
	return code, nil
}

// plan turns the flags into checked tasks.
func (a *app) plan(ctx context.Context, j jobFlags, rd ready, tasks func(engine.Task) ([]engine.Task, error)) ([]engine.Task, time.Duration, error) {
	base, ttl, err := a.baseTask(ctx, j, rd)
	if err != nil {
		return nil, 0, err
	}
	all, err := tasks(base)
	if err != nil {
		return nil, 0, err
	}
	for i, t := range all {
		if err := a.checkTask(t, ttl, rd.keys); err != nil {
			name := strconv.Quote(t.Name)
			if _, hit := source.HoldsToken(t.Name, rd.keys.all()); hit {
				name = strconv.Itoa(i + 1)
			}
			return nil, 0, fmt.Errorf("job %s: %w", name, err)
		}
	}
	return all, ttl, nil
}

func (a *app) baseTask(ctx context.Context, j jobFlags, rd ready) (engine.Task, time.Duration, error) {
	var t engine.Task
	c := rd.c
	mode := j.patch
	if mode == "" {
		mode = c.Defaults.PatchMode
	}
	if j.noPatch {
		if j.patch != "" && j.patch != "never" {
			return t, 0, errors.New("--no-patch and --patch don't fit together")
		}
		mode = "never"
	}
	switch mode {
	case "auto":
	case "always":
		t.NeedPatch = true
	case "never":
		t.NoPatch = true
	default:
		return t, 0, errors.New("--patch must be auto, always or never")
	}
	t.AllowBinary, t.Reports = j.binary || c.Patch.AllowBinary, j.report
	if j.binary && !c.Patch.AllowBinary {
		return t, 0, errors.New("--allow-binary also needs patch.allow_binary in the config, because the review uses it")
	}
	t.Job.Setup, t.Job.MaxLog = j.setup, j.maxLog
	if t.Job.MaxLog == 0 {
		t.Job.MaxLog = c.Defaults.MaxLog
	}
	ttl := time.Duration(j.ttl)
	if ttl == 0 {
		ttl = time.Duration(c.Defaults.TTL)
	}
	t.Job.Timeout = time.Duration(j.timeout)
	if t.Job.Timeout == 0 { // a short --ttl shortens the default, never an explicit value
		t.Job.Timeout = min(time.Duration(c.Defaults.JobTimeout), ttl-setupTime)
	}
	if j.envFile != "" {
		env, err := a.envFile(ctx, j.envFile, rd.keys)
		if err != nil {
			return t, 0, err
		}
		t.Job.Env = env
	}
	return t, ttl, nil
}

// checkTask finds every problem that would otherwise cost a sandbox.
func (a *app) checkTask(t engine.Task, ttl time.Duration, keys secrets) error {
	if err := t.Job.Validate(); err != nil {
		return err
	}
	if t.Job.Timeout > ttl-setupTime {
		return fmt.Errorf("timeout %s needs a ttl of %s or more", t.Job.Timeout, t.Job.Timeout+setupTime)
	}
	for _, p := range t.Reports {
		if err := guest.ValidReport(p); err != nil {
			return err
		}
	}
	text := strings.Join(append([]string{t.Name, t.Job.Command, t.Job.Setup}, t.Job.Argv...), "\n")
	if rule, hit := source.HoldsToken(text, keys.all()); hit {
		return fmt.Errorf("the name or the command line holds a secret (%s), use --env-file", rule)
	}
	return nil
}

// envFile reads job variables. A key made for the job is fine. A provider key
// of this machine or a personal login token is not.
func (a *app) envFile(ctx context.Context, name string, keys secrets) ([]guest.EnvVar, error) {
	if err := a.policy.checkPath(ctx, "--env-file", name); err != nil {
		return nil, err
	}
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, 64<<10+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > 64<<10 {
		return nil, fmt.Errorf("%s is larger than 64 KiB", name)
	}
	env, err := guest.ParseEnv(string(raw))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	for _, v := range env {
		for _, k := range keys.all() {
			if strings.Contains(v.Value, k.Reveal()) {
				return nil, fmt.Errorf("%s: %s holds a provider key of this machine", name, v.Key)
			}
		}
		for _, p := range []string{"sk-ant-oat", "sk-ant-ort", "sk-ant-sid", "gho_", "ghu_", "ghr_", "iboa_", "iba_", "ibssh_", "hcli_"} {
			if strings.Contains(v.Value, p) {
				return nil, fmt.Errorf("%s: %s looks like a personal login (%s...), make a key for this job", name, v.Key, p)
			}
		}
	}
	return env, nil
}

// repo resolves the working tree and checks it, and its Git directory, against
// the host policy.
func (a *app) repo(ctx context.Context, dir string) (string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	if err := a.policy.checkPath(ctx, "--repo", abs); err != nil {
		return "", err
	}
	top, err := source.TopLevel(ctx, abs)
	if err != nil {
		return "", err
	}
	g, err := gitx.New(ctx, abs)
	if err != nil {
		return "", err
	}
	common, err := g.Output(ctx, 64<<10, "rev-parse", "--path-format=absolute", "--git-common-dir")
	if err != nil {
		return "", err
	}
	for what, p := range map[string]string{"repo": top, "Git directory": strings.TrimSuffix(string(common), "\n")} {
		if err := a.policy.checkPath(ctx, what, p); err != nil {
			return "", err
		}
	}
	return abs, nil
}

func (a *app) export(ctx context.Context, repo string, j jobFlags, rd ready) (engine.Source, func(), error) {
	wave := "w" + provider.NewLeaseID()[1:]
	lock, err := rd.store.NewWave(ctx, wave)
	if err != nil {
		return engine.Source{}, nil, err
	}
	unlock := func() { lock.Unlock() }
	src := engine.Source{Wave: wave, Dir: rd.store.WaveDir(wave), Repo: repo}
	src.Manifest, err = source.Export(ctx, source.Options{
		Repo: repo, Dir: src.Dir, CacheDir: filepath.Join(a.home("XDG_CACHE_HOME", ".cache"), "burst", "scan"),
		Include: j.include, IncludeIgnored: j.ignored, Strict: j.strict, AllowSymlinks: rd.c.Source.AllowSymlinks,
		MaxFile: rd.c.Source.MaxFile, MaxBytes: rd.c.Source.MaxBytes, Deny: rd.c.Source.Deny, AllowSecret: rd.c.Source.AllowSecret, OwnKeys: rd.keys.all(),
	})
	if err != nil {
		os.RemoveAll(src.Dir) // nothing uses it, and it may hold part of the tree
		unlock()
		return src, nil, err
	}
	a.event(engine.Event{Time: time.Now().UTC(), Kind: "exported", Text: fmt.Sprintf("wave %s: %d files, %d bytes", wave, src.Manifest.Files, src.Manifest.Bytes)})
	for i, d := range src.Manifest.Dropped {
		if i == 20 {
			a.event(engine.Event{Time: time.Now().UTC(), Kind: "left_out", Text: fmt.Sprintf("%d more paths", len(src.Manifest.Dropped)-i)})
			break
		}
		a.event(engine.Event{Time: time.Now().UTC(), Kind: "left_out", Text: engine.Printable(fmt.Sprintf("%q (%s)", d.Path, d.Reason))})
	}
	return src, unlock, nil
}

// resultLine is the JSON form of one result.
type resultLine struct {
	Event   string        `json:"event"`
	Lease   string        `json:"lease,omitempty"`
	Task    string        `json:"task,omitempty"`
	Profile string        `json:"profile,omitempty"`
	Outcome lease.Outcome `json:"outcome"`
	Cleanup lease.Cleanup `json:"cleanup"`
	Exit    *int          `json:"exit,omitempty"`
	Verdict string        `json:"verdict,omitempty"`
	Patch   string        `json:"patch,omitempty"`
	Report  string        `json:"report,omitempty"`
	Skipped []string      `json:"skipped,omitempty"`
	Detail  string        `json:"detail,omitempty"`
	Next    string        `json:"next,omitzero"`
}

// resultNext returns the command that goes on after r, or "". It is always free, and applies
// nothing.
func resultNext(r engine.Result) string {
	l := r.Lease
	switch {
	case r.Debt():
		return nextReap
	case l.PatchBytes > 0 && l.Verdict != "" && l.Verdict != patch.Reject && provider.ValidLease(l.ID):
		return "burst apply " + l.ID + " --check"
	}
	return ""
}

const nextReap = "burst reap"

// doneLine is the last JSON record of a run.
type doneLine struct {
	Event string `json:"event"`
	Wave  string `json:"wave"`
	Exit  int    `json:"exit"`
	Next  string `json:"next,omitzero"`
}

func doneNext(code int) string {
	if code == engine.ExitDebt {
		return nextReap
	}
	return ""
}

func (a *app) summary(wave string, results []engine.Result, code int) {
	debt := false
	for _, r := range results {
		l := r.Lease
		debt = debt || r.Debt()
		if a.json {
			line(a, resultLine{
				Event: "result", Lease: l.ID, Task: l.Name, Profile: l.Profile, Outcome: l.Outcome, Cleanup: l.Cleanup, Exit: l.Exit,
				Verdict: l.Verdict, Patch: l.PatchSHA, Report: reportDir(l), Skipped: l.Skipped, Detail: l.Detail, Next: resultNext(r),
			})
			continue
		}
		a.errorf("%s", describe(l))
	}
	if a.json {
		last(a, doneLine{Event: "done", Wave: wave, Exit: code, Next: doneNext(code)})
	} else if debt {
		a.errorf("a sandbox may still exist and cost money. Run: burst reap")
	}
}

func reportDir(l lease.Lease) string {
	if l.Report {
		return "report"
	}
	return ""
}

// describe says in one line how a job ended and what to do next.
func describe(l lease.Lease) string {
	var b strings.Builder
	name := l.Name
	if name == "" {
		name = "job"
	}
	fmt.Fprintf(&b, "%s: %s", name, l.Outcome)
	if l.Exit != nil && *l.Exit != 0 {
		fmt.Fprintf(&b, " (exit %d)", *l.Exit)
	}
	if l.Profile != "" {
		fmt.Fprintf(&b, " on %s", l.Profile)
	}
	if l.ID != "" {
		fmt.Fprintf(&b, ", lease %s, cleanup %s", l.ID, l.Cleanup)
	}
	if l.Detail != "" && l.Outcome != lease.OutcomeOK && l.Outcome != lease.OutcomeJobFailed {
		fmt.Fprintf(&b, ": %s", l.Detail)
	}
	if len(l.Skipped) > 0 {
		fmt.Fprintf(&b, "\n  not in the patch: %q", l.Skipped)
	}
	if l.PatchBytes > 0 {
		fmt.Fprintf(&b, "\n  patch: %d bytes, review %s. Next: burst apply %s", l.PatchBytes, l.Verdict, l.ID)
	}
	return b.String()
}
