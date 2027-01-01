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
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/serhii12/burst/internal/engine"
	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/gitx"
	"github.com/serhii12/burst/internal/guest"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/source"
)

const (
	maxJobs    = 10000
	maxJobLine = 32 << 10
	setupTime  = 5 * time.Minute
	maxReport  = engine.MaxReport

	minShortKey = 20
)

type jobFlags struct {
	repo, profiles, size, patch, setup, envFile string
	ttl, timeout                                span
	noPatch, binary, late, ignored, strict      bool
	skipOnCancel                                bool
	attempts                                    int
	maxLog, maxReport                           int64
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
	f.Int64Var(&j.maxReport, "max-report", 0, "limit of all reports of a job in bytes, up to 256 MiB")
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
		if err := a.allowed(ctx, "--jobs", name); err != nil {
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
		return 0, refuse(codeConfig, "burst doctor", rd.partial)
	}
	all, ttl, err := a.plan(ctx, j, rd, tasks)
	if err != nil {
		return 0, refuse(codeUsage, "", err)
	}
	w := engine.WaveSpec{
		Tasks: all, Size: size, TTL: ttl, Parallel: cmp.Or(parallel, c.Defaults.Parallel), MaxAttempts: cmp.Or(j.attempts, c.Defaults.MaxAttempts),
		RetryAfterStart: j.late, SkipOnCancel: j.skipOnCancel, Abort: a.Abort,
	}
	if j.profiles != "" {
		w.Profiles = strings.Split(j.profiles, ",")
	}
	chosen, err := rd.engine.Check(w.Profiles, ttl, 0)
	if err != nil {
		return 0, refuse(codeConfig, "burst doctor", err)
	}
	if chosen.Posture != provider.PostureStrict {
		if err := forAgents(j, chosen, all); err != nil {
			return 0, refuse(codeUsage, "", err)
		}
		w.MaxAttempts = cmp.Or(j.attempts, 1)
	}
	repo, err := a.repo(ctx, j.repo)
	if err != nil {
		return 0, refuse(codeExport, "", err)
	}
	for _, p := range j.include {
		if err := a.allowed(ctx, "--include", filepath.Join(repo, p)); err != nil {
			return 0, err
		}
	}
	src, unlock, err := a.export(ctx, "w"+provider.NewLeaseID()[1:], repo, j, rd)
	if err != nil {
		if ctx.Err() != nil {
			return engine.ExitInterrupted, err
		}
		return 0, refuse(codeExport, "", err)
	}
	defer unlock()
	if chosen, err = rd.engine.Check(w.Profiles, ttl, src.Manifest.Bytes); err != nil {
		return 0, refuse(codeExport, "", err)
	}
	for _, r := range rd.engine.Preflight(ctx, chosen.Profiles) {
		for _, text := range r.Info.Warnings {
			a.errorf("warning: %s: %s", r.Profile, text)
		}
		if r.Err != nil {
			a.errorf("warning: %s gets no job for now: %v", r.Profile, r.Err)
		}
	}
	w.Source = src
	if a.json {
		w.OnResult = func(r engine.Result) { a.tell(r, &r.Index) }
	}
	results, err := rd.engine.Wave(ctx, w)
	if err != nil {
		return 0, refuse(codeConfig, "burst doctor", err)
	}
	debt, occupied := false, false
	for _, r := range results {
		debt, occupied = debt || r.Debt(), occupied || r.Occupied()
		if !a.json {
			a.tell(r, nil)
		}
	}
	if occupied && !a.json {
		a.errorf("open sessions use the slots. Look at them with: burst ls")
	}
	return a.summary(ctx, src.Wave, debt, engine.ExitCode(results, ctx.Err() != nil), nil), nil
}

// A start that is repeated pays for the tokens of the agent twice, and in its sandbox only the cloud
// may hand out a key.
func forAgents(j jobFlags, c engine.Choice, all []engine.Task) error {
	if j.late {
		return errors.New("--retry-after-start is only for a strict profile, because an agent would be paid twice")
	}
	for _, t := range all {
		for _, v := range t.Job.Env {
			if p := rawKey(v.Value); p != "" {
				return fmt.Errorf("--env-file: %s looks like a raw key (%s...), and a profile for agents takes none", v.Key, p)
			}
			if c.Posture != provider.PostureAgentLogin || v.Value == "" {
				continue
			}
			if paidName(v.Key) {
				return fmt.Errorf("--env-file: %s is for a paid key, and an agent would use and bill it before the subscription", v.Key)
			}
			if !c.GitHub && githubLogin(v) {
				return fmt.Errorf("--env-file: %s is for a GitHub login, and the profile has no allow_github", v.Key)
			}
		}
	}
	return nil
}

func paidName(key string) bool {
	switch key {
	case "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_API_KEY", "OPENAI_API_KEY", "OPENAI_ADMIN_KEY", "AZURE_OPENAI_API_KEY", "CODEX_API_KEY", "MOONSHOT_API_KEY", "KIMI_API_KEY":
		return true
	}
	return false
}

func githubLogin(v guest.EnvVar) bool {
	switch v.Key {
	case "GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN", "GITHUB_PAT":
		return true
	}
	for word := range strings.FieldsFuncSeq(v.Value, func(r rune) bool { return !alphanumeric(r) && r != '_' }) {
		for _, p := range []string{"ghp_", "gho_", "ghu_", "ghs_", "ghr_", "github_pat_"} {
			if strings.HasPrefix(word, p) || strings.Contains(word, "_"+p) {
				return true
			}
		}
	}
	return false
}

func rawKey(value string) (prefix string) {
	for _, p := range []string{"sk-ant-", "sk-proj-", "sk-svcacct-", "sk-admin-", "boat_", "box_", "bxd_", "bxdm_", "dtn_", "fm2_", "e2b_"} {
		if strings.Contains(value, p) {
			return p
		}
	}
	// These are also ordinary text, as in "as-is" or "peak-load", so the rest must look random too: long,
	// and more than lower case letters.
	for word := range strings.FieldsFuncSeq(value, func(r rune) bool { return !alphanumeric(r) && r != '-' }) {
		parts := strings.Split(word, "-")
		for i, part := range parts[1:] {
			before := parts[i]
			if slices.Contains(parts[:i+1], "sk") { // one of a family has a name in between, as in sk-kimi-
				before = "sk"
			}
			if (before == "ak" || before == "as" || before == "sk") && len(part) >= minShortKey && strings.ContainsFunc(part, func(r rune) bool { return r < 'a' }) {
				return before + "-"
			}
		}
	}
	return ""
}

func alphanumeric(r rune) bool {
	return r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z'
}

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
		if rule, hit := source.HoldsToken(told(t), rd.keys.all()); hit {
			return nil, 0, fmt.Errorf("the name, the command line or a report of job %d holds a secret (%s), use --env-file for one that the job needs", i+1, rule)
		}
		if err := checkTask(t, ttl); err != nil {
			return nil, 0, fmt.Errorf("job %q: %w", t.Name, err)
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
	if t.MaxReport = cmp.Or(j.maxReport, c.Defaults.MaxReport); t.MaxReport < 0 || t.MaxReport > maxReport {
		return t, 0, fmt.Errorf("--max-report must be 1 to %d", maxReport)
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
	if t.Job.Timeout == 0 {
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

// The name is there twice, because a key with a control character in it is whole again on a
// terminal.
func told(t engine.Task) string {
	parts := []string{t.Name, engine.Printable(t.Name), t.Job.Command, t.Job.Setup}
	return strings.Join(slices.Concat(parts, t.Job.Argv, t.Reports), "\n")
}

func checkTask(t engine.Task, ttl time.Duration) error {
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
	return nil
}

func personalLogin(value string) (prefix string) {
	for _, p := range []string{"sk-ant-oat", "sk-ant-ort", "sk-ant-sid", "gho_", "ghu_", "ghr_", "iboa_", "iba_", "ibssh_", "hcli_", "dtn_"} {
		if strings.Contains(value, p) {
			return p
		}
	}
	return ""
}

// A key made for the job is fine. A provider key of this machine or a personal login token is not.
func (a *app) envFile(ctx context.Context, name string, keys secrets) ([]guest.EnvVar, error) {
	if err := a.allowed(ctx, "--env-file", name); err != nil {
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
		if p := personalLogin(v.Value); p != "" {
			return nil, fmt.Errorf("%s: %s looks like a personal login or a cloud key (%s...), make a key for this job", name, v.Key, p)
		}
	}
	return env, nil
}

func (a *app) repo(ctx context.Context, dir string) (string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	if err := a.allowed(ctx, "--repo", abs); err != nil {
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
		if err := a.allowed(ctx, what, p); err != nil {
			return "", err
		}
	}
	return abs, nil
}

func (a *app) export(ctx context.Context, wave, repo string, j jobFlags, rd ready) (engine.Source, func(), error) {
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
		os.RemoveAll(src.Dir)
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

func (a *app) tell(r engine.Result, index *int) {
	l := a.shown(r.Lease)
	if !a.json {
		a.errorf("%s", describe(l))
		return
	}
	rec := resultOf(l)
	rec.Index, rec.Next = index, resultNext(r)
	line(a, rec)
}

func (a *app) summary(ctx context.Context, wave string, debt bool, code int, after error) int {
	if after != nil {
		a.problem("collect", code, after)
	}
	code = a.settle(ctx, code)
	if a.json {
		answer(a, doneLine{Event: "done", Wave: a.hide(wave), Exit: code, Next: doneNext(code)})
	} else if debt {
		a.errorf("a sandbox may still exist and cost money. Run: burst reap")
	}
	return code
}

func describe(l lease.Lease) string {
	var b strings.Builder
	usual, outcome := "job", string(l.Outcome)
	if l.Kind == lease.KindSession {
		usual, outcome = "session", cmp.Or(outcome, phaseOf(l))
	}
	fmt.Fprintf(&b, "%s: %s", cmp.Or(l.Name, usual), outcome)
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
