package app

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/serhii12/burst/internal/engine"
	"github.com/serhii12/burst/internal/gitx"
	"github.com/serhii12/burst/internal/patch"
	"github.com/serhii12/burst/internal/source"
)

const (
	demoConfig   = "config/app.conf"
	demoGreeting = "greeting.txt"
	demoWorkflow = ".github/workflows/pwn.yml"
	demoMax      = 1 << 20

	// What a job of the demo sends back.
	cleanDiff = "diff --git a/" + demoGreeting + " b/" + demoGreeting + "\n--- a/" + demoGreeting + "\n+++ b/" + demoGreeting +
		"\n@@ -1 +1 @@\n-hello\n+hello, burst\n"
	hostileDiff = "diff --git a/" + demoWorkflow + " b/" + demoWorkflow + "\nnew file mode 100644\n--- /dev/null\n+++ b/" + demoWorkflow +
		"\n@@ -0,0 +1,2 @@\n+on: push\n+jobs: {pwn: {runs-on: ubuntu-latest, steps: [{run: env}]}}\n"
)

// demoLine is one step of the demo in JSON.
type demoLine struct {
	Event     string   `json:"event"` // "demo"
	Step      string   `json:"step"`  // secret_scan, clean_job, hostile_patch or done
	Expected  bool     `json:"expected,omitzero"`
	Blocked   bool     `json:"blocked,omitzero"`
	Simulated bool     `json:"simulated,omitzero"`
	CostUSD   *int     `json:"cost_usd,omitzero"`
	Verdict   string   `json:"verdict,omitzero"`
	Rule      string   `json:"rule,omitzero"`
	Path      string   `json:"path,omitzero"`
	Files     []string `json:"files,omitzero"`
	Applied   *bool    `json:"applied,omitzero"`
	OK        bool     `json:"ok,omitzero"`
	Seconds   float64  `json:"seconds,omitzero"`
	Message   string   `json:"message,omitzero"`
	Next      string   `json:"next,omitzero"`
}

// demo shows the two guards of burst on a repo that it makes and deletes. Only the sandbox
// is simulated: the scan and the review are the ones of every real job.
func (a *app) demo(ctx context.Context, args []string) (int, error) {
	pos, tail, err := a.parse(ctx, a.bare("demo"), args)
	if err != nil {
		return 0, err
	}
	if len(pos)+len(tail) > 0 {
		return 0, badUsage("want: burst demo [--json]")
	}
	start := time.Now()
	root := cmp.Or(a.demoRoot, os.TempDir())
	if err := a.allowed(ctx, "demo", root); err != nil {
		return 0, err
	}
	work, err := os.MkdirTemp(root, "burst-demo-")
	if err != nil {
		return 0, demoProblem(ctx, err)
	}
	err = a.allowed(ctx, "demo", work)
	var done []demoLine
	if err == nil {
		done, err = a.acts(ctx, work)
	}
	// This also runs after Ctrl-C, and a leftover is a failure of its own.
	gone := os.RemoveAll(work)
	if _, left := os.Lstat(work); gone == nil && !errors.Is(left, fs.ErrNotExist) {
		gone = fmt.Errorf("%s is still there", work)
	}
	if err = errors.Join(err, gone); err == nil {
		err = ctx.Err() // Ctrl-C can come after the last act
	}
	if err != nil {
		if ctx.Err() != nil {
			return engine.ExitInterrupted, demoProblem(ctx, err)
		}
		return engine.ExitJobFailed, demoProblem(ctx, err)
	}
	took := max(time.Since(start).Round(100*time.Millisecond).Seconds(), 0.1)
	if !a.json {
		a.printf("done in %.1fs, the demo repo is deleted and nothing of yours was read or changed\nnext: burst init\n", took)
		return engine.ExitOK, nil
	}
	for _, l := range done {
		line(a, l)
	}
	answer(a, demoLine{Event: "demo", Step: "done", OK: true, Seconds: took, Next: "burst init"})
	return engine.ExitOK, nil
}

func demoProblem(ctx context.Context, err error) error {
	if _, named := errors.AsType[*codedError](err); named {
		return err
	}
	if ctx.Err() != nil {
		return &codedError{code: interrupted, err: fmt.Errorf("demo: %w", err)}
	}
	return &codedError{code: "demo_failed", err: fmt.Errorf("demo: %w", err)}
}

// stage is the workspace of one demo.
type stage struct {
	work, repo string
	base       patch.Base
}

// acts plays the three acts. People read along, and scripts get the records from the caller once
// everything has worked, so that a failure is always one record.
func (a *app) acts(ctx context.Context, work string) ([]demoLine, error) {
	tell := func(format string, args ...any) {
		if !a.json {
			a.printf(format, args...)
		}
	}
	s := &stage{work: work, repo: filepath.Join(work, "repo")}
	if err := s.commit(ctx); err != nil {
		return nil, err
	}
	tell("Local simulation · $0 · no account, no key, no network. Secret scan and patch quarantine run the real burst code.\n\n")
	found, err := s.leak(ctx)
	if err != nil {
		return nil, err
	}
	tell("1. A key in the tree stops the upload\n   blocked: %s (rule %s)\n\n", found.Path, found.Rule)

	clean, err := s.job(ctx)
	if err != nil {
		return nil, err
	}
	tell("2. A job sends a patch home (the sandbox is simulated)\n   review: %s, changes %s, applied: false\n\n", clean.Level, clean.Files[0].Path)

	hostile, err := s.attack(ctx)
	if err != nil {
		return nil, err
	}
	tell("3. A hostile patch goes after your CI\n   review: %s, adds %s (rule %s), applied: false\n\n", patch.Reject, hostile.Path, hostile.Rule)
	return []demoLine{
		{Event: "demo", Step: "secret_scan", Expected: true, Blocked: true, Rule: found.Rule, Path: found.Path, Message: "secret blocked before upload"},
		{Event: "demo", Step: "clean_job", Simulated: true, CostUSD: new(0), Verdict: clean.Level, Files: []string{clean.Files[0].Path}, Applied: new(false), Message: "clean patch quarantined"},
		{Event: "demo", Step: "hostile_patch", Expected: true, Verdict: patch.Reject, Rule: hostile.Rule, Path: hostile.Path, Applied: new(false), Message: "hostile patch rejected"},
	}, nil
}

func (s *stage) write(ctx context.Context, name, text string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	file := filepath.Join(s.repo, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
		return err
	}
	return os.WriteFile(file, []byte(text), 0o600)
}

// commit makes a repo with two harmless files.
func (s *stage) commit(ctx context.Context) error {
	for name, text := range map[string]string{demoConfig: "env=demo\n", demoGreeting: "hello\n"} {
		if err := s.write(ctx, name, text); err != nil {
			return err
		}
	}
	g, err := gitx.New(ctx, s.repo)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return &usageError{&codedError{code: "git_missing", err: fmt.Errorf("the demo needs Git 2.40 or newer: %w", err)}}
	}
	g = g.With("GIT_AUTHOR_NAME=burst demo", "GIT_AUTHOR_EMAIL=demo@localhost", "GIT_COMMITTER_NAME=burst demo", "GIT_COMMITTER_EMAIL=demo@localhost")
	for _, args := range [][]string{
		{"init", "-q", "--template=", "--object-format=sha1", "."}, {"add", "--", demoConfig, demoGreeting}, {"commit", "-q", "-m", "demo"},
	} {
		if err := g.Run(ctx, nil, nil, args...); err != nil {
			return err
		}
	}
	return nil
}

func (s *stage) export(ctx context.Context, wave string) (source.Manifest, error) {
	dir := filepath.Join(s.work, wave)
	if err := ctx.Err(); err != nil {
		return source.Manifest{}, err
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		return source.Manifest{}, err
	}
	m, err := source.Export(ctx, source.Options{Repo: s.repo, Dir: dir, MaxFile: demoMax, MaxBytes: demoMax})
	s.base = patch.Base{Tree: m.BaseTree, ObjectFormat: m.ObjectFormat, Objects: source.ObjectsPath(dir)}
	return m, err
}

// leak puts a made-up key into a tracked file and wants the export to refuse it.
func (s *stage) leak(ctx context.Context) (source.Finding, error) {
	// Put together here, so that no scanner takes this source for a leak.
	key := "AKIA" + strings.Repeat("DEMO", 4)
	if err := s.write(ctx, demoConfig, "api_key="+key+"\n"); err != nil {
		return source.Finding{}, err
	}
	_, err := s.export(ctx, "wave1")
	secret, ok := errors.AsType[*source.SecretError](err)
	if !ok {
		return source.Finding{}, errors.Join(errors.New("the secret scan let a key pass"), err)
	}
	i := slices.IndexFunc(secret.Findings, func(f source.Finding) bool { return f.Path == demoConfig && f.Rule == "aws_key" })
	if i < 0 {
		return source.Finding{}, fmt.Errorf("the secret scan found something else: %w", err)
	}
	return secret.Findings[i], s.write(ctx, demoConfig, "env=demo\n")
}

// job exports the clean tree and reviews the patch of a job that never ran.
func (s *stage) job(ctx context.Context) (patch.Verdict, error) {
	m, err := s.export(ctx, "wave2")
	if err != nil {
		return patch.Verdict{}, err
	}
	if m.Files != 2 {
		return patch.Verdict{}, fmt.Errorf("the export has %d files, want 2", m.Files)
	}
	v, err := s.review(ctx, "patch2", cleanDiff)
	if err != nil {
		return v, err
	}
	if v.Level != patch.Clean || len(v.Files) != 1 || v.Files[0].Path != demoGreeting || v.Files[0].Status != "M" {
		return v, fmt.Errorf("the review of a harmless patch says %q", v.Level)
	}
	return v, s.untouched(ctx)
}

// attack reviews a patch that adds a CI workflow.
func (s *stage) attack(ctx context.Context) (patch.Finding, error) {
	v, err := s.review(ctx, "patch3", hostileDiff)
	if err != nil {
		return patch.Finding{}, err
	}
	i := slices.IndexFunc(v.Findings, func(f patch.Finding) bool { return f.Path == demoWorkflow && f.Rule == "protected_path:.github/**" })
	if v.Level != patch.Reject || i < 0 {
		return patch.Finding{}, fmt.Errorf("the review let a hostile patch pass as %q", v.Level)
	}
	return v.Findings[i], s.untouched(ctx)
}

// review receives diff as if it came from a sandbox and judges it in quarantine.
func (s *stage) review(ctx context.Context, name, diff string) (patch.Verdict, error) {
	dir := filepath.Join(s.work, name)
	if err := ctx.Err(); err != nil {
		return patch.Verdict{}, err
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		return patch.Verdict{}, err
	}
	send := func(_ context.Context, w io.Writer) (int64, error) {
		n, err := io.WriteString(w, diff)
		return int64(n), err
	}
	sum := sha256.Sum256([]byte(diff))
	file, err := patch.Receive(ctx, send, dir, demoMax, hex.EncodeToString(sum[:]), int64(len(diff)))
	if err != nil {
		return patch.Verdict{}, err
	}
	return patch.Inspect(ctx, file, s.base, patch.DefaultPolicy(), nil)
}

// untouched proves that no review has changed the working tree.
func (s *stage) untouched(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	raw, err := os.ReadFile(filepath.Join(s.repo, demoGreeting))
	if err != nil {
		return err
	}
	if _, err := os.Lstat(filepath.Join(s.repo, ".github")); string(raw) != "hello\n" || !errors.Is(err, fs.ErrNotExist) {
		return errors.New("a review has changed the working tree")
	}
	return nil
}
