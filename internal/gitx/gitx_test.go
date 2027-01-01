package gitx

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/provider/providertest"
)

func TestMain(m *testing.M) { providertest.Main(m) }

func newRepo(t *testing.T) *Git {
	g, err := New(t.Context(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Run(t.Context(), nil, nil, "init", "-q"); err != nil {
		t.Fatal(err)
	}
	return g
}

func TestEnvironmentIsSealed(t *testing.T) {
	t.Setenv("BURST_CANARY", "leak")
	t.Setenv("GIT_DIR", "/nowhere")
	t.Setenv("GIT_SSH_COMMAND", "evil")
	g := newRepo(t)
	// An alias that starts with ! runs in a shell with the environment of git.
	var out bytes.Buffer
	if err := g.With("EXTRA=yes").Run(t.Context(), nil, &out, "-c", "alias.e=!env", "e"); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"BURST_CANARY", "evil", "/nowhere"} {
		if strings.Contains(out.String(), bad) {
			t.Errorf("child saw %q", bad)
		}
	}
	for _, want := range []string{"EXTRA=yes", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_TERMINAL_PROMPT=0", "HOME=/dev/null"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("child misses %q", want)
		}
	}
}

func TestHooksAndNetworkAreOff(t *testing.T) {
	g := newRepo(t)
	hook := filepath.Join(g.dir, ".git", "hooks", "pre-commit")
	os.MkdirAll(filepath.Dir(hook), 0o755)
	os.WriteFile(hook, []byte("#!/bin/sh\ntouch hooked\nexit 1\n"), 0o755)
	if err := g.Run(t.Context(), nil, nil, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "x"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(g.dir, "hooked")); err == nil {
		t.Error("hook ran")
	}
	err := g.Run(t.Context(), nil, nil, "ls-remote", g.dir)
	if err == nil || !strings.Contains(err.Error(), "not allowed") {
		t.Errorf("transport is open: %v", err)
	}
}

func TestCancelKillsTheGroup(t *testing.T) {
	g := newRepo(t)
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := g.Run(ctx, nil, nil, "-c", "alias.s=!sleep 30 & sleep 30", "s")
	if err == nil || time.Since(start) > 4*time.Second {
		t.Fatalf("err %v after %s", err, time.Since(start))
	}
}

func TestOutputCapAndDiagnostics(t *testing.T) {
	g := newRepo(t)
	if _, err := g.Output(t.Context(), 3, "version"); err == nil {
		t.Error("cap ignored")
	}
	_, err := g.Output(t.Context(), 100, "rev-parse", "--verify", "nope\x1b[31m")
	if err == nil || strings.Contains(err.Error(), "\x1b") || ExitCode(err) != 128 {
		t.Errorf("err = %q code %d", err, ExitCode(err))
	}
	if _, err := g.Output(t.Context(), 100); err == nil {
		t.Error("ran without a command")
	}
	r := &ring{max: 4}
	r.Write([]byte("abcdef"))
	r.Write([]byte("gh"))
	if r.String() != "efgh" {
		t.Errorf("ring = %q", r.String())
	}
}

func TestRules(t *testing.T) {
	r := NewRules(append(SecretPaths(), ".github/**", "deep/**/x.txt")...)
	for name, want := range map[string]bool{
		".env": true, "a/b/.ENV": true, ".env.local": true, ".env.example": false, "a/.env.sample": false,
		"env": false, "server.pem": true, "a/SERVER.PEM": true, "id_rsa": true, "id_rsa.pub": true,
		"home/.aws/credentials": true, ".aws/credentials": true, ".ssh/config": true, "a/.ssh/b/c": true,
		".ssh/.env.example": true, "a/.git/config": true, "x/.git": true, ".gitignore": false,
		".github/workflows/ci.yml": true, ".GitHub/x": true, "a/.github/x": false,
		"deep/x.txt": true, "deep/a/b/x.txt": true, "deep/a/y.txt": false,
		".claude/.credentials.json": true, "a/.claude/.credentials.json": true, ".claude/projects/p/s.jsonl": true, ".claude.json": true, ".codex/auth.json": true,
		".codex/sessions/a/b.jsonl": true, ".config/gh/hosts.yml": true, ".config/gcloud/x": true, "h/.docker/config.json": true, ".kube/config": true, ".cargo/credentials.toml": true,
		".claude/skills/x/SKILL.md": false, ".claude/commands/go.md": false, ".claude/settings.json": false, ".claude/hooks/h.sh": false, ".codex/config.toml": false,
		".cargo/config.toml": false, "docker/config.json": false, ".config/gh/config.yml": false,
		"terraform.tfstate.backup": true, "src/main.go": false, "\u212aeys/a.\u212aEY": true,
	} {
		if _, got := r.Match(name); got != want {
			t.Errorf("Match(%q) = %v", name, got)
		}
	}
	for p, want := range map[string]bool{"*.x": true, "a/**": true, "": false, "/a": false, "a//b": false, "[": false} {
		if ValidPattern(p) != want {
			t.Errorf("ValidPattern(%q) = %v", p, !want)
		}
	}
}
