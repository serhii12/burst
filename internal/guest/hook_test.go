package guest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func hooked(t *testing.T, vm *providertest.ShellGuest, h Hook) (g *Guest, run func() error, seen *strings.Builder) {
	t.Helper()
	if _, err := exec.LookPath("timeout"); err != nil {
		t.Skip("this machine has no timeout command")
	}
	seen = &strings.Builder{}
	do := execOn(vm)
	g = New(func(ctx context.Context, script string, limit time.Duration) (provider.ExecResult, error) {
		res, err := do(ctx, script, limit)
		fmt.Fprintf(seen, "%s%s%v", res.Stdout, res.Stderr, err)
		return res, err
	}, vm.WorkDir(), "")
	if _, err := g.Probe(t.Context(), ProbeOptions{}); err != nil {
		t.Fatal(err)
	}
	seen.Reset()
	f, err := h.Files()
	if err != nil {
		t.Fatal(err)
	}
	r := &rig{vm: vm, Guest: g}
	r.put(t, ScriptFile, f.Script)
	if f.Env != nil {
		r.put(t, EnvFile, f.Env)
	}
	return g, func() error { return g.RunHook(t.Context(), h.Timeout) }, seen
}

func code(err error) string {
	if err == nil {
		return ""
	}
	return provider.AsFault(err).Code
}

func TestAHookRunsOnceAndStaysSilent(t *testing.T) {
	for name, shell := range shells() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			vm := providertest.NewShellGuest(t)
			vm.Shell, vm.Env = shell, []string{"ASCII_TOKEN=open-sesame", "BASH_ENV=/nowhere"}
			g, run, seen := hooked(t, vm, Hook{
				Command: `cat > stdin; umask > mask; printf %s "$BURST_HOOK_WORD" > word; printf %s "${ASCII_TOKEN-none}" > token; echo once >> runs
head -c 2000000 /dev/zero | tr '\0' 's'; head -c 2000000 /dev/zero | tr '\0' 'e' >&2`,
				Env: []EnvVar{{"BURST_HOOK_WORD", "it's \"$HOME\""}}, Timeout: 30 * time.Second,
			})
			if err := run(); err != nil || seen.String() != "H1 ok\n<nil>" {
				t.Fatalf("%v, the guest said %.200q", err, seen)
			}
			r := &rig{vm: vm, Guest: g}
			if mask := strings.TrimLeft(strings.TrimSpace(r.read("mask")), "0"); mask != "77" || r.read("stdin") != "" || r.read("word") != `it's "$HOME"` || r.read("token") != "none" {
				t.Errorf("mask %q stdin %q word %q token %q", mask, r.read("stdin"), r.read("word"), r.read("token"))
			}
			for _, staged := range []string{ScriptFile, EnvFile} {
				if _, err := os.Lstat(filepath.Join(g.WorkDir(), staged)); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("%s is still there: %v", staged, err)
				}
			}
			r.put(t, ScriptFile, []byte("echo once >> runs\n")) // as a replayed call would find it
			if err := run(); code(err) != HookUnconfirmed || r.read("runs") != "once\n" {
				t.Errorf("a second call: %v, runs %q", err, r.read("runs"))
			}
		})
	}
}

func TestAHookThatFailsSaysOnlyHow(t *testing.T) {
	const loud = "very-secret-words"
	for name, tt := range map[string]struct {
		command, code, text string
		limit               time.Duration
	}{
		"an exit code":     {"echo " + loud + "; echo " + loud + " >&2; exit 7", HookFailed, "exit 7", 20 * time.Second},
		"no such command":  {loud, HookFailed, "exit 127", 20 * time.Second},
		"a syntax error":   {"if " + loud, HookFailed, "exit 2", 20 * time.Second},
		"too slow":         {"echo " + loud + "; sleep 60", HookTimedOut, "1s", time.Second},
		"a directory left": {"rm -f ../job.sh job.sh; mkdir job.sh", HookUnconfirmed, "", 20 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, run, seen := hooked(t, providertest.NewShellGuest(t), Hook{Command: tt.command, Timeout: tt.limit})
			err := run()
			if code(err) != tt.code || !strings.Contains(fmt.Sprint(err), tt.text) || strings.Contains(fmt.Sprint(err)+seen.String(), loud) {
				t.Errorf("%v, the guest said %q", err, seen)
			}
		})
	}
}

// TestADaemonOutlivesItsHook: the job wrapper would end what the hook has started.
func TestADaemonOutlivesItsHook(t *testing.T) {
	t.Parallel()
	vm := providertest.NewShellGuest(t)
	g, run, _ := hooked(t, vm, Hook{Command: "sleep 120 & echo $! > daemon", Timeout: 20 * time.Second})
	start := time.Now()
	if err := run(); err != nil || time.Since(start) > 10*time.Second {
		t.Fatalf("%v after %s", err, time.Since(start))
	}
	pid, err := strconv.Atoi(strings.TrimSpace((&rig{vm: vm, Guest: g}).read("daemon")))
	if err != nil || pid < 2 {
		t.Fatal(pid, err)
	}
	defer syscall.Kill(pid, syscall.SIGKILL)
	time.Sleep(200 * time.Millisecond)
	if err := syscall.Kill(pid, 0); err != nil {
		t.Errorf("the daemon is gone: %v", err)
	}
}

// TestAHookIsNotForRoot gives the script a root of its own, with stubs that note each call.
func TestAHookIsNotForRoot(t *testing.T) {
	bin := t.TempDir()
	calls := filepath.Join(bin, "calls")
	for name, body := range map[string]string{
		"id":      `case "$*" in "-u") echo 0;; "-u user") echo 1000;; *) exit 1;; esac`,
		"chown":   `echo "chown $*" >> ` + calls,
		"runuser": `echo "runuser $2" >> ` + calls + `; shift 3; exec "$@"`,
	} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	vm := providertest.NewShellGuest(t)
	vm.Bin = bin
	g, run, _ := hooked(t, vm, Hook{Command: `echo "$USER" > who`, Env: []EnvVar{{"BURST_HOOK_A", "b"}}, Timeout: 20 * time.Second})
	if g.user != "user" {
		t.Fatalf("the probe found %q", g.user)
	}
	if err := run(); err != nil {
		t.Fatal(err)
	}
	text, _ := os.ReadFile(calls)
	_, hook, _ := strings.Cut(string(text), "chown user job.sh\n")
	if hook != "chown user job.env\nrunuser user\n" || (&rig{vm: vm, Guest: g}).read("who") != "user\n" {
		t.Errorf("calls %q, ran as %q", text, (&rig{vm: vm, Guest: g}).read("who"))
	}
}

// TestAHookNeedsAWholeTimeout: one without -k would kill nothing, and its own exit code would pass for the one
// of the hook.
func TestAHookNeedsAWholeTimeout(t *testing.T) {
	bin := t.TempDir()
	stub := "#!/bin/sh\n[ \"$1\" != -k ] || { echo 'unrecognized option: k' >&2; exit 1; }\nshift; exec \"$@\"\n"
	if err := os.WriteFile(filepath.Join(bin, "timeout"), []byte(stub), 0o755); err != nil {
		t.Fatal(err)
	}
	vm := providertest.NewShellGuest(t)
	vm.Bin = bin
	g, run, seen := hooked(t, vm, Hook{Command: "echo ran > ran", Timeout: 20 * time.Second})
	if err := run(); code(err) != HookRefused || seen.String() != "H0 no_timeout\n<nil>" || (&rig{vm: vm, Guest: g}).read("ran") != "" {
		t.Errorf("%v, the guest said %q", err, seen)
	}
}

// TestAHookChecksWhatGoesIntoItsScript: the limit and the user become words of a shell command.
func TestAHookChecksWhatGoesIntoItsScript(t *testing.T) {
	for name, tt := range map[string]struct {
		work, user string
		limit      time.Duration
		ok         bool
	}{
		"good":               {"/w", "user", 45 * time.Second, true},
		"no user":            {"/w", "", time.Second, true},
		"a dotted user":      {"/w", "a.b_c-d1", MaxHookTimeout, true},
		"no directory":       {"", "user", 45 * time.Second, false},
		"no limit":           {"/w", "user", 0, false},
		"a negative limit":   {"/w", "user", -time.Second, false},
		"a short limit":      {"/w", "user", time.Second - 1, false},
		"a long limit":       {"/w", "user", MaxHookTimeout + 1, false},
		"a command as user":  {"/w", "user;id", 45 * time.Second, false},
		"a substitution":     {"/w", "$(id)", 45 * time.Second, false},
		"a path as user":     {"/w", "user/..", 45 * time.Second, false},
		"a space":            {"/w", "a b", 45 * time.Second, false},
		"a flag as user":     {"/w", "-c", 45 * time.Second, false},
		"a user of 2 lines":  {"/w", "user\nid", 45 * time.Second, false},
		"a directory and id": {"/w;id", "user", 45 * time.Second, false},
	} {
		calls := 0
		g := New(func(context.Context, string, time.Duration) (provider.ExecResult, error) {
			calls++
			return provider.ExecResult{Completed: true, Stdout: []byte("H1 ok\n")}, nil
		}, tt.work, tt.user)
		if err := g.RunHook(t.Context(), tt.limit); (err == nil) != tt.ok || (calls == 1) != tt.ok {
			t.Errorf("%s: %v after %d calls", name, err, calls)
		}
	}
}

func TestAHookHasLimits(t *testing.T) {
	good := Hook{Command: strings.Repeat("x", MaxHook), Env: []EnvVar{{"BURST_HOOK_A", ""}}, Timeout: MaxHookTimeout}
	if err := good.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*Hook){
		"no command":      func(h *Hook) { h.Command = "" },
		"a long command":  func(h *Hook) { h.Command += "x" },
		"a NUL":           func(h *Hook) { h.Command = "a\x00b" },
		"no UTF-8":        func(h *Hook) { h.Command = "a\xff" },
		"lost UTF-8":      func(h *Hook) { h.Command = "a\ufffd" },
		"no time":         func(h *Hook) { h.Timeout = 0 },
		"a short time":    func(h *Hook) { h.Timeout = time.Second - 1 },
		"a long time":     func(h *Hook) { h.Timeout++ },
		"another name":    func(h *Hook) { h.Env = []EnvVar{{"PATH", "x"}} },
		"a broken name":   func(h *Hook) { h.Env = []EnvVar{{"BURST_HOOK_A;id", "x"}} },
		"a NUL in a word": func(h *Hook) { h.Env = []EnvVar{{"BURST_HOOK_A", "\x00"}} },
	} {
		h := good
		if change(&h); h.Validate() == nil {
			t.Errorf("%s passes", name)
		}
	}
	if limit := MaxHookTimeout + hookMargin; limit > provider.MaxExecTimeout {
		t.Errorf("the longest hook needs a call of %s", limit)
	}
}

func TestTheHookScriptIsPlainShell(t *testing.T) {
	check, err := exec.LookPath("shellcheck")
	if err != nil {
		t.Skip("no shellcheck here")
	}
	var script string
	g := New(func(_ context.Context, text string, _ time.Duration) (provider.ExecResult, error) {
		script = text
		return provider.ExecResult{Completed: true, Stdout: []byte("H1 ok\n")}, nil
	}, "/home/user/burst", "user")
	if err := g.RunHook(t.Context(), MaxHookTimeout); err != nil {
		t.Fatal(err)
	}
	if len(script) > provider.MaxCommandBytes {
		t.Errorf("%d bytes", len(script))
	}
	body := prelude("hook-body", vars{"W": "/home/user/burst", "U": "user", "LAUNCH": hookLaunch, "LIMIT": "75"}) + hookBody
	// SC2034: the prelude gives each script all of its values. SC1091: job.env is only in the guest.
	// SC2016 and SC1003: the quoted scripts inside get their own check here.
	for _, tt := range []struct{ shell, text string }{{"sh", script}, {"sh", body}, {"bash", hookLaunch}} {
		cmd := exec.CommandContext(t.Context(), check, "-s", tt.shell, "-e", "SC2034,SC1091,SC2016,SC1003", "-")
		cmd.Stdin = strings.NewReader(tt.text)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("%s: %v\n%s", tt.shell, err, out)
		}
	}
}
