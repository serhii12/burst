package providertest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

type Guest interface {
	WorkDir() string
	Exec(ctx context.Context, cmd provider.Command) (provider.ExecResult, error)
	Put(path string, r io.ReaderAt, size int64) error
	Get(path string, w io.Writer, limit int64) (int64, error)
}

type ShellGuest struct {
	Root  string
	Alias string
	Shell []string
	Bin   string
	Env   []string

	killPIDOnly bool

	mu       sync.Mutex
	runs     int
	gone     bool
	sessions []int
	running  sync.WaitGroup
}

func NewShellGuest(t testing.TB) *ShellGuest {
	t.Helper()
	dir, err := os.MkdirTemp("", "burst-vm-")
	if err != nil {
		t.Fatal(err)
	}
	dir, err = filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	g := &ShellGuest{Root: dir}
	for _, d := range []string{g.home(), filepath.Join(dir, "tmp")} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(g.Destroy)
	return g
}

// HookTimeoutBin returns a bin directory with a timeout -k shim only on hosts that lack one (such as stock macOS).
func HookTimeoutBin(t testing.TB) string {
	t.Helper()
	if exec.Command("timeout", "-k", "1", "5", "true").Run() == nil {
		return ""
	}
	bin := t.TempDir()
	shim := "#!/bin/sh\n[ \"$1\" = -k ] && shift 2\nshift 1\nexec \"$@\"\n"
	if err := os.WriteFile(filepath.Join(bin, "timeout"), []byte(shim), 0o755); err != nil {
		t.Fatal(err)
	}
	return bin
}

func (g *ShellGuest) home() string { return filepath.Join(g.Root, "home") }

func (g *ShellGuest) WorkDir() string { return filepath.Join(g.Root, "home", "burst") }

func (g *ShellGuest) Runs() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.runs
}

func (g *ShellGuest) Destroy() {
	g.mu.Lock()
	g.gone = true
	sessions := g.sessions
	g.sessions = nil
	g.mu.Unlock()
	for range 300 {
		left := members(sessions)
		for _, pid := range left {
			syscall.Kill(pid, syscall.SIGKILL)
		}
		if len(left) == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	g.running.Wait()
	for range 3 {
		for _, name := range []string{"cpid", "pid"} {
			raw, _ := os.ReadFile(filepath.Join(g.WorkDir(), name))
			if pid, err := strconv.Atoi(strings.TrimSpace(string(raw))); err == nil && pid > 1 {
				syscall.Kill(-pid, syscall.SIGKILL)
			}
		}
		if os.RemoveAll(g.Root) == nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func members(sessions []int) []int {
	if len(sessions) == 0 {
		return nil
	}
	out, _ := exec.Command("ps", "-axo", "pid=").Output()
	var found []int
	for _, field := range strings.Fields(string(out)) {
		pid, _ := strconv.Atoi(field)
		if sid, _, errno := syscall.RawSyscall(syscall.SYS_GETSID, uintptr(pid), 0, 0); errno == 0 && slices.Contains(sessions, int(sid)) {
			found = append(found, pid)
		}
	}
	return found
}

func (g *ShellGuest) in(s string) string {
	if g.Alias == "" {
		return s
	}
	return strings.ReplaceAll(s, g.Alias, g.WorkDir())
}

func (g *ShellGuest) out(b []byte) []byte {
	if g.Alias == "" {
		return b
	}
	return bytes.ReplaceAll(b, []byte(g.WorkDir()), []byte(g.Alias))
}

func (g *ShellGuest) Exec(ctx context.Context, c provider.Command) (provider.ExecResult, error) {
	shell := g.Shell
	if shell == nil {
		shell = []string{"bash", "--noprofile", "--norc", "-c"}
	}
	return g.spawn(ctx, append(shell[:len(shell):len(shell)], g.in(c.Script)), c.Timeout)
}

func (g *ShellGuest) spawn(ctx context.Context, argv []string, limit time.Duration) (provider.ExecResult, error) {
	g.mu.Lock()
	g.runs++
	g.mu.Unlock()
	if _, err := os.Stat(g.Root); err != nil {
		return provider.ExecResult{}, &provider.Fault{Kind: provider.FaultGone, Op: "exec"}
	}
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Dir = g.home()
	cmd.Env = []string{"PATH=" + g.Bin + ":" + os.Getenv("PATH"), "HOME=" + g.home(), "TMPDIR=" + filepath.Join(g.Root, "tmp"), "LANG=C"}
	cmd.Env = append(cmd.Env, g.Env...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 2 * time.Second
	if g.killPIDOnly { // the script makes process groups of its own, and only the session still holds them all
		cmd.SysProcAttr, cmd.Cancel = &syscall.SysProcAttr{Setsid: true}, func() error { return cmd.Process.Kill() }
		cmd.WaitDelay = limit
	}
	err := g.run(cmd)
	if ctx.Err() != nil {
		return provider.ExecResult{}, provider.AsFault(ctx.Err())
	}
	if errors.Is(err, exec.ErrWaitDelay) {
		return provider.ExecResult{}, &provider.Fault{Kind: provider.FaultTerminal, Op: "exec", Err: fmt.Errorf("a background process kept the output open")}
	}
	if _, ok := errors.AsType[*exec.ExitError](err); err != nil && !ok {
		return provider.ExecResult{}, err
	}
	if stdout.Len() > provider.MaxExecOutput {
		return provider.ExecResult{}, &provider.Fault{Kind: provider.FaultTerminal, Op: "exec", Code: "truncated"}
	}
	return provider.ExecResult{Completed: true, Exit: cmd.ProcessState.ExitCode(), Stdout: g.out(stdout.Bytes()), Stderr: provider.Tail(stderr.Bytes())}, nil
}

func (g *ShellGuest) run(cmd *exec.Cmd) error {
	if !g.killPIDOnly {
		return cmd.Run()
	}
	g.mu.Lock()
	if g.gone {
		g.mu.Unlock()
		return &provider.Fault{Kind: provider.FaultGone, Op: "exec"}
	}
	if err := cmd.Start(); err != nil {
		g.mu.Unlock()
		return err
	}
	g.sessions = append(g.sessions, cmd.Process.Pid)
	g.running.Add(1)
	g.mu.Unlock()
	defer g.running.Done()
	err := cmd.Wait()
	if len(members([]int{cmd.Process.Pid})) == 0 { // the PID can go to a stranger now
		g.mu.Lock()
		g.sessions = slices.DeleteFunc(g.sessions, func(sid int) bool { return sid == cmd.Process.Pid })
		g.mu.Unlock()
	}
	return err
}

func (g *ShellGuest) Put(path string, r io.ReaderAt, size int64) error {
	path = g.in(path)
	if g.Alias != "" && filepath.Base(path) == "job.sh" {
		raw, err := io.ReadAll(io.NewSectionReader(r, 0, size))
		if err != nil {
			return err
		}
		text := g.in(string(raw))
		r, size = strings.NewReader(text), int64(len(text))
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, io.NewSectionReader(r, 0, size)); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func (g *ShellGuest) Get(path string, w io.Writer, limit int64) (int64, error) {
	f, err := os.Open(g.in(path))
	if err != nil {
		return 0, &provider.Fault{Kind: provider.FaultTerminal, Op: "get", Code: "not_found"}
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if info.Size() > limit {
		return 0, &provider.Fault{Kind: provider.FaultTerminal, Op: "get", Code: "too_large"}
	}
	return io.Copy(w, f)
}
