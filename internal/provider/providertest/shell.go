package providertest

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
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
	t           testing.TB

	mu       sync.Mutex
	runs     int
	gone     bool
	running  map[int]bool
	commands sync.WaitGroup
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
	g := &ShellGuest{Root: dir, t: t, running: map[int]bool{}}
	for _, d := range []string{g.home(), filepath.Join(dir, "tmp")} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(g.Destroy)
	return g
}

// Nobody can wait for a process that isn't a child. A pipe that it holds open ends with it, and a
// second one, which only the test holds open, ends the process with the test.
type Lifeline struct {
	Path string

	t        testing.TB
	r        *bufio.Reader
	own      *os.File
	hold     *os.File
	patience time.Duration
}

const HoldLifeline = `exec 3>"$1"; echo $$ >&3; exec cat "$1.end"`

func NewLifeline(t testing.TB) *Lifeline {
	t.Helper()
	l := &Lifeline{Path: filepath.Join(t.TempDir(), "life"), t: t, patience: 20 * time.Second}
	open := func(path string, flag int) *os.File {
		f, err := os.OpenFile(path, flag, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		return f
	}
	if err := errors.Join(syscall.Mkfifo(l.Path, 0o600), syscall.Mkfifo(l.Path+".end", 0o600)); err != nil {
		t.Fatal(err)
	}
	l.hold, l.own = open(l.Path+".end", os.O_RDWR), open(l.Path, os.O_RDWR)
	l.r = bufio.NewReader(open(l.Path, os.O_RDONLY))
	t.Cleanup(func() {
		os.Remove(l.Path) // before the close, or a late process would wait for a reader for good
		os.Remove(l.Path + ".end")
		l.own.Close()
		l.hold.Close()
		io.Copy(io.Discard, l.r)
	})
	return l
}

func (l *Lifeline) PID() int {
	l.t.Helper()
	never := time.AfterFunc(l.patience, func() { l.own.Close() })
	defer never.Stop()
	line, err := l.r.ReadString('\n')
	l.own.Close()
	pid, bad := strconv.Atoi(strings.TrimSpace(line))
	if err = errors.Join(err, bad); err != nil {
		l.t.Fatal(err)
	}
	return pid
}

func (l *Lifeline) End() {
	l.t.Helper()
	never := time.AfterFunc(l.patience, func() { l.hold.Close() })
	io.Copy(io.Discard, l.r)
	if !never.Stop() {
		l.t.Error("the process ended only with the test")
	}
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
	sessions := g.running
	g.running = nil
	g.mu.Unlock()
	if !g.end(sessions) {
		return
	}
	for range 3 {
		for _, name := range []string{"cpid", "pid"} {
			raw, _ := os.ReadFile(filepath.Join(g.WorkDir(), name))
			if pid, err := strconv.Atoi(strings.TrimSpace(string(raw))); err == nil && pid > 1 {
				syscall.Kill(-pid, syscall.SIGKILL)
			}
		}
		g.commands.Wait()
		if os.RemoveAll(g.Root) == nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (g *ShellGuest) end(sessions map[int]bool) bool {
	for sid, running := range sessions {
		if !running && syscall.Kill(sid, 0) != syscall.ESRCH { // nobody can get the PID while the session has members
			delete(sessions, sid)
		}
	}
	if len(sessions) == 0 {
		return true
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(g.t.Context()), 5*time.Second)
	defer cancel()
	for {
		ps := exec.CommandContext(ctx, "ps", "-axo", "pid=")
		ps.WaitDelay = time.Second
		out, err := ps.Output()
		if err != nil {
			g.t.Errorf("the simulated sandbox can't see its processes, so some may live on: %v", err)
			return false
		}
		left := 0
		for _, field := range strings.Fields(string(out)) {
			pid, _ := strconv.Atoi(field)
			sid, _, errno := syscall.RawSyscall(syscall.SYS_GETSID, uintptr(pid), 0, 0)
			if _, ours := sessions[int(sid)]; ours && errno == 0 {
				syscall.Kill(pid, syscall.SIGKILL)
				left++
			}
		}
		if left == 0 {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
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
	}
	err := g.run(ctx, cmd)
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

func (g *ShellGuest) run(ctx context.Context, cmd *exec.Cmd) error {
	if !g.killPIDOnly {
		return cmd.Run()
	}
	var copies sync.WaitGroup
	var given []*os.File
	for _, out := range []*io.Writer{&cmd.Stdout, &cmd.Stderr} { // the delay of exec.Cmd would count from the end of the command
		r, w, err := os.Pipe()
		if err != nil {
			return err
		}
		defer w.Close()
		context.AfterFunc(ctx, func() { r.Close() })
		to := *out
		copies.Go(func() { io.Copy(to, r) })
		*out, given = w, append(given, w)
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
	g.running[cmd.Process.Pid] = true
	g.commands.Add(1)
	g.mu.Unlock()
	defer g.commands.Done()
	for _, w := range given {
		w.Close()
	}
	err := cmd.Wait()
	g.mu.Lock()
	if !g.gone {
		g.running[cmd.Process.Pid] = false
	}
	g.mu.Unlock()
	copies.Wait()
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
