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
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

// Guest is the inside of a fake sandbox.
type Guest interface {
	WorkDir() string
	Exec(ctx context.Context, cmd provider.Command) (provider.ExecResult, error)
	Put(path string, r io.ReaderAt, size int64) error
	Get(path string, w io.Writer, limit int64) (int64, error)
}

// ShellGuest is a sandbox made of one temporary directory and the real bash,
// git and tar of this machine. It runs the exact production scripts.
type ShellGuest struct {
	Root string
	// Alias is the fixed work directory of a cloud. Scripts and paths that name
	// it reach the real directory.
	Alias string
	// Shell is the program for a script. Empty means bash.
	Shell []string
	// Bin comes first in PATH. A test puts stand-ins for root tools there.
	Bin string

	mu   sync.Mutex
	runs int
}

// NewShellGuest returns a guest that is killed and removed with the test.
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

func (g *ShellGuest) home() string { return filepath.Join(g.Root, "home") }

// WorkDir returns the real work directory.
func (g *ShellGuest) WorkDir() string { return filepath.Join(g.Root, "home", "burst") }

// Runs returns how many scripts have run.
func (g *ShellGuest) Runs() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.runs
}

// Destroy kills the job and removes the directory, like a cloud delete.
func (g *ShellGuest) Destroy() {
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

// Exec runs one script. The environment holds nothing of the test process but
// PATH.
func (g *ShellGuest) Exec(ctx context.Context, c provider.Command) (provider.ExecResult, error) {
	g.mu.Lock()
	g.runs++
	g.mu.Unlock()
	if _, err := os.Stat(g.Root); err != nil {
		return provider.ExecResult{}, &provider.Fault{Kind: provider.FaultGone, Op: "exec"}
	}
	ctx, cancel := context.WithTimeout(ctx, c.Timeout)
	defer cancel()
	shell := g.Shell
	if shell == nil {
		shell = []string{"bash", "--noprofile", "--norc", "-c"}
	}
	cmd := exec.CommandContext(ctx, shell[0], append(shell[1:len(shell):len(shell)], g.in(c.Script))...)
	cmd.Dir = g.home()
	cmd.Env = []string{"PATH=" + g.Bin + ":" + os.Getenv("PATH"), "HOME=" + g.home(), "TMPDIR=" + filepath.Join(g.Root, "tmp"), "LANG=C"}
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 2 * time.Second
	err := cmd.Run()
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

// Put writes a file like a cloud upload does.
func (g *ShellGuest) Put(path string, r io.ReaderAt, size int64) error {
	path = g.in(path)
	if g.Alias != "" && filepath.Base(path) == "job.sh" { // it names the work directory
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

// Get reads a file like a cloud download does.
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
