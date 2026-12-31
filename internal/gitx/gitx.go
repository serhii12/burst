// Package gitx is the Module that runs git as a sealed subprocess.
//
// Its Interface is Run and Output. Its Implementation builds the child
// environment from nothing, turns off hooks, the fsmonitor and every network
// protocol, runs git in its own process group, and kills the whole group when
// the context ends.
package gitx

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Git runs git in one directory. Copies made by With are independent.
type Git struct {
	bin string
	dir string
	env []string
}

// New finds git and checks that it is 2.40 or newer.
func New(ctx context.Context, dir string) (*Git, error) {
	bin, err := exec.LookPath("git")
	if err != nil {
		return nil, fmt.Errorf("find git: %w", err)
	}
	if bin, err = filepath.Abs(bin); err != nil {
		return nil, fmt.Errorf("find git: %w", err)
	}
	g := &Git{bin: bin, dir: dir, env: []string{
		"PATH=" + filepath.Dir(bin) + ":/usr/local/bin:/usr/bin:/bin",
		"HOME=/dev/null", // no user config, attributes or ignore file
		"LANG=C", "LC_ALL=C",
		"GIT_TERMINAL_PROMPT=0",
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_ATTR_NOSYSTEM=1",
		"GIT_OPTIONAL_LOCKS=0",
		"GIT_NO_LAZY_FETCH=1",
		"GIT_NO_REPLACE_OBJECTS=1",
		"GIT_LITERAL_PATHSPECS=1",
	}}
	out, err := (&Git{bin: bin, dir: "/", env: g.env}).Output(ctx, 4096, "version")
	if err != nil {
		return nil, err
	}
	var major, minor int
	if _, err := fmt.Sscanf(string(out), "git version %d.%d", &major, &minor); err != nil {
		return nil, fmt.Errorf("read git version from %q", strings.TrimSpace(string(out)))
	}
	if major < 2 || major == 2 && minor < 40 {
		return nil, fmt.Errorf("git %d.%d is too old, want 2.40 or newer", major, minor)
	}
	return g, nil
}

// With returns a copy that also sets env ("KEY=value").
func (g *Git) With(env ...string) *Git {
	c := *g
	c.env = append(slices.Clone(g.env), env...)
	return &c
}

// In returns a copy that runs in dir.
func (g *Git) In(dir string) *Git {
	c := *g
	c.dir = dir
	return &c
}

// Run executes git. stdin and stdout may be nil.
func (g *Git) Run(ctx context.Context, stdin io.Reader, stdout io.Writer, args ...string) error {
	if len(args) == 0 {
		return errors.New("git: no command given")
	}
	full := append([]string{
		"-c", "core.hooksPath=/dev/null",
		"-c", "core.fsmonitor=false",
		"-c", "protocol.allow=never",
		"-c", "core.autocrlf=false",
	}, args...)
	cmd := exec.CommandContext(ctx, g.bin, full...)
	cmd.Dir, cmd.Env, cmd.Stdin, cmd.Stdout = g.dir, g.env, stdin, stdout
	diag := &ring{max: 8 << 10}
	cmd.Stderr = diag
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 5 * time.Second
	err := cmd.Run()
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return fmt.Errorf("git %s: %w", args[0], ctx.Err())
	}
	return &Error{Op: args[0], Diag: diag.String(), Err: err}
}

// Output runs git and returns at most max bytes of stdout. More is an error.
func (g *Git) Output(ctx context.Context, max int64, args ...string) ([]byte, error) {
	w := &capped{max: max}
	if err := g.Run(ctx, nil, w, args...); err != nil {
		if w.over { // it ran, so args isn't empty
			return nil, fmt.Errorf("git %s: output is larger than %d bytes", args[0], max)
		}
		return nil, err
	}
	return w.buf.Bytes(), nil
}

// Error is a failed git command with a short diagnostic.
type Error struct {
	Op   string
	Diag string
	Err  error
}

// Error implements error.
func (e *Error) Error() string {
	if e.Diag == "" {
		return fmt.Sprintf("git %s: %v", e.Op, e.Err)
	}
	return fmt.Sprintf("git %s: %v: %s", e.Op, e.Err, strconv.QuoteToGraphic(e.Diag))
}

// Unwrap returns the cause.
func (e *Error) Unwrap() error { return e.Err }

// ExitCode returns the exit code of a failed git command, or -1.
func ExitCode(err error) int {
	if ee, ok := errors.AsType[*exec.ExitError](err); ok {
		return ee.ExitCode()
	}
	return -1
}

// ring keeps the last max bytes.
type ring struct {
	buf []byte
	max int
}

// Write implements io.Writer.
func (r *ring) Write(p []byte) (int, error) {
	r.buf = append(r.buf, p[max(len(p)-r.max, 0):]...)
	if over := len(r.buf) - r.max; over > 0 {
		r.buf = append(r.buf[:0], r.buf[over:]...)
	}
	return len(p), nil
}

// String returns the kept bytes without outer space.
func (r *ring) String() string { return strings.TrimSpace(string(r.buf)) }

type capped struct {
	buf  bytes.Buffer
	max  int64
	over bool
}

// Write implements io.Writer.
func (c *capped) Write(p []byte) (int, error) {
	if int64(c.buf.Len()+len(p)) > c.max {
		c.over = true
		return 0, io.ErrShortWrite
	}
	return c.buf.Write(p)
}
