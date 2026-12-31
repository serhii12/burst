package execfs

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func TestMain(m *testing.M) { providertest.Main(m) }

func blob(n int) []byte {
	b := make([]byte, n)
	r := rand.NewChaCha8([32]byte{1})
	r.Read(b)
	return b
}

func newFS(g *providertest.ShellGuest, exec ExecFunc) FS {
	var n atomic.Int64
	if exec == nil {
		exec = g.Exec
	}
	return FS{Exec: exec, NewID: func() string { return fmt.Sprintf("x-%d", n.Add(1)) }, Parallel: 6}
}

func TestRoundTrip(t *testing.T) {
	for _, shell := range [][]string{{"bash", "--noprofile", "--norc", "-c"}, {"sh", "-c"}} {
		for _, n := range []int{0, 1, PutChunk, PutChunk + 1, GetChunk + 1, 1<<20 + 7} {
			t.Run(fmt.Sprintf("%s/%d", shell[0], n), func(t *testing.T) {
				t.Parallel()
				g := providertest.NewShellGuest(t)
				g.Shell = shell
				f := newFS(g, nil)
				want, p := blob(n), g.WorkDir()+"/a file's.bin"
				for range 2 { // the second Put finds the finished file
					if err := f.Put(t.Context(), p, bytes.NewReader(want), int64(n)); err != nil {
						t.Fatal(err)
					}
				}
				var got bytes.Buffer
				size, err := f.Get(t.Context(), p, &got, int64(n))
				if err != nil || size != int64(n) || !bytes.Equal(got.Bytes(), want) {
					t.Fatalf("size %d err %v equal %v", size, err, bytes.Equal(got.Bytes(), want))
				}
				left, _ := filepath.Glob(p + ".*")
				if len(left) != 0 {
					t.Errorf("left behind: %v", left)
				}
				if n > 0 {
					if _, err := f.Get(t.Context(), p, &got, int64(n-1)); err == nil {
						t.Error("limit ignored")
					}
				}
			})
		}
	}
}

func TestLostRepliesNeverDuplicateBytes(t *testing.T) {
	g := providertest.NewShellGuest(t)
	var n, biggest atomic.Int64
	f := newFS(g, func(ctx context.Context, c provider.Command) (provider.ExecResult, error) {
		biggest.Store(max(biggest.Load(), int64(len(c.Script))))
		res, err := g.Exec(ctx, c)
		if n.Add(1)%3 == 0 { // the script ran, but its reply is lost
			return provider.ExecResult{}, &provider.Fault{Kind: provider.FaultRetryable, Code: "instance_saturated"}
		}
		return res, err
	})
	want, p := blob(10*PutChunk+5), g.WorkDir()+"/f"
	if err := f.Put(t.Context(), p, bytes.NewReader(want), int64(len(want))); err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(p)
	if !bytes.Equal(got, want) {
		t.Fatalf("got %d bytes, want %d", len(got), len(want))
	}
	if biggest.Load() > provider.MaxCommandBytes {
		t.Errorf("script of %d bytes", biggest.Load())
	}
}

func TestFailures(t *testing.T) {
	g := providertest.NewShellGuest(t)
	f := newFS(g, nil)
	if _, err := f.Get(t.Context(), g.WorkDir()+"/none", &bytes.Buffer{}, 10); err == nil {
		t.Error("read a missing file")
	}
	if err := f.Put(t.Context(), g.WorkDir()+"/f", strings.NewReader("abc"), 10); err == nil {
		t.Error("short source accepted")
	}
	calls := 0
	broken := FS{NewID: func() string { return "x" }, Parallel: 4, Exec: func(context.Context, provider.Command) (provider.ExecResult, error) {
		calls++
		return provider.ExecResult{Completed: true, Exit: 92}, nil
	}}
	if err := broken.Put(t.Context(), "/w/f", bytes.NewReader([]byte("abc")), 3); err == nil || calls != 1 {
		t.Errorf("err %v calls %d", err, calls)
	}
	short := FS{NewID: f.NewID, Exec: func(ctx context.Context, c provider.Command) (provider.ExecResult, error) {
		res, err := g.Exec(ctx, c)
		if strings.Contains(c.Script, "OFF=") {
			res.Stdout = res.Stdout[:4]
		}
		return res, err
	}}
	os.MkdirAll(g.WorkDir(), 0o700)
	os.WriteFile(g.WorkDir()+"/g", []byte("hello world"), 0o600)
	if _, err := short.Get(t.Context(), g.WorkDir()+"/g", &bytes.Buffer{}, 100); err == nil || !strings.Contains(err.Error(), "short_read") {
		t.Errorf("short read: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := f.Put(ctx, g.WorkDir()+"/h", bytes.NewReader(blob(PutChunk*3)), PutChunk*3); err == nil {
		t.Error("canceled upload succeeded")
	}
}

// TestPartsWaitForTheCloud answers one part with a deadline. No worker may send
// anything before it, and a deadline after the end of the call fails at once.
func TestPartsWaitForTheCloud(t *testing.T) {
	g := providertest.NewShellGuest(t)
	var mu sync.Mutex
	var until time.Time
	early, wait := 0, 700*time.Millisecond
	f := newFS(g, func(ctx context.Context, c provider.Command) (provider.ExecResult, error) {
		mu.Lock()
		first := until.IsZero()
		if first {
			until = time.Now().Add(wait)
		} else if strings.Contains(c.Script, "B64=") && time.Until(until) > 0 && time.Until(until) < wait-100*time.Millisecond {
			early++
		}
		mu.Unlock()
		if first {
			return provider.ExecResult{}, &provider.Fault{Kind: provider.FaultRateLimited, RetryAfter: wait}
		}
		return g.Exec(ctx, c)
	})
	f.Parallel = 4
	want := blob(30 * PutChunk)
	if err := f.Put(t.Context(), g.WorkDir()+"/f", bytes.NewReader(want), int64(len(want))); err != nil || early > 0 {
		t.Errorf("%d parts left before the deadline of the cloud (%v)", early, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	busy := FS{NewID: f.NewID, Parallel: 4, Exec: func(context.Context, provider.Command) (provider.ExecResult, error) {
		return provider.ExecResult{}, &provider.Fault{Kind: provider.FaultRateLimited, RetryAfter: time.Hour}
	}}
	began := time.Now()
	if err := busy.Put(ctx, "/w/f", bytes.NewReader(want), int64(len(want))); err == nil || time.Since(began) > 2*time.Second {
		t.Errorf("%v after %s", err, time.Since(began))
	}
}

func TestGetRefusesASymlink(t *testing.T) {
	g := providertest.NewShellGuest(t)
	f := newFS(g, nil)
	os.MkdirAll(g.WorkDir(), 0o700)
	os.WriteFile(g.WorkDir()+"/real", []byte("x"), 0o600)
	os.Symlink("real", g.WorkDir()+"/link")
	if _, err := f.Get(t.Context(), g.WorkDir()+"/link", &bytes.Buffer{}, 10); err == nil {
		t.Error("followed a symlink")
	}
	res, err := g.Exec(t.Context(), provider.Command{CallID: "x", Script: assign("P", g.WorkDir()+"/link", "OFF", "0", "LEN", "1") + getPart, Timeout: time.Minute})
	if err != nil || res.Exit != 94 {
		t.Errorf("a file that turned into a link: %+v %v", res, err)
	}
}
