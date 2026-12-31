package engine

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

// TestConfirmKeepsTheDeadlineOfTheCloud: the cloud wants a minute of silence
// about a deletion, which is longer than any pause of burst itself.
func TestConfirmKeepsTheDeadlineOfTheCloud(t *testing.T) {
	for _, patience := range []time.Duration{20 * time.Second, 5 * time.Minute} {
		synctest.Test(t, func(t *testing.T) {
			f := providertest.NewFake("a")
			var asked []time.Time
			f.Fail = func(op string, n int) error {
				if asked = append(asked, time.Now()); op == "inspect" && n == 1 {
					return &provider.Fault{Kind: provider.FaultRateLimited, RetryAt: time.Now().Add(time.Minute)}
				}
				return nil
			}
			start := time.Now()
			_, err := confirm(t.Context(), f, provider.Ref{ID: "vm", DeleteOp: "op"}, patience)
			if patience < time.Minute {
				if err != errRemoving || len(asked) != 1 || time.Since(start) != patience {
					t.Errorf("%d looks in %s: %v", len(asked), time.Since(start), err)
				}
				return
			}
			if err != nil || len(asked) != 2 || asked[1].Sub(asked[0]) != time.Minute {
				t.Errorf("looks at %v: %v", asked, err)
			}
		})
	}
}

// TestCancelWakesALongBootPause: the cleanup looks once more, because nothing has
// proven yet whose the sandbox is. Without an answer it stays, as a debt.
func TestCancelWakesALongBootPause(t *testing.T) {
	for _, answers := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			f := providertest.NewFake("a")
			f.Fail = func(op string, n int) error {
				if op == "inspect" && (n == 1 || !answers) {
					return &provider.Fault{Kind: provider.FaultRateLimited, RetryAfter: 2 * time.Minute}
				}
				return nil
			}
			l := newLab(t, profile("one", f))
			start := time.Now()
			time.AfterFunc(10*time.Second, func() { l.store.CancelWave(l.src.Wave) })
			res := l.wave(t.Context(), 1, nil)
			if res[0].Lease.Outcome != lease.OutcomeCanceled || (len(f.IDs()) == 0) != answers || (ExitCode(res, true) == ExitDebt) == answers || f.Calls("inspect") != 2 || time.Since(start) > 12*time.Second {
				t.Errorf("answers %v: %+v after %s and %d looks", answers, res[0].Lease, time.Since(start), f.Calls("inspect"))
			}
		})
	}
}

// TestEveryRequestCarriesTheCheck: only an Adapter knows when its request really
// leaves, so each one before the cleanup must be able to ask.
func TestEveryRequestCarriesTheCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &asking{Fake: providertest.NewFake("a"), seen: map[string]bool{}}
		l := newLab(t, profile("one", f))
		f.ask = func(ctx context.Context, op string) {
			mark := filepath.Join(l.src.Dir, "cancel")
			l.store.CancelWave(l.src.Wave)
			f.seen[op] = provider.Halted(ctx) != nil
			l.store.Disk().RemoveAll(mark)
		}
		if res := l.wave(t.Context(), 1, nil); ExitCode(res, false) != ExitOK {
			t.Fatal(res[0].Err)
		}
		if !f.seen["create"] || !f.seen["exec"] || !f.seen["put"] || f.seen["delete"] {
			t.Errorf("%v", f.seen)
		}
	})
}

// asking hands the context of each request to ask.
type asking struct {
	*providertest.Fake
	ask  func(ctx context.Context, op string)
	seen map[string]bool
}

func (a *asking) Create(ctx context.Context, s provider.Spec) (provider.Observation, error) {
	a.ask(ctx, "create")
	return a.Fake.Create(ctx, s)
}

func (a *asking) Exec(ctx context.Context, ref provider.Ref, c provider.Command) (provider.ExecResult, error) {
	if !a.seen["exec"] {
		a.ask(ctx, "exec")
	}
	return a.Fake.Exec(ctx, ref, c)
}

func (a *asking) Put(ctx context.Context, ref provider.Ref, path string, r io.ReaderAt, size int64) error {
	a.ask(ctx, "put")
	return a.Fake.Put(ctx, ref, path, r, size)
}

func (a *asking) Delete(ctx context.Context, ref provider.Ref, key string) (provider.Observation, error) {
	a.ask(ctx, "delete")
	return a.Fake.Delete(ctx, ref, key)
}

func TestPatchCopyIsAStream(t *testing.T) {
	const size = 64 << 20
	dir := t.TempDir()
	file := filepath.Join(dir, "x.patch")
	if err := os.WriteFile(file, []byte("head"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(file, size); err != nil {
		t.Fatal(err)
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if err := copyPatch(t.Context(), file, filepath.Join(dir, "out"), "l1", false); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&after)
	if used := after.TotalAlloc - before.TotalAlloc; used > size/8 {
		t.Errorf("copying %d bytes allocated %d", size, used)
	}
	if info, err := os.Stat(filepath.Join(dir, "out", "l1.patch")); err != nil || info.Size() != size || info.Mode().Perm() != 0o600 {
		t.Errorf("%v %v", info, err)
	}
}
