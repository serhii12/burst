package engine

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/guest"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/patch"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
	"github.com/serhii12/burst/internal/source"
)

func TestMain(m *testing.M) { providertest.Main(m) }

type lab struct {
	t      *testing.T
	store  *lease.Store
	engine *Engine
	pool   string
	src    Source
	repo   string

	mu     sync.Mutex
	events []Event
}

func (l *lab) log(kind string) []Event {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(l.events), func(e Event) bool { return e.Kind != kind })
}

func profile(name string, p provider.Provider) Profile { return Profile{Name: name, Provider: p} }

// newLab makes an engine with a source that only scripted guests accept. Its
// state is in memory, so it also works in virtual time.
func newLab(t *testing.T, profiles ...Profile) *lab {
	t.Helper()
	return labOn(t, fsx.NewMemDisk(), "/state", profiles)
}

// newDiskLab keeps the state in real files, for real shells and real git.
func newDiskLab(t *testing.T, profiles ...Profile) *lab {
	t.Helper()
	return labOn(t, fsx.Disk{}, filepath.Join(t.TempDir(), "state"), profiles)
}

func labOn(t *testing.T, disk fsx.Disk, dir string, profiles []Profile) *lab {
	t.Helper()
	store, err := lease.OpenOn(disk, dir)
	if err != nil {
		t.Fatal(err)
	}
	l := &lab{t: t, store: store, pool: provider.NewPoolID()}
	l.src = Source{Wave: "w1", Dir: store.WaveDir("w1"), Manifest: source.Manifest{BaseTree: strings.Repeat("a", 40), ObjectFormat: "sha1", SHA256: strings.Repeat("b", 64), Bytes: 3}}
	if err := errors.Join(disk.AddDir(l.src.Dir), disk.WriteAtomic(l.src.Manifest.TarPath(l.src.Dir), []byte("tar"), 0o600, false)); err != nil {
		t.Fatal(err)
	}
	l.restart(profiles...)
	return l
}

// restart builds a new engine on the same state, like a new process.
func (l *lab) restart(profiles ...Profile) {
	l.engine = New(Options{
		Store: l.store, Keys: providertest.TestKeyring(l.t), Pool: l.pool, Profiles: profiles, Policy: patch.DefaultPolicy(),
		Events: func(e Event) { l.mu.Lock(); l.events = append(l.events, e); l.mu.Unlock() },
	})
}

// realSource replaces the dummy source with an export of a small repo.
func (l *lab) realSource() {
	l.t.Helper()
	l.repo, _ = filepath.EvalSymlinks(l.t.TempDir())
	os.WriteFile(filepath.Join(l.repo, "a.txt"), []byte("one\n"), 0o644)
	for _, args := range [][]string{{"init", "-q"}, {"add", "-A"}, {"-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "x"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = l.repo
		// Never read the config of the person who runs the tests: a signing
		// setup there would wait for a passphrase.
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=/dev/null", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1"}
		if out, err := cmd.CombinedOutput(); err != nil {
			l.t.Fatal(err, string(out))
		}
	}
	dir := l.store.WaveDir("real")
	os.MkdirAll(dir, 0o700)
	m, err := source.Export(l.t.Context(), source.Options{Repo: l.repo, Dir: dir, MaxFile: 1 << 20, MaxBytes: 1 << 20})
	if err != nil {
		l.t.Fatal(err)
	}
	l.src = Source{Wave: "real", Dir: dir, Repo: l.repo, Manifest: m}
}

func task(cmd string) Task {
	return Task{Name: "t", Job: guest.Job{Command: cmd, Timeout: 10 * time.Minute, MaxLog: 1 << 20}}
}

func (l *lab) wave(ctx context.Context, n int, change func(*WaveSpec)) []Result {
	l.t.Helper()
	w := WaveSpec{Source: l.src, Size: provider.SizeSmall, TTL: 45 * time.Minute, Parallel: 50, MaxAttempts: 2}
	for i := range n {
		t := task("true")
		t.Name, t.NoPatch = fmt.Sprintf("t%d", i), true
		w.Tasks = append(w.Tasks, t)
	}
	if change != nil {
		change(&w)
	}
	res, err := l.engine.Wave(ctx, w)
	if err != nil {
		l.t.Fatal(err)
	}
	return res
}

// only returns the single lease of the lab.
func (l *lab) only() lease.Lease {
	l.t.Helper()
	leases, err := l.store.List()
	if err != nil || len(leases) != 1 {
		l.t.Fatalf("%d leases (%v)", len(leases), err)
	}
	return leases[0]
}

func shellFake(t *testing.T) *providertest.Fake {
	f := providertest.NewFake("acct")
	f.NewGuest = func(string) providertest.Guest { return providertest.NewShellGuest(t) }
	return f
}

// agentFake is a cloud whose sandboxes have the placeholder of a proxy for a login.
func agentFake(t *testing.T) *providertest.Fake {
	f := providertest.NewFake("acct")
	f.T.Posture = provider.PostureAgentProxy
	f.NewGuest = func(string) providertest.Guest {
		g := providertest.NewShellGuest(t)
		g.Env = []string{"ANTHROPIC_API_KEY=bxds_" + strings.Repeat("aB3x", 6)}
		return g
	}
	return f
}

func scripted(change func(id string, g *providertest.ScriptedGuest)) func(string) providertest.Guest {
	return func(id string) providertest.Guest {
		g := &providertest.ScriptedGuest{}
		change(id, g)
		return g
	}
}

func TestRoundTripOnARealShell(t *testing.T) {
	t.Parallel()
	f := shellFake(t)
	f.BootPolls, f.DeletePolls = 2, 2
	l := newDiskLab(t, profile("one", f))
	l.realSource()
	l.engine.patchDir = filepath.Join(t.TempDir(), "patches")
	// The disk must show each intent before the cloud sees the call.
	f.OnCall = func(op string, ref provider.Ref) {
		leases, _ := l.store.List()
		if len(leases) != 1 {
			return
		}
		want := map[string][]lease.Phase{"create": {lease.Creating}, "delete": {lease.Deleting}, "get": {lease.Collecting}, "put": {lease.Ready}, "exec": {lease.Ready, lease.Running, lease.Collecting}}[op]
		if want != nil && !slices.Contains(want, leases[0].Phase) {
			t.Errorf("%s while the disk says %s", op, leases[0].Phase)
		}
		if op == "inspect" && leases[0].RemoteID == "" {
			t.Error("the remote ID was not on disk before the first inspect")
		}
	}
	tk := task(`echo "hello $TOKEN"; echo two >> a.txt; mkdir out; echo '<x/>' > out/r.xml`)
	tk.Reports, tk.NeedPatch = []string{"out"}, true
	tk.Job.Env = []guest.EnvVar{{Key: "TOKEN", Value: "a'b"}}
	res := l.wave(t.Context(), 0, func(w *WaveSpec) { w.Tasks = []Task{tk} })[0]
	ls := res.Lease
	if res.Err != nil || ls.Outcome != lease.OutcomeOK || ls.Phase != lease.Deleted || ls.Cleanup != lease.CleanupConfirmed || ls.Evidence != lease.EvidenceOperation || ls.Verdict != patch.Clean || !ls.Report {
		t.Fatalf("%+v %v", ls, res.Err)
	}
	if ExitCode([]Result{res}, false) != ExitOK || len(f.IDs()) != 0 {
		t.Error("a sandbox is left")
	}
	log, _ := os.ReadFile(l.store.Path(ls.ID, "out.log"))
	report, _ := os.ReadFile(l.store.Path(ls.ID, "report", "out", "r.xml"))
	copied, _ := os.ReadFile(filepath.Join(l.engine.patchDir, ls.ID+".patch"))
	if string(log) != "hello a'b\n" || string(report) != "<x/>\n" || !strings.Contains(string(copied), "+two") {
		t.Errorf("log %q report %q copy %q", log, report, copied)
	}
	if ev := l.log("log"); len(ev) != 1 || ev[0].Text != "hello a'b\n" {
		t.Errorf("log events %+v", ev)
	}
	if b, _ := os.ReadFile(filepath.Join(l.repo, "a.txt")); string(b) != "one\n" {
		t.Error("the run changed the user's tree")
	}
	v, _ := patch.LoadVerdict(t.Context(), l.store.Path(ls.ID, "verdict.json"))
	if _, err := patch.Apply(t.Context(), patch.ApplyOptions{Repo: l.repo, File: l.store.Path(ls.ID, ls.PatchSHA+".patch"), Verdict: v, Base: l.src.base(), Policy: patch.DefaultPolicy()}); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(filepath.Join(l.repo, "a.txt")); string(b) != "one\ntwo\n" {
		t.Errorf("applied %q", b)
	}
}

func TestJobOutcomesOnARealShell(t *testing.T) {
	tests := []struct {
		name    string
		change  func(*Task)
		outcome lease.Outcome
		exit    int
		code    int
	}{
		{"failure keeps its patch", func(k *Task) { k.Job.Command = "echo x > new.txt; exit 3" }, lease.OutcomeJobFailed, 3, ExitJobFailed},
		{"verify only", func(k *Task) { k.Job.Command, k.NoPatch = "echo x > new.txt", true }, lease.OutcomeOK, 0, ExitOK},
		{"needed patch is empty", func(k *Task) { k.NeedPatch = true }, lease.OutcomePatchRejected, 0, ExitJobFailed},
		{"hostile patch", func(k *Task) { k.Job.Command = "mkdir -p .github/workflows; echo x > .github/workflows/x.yml" }, lease.OutcomePatchRejected, 0, ExitJobFailed},
		{"log overflow", func(k *Task) { k.Job.Command, k.Job.MaxLog = "yes | head -c 100000; sleep 20", 5000 }, lease.OutcomeLogOverflow, 0, ExitJobFailed},
		{"log just full", func(k *Task) { k.Job.Command, k.Job.MaxLog = "yes | head -c 5000", 5000 }, lease.OutcomeOK, 0, ExitOK},
		{"log one over", func(k *Task) { k.Job.Command, k.Job.MaxLog = "yes | head -c 5001", 5000 }, lease.OutcomeLogOverflow, 0, ExitJobFailed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := shellFake(t)
			l := newDiskLab(t, profile("one", f))
			l.realSource()
			tk := task("true")
			tt.change(&tk)
			res := l.wave(t.Context(), 0, func(w *WaveSpec) { w.Tasks = []Task{tk} })
			ls := res[0].Lease
			if ls.Outcome != tt.outcome || ls.Phase != lease.Deleted || ExitCode(res, false) != tt.code || ls.Exit != nil && *ls.Exit != tt.exit {
				t.Errorf("%+v", ls)
			}
			if (ls.PatchSHA != "") != (!tk.NoPatch && tt.name != "needed patch is empty") {
				t.Errorf("patch %q", ls.PatchSHA)
			}
		})
	}
}

func fault(kind provider.FaultKind, effect provider.FaultEffect) error {
	return &provider.Fault{Kind: kind, Effect: effect, Provider: "fake", Op: "create", Status: 500}
}

func TestCreateFailures(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		setup   func(f *providertest.Fake)
		tries   int
		phase   lease.Phase // of the last lease
		outcome lease.Outcome
		left    int
		code    int
	}{
		{"refused once", func(f *providertest.Fake) {
			f.Fail = func(op string, n int) error {
				if op == "create" && n == 1 {
					return fault(provider.FaultCapacity, provider.EffectRejected)
				}
				return nil
			}
		}, 2, lease.Deleted, lease.OutcomeOK, 0, ExitOK},
		{"reply lost, sandbox exists", func(f *providertest.Fake) { f.DropCreateReply = func(n int) bool { return n == 1 } }, 2, lease.Deleted, lease.OutcomeOK, 0, ExitOK},
		{"reply lost and list down", func(f *providertest.Fake) {
			f.DropCreateReply = func(int) bool { return true }
			f.Fail = func(op string, _ int) error {
				if op == "list" {
					return fault(provider.FaultRetryable, provider.EffectUncertain)
				}
				return nil
			}
		}, 1, lease.Creating, lease.OutcomeInfraFailed, 1, ExitDebt},
		{"terminal", func(f *providertest.Fake) {
			f.Fail = func(op string, _ int) error {
				if op == "create" {
					return fault(provider.FaultTerminal, provider.EffectRejected)
				}
				return nil
			}
		}, 1, lease.Abandoned, lease.OutcomeInfraFailed, 0, ExitInfra},
		{"tainted image", func(f *providertest.Fake) {
			f.NewGuest = scripted(func(_ string, g *providertest.ScriptedGuest) { g.Taint = ".netrc" })
		}, 1, "", lease.OutcomeInfraFailed, 0, ExitInfra},
		{"never boots", func(f *providertest.Fake) { f.BootPolls = 1 << 30 }, 2, lease.Deleted, lease.OutcomeInfraFailed, 0, ExitInfra},
		{"inspect flaps", func(f *providertest.Fake) {
			f.Fail = func(op string, n int) error {
				if op == "inspect" && n < 4 {
					return fault(provider.FaultRetryable, provider.EffectUncertain)
				}
				return nil
			}
		}, 1, lease.Deleted, lease.OutcomeOK, 0, ExitOK},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				tt.setup(f)
				l := newLab(t, profile("one", f))
				res := l.wave(t.Context(), 1, nil)
				ls := res[0].Lease
				if f.Calls("create") != tt.tries || ls.Phase != tt.phase || ls.Outcome != tt.outcome || len(f.IDs()) != tt.left || ExitCode(res, true) != max(tt.code, 0) && ExitCode(res, false) != tt.code {
					t.Errorf("creates %d, left %v, exit %d, %+v, %v", f.Calls("create"), f.IDs(), ExitCode(res, false), ls, res[0].Err)
				}
			})
		})
	}
}

func TestWaveFailsOverAndRespectsLimits(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		a, b := providertest.NewFake("a"), providertest.NewFake("b")
		var refused atomic.Int32
		a.Fail = func(op string, n int) error {
			if op == "create" && n%7 == 3 {
				refused.Add(1)
				return &provider.Fault{Kind: provider.FaultRateLimited, Effect: provider.EffectRejected, Op: "create", Status: 429, RetryAfter: 5 * time.Second}
			}
			return nil
		}
		slow := scripted(func(_ string, g *providertest.ScriptedGuest) { g.Duration = 20 * time.Second })
		a.NewGuest, b.NewGuest = slow, slow
		pa, pa2, pb := profile("a1", a), profile("a2", a), profile("b", b)
		pa.Account = Account{MaxLive: 12, PerMinute: 30}
		pa2.Account, pa.MaxLive = pa.Account, 10
		pb.Account = Account{MaxLive: 15}
		l := newLab(t, pa, pa2, pb)
		res := l.wave(t.Context(), 200, func(w *WaveSpec) { w.MaxAttempts = 4 })
		for _, r := range res {
			if r.Lease.Outcome != lease.OutcomeOK || r.Lease.Phase != lease.Deleted {
				t.Fatalf("%+v %v", r.Lease, r.Err)
			}
		}
		if a.Peak() > 12 || b.Peak() > 15 || a.Peak() < 8 || b.Peak() < 10 {
			t.Errorf("peaks %d and %d", a.Peak(), b.Peak())
		}
		if refused.Load() == 0 || len(a.IDs())+len(b.IDs()) != 0 {
			t.Errorf("refused %d, left %v %v", refused.Load(), a.IDs(), b.IDs())
		}
		for i, r := range res {
			if r.Lease.Name != fmt.Sprintf("t%d", i) {
				t.Fatal("results are out of order")
			}
		}
	})
}

func TestNoRetryAfterTheStart(t *testing.T) {
	t.Parallel()
	for _, optIn := range []bool{false, true} {
		t.Run(fmt.Sprint(optIn), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				f.NewGuest = scripted(func(id string, g *providertest.ScriptedGuest) {
					g.Duration = time.Minute
					if id == "vm0001" {
						g.Steps = func(step string) error {
							if step == "poll" {
								go f.Vanish(id)
							}
							return nil
						}
					}
				})
				l := newLab(t, profile("one", f))
				res := l.wave(t.Context(), 1, func(w *WaveSpec) { w.RetryAfterStart = optIn })
				want, creates := lease.OutcomeLost, 1
				if optIn {
					want, creates = lease.OutcomeOK, 2
				}
				if res[0].Lease.Outcome != want || f.Calls("create") != creates || res[0].Lease.Debt() {
					t.Errorf("creates %d %+v", f.Calls("create"), res[0].Lease)
				}
			})
		})
	}
}

func TestExpiryStopsEveryCall(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		f.NewGuest = scripted(func(_ string, g *providertest.ScriptedGuest) { g.Duration = time.Hour })
		l := newLab(t, profile("one", f))
		began := time.Now()
		f.OnCall = func(op string, _ provider.Ref) {
			if op == "exec" && time.Since(began) > 10*time.Minute-execMargin {
				t.Errorf("exec %s after the start", time.Since(began))
			}
		}
		res := l.wave(t.Context(), 1, func(w *WaveSpec) { w.TTL = 10 * time.Minute })
		if ls := res[0].Lease; ls.Outcome != lease.OutcomeExpired || ls.Phase != lease.Deleted {
			t.Errorf("%+v", ls)
		}
	})
}

func TestCancel(t *testing.T) {
	t.Parallel()
	slow := scripted(func(_ string, g *providertest.ScriptedGuest) { g.Duration = time.Hour })
	t.Run("first signal cleans up", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := providertest.NewFake("a")
			f.NewGuest = slow
			p := profile("one", f)
			p.Account.MaxLive = 5
			l := newLab(t, p)
			ctx, cancel := context.WithCancel(t.Context())
			time.AfterFunc(30*time.Second, cancel)
			res := l.wave(ctx, 20, nil)
			for _, r := range res {
				if r.Lease.Outcome != lease.OutcomeCanceled {
					t.Fatalf("%+v", r.Lease)
				}
			}
			if len(f.IDs()) != 0 || f.Calls("create") != 5 || ExitCode(res, true) != ExitInterrupted {
				t.Errorf("left %v, creates %d, exit %d", f.IDs(), f.Calls("create"), ExitCode(res, true))
			}
		})
	})
	t.Run("second signal leaves debt", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := providertest.NewFake("a")
			f.NewGuest = slow
			f.Fail = func(op string, _ int) error {
				if op == "delete" {
					return fault(provider.FaultRetryable, provider.EffectUncertain)
				}
				return nil
			}
			l := newLab(t, profile("one", f))
			ctx, cancel := context.WithCancel(t.Context())
			abort := make(chan struct{})
			time.AfterFunc(30*time.Second, cancel)
			time.AfterFunc(31*time.Second, func() { close(abort) })
			res := l.wave(ctx, 3, func(w *WaveSpec) { w.Abort = abort })
			if ExitCode(res, true) != ExitDebt || res[0].Lease.Phase != lease.Deleting || res[0].Lease.Outcome != lease.OutcomeCanceled {
				t.Errorf("exit %d %+v", ExitCode(res, true), res[0].Lease)
			}
			// The cloud recovers and reap pays the debt.
			f.Fail = nil
			rep, err := l.engine.Reap(t.Context(), reapOptions())
			if err != nil || rep.ExitCode() != 0 || len(f.IDs()) != 0 {
				t.Errorf("%+v %v", rep, err)
			}
			leases, _ := l.store.List()
			if leases[0].Phase != lease.Deleted || leases[0].Outcome != lease.OutcomeCanceled {
				t.Errorf("%+v", leases[0])
			}
		})
	})
}

func TestDiskFailureStillDeletesTheSandbox(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		l := newLab(t, profile("one", f))
		var dir string
		f.OnCall = func(op string, _ provider.Ref) {
			if op == "create" { // the disk fails before the new ID can be stored
				dir = l.store.Path(l.only().ID)
				l.store.Disk().Spoil(dir, errors.New("disk full"))
			}
		}
		res := l.wave(t.Context(), 1, nil)
		l.store.Disk().Spoil(dir, nil)
		if len(f.IDs()) != 0 || f.Calls("delete") == 0 || ExitCode(res, false) != ExitDebt {
			t.Errorf("left %v, exit %d, %+v", f.IDs(), ExitCode(res, false), res[0].Lease)
		}
		// The disk is back. After the expiry, reap can close the books.
		time.Sleep(time.Hour)
		if rep, err := l.engine.Reap(t.Context(), reapOptions()); err != nil || rep.ExitCode() != 0 {
			t.Errorf("%+v %v", rep, err)
		}
		if ls := l.only(); !ls.Phase.Terminal() {
			t.Errorf("%+v", ls)
		}
	})
}

func TestExitCodePrecedence(t *testing.T) {
	mk := func(p lease.Phase, o lease.Outcome) Result {
		return Result{Lease: lease.Lease{ID: "l1", Phase: p, Outcome: o}}
	}
	ok, failed := mk(lease.Deleted, lease.OutcomeOK), mk(lease.Deleted, lease.OutcomeJobFailed)
	infra, debt := mk(lease.Abandoned, lease.OutcomeInfraFailed), mk(lease.Deleting, lease.OutcomeOK)
	for i, tt := range []struct {
		res  []Result
		intr bool
		want int
	}{
		{[]Result{ok}, false, 0}, {[]Result{ok, failed}, false, 1}, {[]Result{failed, infra}, false, 2},
		{[]Result{ok}, true, 130}, {[]Result{failed, infra, debt}, true, 3}, {[]Result{debt, ok}, false, 3},
	} {
		if got := ExitCode(tt.res, tt.intr); got != tt.want {
			t.Errorf("%d: %d want %d", i, got, tt.want)
		}
	}
}

func TestEligible(t *testing.T) {
	f := providertest.NewFake("a")
	f.T.Backstop, f.T.MaxTTL, f.T.MaxSourceBytes = provider.BackstopIdleOnly, time.Hour, 10
	p := profile("one", f)
	l := newLab(t, p, profile("two", f))
	for i, tt := range []struct {
		names []string
		ttl   time.Duration
		bytes int64
		want  string
	}{{nil, time.Hour, 10, "one two"}, {[]string{"two", "one"}, time.Hour, 1, "two one"}, {nil, 2 * time.Hour, 1, ""}, {nil, time.Hour, 11, ""}, {[]string{"x"}, 1, 1, ""}, {[]string{"one", "x"}, 1, 1, ""}} {
		got, err := l.engine.eligible(tt.names, tt.ttl, tt.bytes)
		var names []string
		for _, p := range got {
			names = append(names, p.Name)
		}
		if strings.Join(names, " ") != tt.want || (err == nil) != (tt.want != "") {
			t.Errorf("%d: %v %v", i, names, err)
		}
	}
	l.engine.profiles[0].NativeDelete, l.engine.profiles[1].NativeDelete = true, true
	if _, err := l.engine.eligible(nil, 1, 1); err == nil {
		t.Error("require_native_delete is ignored")
	}
}

func refusePreflight(kind provider.FaultKind) func(string, int) error {
	return func(op string, _ int) error {
		if op == "preflight" {
			return &provider.Fault{Kind: kind, Effect: provider.EffectRejected, Provider: "fake", Op: op}
		}
		return nil
	}
}

func TestPreflight(t *testing.T) {
	good, bad := providertest.NewFake("good"), providertest.NewFake("bad")
	good.Info.MemoryLimitMiB = 4096 + memoryMarginMiB
	bad.Fail = refusePreflight(provider.FaultFunds)
	l := newLab(t, profile("bad", bad), profile("good", good))
	out := l.engine.Preflight(t.Context(), nil)
	if len(out) != 2 || out[0].Profile != "bad" || out[0].Err == nil || out[1].Err != nil {
		t.Fatalf("%+v", out)
	}
	res := l.wave(t.Context(), 3, nil)
	if ExitCode(res, false) != 0 || bad.Calls("create") != 0 || good.Peak() != 1 || good.Calls("preflight") != 1 {
		t.Errorf("bad creates %d, good peak %d (one fits the memory limit), %d preflights", bad.Calls("create"), good.Peak(), good.Calls("preflight"))
	}
	l.restart(profile("bad", bad))
	l.engine.Preflight(t.Context(), nil)
	res = l.wave(t.Context(), 1, nil)
	if n, ok := errors.AsType[*noCapacity](res[0].Err); !ok || !strings.Contains(n.Error(), "funds") {
		t.Errorf("%v", res[0].Err)
	}
}

// TestNoCreateWithoutAGoodPreflight covers every kind of failure, also the ones
// that may pass, and a caller that never asked.
func TestNoCreateWithoutAGoodPreflight(t *testing.T) {
	for kind := provider.FaultTerminal; kind <= provider.FaultCanceled; kind++ {
		t.Run(kind.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				f.Fail = refusePreflight(kind)
				l := newLab(t, profile("one", f))
				res := l.wave(t.Context(), 1, nil)
				if f.Calls("create") != 0 || res[0].Lease.Outcome != lease.OutcomeInfraFailed || f.Calls("preflight") == 0 {
					t.Errorf("%d creates after %d failed preflights, %+v", f.Calls("create"), f.Calls("preflight"), res[0])
				}
			})
		})
	}
	t.Run("recovers", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := providertest.NewFake("a")
			f.Fail = func(op string, n int) error {
				if op == "preflight" && n < 3 {
					return &provider.Fault{Kind: provider.FaultRetryable, RetryAfter: 40 * time.Second}
				}
				if op == "create" && f.Calls("preflight") < 3 {
					t.Error("a create before the good answer")
				}
				return nil
			}
			l := newLab(t, profile("one", f))
			start := time.Now()
			if res := l.wave(t.Context(), 2, nil); ExitCode(res, false) != ExitOK || time.Since(start) < 80*time.Second || f.Calls("preflight") != 3 {
				t.Errorf("exit %d after %s and %d preflights", ExitCode(res, false), time.Since(start), f.Calls("preflight"))
			}
		})
	})
}

// demanding is a second Adapter instance on the account of a Fake. Its preflight
// has an answer of its own.
type demanding struct {
	*providertest.Fake
	err   error
	calls *atomic.Int32
}

func (d *demanding) Preflight(context.Context) (provider.AccountInfo, error) {
	d.calls.Add(1)
	return provider.AccountInfo{Account: d.Key}, d.err
}

func TestSiblingProfilesHaveTheirOwnAnswer(t *testing.T) {
	f := providertest.NewFake("a")
	mk := func(err error) *demanding { return &demanding{f, err, &atomic.Int32{}} }
	config := provider.Reject(provider.FaultConfig, "fake", "preflight", "no such snapshot")
	for _, order := range [][]error{{config, nil}, {nil, config}} {
		first, second := mk(order[0]), mk(order[1])
		l := newLab(t, profile("first", first), profile("second", second))
		out := l.engine.Preflight(t.Context(), nil)
		if len(out) != 2 || (out[0].Err == nil) != (order[0] == nil) || (out[1].Err == nil) != (order[1] == nil) || first.calls.Load() != 1 || second.calls.Load() != 1 {
			t.Errorf("%+v", out)
		}
		if res := l.wave(t.Context(), 1, nil); ExitCode(res, false) != ExitOK || (res[0].Lease.Profile == "first") != (order[0] == nil) {
			t.Errorf("%+v", res[0].Lease)
		}
	}
	// A dead account answers for all of its profiles, without a second call.
	first, second := mk(provider.Reject(provider.FaultAuth, "fake", "preflight", "key revoked")), mk(nil)
	l := newLab(t, profile("first", first), profile("second", second))
	if out := l.engine.Preflight(t.Context(), nil); out[1].Err == nil || second.calls.Load() != 0 {
		t.Errorf("%+v", out)
	}
	// Only the named profiles are asked.
	first, second = mk(nil), mk(nil)
	l = newLab(t, profile("first", first), profile("second", second))
	if out := l.engine.Preflight(t.Context(), []string{"second"}); len(out) != 1 || first.calls.Load() != 0 {
		t.Errorf("%+v", out)
	}
}

func TestPublishedStartLimitsCount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		f.Info.Starts = provider.StartLimits{PerMinute: 2}
		p := profile("one", f)
		p.Account.PerMinute = 30 // the config allows more than the plan
		l := newLab(t, p)
		start := time.Now()
		if res := l.wave(t.Context(), 6, nil); ExitCode(res, false) != ExitOK || time.Since(start) < 2*time.Minute {
			t.Errorf("six starts took %s with two per minute", time.Since(start))
		}
	})
}

// TestAWaveNeverWaitsForNothing: a machine that can't fit must fail at once, and
// slots that only a reap can free must end the wave with a debt.
func TestAWaveNeverWaitsForNothing(t *testing.T) {
	t.Run("too large for the account", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := providertest.NewFake("a")
			f.T.AwakeMiB, f.Info.MemoryLimitMiB = 32<<10, 32<<10 // no room for the margin
			l := newLab(t, profile("one", f))
			start := time.Now()
			res := l.wave(t.Context(), 2, nil)
			if ExitCode(res, false) != ExitInfra || f.Calls("create") != 0 || time.Since(start) > time.Second || !strings.Contains(res[1].Err.Error(), "safety margin") {
				t.Errorf("exit %d after %s: %v", ExitCode(res, false), time.Since(start), res[1].Err)
			}
		})
	})
	t.Run("the slot holds a debt", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := providertest.NewFake("a")
			f.Fail = func(op string, _ int) error {
				if op == "delete" {
					return fault(provider.FaultTerminal, provider.EffectRejected)
				}
				return nil
			}
			p := profile("one", f)
			p.Account.MaxLive = 1
			l := newLab(t, p)
			start := time.Now()
			res := l.wave(t.Context(), 3, nil)
			if ExitCode(res, false) != ExitDebt || f.Calls("create") != 1 || time.Since(start) > 5*time.Minute {
				t.Errorf("exit %d, %d creates after %s", ExitCode(res, false), f.Calls("create"), time.Since(start))
			}
			// A new run meets the debt of the old one and says so too.
			l.restart(p)
			if res = l.wave(t.Context(), 1, nil); ExitCode(res, false) != ExitDebt || !strings.Contains(res[0].Err.Error(), "burst reap") {
				t.Errorf("exit %d: %v", ExitCode(res, false), res[0].Err)
			}
			f.Fail = nil
			if rep, err := l.engine.Reap(t.Context(), reapOptions()); err != nil || rep.ExitCode() != 0 {
				t.Errorf("%+v %v", rep, err)
			}
			if res = l.wave(t.Context(), 1, nil); ExitCode(res, false) != ExitOK {
				t.Errorf("the slot is still lost: %v", res[0].Err)
			}
		})
	})
}

// TestFailedCreateOperationHandsOver: the cloud says after the create that it
// failed. Polling on is useless, so a new lease must start at once.
func TestFailedCreateOperationHandsOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &failedOnce{Fake: providertest.NewFake("a")}
		l := newLab(t, profile("one", f))
		start := time.Now()
		res := l.wave(t.Context(), 1, nil)
		if ExitCode(res, false) != ExitOK || f.Calls("create") != 2 || time.Since(start) > 30*time.Second || len(f.IDs()) != 0 {
			t.Errorf("exit %d, %d creates after %s, left %v", ExitCode(res, false), f.Calls("create"), time.Since(start), f.IDs())
		}
	})
}

// failedOnce reports the first create operation as failed for good. The sandbox has
// an answer of its own, for whoever asks without the operation.
type failedOnce struct{ *providertest.Fake }

func (f *failedOnce) Create(ctx context.Context, spec provider.Spec) (provider.Observation, error) {
	obs, err := f.Fake.Create(ctx, spec)
	obs.Ref.CreateOp = "op-" + obs.Ref.ID
	return obs, err
}

func (f *failedOnce) Inspect(ctx context.Context, ref provider.Ref) (provider.Observation, error) {
	if ref.CreateOp == "op-vm0001" {
		return provider.Observation{Ref: ref, Phase: provider.PhaseFailed}, &provider.Fault{Kind: provider.FaultCapacity, Effect: provider.EffectRejected, Op: "create", Code: "no_capacity"}
	}
	return f.Fake.Inspect(ctx, ref)
}

// TestLostCreateNeedsAProof: the reply of a create is lost. The list then shows a
// row with the right lease label, but not the proof that burst signed.
func TestLostCreateNeedsAProof(t *testing.T) {
	for name, spoil := range map[string]func(*provider.Sandbox){
		"no owner":      func(sb *provider.Sandbox) { sb.Owner = provider.Owner{} },
		"bad proof":     func(sb *provider.Sandbox) { sb.Owner.Sig = strings.Repeat("A", 43) },
		"other expiry":  func(sb *provider.Sandbox) { sb.Owner.Expires = sb.Owner.Expires.Add(time.Hour) },
		"other account": func(sb *provider.Sandbox) { sb.Owner.AccountID = "b" },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				f.DropCreateReply = func(int) bool { return true }
				f.OnCall = func(op string, _ provider.Ref) {
					if op == "list" {
						f.Edit("vm0001", spoil)
					}
				}
				l := newLab(t, profile("one", f))
				res := l.wave(t.Context(), 1, nil)
				if ls := res[0].Lease; f.Calls("delete") != 0 || ls.RemoteID != "" || ls.Phase != lease.Creating || ExitCode(res, false) != ExitDebt || f.Calls("create") != 1 {
					t.Errorf("%d deletes, exit %d, %+v", f.Calls("delete"), ExitCode(res, false), ls)
				}
			})
		})
	}
}

// TestCancelStopsTheNextStep leaves the marker during each step before the job. Only
// the delete may follow, after one look at whose the sandbox is.
func TestCancelStopsTheNextStep(t *testing.T) {
	for _, during := range []string{"preflight", "create", "inspect", "probe", "put", "unpack", "start"} {
		for _, whole := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/wave=%v", during, whole), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := providertest.NewFake("a")
					f.BootPolls = 3
					l := newLab(t, profile("one", f))
					hit, looks, later := false, 0, []string{}
					see := func(step string) {
						if hit && step == "inspect" && f.Calls("delete") == 0 {
							looks++
						} else if hit && step != "delete" && step != "list" {
							later = append(later, step)
						}
						if step != during || hit {
							return
						}
						hit = true
						if whole {
							if err := l.store.CancelWave(l.src.Wave); err != nil {
								t.Error(err)
							}
						} else if leases, _ := l.store.List(); len(leases) == 1 {
							l.store.RequestCancel(leases[0].ID)
						} else {
							l.store.CancelWave(l.src.Wave) // no lease yet
						}
					}
					var g *providertest.ScriptedGuest
					f.NewGuest = scripted(func(_ string, made *providertest.ScriptedGuest) {
						g = made
						g.Duration = time.Hour
						g.Steps = func(step string) error { see(step); return nil }
					})
					f.OnCall = func(op string, _ provider.Ref) {
						if op != "exec" {
							see(op)
						}
					}
					res := l.wave(t.Context(), 1, nil)
					if !hit || res[0].Lease.Outcome != lease.OutcomeCanceled || len(f.IDs()) != 0 || res[0].Debt() {
						t.Errorf("%+v left %v", res[0].Lease, f.IDs())
					}
					if want := f.Calls("delete"); looks != want {
						t.Errorf("%d looks for %d deletes", looks, want)
					}
					if during == "start" { // too late to stop the start, so the job is stopped
						if !slices.Equal(later, []string{"stop"}) {
							t.Errorf("after the cancel: %v", later)
						}
					} else if len(later) != 0 || g != nil && g.Starts() != 0 || f.Calls("create") > 1 {
						t.Errorf("after the cancel: %v", later)
					}
				})
			})
		}
	}
}

func TestWaveCancelReachesQueuedTasks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		f.NewGuest = scripted(func(_ string, g *providertest.ScriptedGuest) { g.Duration = time.Hour })
		p := profile("one", f)
		p.Account.MaxLive = 2
		l := newLab(t, p)
		time.AfterFunc(30*time.Second, func() { l.store.CancelWave(l.src.Wave) })
		start := time.Now()
		res := l.wave(t.Context(), 10, nil)
		for _, r := range res {
			if r.Lease.Outcome != lease.OutcomeCanceled {
				t.Fatalf("%+v", r.Lease)
			}
		}
		if f.Calls("create") != 2 || len(f.IDs()) != 0 || time.Since(start) > 2*time.Minute {
			t.Errorf("%d creates, left %v after %s", f.Calls("create"), f.IDs(), time.Since(start))
		}
	})
}

// TestDeadlinesOfTheCloudAreKept lets one call per stage answer with a long
// Retry-After. The next call of any kind but the cleanup must come after it.
func TestDeadlinesOfTheCloudAreKept(t *testing.T) {
	const pause = 90 * time.Second // longer than every wait of burst itself
	for _, stage := range []string{"inspect", "put", "exec"} {
		for _, absolute := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/absolute=%v", stage, absolute), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := providertest.NewFake("a")
					f.NewGuest = scripted(func(_ string, g *providertest.ScriptedGuest) { g.Duration = 5 * time.Minute })
					var until time.Time
					f.Fail = func(op string, n int) error {
						if !until.IsZero() && time.Now().Before(until) && op != "delete" {
							t.Errorf("%s %s before the deadline", op, time.Until(until))
						}
						if want := map[string]int{"inspect": 1, "put": 2, "exec": 6}[stage]; op != stage || n != want {
							return nil
						}
						until = time.Now().Add(pause)
						if absolute {
							return &provider.Fault{Kind: provider.FaultRateLimited, Effect: provider.EffectRejected, RetryAt: until}
						}
						return &provider.Fault{Kind: provider.FaultRateLimited, Effect: provider.EffectRejected, RetryAfter: pause}
					}
					l := newLab(t, profile("one", f))
					if res := l.wave(t.Context(), 1, nil); ExitCode(res, false) != ExitOK || until.IsZero() || f.Calls("create") != 1 {
						t.Errorf("exit %d, %d creates, %v", ExitCode(res, false), f.Calls("create"), res[0].Err)
					}
					l.store.UpdateAccount(t.Context(), f.Key, func(a *lease.Account) error {
						if got := a.Cooldowns[lease.AccountLane]; got.Before(until.Add(-time.Second)) {
							t.Errorf("the gate heard nothing: cooldown until %s, want %s", got, until)
						}
						return nil
					})
				})
			})
		}
	}
}

func TestCancelDuringALongPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		f.NewGuest = scripted(func(_ string, g *providertest.ScriptedGuest) { g.Duration = time.Hour })
		f.Fail = func(op string, n int) error {
			if op == "exec" && n >= 5 {
				return &provider.Fault{Kind: provider.FaultRateLimited, RetryAfter: 20 * time.Minute}
			}
			return nil
		}
		l := newLab(t, profile("one", f))
		start := time.Now()
		time.AfterFunc(time.Minute, func() { l.store.RequestCancel(l.only().ID) })
		res := l.wave(t.Context(), 1, nil)
		if res[0].Lease.Outcome != lease.OutcomeCanceled || len(f.IDs()) != 0 || time.Since(start) > 2*time.Minute {
			t.Errorf("%+v after %s", res[0].Lease, time.Since(start))
		}
	})
}

func TestPrintable(t *testing.T) {
	if got := Printable("a\x1b[2Jb\u202ec\r\n\td\xff"); got != "a[2Jbc\n\td?" {
		t.Errorf("%q", got)
	}
}

func TestPosturesNeverMix(t *testing.T) {
	agent, login, plain := providertest.NewFake("a"), providertest.NewFake("b"), providertest.NewFake("c")
	agent.T.Posture, login.T.Posture = provider.PostureAgentProxy, provider.PostureAgentLogin
	l := newLab(t, profile("agent", agent), profile("agent2", agent), profile("login", login), profile("plain", plain))
	for i, tt := range []struct {
		names []string
		ttl   time.Duration
		want  string
		why   string
	}{
		{nil, time.Hour, "plain", ""}, {nil, 13 * time.Hour, "plain", ""}, {[]string{"agent2", "agent"}, 12 * time.Hour, "agent2 agent", ""},
		{[]string{"agent"}, 12*time.Hour + 1, "", "12h0m0s"}, {[]string{"plain", "agent"}, time.Hour, "", "postures"}, {[]string{"agent", "plain"}, time.Hour, "", "postures"},
		{[]string{"login", "agent"}, time.Hour, "", "postures"}, {[]string{"plain", "agent"}, 48 * time.Hour, "", "postures"},
	} {
		got, err := l.engine.Check(tt.names, tt.ttl, 1)
		if strings.Join(got.Profiles, " ") != tt.want || (err == nil) != (tt.want != "") || err != nil && !strings.Contains(err.Error(), tt.why) {
			t.Errorf("%d: %+v %v", i, got, err)
		}
	}
	if res := l.wave(t.Context(), 1, nil); res[0].Lease.Profile != "plain" || res[0].Lease.Posture != provider.PostureStrict || agent.Calls("preflight")+login.Calls("preflight") != 0 {
		t.Errorf("%+v", res[0].Lease)
	}
	l.restart(profile("agent", agent))
	if _, err := l.engine.Check(nil, time.Hour, 1); err == nil || !strings.Contains(err.Error(), "--profile agent") {
		t.Errorf("an agent profile stands in for a strict one: %v", err)
	}
	w := WaveSpec{Source: l.src, Tasks: []Task{task("true")}, Profiles: []string{"agent"}, Size: provider.SizeSmall, TTL: time.Hour, RetryAfterStart: true}
	if _, err := l.engine.Wave(t.Context(), w); err == nil || agent.Calls("create") != 0 {
		t.Errorf("agent work can be paid for twice: %v", err)
	}
}

// TestALostCreateStaysADebt: the reply of the create is lost, and the list doesn't show the sandbox
// for a while. Two empty looks prove nothing, so nobody tries again and the slot stays taken.
func TestALostCreateStaysADebt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFoggy()
		f.DropCreateReply = func(int) bool { return true }
		f.hidden["vm0001"] = true
		p := profile("one", f)
		p.Account.MaxLive = 1
		l := newLab(t, p)
		res := l.wave(t.Context(), 1, func(w *WaveSpec) { w.MaxAttempts = 5 })
		if ls := l.only(); ls.Phase != lease.Creating || !ls.Debt() || ls.Outcome != lease.OutcomeInfraFailed || ExitCode(res, false) != ExitDebt || f.Calls("create") != 1 || provider.AsFault(res[0].Err).Code != "unresolved_create" {
			t.Errorf("%d creates, exit %d, %+v %v", f.Calls("create"), ExitCode(res, false), ls, res[0].Err)
		}
		if again := l.wave(t.Context(), 1, nil); ExitCode(again, false) != ExitDebt || f.Calls("create") != 1 {
			t.Errorf("the slot is free again: %d creates, %+v", f.Calls("create"), again[0].Lease)
		}
		delete(f.hidden, "vm0001") // the list has caught up
		if rep, err := l.engine.Reap(t.Context(), reapOptions()); err != nil || rep.ExitCode() != ExitOK || len(f.IDs()) != 0 || l.only().Phase != lease.Deleted {
			t.Errorf("%v, left %v, %+v %v", reasons(rep), f.IDs(), l.only(), err)
		}
	})
}

// TestEachResultComesAsItsJobEnds: a caller acts on one result while the other sandboxes still run.
func TestEachResultComesAsItsJobEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		f.NewGuest = scripted(func(id string, g *providertest.ScriptedGuest) {
			n := 0
			fmt.Sscanf(id, "vm%d", &n)
			g.Duration = time.Duration(n) * 3 * time.Minute
		})
		l := newLab(t, profile("one", f))
		var mu sync.Mutex
		var order []int
		start := time.Now()
		res := l.wave(t.Context(), 3, func(w *WaveSpec) {
			w.OnResult = func(r Result) {
				mu.Lock()
				defer mu.Unlock()
				order = append(order, r.Index)
				if held, free, err := l.store.TryAcquire(r.Lease.ID); err != nil || !free {
					t.Errorf("the lease of job %d is still held: %v", r.Index, err)
				} else {
					held.Release(t.Context())
				}
				if left := 3 - len(order); r.Lease.Phase != lease.Deleted || r.Lease.Outcome != lease.OutcomeOK || len(f.IDs()) != left || time.Since(start) > time.Duration(len(order))*3*time.Minute+time.Minute {
					t.Errorf("result %d after %s, sandboxes %v, %+v", len(order), time.Since(start), f.IDs(), r.Lease)
				}
			}
		})
		slices.Sort(order)
		if !slices.Equal(order, []int{0, 1, 2}) || res[0].Index != 0 || res[2].Index != 2 {
			t.Errorf("results of %v", order)
		}
	})
	t.Run("a retry gives one", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := providertest.NewFake("a")
			f.Fail = func(op string, n int) error {
				if op == "create" && n == 1 {
					return fault(provider.FaultCapacity, provider.EffectRejected)
				}
				return nil
			}
			n := 0
			newLab(t, profile("one", f)).wave(t.Context(), 1, func(w *WaveSpec) { w.OnResult = func(Result) { n++ } })
			if n != 1 || f.Calls("create") != 2 {
				t.Errorf("%d results after %d creates", n, f.Calls("create"))
			}
		})
	})
}

// TestALargeWaveIsKindToEverybody: fifty jobs end at once. Only some of them bring their work home at
// the same time, and while they are quiet their polls fit the rate limit of a cloud.
func TestALargeWaveIsKindToEverybody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		var polls, busy, peak atomic.Int32
		f.NewGuest = scripted(func(_ string, g *providertest.ScriptedGuest) {
			g.Duration = 20 * time.Minute
			g.Steps = func(step string) error {
				switch step {
				case "poll":
					polls.Add(1)
				case "export":
					now := busy.Add(1)
					for old := peak.Load(); now > old && !peak.CompareAndSwap(old, now); old = peak.Load() {
					}
					time.Sleep(3 * time.Second)
					busy.Add(-1)
				}
				return nil
			}
		})
		l := newLab(t, profile("one", f))
		tasks := make([]Task, 50)
		for i := range tasks {
			tasks[i] = task("true")
			tasks[i].Reports = []string{"out"}
			tasks[i].NoPatch = true
			tasks[i].Job.Timeout = 30 * time.Minute
		}
		res := l.wave(t.Context(), 0, func(w *WaveSpec) { w.Tasks, w.TTL = tasks, time.Hour })
		if ExitCode(res, false) != ExitOK || len(f.IDs()) != 0 || peak.Load() != 4 {
			t.Errorf("exit %d, left %v, %d downloads at once", ExitCode(res, false), f.IDs(), peak.Load())
		}
		if n := polls.Load(); n > 50*20*60/15*5/4 || n < 50*20*60/15/2 {
			t.Errorf("%d polls in 20 minutes", n)
		}
	})
	for parallel, want := range map[int]time.Duration{0: briefLull, 1: briefLull, 10: briefLull, 15: 7500 * time.Millisecond, 20: 10 * time.Second, 30: longLull, 50: longLull} {
		if got := lullOf(parallel); got != want {
			t.Errorf("%d at once: %s, want %s", parallel, got, want)
		}
	}
}

func TestACancelWinsOverAFreeSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := newLab(t, profile("one", providertest.NewFake("a")))
		held, p, err := l.engine.gate.place(t.Context(), l.engine.profiles, lease.Lease{Pool: l.pool, Wave: l.src.Wave}, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		defer held.Release(t.Context())
		r, free := newRun(l.engine, held, p, l.src), make(chan struct{}, 1)
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		for range 50 { // a select picks one of two ready cases at random
			if err := r.turn(canceled, free); err == nil || len(free) != 0 {
				t.Fatalf("took a slot after the cancel: %v, %d taken", err, len(free))
			}
		}
		for range 50 { // the slot and the cancel come at the same moment
			free <- struct{}{}
			ctx, cancel := context.WithCancel(t.Context())
			got := make(chan error)
			go func() { got <- r.turn(ctx, free) }()
			synctest.Wait()
			cancel()
			<-free
			if err := <-got; err == nil || len(free) != 0 {
				t.Fatalf("took a slot together with the cancel: %v, %d taken", err, len(free))
			}
		}
		l.store.RequestCancel(held.Lease().ID)
		if err := r.turn(t.Context(), free); !errors.Is(err, errCanceled) || len(free) != 0 {
			t.Errorf("the marker of a cancel: %v, %d taken", err, len(free))
		}

		// The job has ended, so its work still comes home. The cancel comes while it waits in the queue.
		r.enter(stagePreparing)
		r.enter(stageStarting)
		r.enter(stageCollecting)
		free <- struct{}{}
		time.AfterFunc(10*time.Second, func() { <-free })
		ctx, stop := context.WithCancel(t.Context())
		time.AfterFunc(5*time.Second, stop)
		done, start := 0, time.Now()
		err = r.save(ctx, free, time.Hour, func(ctx context.Context) error { done++; return ctx.Err() })
		if err != nil || done != 1 || len(free) != 0 || time.Since(start) != 10*time.Second {
			t.Errorf("%v after %s, %d times, %d slots taken", err, time.Since(start), done, len(free))
		}
		free <- struct{}{} // and this one never comes back
		start = time.Now()
		if err := r.save(t.Context(), free, 7*time.Second, func(context.Context) error { done++; return nil }); err == nil || done != 1 || time.Since(start) != 7*time.Second {
			t.Errorf("%v after %s", err, time.Since(start))
		}
	})
}

// TestAnAgentSandboxWithALoginGetsNoSource: the scan comes before the upload, and it closes the lane.
func TestAnAgentSandboxWithALoginGetsNoSource(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		f.T.Posture = provider.PostureAgentProxy
		f.NewGuest = scripted(func(_ string, g *providertest.ScriptedGuest) { g.Login = ".npmrc" })
		l := newLab(t, profile("one", f))
		res := l.wave(t.Context(), 5, func(w *WaveSpec) { w.Profiles, w.Parallel = []string{"one"}, 1 })
		if ExitCode(res, false) != ExitInfra || f.Calls("put") != 0 || f.Calls("create") != 1 || len(f.IDs()) != 0 {
			t.Errorf("exit %d, %d creates, %d uploads, left %v", ExitCode(res, false), f.Calls("create"), f.Calls("put"), f.IDs())
		}
	})
}

// TestEachDeclaredSecretIsInTheSandbox: one placeholder is no login for the other secrets of a profile.
func TestEachDeclaredSecretIsInTheSandbox(t *testing.T) {
	for names, want := range map[string]int{"ANTHROPIC_API_KEY": ExitOK, "ANTHROPIC_API_KEY GH_TOKEN": ExitInfra, "GH_TOKEN": ExitInfra} {
		t.Run(names, func(t *testing.T) {
			t.Parallel()
			f := agentFake(t)
			f.T.Secrets = strings.Fields(names)
			l := newDiskLab(t, profile("one", f))
			l.realSource()
			res := l.wave(t.Context(), 0, func(w *WaveSpec) { w.Tasks, w.Profiles = []Task{task("true")}, []string{"one"} })
			if ls := res[0].Lease; ExitCode(res, false) != want || (f.Calls("put") > 0) != (want == ExitOK) || strings.Contains(ls.Detail, "agent_auth_missing") != (want != ExitOK) || len(f.IDs()) != 0 {
				t.Errorf("exit %d, %d uploads, left %v, %+v", ExitCode(res, false), f.Calls("put"), f.IDs(), ls)
			}
		})
	}
}

func TestAPatchOfAnAgentMayHoldNoToken(t *testing.T) {
	token := "ghp_" + strings.Repeat("aB3x", 9)
	for posture, want := range map[provider.Posture]lease.Outcome{provider.PostureStrict: lease.OutcomeOK, provider.PostureAgentProxy: lease.OutcomePatchRejected} {
		t.Run(string(want), func(t *testing.T) {
			t.Parallel()
			f := agentFake(t)
			f.T.Posture = posture
			l := newDiskLab(t, profile("one", f))
			l.realSource()
			l.engine.patchDir = filepath.Join(t.TempDir(), "patches")
			res := l.wave(t.Context(), 0, func(w *WaveSpec) {
				w.Tasks, w.Profiles = []Task{task("echo '" + token + "' >> a.txt")}, []string{"one"}
			})
			ls := res[0].Lease
			_, quarantine := os.Stat(filepath.Join(l.engine.patchDir, ls.ID+".rejected.quarantine"))
			if ls.Outcome != want || (quarantine == nil) != (posture != provider.PostureStrict) || len(f.IDs()) != 0 {
				t.Errorf("%+v, quarantine %v", ls, quarantine)
			}
			v, err := patch.LoadVerdict(t.Context(), l.store.Path(ls.ID, "verdict.json"))
			if raw := fmt.Sprintf("%+v", v); err != nil || strings.Contains(raw, "secret:") != (posture != provider.PostureStrict) || strings.Contains(raw, token) {
				t.Errorf("%+v %v", v, err)
			}
		})
	}
}

// loginFake is a cloud whose sandboxes hold the subscription of a person.
func loginFake(t *testing.T, more ...string) *providertest.Fake {
	f := providertest.NewFake("acct")
	f.T.Posture = provider.PostureAgentLogin
	f.NewGuest = func(string) providertest.Guest {
		g := providertest.NewShellGuest(t)
		g.Env = append([]string{"CLAUDE_CODE_OAUTH_TOKEN=" + providertest.AgentToken}, more...)
		return g
	}
	return f
}

// TestALoginStaysInTheSandbox: an agent can print its own login or write it into the tree.
func TestALoginStaysInTheSandbox(t *testing.T) {
	t.Parallel()
	f := loginFake(t)
	l := newDiskLab(t, profile("one", f))
	l.realSource()
	l.engine.patchDir = filepath.Join(t.TempDir(), "patches")
	ls := l.wave(t.Context(), 0, func(w *WaveSpec) {
		w.Profiles = []string{"one"}
		w.Tasks = []Task{task(`printf 'a\nlogin %s' "${CLAUDE_CODE_OAUTH_TOKEN%syn*}"; sleep 2; printf '%s x\nb' "syn${CLAUDE_CODE_OAUTH_TOKEN#*syn}"; echo "$CLAUDE_CODE_OAUTH_TOKEN" >> a.txt`)}
	})[0].Lease
	const want = "a\n[redacted: anthropic_key]\nb"
	log, _ := os.ReadFile(l.store.Path(ls.ID, "out.log"))
	live := ""
	for _, e := range l.log("log") {
		live += e.Text
	}
	if string(log) != want || live != want {
		t.Errorf("log %q, live %q", log, live)
	}
	v, err := patch.LoadVerdict(t.Context(), l.store.Path(ls.ID, "verdict.json"))
	_, quarantine := os.Stat(filepath.Join(l.engine.patchDir, ls.ID+".rejected.quarantine"))
	if raw := fmt.Sprintf("%+v", v); ls.Outcome != lease.OutcomePatchRejected || err != nil || quarantine != nil || !strings.Contains(raw, "secret:anthropic_key") || strings.Contains(raw, providertest.AgentToken) || len(f.IDs()) != 0 {
		t.Errorf("%+v %v %v, quarantine %v", ls, v, err, quarantine)
	}
}

// TestAQuietPollEndsNoLine: a part of a line waits for its rest, however often nothing new comes.
func TestAQuietPollEndsNoLine(t *testing.T) {
	t.Parallel()
	f := loginFake(t)
	l := newDiskLab(t, profile("one", f))
	l.realSource()
	ls := l.wave(t.Context(), 0, func(w *WaveSpec) {
		w.Profiles = []string{"one"}
		w.Tasks = []Task{task(`echo a; head -c 70000 /dev/zero | tr '\0' x; sleep 4; echo y; printf 'gr\303'; sleep 4; printf '\266\303\237e\nlast'`)}
	})[0].Lease
	var live []string
	for _, e := range l.log("log") {
		live = append(live, e.Text)
	}
	for i, text := range live {
		if !strings.HasSuffix(text, "\n") && i != len(live)-1 {
			t.Errorf("event %d ends inside a line: %q", i, text)
		}
	}
	const want = "a\n[redacted: oversized line]\ngr\u00f6\u00dfe\nlast"
	if log, _ := os.ReadFile(l.store.Path(ls.ID, "out.log")); string(log) != want || strings.Join(live, "") != want {
		t.Errorf("log %q, live %q", log, live)
	}
}

// TestALogThatGoesOnHidesALogin: after a crash the file can end anywhere, also right before a token.
func TestALogThatGoesOnHidesALogin(t *testing.T) {
	text := "a\nlogin " + providertest.AgentToken + " x\nb\nc " + providertest.AgentToken + "\nlast"
	const want = "a\n[redacted: anthropic_key]\nb\n[redacted: anthropic_key]\nlast"
	store := newDiskLab(t).store
	for cut := range len(text) {
		path := store.Path(fmt.Sprintf("log-%d", cut))
		first, err := openLog(store.Disk(), path, provider.PostureAgentLogin)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := first.write([]byte(text[:cut])); err != nil {
			t.Fatal(err)
		}
		first.file.Close() // no flush, as after kill -9
		next, err := openLog(store.Disk(), path, provider.PostureAgentLogin)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := next.write([]byte(text[next.read:])); err != nil {
			t.Fatal(err)
		}
		if _, err := next.flush(); err != nil {
			t.Fatal(err)
		}
		next.file.Close()
		if raw, _ := os.ReadFile(path); string(raw) != want {
			t.Fatalf("cut at %d: %q", cut, raw)
		}
	}
}

// TestASandboxWithoutItsLoginGetsNoSource: the cloud can strip a login, and a paid key can take its place.
func TestASandboxWithoutItsLoginGetsNoSource(t *testing.T) {
	for name, tt := range map[string]struct {
		env     []string
		secrets []string
		want    string
	}{
		"a paid key":      {[]string{"ANTHROPIC_API_KEY=sk-ant-" + "api03-x"}, nil, "raw_api_key"},
		"GitHub":          {[]string{"GH_TOKEN=gho_" + strings.Repeat("aB3x", 9)}, nil, "cloud_token_in_env"},
		"GitHub, allowed": {[]string{"GH_TOKEN=gho_" + strings.Repeat("aB3x", 9)}, []string{provider.SecretGitHub}, ""},
		"no login":        {[]string{"CLAUDE_CODE_OAUTH_TOKEN="}, nil, "agent_auth_missing"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := loginFake(t, tt.env...)
			f.T.Secrets = tt.secrets
			l := newDiskLab(t, profile("one", f))
			l.realSource()
			res := l.wave(t.Context(), 0, func(w *WaveSpec) { w.Tasks, w.Profiles = []Task{task("true")}, []string{"one"} })
			if ls := res[0].Lease; (ls.Outcome == lease.OutcomeOK) != (tt.want == "") || !strings.Contains(ls.Detail, tt.want) || (f.Calls("put") > 0) != (tt.want == "") || len(f.IDs()) != 0 {
				t.Errorf("%d uploads, left %v, %+v", f.Calls("put"), f.IDs(), ls)
			}
		})
	}
}

// TestThePortTokenStaysInTheSandbox: each Boat sandbox has one, a strict one too, and a job can find it.
func TestThePortTokenStaysInTheSandbox(t *testing.T) {
	const token = "boat_tok_synthetic_123456"
	t.Parallel()
	f := shellFake(t)
	l := newDiskLab(t, profile("one", f))
	l.realSource()
	l.engine.patchDir = filepath.Join(t.TempDir(), "patches")
	ls := l.wave(t.Context(), 0, func(w *WaveSpec) {
		w.Tasks = []Task{task(`printf 'a\nexport %s="boat_tok_' ASCII_TOKEN; sleep 2; printf 'synthetic_123456"\nb'; echo 'ASCII_TOKEN=` + token + `' >> a.txt`)}
	})[0].Lease
	const want = "a\nexport ASCII_TOKEN=\"[redacted]\"\nb"
	log, _ := os.ReadFile(l.store.Path(ls.ID, "out.log"))
	live := ""
	for _, e := range l.log("log") {
		live += e.Text
	}
	if string(log) != want || live != want {
		t.Errorf("log %q, live %q", log, live)
	}
	v, err := patch.LoadVerdict(t.Context(), l.store.Path(ls.ID, "verdict.json"))
	if raw := fmt.Sprintf("%+v", v); ls.Outcome != lease.OutcomePatchRejected || err != nil || !strings.Contains(raw, "secret:ascii_token") || strings.Contains(raw, token) {
		t.Errorf("%+v %v %v", ls, v, err)
	}
}

// TestEachFormOfThePortTokenStaysInTheSandbox: two assignments can share a word, and base64 can start with
// any of its letters.
func TestEachFormOfThePortTokenStaysInTheSandbox(t *testing.T) {
	for _, value := range []string{`"/abC123synthetic+xy="`, `'+abC123synthetic/xy='`, `/abC123synthetic+xy=`} {
		t.Run(value, func(t *testing.T) {
			t.Parallel()
			f := shellFake(t)
			l := newDiskLab(t, profile("one", f))
			l.realSource()
			l.engine.patchDir = filepath.Join(t.TempDir(), "patches")
			ls := l.wave(t.Context(), 0, func(w *WaveSpec) {
				w.Tasks = []Task{task(strings.ReplaceAll("cat >> a.txt <<'E'\n@"+value+"\nE\ncat <<'E'\n@old;@"+value+"\nE", "@", "ASCII_TOKEN="))} // burst has to export this file
			})[0].Lease
			log, _ := os.ReadFile(l.store.Path(ls.ID, "out.log"))
			if text := string(log); strings.Contains(text, "synthetic") || strings.Contains(text, "old") || strings.Count(text, "[redacted]") != 2 {
				t.Errorf("log %q", text)
			}
			v, err := patch.LoadVerdict(t.Context(), l.store.Path(ls.ID, "verdict.json"))
			if raw := fmt.Sprintf("%+v", v); ls.Outcome != lease.OutcomePatchRejected || ls.Verdict != patch.Reject || err != nil || !strings.Contains(raw, "secret:ascii_token") || strings.Contains(raw, "synthetic") {
				t.Errorf("%+v %v %v", ls, v, err)
			}
		})
	}
}

// TestABrokenReviewHidesNoToken: the placeholder of the proxy counts like a key, and the verdict needs
// no review that works.
func TestABrokenReviewHidesNoToken(t *testing.T) {
	placeholder := "bxds_" + strings.Repeat("aB3x", 6)
	for _, broken := range []bool{false, true} {
		t.Run(fmt.Sprintf("broken=%v", broken), func(t *testing.T) {
			t.Parallel()
			f := agentFake(t)
			l := newDiskLab(t, profile("one", f))
			l.realSource()
			l.engine.patchDir = filepath.Join(t.TempDir(), "patches")
			f.OnCall = func(op string, _ provider.Ref) {
				if op == "delete" && broken { // after the work, before the review
					os.Rename(source.ObjectsPath(l.src.Dir), source.ObjectsPath(l.src.Dir)+".away")
				}
			}
			ls := l.wave(t.Context(), 0, func(w *WaveSpec) {
				w.Tasks, w.Profiles = []Task{task(`echo "$ANTHROPIC_API_KEY" >> a.txt`)}, []string{"one"}
			})[0].Lease
			if _, err := os.Stat(filepath.Join(l.engine.patchDir, ls.ID+".rejected.quarantine")); err != nil || ls.Outcome != lease.OutcomePatchRejected || ls.Verdict != patch.Reject || ls.Unreviewed {
				t.Errorf("%+v %v", ls, err)
			}
			v, err := patch.LoadVerdict(t.Context(), l.store.Path(ls.ID, "verdict.json"))
			if raw := fmt.Sprintf("%+v", v); err != nil || !strings.Contains(raw, "secret:proxy_placeholder") || strings.Contains(raw, placeholder) || v.SHA256 != ls.PatchSHA || v.Bytes != ls.PatchBytes {
				t.Errorf("%+v %v", v, err)
			}
		})
	}
}

// TestNoAcceptedPlaceholderIsCleanInAPatch: the scan of a sandbox and the scan of a patch have a grammar
// each. What the first one takes for a login, the second one has to find.
func TestNoAcceptedPlaceholderIsCleanInAPatch(t *testing.T) {
	for value, login := range map[string]bool{
		"bxds_": false, "bxds_abc": false, "bxds_1234567": false, "bxds_abc.defgh": false, "bxds_1234567é": false,
		"bxds_12345678": true, "bxds_--__--__": true, "bxds_12345678.x": true, "bxds_" + strings.Repeat("aB3x", 6): true,
	} {
		t.Run(value, func(t *testing.T) {
			t.Parallel()
			vm := providertest.NewShellGuest(t)
			vm.Env = []string{"ANTHROPIC_API_KEY=" + value}
			err := guest.New(func(ctx context.Context, script string, limit time.Duration) (provider.ExecResult, error) {
				return vm.Exec(ctx, provider.Command{CallID: "scan", Script: script, Timeout: limit})
			}, vm.WorkDir(), "").AgentScan(t.Context(), provider.PostureAgentProxy, nil)
			if (err == nil) != login || err != nil && !strings.Contains(err.Error(), "agent_auth_missing") {
				t.Errorf("the sandbox: %v", err)
			}
			file := filepath.Join(t.TempDir(), "p.patch")
			os.WriteFile(file, []byte("+"+value+"\n"), 0o600)
			if rule, hit, err := source.FileHoldsToken(t.Context(), file); hit != login || hit && rule != "proxy_placeholder" || err != nil {
				t.Errorf("the patch: %q %v", rule, err)
			}
		})
	}
}

// TestAGuestNamesNoLimitOfItsOwn: the sandbox says how large its report is, and that number must not
// become the limit of the download.
func TestAGuestNamesNoLimitOfItsOwn(t *testing.T) {
	for _, tt := range []struct {
		says, limit int64
		gets        int
	}{{1 << 20, 1 << 20, 1}, {1<<20 + 1, 1 << 20, 0}, {1 << 40, 0, 0}, {1 << 40, 1 << 50, 0}, {-1, 1 << 20, 0}} {
		t.Run(fmt.Sprintf("%d of %d", tt.says, tt.limit), func(t *testing.T) {
			t.Parallel()
			f := providertest.NewFake("a")
			f.NewGuest = scripted(func(_ string, g *providertest.ScriptedGuest) { g.Report = tt.says })
			f.Fail = func(op string, _ int) error {
				if op == "get" {
					return fault(provider.FaultTerminal, provider.EffectRejected)
				}
				return nil
			}
			l := newDiskLab(t, profile("one", f))
			ls := l.wave(t.Context(), 1, func(w *WaveSpec) { w.Tasks[0].Reports, w.Tasks[0].MaxReport = []string{"out"}, tt.limit })[0].Lease
			said := l.log("warning")
			if f.Calls("get") != tt.gets || ls.Report || ls.Phase != lease.Deleted || len(said) != 1 || strings.Contains(said[0].Text, "larger than") != (tt.gets == 0) {
				t.Errorf("%+v: %d downloads, %+v, %+v", tt, f.Calls("get"), said, ls)
			}
		})
	}
}

// TestAReviewWaitsForItsTurn: the sandbox is gone by then, so the wait costs nothing, and the lease
// gets its verdict before the slot goes to the next one.
func TestAReviewWaitsForItsTurn(t *testing.T) {
	f := shellFake(t)
	l := newDiskLab(t, profile("one", f))
	l.realSource()
	dead := l.collected(task("echo two >> a.txt"))
	held, _, err := l.store.TryAcquire(dead.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Release(t.Context())
	r := newRun(l.engine, held, l.engine.profiles[0], l.src)
	r.state, r.claim, r.turns.review = resumed(dead), ours, make(chan struct{}, reviewsAtOnce)
	for range 2 {
		r.turns.review <- struct{}{}
	}
	done := make(chan struct{})
	go func() { r.finish(t.Context()); close(done) }()
	for len(f.IDs()) != 0 {
		time.Sleep(5 * time.Millisecond)
	}
	select {
	case <-done:
		t.Fatal("a third review at once")
	case <-time.After(300 * time.Millisecond):
	}
	if len(l.log("finished")) != 0 {
		t.Error("the end came before the review")
	}
	<-r.turns.review
	<-done
	if ls := held.Lease(); ls.Outcome != lease.OutcomeOK || ls.Verdict != patch.Clean || len(r.turns.review) != 1 {
		t.Errorf("%d slots taken, %+v", len(r.turns.review), ls)
	}
}

func TestEveryJobIsListedBeforeTheFirstCreate(t *testing.T) {
	t.Parallel()
	f := providertest.NewFake("acct")
	f.NewGuest = scripted(func(string, *providertest.ScriptedGuest) {})
	l := newDiskLab(t, profile("one", f))
	var once sync.Once
	f.OnCall = func(op string, _ provider.Ref) {
		if op != "create" {
			return
		}
		once.Do(func() {
			r, err := l.store.Jobs("w1")
			if err != nil || len(r.Jobs) != 50 || r.Jobs[49] != (lease.Job{Index: 49, Name: "t49 [31m x", TimeoutNS: int64(10 * time.Minute)}) || r.Parallel != 10 || !slices.Equal(r.Profiles, []string{"one"}) {
				t.Errorf("at the first create: %+v %v", r, err)
			}
		})
	}
	l.wave(t.Context(), 50, func(w *WaveSpec) {
		w.Parallel = 10
		w.Tasks[49].Name = "t49 \x1b[31m\n x"
		for i := range w.Tasks {
			w.Tasks[i].Job.Command = "canary-command"
			w.Tasks[i].Job.Env = []guest.EnvVar{{Key: "CANARY", Value: "canary-value"}}
		}
	})
	raw, err := os.ReadFile(filepath.Join(l.src.Dir, "jobs.json"))
	if err != nil || strings.Contains(strings.ToLower(string(raw)), "canary") {
		t.Errorf("the list tells more than names: %v\n%s", err, raw)
	}
	leases, err := l.store.List()
	if err != nil {
		t.Fatal(err)
	}
	seen := map[int]bool{}
	for _, x := range leases {
		if x.Index == nil || seen[*x.Index] || *x.Index != 49 && x.Name != fmt.Sprintf("t%d", *x.Index) {
			t.Fatalf("%+v", x)
		}
		seen[*x.Index] = true
	}
	if len(seen) != 50 {
		t.Errorf("%d jobs have a lease", len(seen))
	}
}

func TestAWaveGoesOnWithoutItsList(t *testing.T) {
	t.Parallel()
	f := providertest.NewFake("acct")
	f.NewGuest = scripted(func(string, *providertest.ScriptedGuest) {})
	l := newLab(t, profile("one", f))
	l.store.Disk().Spoil(l.src.Dir, errors.New("the disk is full"))
	for _, r := range l.wave(t.Context(), 2, nil) {
		if r.Lease.Outcome != lease.OutcomeOK {
			t.Errorf("%+v", r)
		}
	}
	if got := l.log("warning"); len(got) != 1 || !strings.Contains(got[0].Text, "queued jobs") {
		t.Errorf("%+v", got)
	}
}
