package providertest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

func TestMain(m *testing.M) { Main(m) }

func TestFakeConforms(t *testing.T) {
	for name, polls := range map[string]int{"sync delete": 0, "async delete": 3} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := NewFake("acct")
			f.BootPolls, f.DeletePolls = 2, polls
			f.NewGuest = func(string) Guest { return NewShellGuest(t) }
			f.OnCall = func(op string, ref provider.Ref) {
				if (op == "exec" || op == "put" || op == "get") && (ref.NotAfter.IsZero() || time.Until(ref.NotAfter) > 15*time.Minute-sendMargin) {
					t.Errorf("%s may leave until %s", op, ref.NotAfter)
				}
			}
			Conformance(t, Harness{Provider: f, Keys: TestKeyring(t), Pool: provider.NewPoolID()})
		})
	}
}

// dishonest is a cloud whose commands don't end as they should.
type dishonest struct {
	*Fake
	exec func(ctx context.Context, ref provider.Ref, cmd provider.Command) (provider.ExecResult, error)
}

func (d *dishonest) Exec(ctx context.Context, ref provider.Ref, cmd provider.Command) (provider.ExecResult, error) {
	return d.exec(ctx, ref, cmd)
}

// guestClaim returns a claim on a ready sandbox with a real shell. twist gets the honest Fake
// and returns how the cloud runs commands instead, or nil.
func guestClaim(t *testing.T, twist func(f *Fake) func(context.Context, provider.Ref, provider.Command) (provider.ExecResult, error)) *claim {
	t.Helper()
	f := NewFake("a")
	f.NewGuest = func(string) Guest { return NewShellGuest(t) }
	c := newClaim(t, f)
	if err := errors.Join(c.create(t.Context()), c.boot(t.Context())); err != nil {
		t.Fatal(err)
	}
	if _, err := c.exec(t.Context(), "mkdir -p '"+c.ref.WorkDir+"'", time.Minute); err != nil {
		t.Fatal(err)
	}
	if twist != nil {
		c.h.Provider = &dishonest{f, twist(f)}
	}
	return c
}

// TestADishonestCloudFailsTheSuite: each claim holds for the Fake, and breaks for a cloud that
// tells the one lie it is there for.
func TestADishonestCloudFailsTheSuite(t *testing.T) {
	type runs = func(context.Context, provider.Ref, provider.Command) (provider.ExecResult, error)
	overflow := func(c *claim) func(context.Context) error { return c.overflow }
	deadline := func(c *claim) func(context.Context) error { return c.deadline }
	exact := func(c *claim) func(context.Context) error { return c.exact }
	mangling := func(from, to string) func(*Fake) runs {
		return func(f *Fake) runs {
			return func(ctx context.Context, ref provider.Ref, cmd provider.Command) (provider.ExecResult, error) {
				res, err := f.Exec(ctx, ref, cmd)
				res.Stdout = bytes.ReplaceAll(res.Stdout, []byte(from), []byte(to))
				return res, err
			}
		}
	}
	// overdue answers itself for a command with a short limit, and never for the look after it.
	overdue := func(answer func(ctx context.Context, f *Fake, ref provider.Ref, cmd provider.Command) (provider.ExecResult, error)) func(*Fake) runs {
		return func(f *Fake) runs {
			return func(ctx context.Context, ref provider.Ref, cmd provider.Command) (provider.ExecResult, error) {
				if cmd.Timeout > 5*time.Second {
					return f.Exec(ctx, ref, cmd)
				}
				return answer(ctx, f, ref, cmd)
			}
		}
	}
	for name, tt := range map[string]struct {
		hold  func(*claim) func(context.Context) error
		twist func(f *Fake) runs // nil for an honest cloud
		want  string             // a part of the complaint
	}{
		"overflow": {overflow, nil, ""},
		"overflow, clipping": {overflow, func(f *Fake) runs {
			return func(ctx context.Context, ref provider.Ref, cmd provider.Command) (provider.ExecResult, error) {
				res, err := f.Exec(ctx, ref, cmd)
				if overCap(err) { // the cloud keeps quiet about the rest
					return provider.ExecResult{Completed: true, Stdout: bytes.Repeat([]byte("x"), provider.MaxExecOutput)}, nil
				}
				return res, err
			}
		}, "one byte over the cap"},
		"overflow, clipping early": {overflow, func(f *Fake) runs {
			return func(ctx context.Context, ref provider.Ref, cmd provider.Command) (provider.ExecResult, error) {
				res, err := f.Exec(ctx, ref, cmd)
				res.Stdout = res.Stdout[:len(res.Stdout)/2]
				return res, err
			}
		}, "at the cap"},
		"bytes":         {exact, nil, ""},
		"bytes, no nul": {exact, mangling("\x00", ""), "the output is"},
		"deadline":      {deadline, nil, ""},
		"deadline, patient": {deadline, overdue(func(ctx context.Context, f *Fake, ref provider.Ref, cmd provider.Command) (provider.ExecResult, error) {
			cmd.Timeout = 10 * time.Second // the command goes on behind the answer
			f.Exec(ctx, ref, cmd)
			return provider.ExecResult{}, &provider.Fault{Kind: provider.FaultRetryable, Op: "exec", Code: "timed_out"}
		}), "went on"},
		"deadline, busy at first": {deadline, overdue(func(ctx context.Context, f *Fake, ref provider.Ref, cmd provider.Command) (provider.ExecResult, error) {
			if cmd.Timeout > time.Second {
				return f.Exec(ctx, ref, cmd)
			}
			return provider.ExecResult{}, &provider.Fault{Kind: provider.FaultRetryable, Op: "exec", Code: "timed_out"} // before the start
		}), ""},
		"deadline, patient and proud of it": {deadline, overdue(func(ctx context.Context, f *Fake, ref provider.Ref, cmd provider.Command) (provider.ExecResult, error) {
			cmd.Timeout = 10 * time.Second
			return f.Exec(ctx, ref, cmd)
		}), "as if nothing was wrong"},
		"deadline, never ran": {deadline, overdue(func(context.Context, *Fake, provider.Ref, provider.Command) (provider.ExecResult, error) {
			return provider.ExecResult{Completed: true, Exit: 1}, nil
		}), "never started"},
		"deadline, no such shell": {deadline, overdue(func(context.Context, *Fake, provider.Ref, provider.Command) (provider.ExecResult, error) {
			return provider.ExecResult{Completed: true, Exit: 127}, nil
		}), "as if nothing was wrong"},
		"deadline, refused": {deadline, overdue(func(context.Context, *Fake, provider.Ref, provider.Command) (provider.ExecResult, error) {
			return provider.ExecResult{}, provider.Reject(provider.FaultRetryable, "fake", "exec", "too busy")
		}), "gives no timeout"},
		"deadline, another reason": {deadline, overdue(func(context.Context, *Fake, provider.Ref, provider.Command) (provider.ExecResult, error) {
			return provider.ExecResult{}, &provider.Fault{Kind: provider.FaultRetryable, Op: "exec", Code: "sandbox_busy"}
		}), "gives no timeout"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := tt.hold(guestClaim(t, tt.twist))(t.Context())
			if (err == nil) != (tt.want == "") || err != nil && !strings.Contains(err.Error(), tt.want) {
				t.Errorf("%v, want %q", err, tt.want)
			}
		})
	}
}

// locked refuses the key in each call. word can change one of the refusals.
type locked struct {
	*Fake
	phase provider.Phase
	word  func(op string, f *provider.Fault) error
	tries map[string]int // requests per call, when not 1
	sent  int
}

func (l *locked) refuse(op string) error {
	if n, odd := l.tries[op]; odd {
		l.sent += n
	} else {
		l.sent++
	}
	f := &provider.Fault{Kind: provider.FaultAuth, Effect: provider.EffectRejected, Provider: "fake", Op: op, Status: 401, Code: "unauthenticated"}
	if l.word == nil {
		return f
	}
	return l.word(op, f)
}

func (l *locked) Preflight(context.Context) (provider.AccountInfo, error) {
	return provider.AccountInfo{}, l.refuse("preflight")
}

func (l *locked) Inspect(_ context.Context, ref provider.Ref) (provider.Observation, error) {
	return provider.Observation{Ref: ref, Phase: l.phase}, l.refuse("inspect")
}

func (l *locked) List(context.Context, string) iter.Seq2[provider.Sandbox, error] {
	return func(yield func(provider.Sandbox, error) bool) {
		if err := l.refuse("list"); err != nil {
			yield(provider.Sandbox{}, err)
		}
	}
}

func (l *locked) Exec(context.Context, provider.Ref, provider.Command) (provider.ExecResult, error) {
	return provider.ExecResult{}, l.refuse("exec")
}

// discreet has causes that its own text doesn't show.
type discreet struct{ causes []error }

func (discreet) Error() string     { return "refused" }
func (d discreet) Unwrap() []error { return d.causes }

// TestAWrongKeyFailsAsJustThat: the claim about a refused key finds each cloud that leaks it, takes
// the refusal for something else, or takes no notice of it.
func TestAWrongKeyFailsAsJustThat(t *testing.T) {
	at := func(want string, change func(f *provider.Fault) error) func(string, *provider.Fault) error {
		return func(op string, f *provider.Fault) error {
			if op != want {
				return f
			}
			return change(f)
		}
	}
	type words = func(string, *provider.Fault) error
	for name, tt := range map[string]struct {
		phase provider.Phase
		word  words
		want  string
		tries map[string]int
	}{
		"honest":                         {},
		"forgetting":                     {phase: provider.PhaseGone, want: "look gone"},
		"retrying, and silent elsewhere": {want: "preflight with a wrong key made 2 requests", tries: map[string]int{"preflight": 2, "inspect": 0}},
		"answering by itself":            {want: "inspect with a wrong key made 0 requests", tries: map[string]int{"preflight": 2, "inspect": 0}},
		"leaking in a hidden cause": {word: at("list", func(f *provider.Fault) error {
			return errors.Join(f, discreet{[]error{errors.New("no"), fmt.Errorf("x: %w", errors.New(BadKey))}})
		}), want: "list with a wrong key shows it"},
		"leaking in a hidden code": {word: at("exec", func(f *provider.Fault) error {
			return errors.Join(f, discreet{[]error{&provider.Fault{Kind: provider.FaultAuth, Code: BadKey}}})
		}), want: "exec with a wrong key shows it"},
		"forgetting in silence": {provider.PhaseGone, at("inspect", func(*provider.Fault) error { return nil }), "look gone", nil},
		"leaking in the code":   {0, at("preflight", func(f *provider.Fault) error { f.Code = BadKey; return f }), "preflight with a wrong key shows it", nil},
		"leaking a part":        {0, at("list", func(f *provider.Fault) error { f.Code = BadKey[:14]; return f }), "list with a wrong key shows it", nil},
		"leaking in the cause":  {0, at("exec", func(f *provider.Fault) error { f.Err = errors.New("no " + BadKey); return f }), "exec with a wrong key shows it", nil},
		"leaking around it":     {0, at("inspect", func(f *provider.Fault) error { return fmt.Errorf("%s: %w", BadKey, f) }), "inspect with a wrong key shows it", nil},
		"an outage":             {0, at("list", func(f *provider.Fault) error { f.Kind = provider.FaultRetryable; return f }), "list with a wrong key is no fault", nil},
		"gone":                  {0, at("inspect", func(f *provider.Fault) error { f.Kind = provider.FaultGone; return f }), "inspect with a wrong key is no fault", nil},
		"an empty list":         {0, at("list", func(*provider.Fault) error { return nil }), "list with a wrong key is no fault", nil},
		"no Fault":              {0, at("exec", func(*provider.Fault) error { return errors.New("no") }), "exec with a wrong key is no fault", nil},
	} {
		c := newClaim(t, NewFake("a"))
		l := &locked{Fake: NewFake("a"), phase: tt.phase, word: tt.word, tries: tt.tries}
		c.h.Rejected, c.h.Sent, c.h.Secret = l, func() int { return l.sent }, BadKey
		if err := c.rejects(t.Context()); (err == nil) != (tt.want == "") || err != nil && !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: %v, want %q", name, err, tt.want)
		}
	}
	c := newClaim(t, NewFake("a"))
	c.h.Rejected = &locked{Fake: NewFake("a")}
	if err := c.rejects(t.Context()); err == nil {
		t.Error("nobody said which key to look for")
	}
	if c.h.Secret = BadKey; c.rejects(t.Context()) == nil {
		t.Error("nobody counts the requests")
	}
}

// TestTheProbeTellsOpenFromClosed uses real ports of this machine. No packet leaves it.
func TestTheProbeTellsOpenFromClosed(t *testing.T) {
	listen := func() (string, net.Listener) {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return l.Addr().String(), l
	}
	open, server := listen()
	t.Cleanup(func() { server.Close() })
	closed, gone := listen()
	gone.Close()
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Fatal(err)
	}
	// Each script stands in for the bash that the probe calls.
	const silent = "#!/bin/sh\nexit 1\n"
	deaf := "#!/bin/sh\ncase $2 in *'try()'*) exec " + bash + " \"$@\" ;; esac\nexit 1\n"
	for name, tt := range map[string]struct {
		sealed []string
		stub   string // instead of bash
		plain  bool   // no timeout command
		want   string
	}{
		"closed":                     {[]string{closed}, "", false, ""},
		"closed, no timeout command": {[]string{closed}, "", true, ""},
		"open":                       {[]string{open}, "", false, open + " is open"},
		"open, no timeout command":   {[]string{open}, "", true, open + " is open"},
		"open after a closed one":    {[]string{closed, open}, "", false, open + " is open"},
		"no way to open a port":      {[]string{closed}, deaf, false, "the guest is blind"},
		"a silent bash":              {[]string{closed}, silent, false, "the probe ended with 1"},
		"a bash that says yes":       {[]string{closed}, "#!/bin/sh\nexit 0\n", false, "no word about " + closed},
		"a script as a place":        {[]string{"a:1; echo closed"}, "", false, "no place to probe"},
		"no port":                    {[]string{closed, "a.com"}, "", false, "no place to probe"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			bin := ""
			if tt.stub != "" {
				bin = t.TempDir()
				if err := os.WriteFile(filepath.Join(bin, "bash"), []byte(tt.stub), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			f := NewFake("a")
			f.NewGuest = func(string) Guest {
				g := NewShellGuest(t)
				g.Bin = bin
				return g
			}
			c := newClaim(t, f)
			if err := errors.Join(c.create(t.Context()), c.boot(t.Context())); err != nil {
				t.Fatal(err)
			}
			if tt.plain {
				c.h.Provider = &dishonest{f, func(ctx context.Context, ref provider.Ref, cmd provider.Command) (provider.ExecResult, error) {
					cmd.Script = strings.ReplaceAll(cmd.Script, "command -v timeout", "command -v no-such-tool")
					return f.Exec(ctx, ref, cmd)
				}}
			}
			c.h.Sealed = tt.sealed
			if err := c.sealed(t.Context()); (err == nil) != (tt.want == "") || err != nil && !strings.Contains(err.Error(), tt.want) {
				t.Errorf("%v, want %q", err, tt.want)
			}
		})
	}
}

func newClaim(t *testing.T, f *Fake) *claim {
	t.Helper()
	keys, pool := TestKeyring(t), provider.NewPoolID()
	owner, err := keys.Sign(provider.Owner{Provider: "fake", AccountID: f.Key.AccountID, Pool: pool, Lease: provider.NewLeaseID(), Expires: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	return &claim{h: Harness{Provider: f, Keys: keys, Pool: pool, TTL: time.Hour, Poll: time.Millisecond}, owner: owner}
}

// TestSuiteNeverStrandsASandbox breaks the paid steps of the live suite. Its
// cleanup must find the machine, or say loudly that it left one alone.
func TestSuiteNeverStrandsASandbox(t *testing.T) {
	t.Run("reply lost", func(t *testing.T) {
		f := NewFake("a")
		f.DropCreateReply = func(int) bool { return true }
		c := newClaim(t, f)
		if err := c.create(t.Context()); err == nil || len(f.IDs()) != 1 {
			t.Fatalf("%v, left %v", err, f.IDs())
		}
		if err := c.remove(t.Context()); err != nil || len(f.IDs()) != 0 {
			t.Errorf("%v, left %v", err, f.IDs())
		}
	})
	t.Run("reply lost and list down", func(t *testing.T) {
		f := NewFake("a")
		f.DropCreateReply = func(int) bool { return true }
		f.Fail = func(op string, _ int) error {
			if op == "list" {
				return &provider.Fault{Kind: provider.FaultRetryable}
			}
			return nil
		}
		c := newClaim(t, f)
		c.create(t.Context())
		if err := c.remove(t.Context()); err == nil || !strings.Contains(err.Error(), c.owner.Lease) {
			t.Errorf("silent about a possible machine: %v", err)
		}
	})
	t.Run("refused", func(t *testing.T) {
		f := NewFake("a")
		f.Fail = func(op string, _ int) error {
			if op == "create" {
				return provider.Reject(provider.FaultFunds, "fake", op, "no")
			}
			return nil
		}
		c := newClaim(t, f)
		if err := c.create(t.Context()); err == nil {
			t.Fatal("no error")
		}
		if err := c.remove(t.Context()); err != nil || f.Calls("list")+f.Calls("delete") != 0 {
			t.Errorf("%v", err)
		}
	})
	for _, broken := range []string{"foreign label", "bad proof"} {
		t.Run(broken, func(t *testing.T) {
			f := NewFake("a")
			c := newClaim(t, f)
			if err := c.create(t.Context()); err != nil {
				t.Fatal(err)
			}
			f.Edit(c.ref.ID, func(sb *provider.Sandbox) {
				if broken == "bad proof" {
					sb.Owner.Sig = strings.Repeat("A", 43)
				} else {
					sb.Owner = provider.Owner{}
				}
			})
			if err := c.boot(t.Context()); err == nil || !strings.Contains(err.Error(), "owner") {
				t.Errorf("went on with an unproven sandbox: %v", err)
			}
			if f.Calls("exec") != 0 {
				t.Error("ran a command in it")
			}
		})
	}
	t.Run("lost reply and a copied label", func(t *testing.T) {
		f := NewFake("a")
		c := newClaim(t, f)
		c.unsure = true
		f.Add(provider.Sandbox{ID: "copy", RawLabels: map[string]string{provider.LabelPool: c.h.Pool, provider.LabelLease: c.owner.Lease}})
		if err := c.remove(t.Context()); err == nil || len(f.IDs()) != 1 {
			t.Errorf("%v, left %v", err, f.IDs())
		}
	})
	t.Run("reply lost and the list lags", func(t *testing.T) {
		f := &lagging{Fake: NewFake("a"), empty: 2}
		f.DropCreateReply = func(int) bool { return true }
		c := newClaim(t, f.Fake)
		c.h.Provider = f
		c.create(t.Context())
		if err := c.remove(t.Context()); err != nil || len(f.IDs()) != 0 {
			t.Errorf("one empty list was believed: %v, left %v", err, f.IDs())
		}
	})
	t.Run("reply lost and never listed", func(t *testing.T) {
		f := &lagging{Fake: NewFake("a"), empty: 1 << 20}
		f.DropCreateReply = func(int) bool { return true }
		c := newClaim(t, f.Fake)
		c.h.Provider = f
		c.create(t.Context())
		for range 2 { // the doubt stays until somebody has looked
			if err := c.remove(t.Context()); err == nil || !strings.Contains(err.Error(), c.owner.Lease) {
				t.Errorf("silent about a possible machine: %v", err)
			}
		}
		if f.lists != 2*lookups {
			t.Errorf("%d lists", f.lists)
		}
	})
	for _, twin := range []bool{true, false} {
		t.Run(fmt.Sprintf("replay lost, twin=%v", twin), func(t *testing.T) {
			f := &replaying{Fake: NewFake("a"), twin: twin}
			c := newClaim(t, f.Fake)
			c.h.Provider = f
			if err := c.create(t.Context()); err == nil || c.ref.ID == "" {
				t.Fatalf("%+v %v", c.ref, err)
			}
			if err := c.remove(t.Context()); err != nil || len(f.IDs()) != 0 || f.Calls("list") == 0 {
				t.Errorf("%v, left %v after %d lists", err, f.IDs(), f.Calls("list"))
			}
		})
	}
}

// TestNamelessRowsKeepTheDoubt: the create reply is lost, and each list shows the
// signed machine without its ID. Nobody can delete it, so nobody may call it done.
func TestNamelessRowsKeepTheDoubt(t *testing.T) {
	for _, known := range []bool{false, true} { // next to a row that has its ID
		t.Run(fmt.Sprintf("known=%v", known), func(t *testing.T) {
			f := &nameless{Fake: NewFake("a"), rows: 5, known: known}
			f.DropCreateReply = func(int) bool { return true }
			c := newClaim(t, f.Fake)
			c.h.Provider = f
			c.create(t.Context())
			for range 2 {
				if err := c.remove(t.Context()); err == nil || !strings.Contains(err.Error(), c.owner.Lease) || !c.unsure {
					t.Errorf("unsure = %v, %v", c.unsure, err)
				}
			}
			if left := len(f.IDs()); (left == 0) != known || f.Calls("list") != 2*lookups {
				t.Errorf("%d machines left after %d lists", left, f.Calls("list"))
			}
		})
	}
}

// TestOneNamelessRowIsNeverForgotten: only the first list shows the signed machine,
// and without its ID. The later ones are empty, or show just the other machine.
func TestOneNamelessRowIsNeverForgotten(t *testing.T) {
	for _, known := range []bool{false, true} {
		t.Run(fmt.Sprintf("known=%v", known), func(t *testing.T) {
			f := &nameless{Fake: NewFake("a"), rows: 1, known: known, lists: 1}
			f.DropCreateReply = func(int) bool { return true }
			c := newClaim(t, f.Fake)
			c.h.Provider = f
			c.create(t.Context())
			for i := range 3 {
				if err := c.remove(t.Context()); err == nil || !strings.Contains(err.Error(), "without an ID") || !c.unsure {
					t.Errorf("cleanup %d: unsure = %v, %v", i+1, c.unsure, err)
				}
			}
			if left := len(f.IDs()); (left == 0) != known {
				t.Errorf("%d machines left", left)
			}
		})
	}
}

// nameless repeats each row so many times without its ID. With lists set, only so
// many lists do that.
type nameless struct {
	*Fake
	rows  int
	known bool
	lists int
}

func (n *nameless) List(ctx context.Context, pool string) iter.Seq2[provider.Sandbox, error] {
	return func(yield func(provider.Sandbox, error) bool) {
		for sb, err := range n.Fake.List(ctx, pool) {
			rows := n.rows
			if n.lists > 0 && n.Calls("list") > n.lists {
				rows = 0
			}
			for range rows {
				blank := sb
				if blank.ID = ""; !yield(blank, err) {
					return
				}
			}
			if n.known && !yield(sb, err) {
				return
			}
		}
	}
}

// lagging shows no sandbox in its first lists.
type lagging struct {
	*Fake
	empty, lists int
}

func (l *lagging) List(ctx context.Context, pool string) iter.Seq2[provider.Sandbox, error] {
	if l.lists++; l.lists <= l.empty {
		return func(func(provider.Sandbox, error) bool) {}
	}
	return l.Fake.List(ctx, pool)
}

// replaying loses the reply of the second create. With twin set, its key failed
// and there is a second machine.
type replaying struct {
	*Fake
	twin bool
}

func (r *replaying) Create(ctx context.Context, spec provider.Spec) (provider.Observation, error) {
	if len(r.IDs()) == 0 {
		return r.Fake.Create(ctx, spec)
	}
	if r.twin {
		labels := spec.Owner.Labels()
		r.Add(provider.Sandbox{ID: "twin", RawLabels: labels, Owner: provider.OwnerFromLabels(r.Key, labels), Phase: provider.PhaseReady})
	}
	return provider.Observation{}, &provider.Fault{Kind: provider.FaultRetryable, Op: "create", Code: "reply_lost"}
}

// TestANamelessRowOutlivesABrokenList: the first list shows the signed machine without
// its ID. A list that breaks, in the same scan or in the next one, must not hide that.
func TestANamelessRowOutlivesABrokenList(t *testing.T) {
	for name, broken := range map[string][]bool{"in the same list": {true}, "in the next list": {false, true}} {
		t.Run(name, func(t *testing.T) {
			f := &breaking{nameless: nameless{Fake: NewFake("a"), rows: 1, lists: 1}, broken: broken}
			f.DropCreateReply = func(int) bool { return true }
			c := newClaim(t, f.Fake)
			c.h.Provider = f
			c.create(t.Context())
			for i := range 3 {
				if err := c.remove(t.Context()); err == nil || !strings.Contains(err.Error(), c.owner.Lease) || !c.unsure {
					t.Errorf("cleanup %d: unsure = %v, %v", i+1, c.unsure, err)
				}
				f.known = true // from now on the lists look complete
			}
		})
	}
}

// breaking ends some of its first lists with an error, after their rows.
type breaking struct {
	nameless
	broken []bool
	asked  int
}

func (b *breaking) List(ctx context.Context, pool string) iter.Seq2[provider.Sandbox, error] {
	return func(yield func(provider.Sandbox, error) bool) {
		n := b.asked
		b.asked++
		for sb, err := range b.nameless.List(ctx, pool) {
			if !yield(sb, err) {
				return
			}
		}
		if n < len(b.broken) && b.broken[n] {
			yield(provider.Sandbox{}, &provider.Fault{Kind: provider.FaultRetryable, Op: "list", Code: "list_cut"})
		}
	}
}

// TestCleanupTouchesOnlyItsOwnMachine: the labels change after the create. The boot
// refuses the machine, and the cleanup must not delete it either.
func TestCleanupTouchesOnlyItsOwnMachine(t *testing.T) {
	stranger := newClaim(t, NewFake("a")).owner
	for name, change := range map[string]func(*provider.Sandbox){
		"no labels":     func(sb *provider.Sandbox) { sb.RawLabels, sb.Owner = nil, provider.Owner{} },
		"bad proof":     func(sb *provider.Sandbox) { sb.Owner.Sig = strings.Repeat("A", 43) },
		"another owner": func(sb *provider.Sandbox) { sb.RawLabels, sb.Owner = stranger.Labels(), stranger },
	} {
		t.Run(name, func(t *testing.T) {
			f := NewFake("a")
			c := newClaim(t, f)
			if err := c.create(t.Context()); err != nil {
				t.Fatal(err)
			}
			f.Edit(c.ref.ID, change)
			if err := c.boot(t.Context()); err == nil {
				t.Error("the boot took a machine that isn't proven")
			}
			for range 2 {
				if err := c.remove(t.Context()); err == nil || !strings.Contains(err.Error(), c.ref.ID) || f.Calls("delete") != 0 || len(f.IDs()) != 1 {
					t.Errorf("%d deletes, left %v, %v", f.Calls("delete"), f.IDs(), err)
				}
			}
		})
	}
	for name, tt := range map[string]struct {
		fails   int // looks without an answer
		deletes int
	}{"a short outage": {2, 1}, "a long outage": {1 << 20, 0}} {
		t.Run(name, func(t *testing.T) {
			f := NewFake("a")
			c := newClaim(t, f)
			if err := c.create(t.Context()); err != nil {
				t.Fatal(err)
			}
			f.Fail = func(op string, n int) error {
				if op == "inspect" && n <= tt.fails {
					return &provider.Fault{Kind: provider.FaultRetryable}
				}
				return nil
			}
			if err := c.remove(t.Context()); f.Calls("delete") != tt.deletes || (err == nil) != (tt.deletes == 1) {
				t.Errorf("%d deletes, %v", f.Calls("delete"), err)
			}
		})
	}
	t.Run("an answer about another machine", func(t *testing.T) {
		f := &elsewhere{NewFake("a")}
		c := newClaim(t, f.Fake)
		if err := c.create(t.Context()); err != nil {
			t.Fatal(err)
		}
		c.h.Provider = f
		if err := c.remove(t.Context()); err == nil || f.Calls("delete") != 0 {
			t.Errorf("%d deletes, %v", f.Calls("delete"), err)
		}
	})
}

// elsewhere has the right labels in each answer, but the ID of another machine.
type elsewhere struct{ *Fake }

func (e *elsewhere) Inspect(ctx context.Context, ref provider.Ref) (provider.Observation, error) {
	obs, err := e.Fake.Inspect(ctx, ref)
	obs.Ref.ID = "other"
	return obs, err
}

// TestTheSuiteDeletesNoForeignMachine changes the labels right before the cleanup looks at them.
// The whole suite must fail then, so it runs in a process of its own.
func TestTheSuiteDeletesNoForeignMachine(t *testing.T) {
	const role = "BURST_TEST_LABELS"
	if change := os.Getenv(role); change != "" {
		f := NewFake("a")
		f.NewGuest = func(string) Guest { return NewShellGuest(t) }
		stranger := newClaim(t, f).owner
		worked, changed := false, false
		f.OnCall = func(op string, ref provider.Ref) {
			worked = worked || op == "exec"
			if op != "inspect" || !worked || changed {
				return
			}
			changed = true
			f.Edit(ref.ID, func(sb *provider.Sandbox) {
				if sb.RawLabels, sb.Owner = nil, (provider.Owner{}); change == "foreign" {
					sb.RawLabels, sb.Owner = stranger.Labels(), stranger
				}
			})
		}
		t.Cleanup(func() { t.Logf("changed=%v foreign deletes=%d left=%v", changed, f.Calls("delete"), f.IDs()) })
		Conformance(t, Harness{Provider: f, Keys: TestKeyring(t), Pool: provider.NewPoolID(), Sizes: []int{1}})
		return
	}
	for _, change := range []string{"none", "foreign"} {
		t.Run(change, func(t *testing.T) {
			t.Parallel()
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestTheSuiteDeletesNoForeignMachine$", "-test.v")
			cmd.Env = append(os.Environ(), role+"="+change)
			out, err := cmd.CombinedOutput()
			if err == nil || !strings.Contains(string(out), "changed=true foreign deletes=0 left=[vm0001]") || !strings.Contains(string(out), "look at it yourself") {
				t.Errorf("%v\n%s", err, out)
			}
		})
	}
}

// TestBoatForksWhileItLists: a list may show a fork at once, so nothing may still change in it, and a
// replay of its key changes nothing either.
func TestBoatForksWhileItLists(t *testing.T) {
	c := NewBoat(t)
	c.AddTemplate()
	send := func(method, path, key, body string) string {
		r, err := http.NewRequestWithContext(t.Context(), method, c.URL+path, strings.NewReader(body))
		if err != nil {
			t.Error(err)
			return ""
		}
		r.Header.Set("Authorization", "Bearer "+Key)
		r.Header.Set("User-Agent", "burst/test")
		if key != "" {
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("Idempotency-Key", key)
		}
		resp, err := c.Transport.RoundTrip(r)
		if err != nil {
			t.Error(err)
			return ""
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode >= 300 {
			t.Errorf("%s %s: %d %v %s", method, path, resp.StatusCode, err, raw)
		}
		return string(raw)
	}
	pool := provider.NewPoolID()
	var all sync.WaitGroup
	for i := range 6 {
		owner, err := TestKeyring(t).Sign(provider.Owner{Provider: "boat", AccountID: "a", Pool: pool, Lease: provider.NewLeaseID(), Expires: time.Now().Add(time.Hour)})
		if err != nil {
			t.Fatal(err)
		}
		var labels []string
		for k, v := range owner.Labels() {
			labels = append(labels, fmt.Sprintf("%q:%q", k, v))
		}
		body := `{"type":"small","noEnv":true,"labels":{` + strings.Join(labels, ",") + `}}`
		for range 4 {
			all.Go(func() {
				if reply := send("POST", "/sandboxes/"+Template+"/fork", fmt.Sprintf("key-%d", i), body); !strings.Contains(reply, `"name":"golden fork"`) {
					t.Errorf("fork %d: %s", i, reply)
				}
			})
		}
		all.Go(func() {
			for range 10 {
				send("GET", "/sandboxes?limit=100&label="+provider.LabelPool+"%3D"+pool, "", "")
			}
		})
	}
	all.Wait()
	ids := c.Alive()
	if len(ids) != 7 || !slices.Contains(ids, Template) {
		t.Fatalf("alive %v", ids)
	}
	for _, id := range ids {
		if vm := c.vm(id); id != Template && (!vm.fork || !slices.Equal(vm.guest.Env, []string{"ASCII_TOKEN=" + AsciiToken}) || obj(vm.body["env"])["TEMPLATE_VAR"] != "x") {
			t.Errorf("%s: %+v", id, vm)
		}
	}
}

func TestTheCheckerReadsAForm(t *testing.T) {
	a := LoadSpec(t, "daytona-toolbox")
	const line = "--b\r\n"
	part := func(head string) string { return line + "Content-Disposition: form-data; " + head + "\r\n\r\nx\r\n" }
	for name, tt := range map[string]struct {
		kind, body, want string
	}{
		"one file":     {"multipart/form-data; boundary=b", part(`name="file"; filename="payload"`) + "--b--\r\n", ""},
		"two files":    {"multipart/form-data; boundary=b", part(`name="file"; filename="a"`) + part(`name="file"; filename="b"`) + "--b--\r\n", "2 parts"},
		"no file":      {"multipart/form-data; boundary=b", "--b--\r\n", "0 parts"},
		"another name": {"multipart/form-data; boundary=b", part(`name="data"; filename="a"`) + "--b--\r\n", `part "data"`},
		"a value":      {"multipart/form-data; boundary=b", part(`name="file"`) + "--b--\r\n", `part "file"`},
		"a cut form":   {"multipart/form-data; boundary=b", part(`name="file"; filename="a"`), "cut"},
		"no form":      {"application/octet-stream", "x", "Content-Type"},
	} {
		r, err := http.NewRequestWithContext(t.Context(), "POST", "https://x.test/files/upload?path=/a&atomic=true", nil)
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Content-Type", tt.kind)
		bad := strings.Join(a.CheckRequest(r, "/files/upload", []byte(tt.body)), "; ")
		if (bad == "") != (tt.want == "") || !strings.Contains(bad, tt.want) {
			t.Errorf("%s: %q, want %q", name, bad, tt.want)
		}
	}
}

func TestTheCheckerWantsAWholeReply(t *testing.T) {
	a := LoadSpec(t, "daytona")
	for body, want := range map[string]string{`{"id":"sbx_1","status":"deleting"}`: "", `{"id":"sbx_1"}`: "misses status", `{"id":1,"status":"x"}`: "want [string]"} {
		bad := strings.Join(a.CheckWholeReply("DELETE", "/sandboxes/sbx_1", 202, json.RawMessage(body)), "; ")
		if (bad == "") != (want == "") || !strings.Contains(bad, want) {
			t.Errorf("%s: %q, want %q", body, bad, want)
		}
	}
	if bad := a.CheckReply("DELETE", "/sandboxes/sbx_1", 202, json.RawMessage(`{"id":"sbx_1"}`)); len(bad) != 0 {
		t.Errorf("the other check wants a whole reply too: %q", bad)
	}
	if bad := a.CheckWholeReply("DELETE", "/sandboxes/sbx_1", 204, nil); len(bad) != 1 || !strings.Contains(bad[0], "HTTP 204") {
		t.Errorf("a status that nobody documents: %q", bad)
	}
}

// TestTheDaytonaDocumentsHoldTheirFields names each field that decides about a sandbox.
func TestTheDaytonaDocumentsHoldTheirFields(t *testing.T) {
	for doc, hash := range map[string]string{
		"daytona":         "897a96c49bba668ced8adfe06fec4594b920ddc6066d7db8c2de40e5a76dd258",
		"daytona-toolbox": "2147ef165d387f846469d7d48307eefd91ca3bfa14477fa826c3852ddafb2f26",
	} {
		if src := obj(LoadSpec(t, doc).doc["x-burst-source"]); src["sha256"] != hash || src["url"] == nil || src["fetched"] == nil {
			t.Errorf("%s comes from %v", doc, src)
		}
	}
	control, toolbox := LoadSpec(t, "daytona"), LoadSpec(t, "daytona-toolbox")
	for _, tt := range []struct {
		doc            *Spec
		schema, fields string
	}{
		{control, "Sandbox", "name class cpu cores_max memory_mib disk_mib region_id version create_timeout_at deleted_at forked_from imported_from persistent spot port_map toolbox_proxy_url lifecycle_policy labels"},
		{control, "LifecyclePolicy", "timeout_at idle_timeout_at idle_expiry_seconds on_timeout wake_on_request"},
		{control, "UpdateSandboxLifecyclePolicyRequest", "timeout_seconds on_timeout idle_expiry_seconds wake_on_request"},
		{control, "CreateSandboxRequest", "image idempotency_key create_timeout_seconds wait_seconds cores_max memory_max_mib disk_max_mib network_policy"},
		{control, "NetworkPolicy", "status desired applied desired_revision applied_revision applied_start_id error"},
		{control, "SandboxCreateOperation", "id name region_id status toolbox_proxy_url wait_cap_seconds create_timeout_at lifecycle_policy"},
		{control, "ProjectApiKey", "id name created_at project_id project_permissions sync_to_v0 revoked_at expires_at"},
		{control, "ProjectApiKeyContext", "project_name org_id org_name"},
		{control, "ProjectBudget", "monthly_limit_cents spent_cents exceeded_at stop_at period_start_date created_at updated_at evaluated_at"},
		{control, "NetworkPolicyRules", "version block_all allow_cidrs allow_domains passthrough_domains outbound_proxy"},
		{control, "SandboxSearchPage", "sandboxes next_cursor total total_relation"},
		{control, "SandboxAccessToken", "access_token token_type expires_at operations ports"},
		{toolbox, "ProcessRecord", "id kind cwd stdin keepLogs createdAt state reason signal exitCode tag"},
		{toolbox, "LogFrameDto", "cursor channel timestamp data"},
		{toolbox, "ProcessLogsResponse", "frames nextCursor truncatedHead eof"},
		{toolbox, "FileInfo", "name path size mode modTime modifiedAt isDir owner group permissions"},
	} {
		known := node{}
		tt.doc.fields(node{"$ref": "#/components/schemas/" + tt.schema}, known)
		for name := range strings.FieldsSeq(tt.fields) {
			if known[name] == nil {
				t.Errorf("%s has no %s", tt.schema, name)
			}
		}
	}
}

// TestDaytonaIsOneProjectForAll lets a token, a command, a look, a search and a deletion of the same
// sandboxes overlap. The race detector is what judges it.
func TestDaytonaIsOneProjectForAll(t *testing.T) {
	c := NewDaytona(t, false)
	c.BootPolls, c.DeletePolls = 1, 2
	send := func(method, path, body, key string) []byte {
		r, err := http.NewRequestWithContext(t.Context(), method, c.URL+path, strings.NewReader(body))
		if err != nil {
			t.Error(err)
			return nil
		}
		r.Header.Set("Authorization", "Bearer "+key)
		r.Header.Set("User-Agent", "burst/test")
		if body != "" {
			r.Header.Set("Content-Type", "application/json")
		}
		resp, err := c.Transport.RoundTrip(r)
		if err != nil {
			t.Error(err)
			return nil
		}
		defer resp.Body.Close()
		out, _ := io.ReadAll(resp.Body)
		return out
	}
	o, err := TestKeyring(t).Sign(provider.Owner{Provider: "daytona", AccountID: ProjectID, Pool: "p0123456789abcdef", Lease: provider.NewLeaseID(), Expires: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	search := "/sandboxes/search?" + url.Values{"labels": {`{"burst.pool":"p0123456789abcdef"}`}, "limit": {"200"}}.Encode()
	for round := range 8 {
		id := fmt.Sprintf("sbx_race%d", round)
		c.Sandbox(id, o, "")
		var wg sync.WaitGroup
		var token struct {
			Text string `json:"access_token"`
		}
		mint := func() []byte {
			return send("POST", "/sandboxes/"+id+"/access-token", `{"operations":["toolbox:fs"],"ports":[],"ttl_seconds":60}`, Key)
		}
		if err := json.Unmarshal(mint(), &token); err != nil || token.Text == "" {
			t.Fatalf("no token: %v", err)
		}
		for _, call := range []func(){
			func() { mint() },
			func() { send("GET", "/toolbox/"+id+"/files/info?path=/none", "", token.Text) },
			func() { send("GET", "/sandboxes/"+id, "", Key) },
			func() { send("GET", search, "", Key) },
			func() { send("DELETE", "/sandboxes/"+id, "", Key) },
		} {
			wg.Go(func() {
				for range 6 {
					call()
				}
			})
		}
		over, relabeled := make(chan struct{}), make(chan int)
		go func() { // as long as the others, so that it also meets a sandbox that is gone
			for n := 1; ; n++ {
				c.Relabel(id, o.Labels())
				select {
				case <-over:
					relabeled <- n
					return
				default:
					runtime.Gosched()
				}
			}
		}()
		wg.Wait()
		close(over)
		if n := <-relabeled; n < 2 {
			t.Errorf("%d new labels, they overlap with nothing", n)
		}
		for range c.DeletePolls + 1 {
			send("GET", "/sandboxes/"+id, "", Key)
		}
		if c.Relabel(id, o.Labels()); slices.Contains(c.Alive(), id) {
			t.Errorf("%s is still there", id)
		}
	}
}

// TestDestroyEndsEachProcess: a real cloud ends all that runs in a sandbox together with it.
func TestDestroyEndsEachProcess(t *testing.T) {
	for name, tt := range map[string]struct {
		last      string
		limit     time.Duration
		cancel    bool
		endsFirst bool
	}{
		"while it runs": {"wait", time.Minute, false, false},
		"canceled":      {"wait", time.Minute, true, true},
		"at its limit":  {"wait", time.Second, false, true},
		"after its end": {"exit 0", time.Minute, false, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			g := NewShellGuest(t)
			g.killPIDOnly = true
			one, two := NewLifeline(t), NewLifeline(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ended := make(chan struct{})
			go func() {
				defer close(ended)
				g.spawn(ctx, []string{"bash", "-c", `set -m; for f in "$1" "$2"; do sh -c "$3" x "$f" >/dev/null 2>&1 & done; ` + tt.last, "x", one.Path, two.Path, HoldLifeline}, tt.limit)
			}()
			pids := []int{one.PID(), two.PID()}
			if tt.cancel {
				cancel()
			}
			if tt.endsFirst {
				<-ended
			}
			for _, pid := range pids {
				if syscall.Kill(pid, 0) != nil {
					t.Errorf("process %d ended before its sandbox", pid)
				}
			}
			g.Destroy()
			for _, pid := range pids {
				if syscall.Kill(pid, syscall.SIGKILL) == nil {
					t.Errorf("process %d outlives its sandbox", pid)
				}
			}
			<-ended
			if len(g.running) != 0 {
				t.Errorf("a second Destroy would end whoever has the PID of %v by then", g.running)
			}
			if _, err := g.spawn(t.Context(), []string{"true"}, time.Second); provider.AsFault(err) == nil || provider.AsFault(err).Kind != provider.FaultGone {
				t.Errorf("a command after the end: %v", err)
			}
		})
	}
}

type complaints struct {
	testing.TB
	said []string
}

func (c *complaints) Errorf(format string, args ...any) {
	c.said = append(c.said, fmt.Sprintf(format, args...))
}

func TestDestroySaysThatItIsBlind(t *testing.T) {
	for name, ps := range map[string]string{"a broken ps": "exit 1", "a ps that hangs": "exec sleep 20", "a ps with a child": "(" + HoldLifeline + ") & wait"} {
		t.Run(name, func(t *testing.T) {
			heard := &complaints{TB: t}
			g := NewShellGuest(heard)
			g.killPIDOnly = true
			bin := t.TempDir()
			if err := os.WriteFile(filepath.Join(bin, "ps"), []byte("#!/bin/sh\nset -- '"+NewLifeline(t).Path+"'\n"+ps+"\n"), 0o700); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
			begun := time.Now()
			life := NewLifeline(t)
			_, err := g.spawn(t.Context(), []string{"bash", "-c", `sh -c "$2" x "$1" >/dev/null 2>&1 &`, "x", life.Path, HoldLifeline}, time.Second)
			if took := time.Since(begun); err != nil || took > time.Second {
				t.Errorf("the command took %s: %v", took, err)
			}
			pid := life.PID()
			begun = time.Now()
			g.Destroy()
			if took := time.Since(begun); took > 7*time.Second {
				t.Errorf("Destroy took %s", took)
			}
			if gone := syscall.Kill(pid, syscall.SIGKILL); gone != nil || len(heard.said) != 1 {
				t.Errorf("the process that Destroy can't see: %v, and Destroy says %q", gone, heard.said)
			}
		})
	}
}

// TestTheLimitCountsFromTheStart: envd cuts the stream at its own limit, also when the command has
// ended long before and only a child holds the output.
func TestTheLimitCountsFromTheStart(t *testing.T) {
	for name, script := range map[string]string{"stdout": "sleep 2.5; sleep 9 2>/dev/null & exit 7", "stderr": "sleep 2.5; sleep 9 >/dev/null & exit 7"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			g := NewShellGuest(t)
			g.killPIDOnly = true
			begun := time.Now()
			res, err := g.spawn(t.Context(), []string{"bash", "-c", script}, 3*time.Second)
			if took := time.Since(begun); took < 3*time.Second || took > 4500*time.Millisecond || res.Completed || !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("after %s: %+v %v", took, res, err)
			}
		})
	}
}

// TestDestroySparesStrangers: the PID of a command that has ended can go to anybody.
func TestDestroySparesStrangers(t *testing.T) {
	stranger := exec.Command("sleep", "20")
	stranger.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := stranger.Start(); err != nil {
		t.Fatal(err)
	}
	g := NewShellGuest(t)
	g.running = map[int]bool{stranger.Process.Pid: false}
	g.Destroy()
	stranger.Process.Signal(syscall.SIGTERM)
	if err := stranger.Wait(); err == nil || err.Error() != "signal: terminated" {
		t.Errorf("the stranger ended with %v", err)
	}
}

// TestDestroyMissesAnOwnSession: a process that starts a session of its own has nothing left that
// names its sandbox. Only the job runner writes down such a PID.
func TestDestroyMissesAnOwnSession(t *testing.T) {
	if _, err := exec.LookPath("perl"); err != nil {
		t.Skip("no perl to start a session")
	}
	g := NewShellGuest(t)
	g.killPIDOnly = true
	noted, unknown := NewLifeline(t), NewLifeline(t)
	if _, err := g.spawn(t.Context(), []string{"bash", "-c", `mkdir burst; own() { perl -MPOSIX -e 'POSIX::setsid(); exec @ARGV' sh -c "$@" >/dev/null 2>&1 & }
own "echo \$\$ > burst/pid; $3" x "$1"; own "$3" x "$2"`, "x", noted.Path, unknown.Path, HoldLifeline}, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	noted.PID()
	pid := unknown.PID()
	g.Destroy()
	noted.End()
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		t.Errorf("the process that Destroy can't know: %v", err)
	}
}

func TestDestroyEndsARecordedProcessFirst(t *testing.T) {
	if _, err := exec.LookPath("perl"); err != nil {
		t.Skip("no perl to start a session")
	}
	g := NewShellGuest(t)
	g.killPIDOnly = true
	life, ended := NewLifeline(t), make(chan struct{})
	go func() {
		defer close(ended)
		g.spawn(t.Context(), []string{"bash", "-c", `mkdir burst; perl -MPOSIX -e 'POSIX::setsid(); exec @ARGV' sh -c "echo \$\$ > burst/pid; $2" x "$1" &`, "x", life.Path, HoldLifeline}, 8*time.Second)
	}()
	life.PID()
	begun := time.Now()
	g.Destroy()
	if took := time.Since(begun); took > 4*time.Second {
		t.Errorf("Destroy waited %s for a process that it can end", took)
	}
	<-ended
}

type doomed struct {
	testing.TB
	last []func()
}

func (d *doomed) Cleanup(f func()) { d.last = append(d.last, f) }

func (d *doomed) Fatal(...any) { runtime.Goexit() }

// TestAFailedTestLeavesNoProcess: a process that waits for a pipe of a test that is over would wait
// for good, and nobody would look for it.
func TestAFailedTestLeavesNoProcess(t *testing.T) {
	for name, tt := range map[string]struct {
		before, after bool
		body          func(quiet, held *Lifeline)
	}{
		"a sibling never starts": {true, false, func(quiet, held *Lifeline) { quiet.PID(); held.PID() }},
		"nobody reads the pipe":  {true, false, func(_, held *Lifeline) { held.t.Fatal() }},
		"it starts too late":     {false, true, func(_, held *Lifeline) { held.t.Fatal() }},
		"the test has its PID":   {true, false, func(_, held *Lifeline) { held.PID(); held.t.Fatal() }},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			d := &doomed{TB: t}
			quiet, held := NewLifeline(d), NewLifeline(d)
			quiet.patience = 100 * time.Millisecond
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "sh", "-c", HoldLifeline, "x", held.Path)
			start := func(now bool) {
				if now {
					if err := cmd.Start(); err != nil {
						t.Error(err)
					}
				}
			}
			start(tt.before)
			over := make(chan struct{})
			go func() {
				defer close(over)
				defer func() {
					for _, f := range slices.Backward(d.last) {
						f()
					}
				}()
				tt.body(quiet, held)
			}()
			<-over
			start(tt.after)
			if cmd.Wait(); ctx.Err() != nil {
				t.Error("the process goes on without its test")
			}
		})
	}
}
