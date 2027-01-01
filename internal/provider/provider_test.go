package provider_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"strings"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func TestMain(m *testing.M) { providertest.Main(m) }

func keyring(t *testing.T, active string, ids ...string) *provider.Keyring {
	keys := map[string][]byte{}
	for _, id := range ids {
		keys[id] = []byte(strings.Repeat(id, 32)[:32])
	}
	k, err := provider.NewKeyring(active, keys)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func TestOwnerProof(t *testing.T) {
	k1 := keyring(t, "k1", "k1")
	acct := provider.AccountKey{Provider: "heaven", AccountID: "proj"}
	o, err := k1.Sign(provider.Owner{Provider: "heaven", AccountID: "proj", Pool: provider.NewPoolID(), Lease: provider.NewLeaseID(), Expires: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if len(o.Sig) != 43 || strings.ContainsAny(o.Sig, "=+/") {
		t.Errorf("sig %q", o.Sig)
	}
	back := provider.OwnerFromLabels(acct, o.Labels())
	if back != o || k1.Verify(back) != nil {
		t.Fatalf("round trip: %+v != %+v (%v)", back, o, k1.Verify(back))
	}
	for name, change := range map[string]func(*provider.Owner){
		"provider": func(o *provider.Owner) { o.Provider = "boat" },
		"account":  func(o *provider.Owner) { o.AccountID = "other" },
		"pool":     func(o *provider.Owner) { o.Pool = provider.NewPoolID() },
		"lease":    func(o *provider.Owner) { o.Lease = provider.NewLeaseID() },
		"expiry":   func(o *provider.Owner) { o.Expires = o.Expires.Add(time.Second) },
		"key":      func(o *provider.Owner) { o.KeyID = "k9" },
		"sig":      func(o *provider.Owner) { o.Sig = strings.Repeat("A", 43) },
	} {
		bad := o
		change(&bad)
		if k1.Verify(bad) == nil {
			t.Errorf("changed %s still verifies", name)
		}
	}
	// Rotation: k2 signs, k1 still verifies.
	k2 := keyring(t, "k2", "k1", "k2")
	if err := k2.Verify(o); err != nil {
		t.Errorf("old sandbox after rotation: %v", err)
	}
	if n, _ := k2.Sign(o); n.KeyID != "k2" || n.Sig == o.Sig {
		t.Error("new key is not used")
	}
	if _, err := provider.NewKeyring("a", map[string][]byte{"a": []byte("short")}); err == nil {
		t.Error("short key accepted")
	}
	if _, err := provider.NewKeyring("b", map[string][]byte{"a": make([]byte, 32)}); err == nil {
		t.Error("missing active key accepted")
	}
}

func TestMalformedLabels(t *testing.T) {
	o, _ := keyring(t, "k1", "k1").Sign(provider.Owner{Provider: "p", AccountID: "a", Pool: provider.NewPoolID(), Lease: provider.NewLeaseID(), Expires: time.Unix(1e9, 0)})
	for key, bad := range map[string][]string{
		provider.LabelVersion: {"", "2"}, provider.LabelPool: {"", "p123", "P" + o.Pool[1:]}, provider.LabelLease: {"", "x", o.Lease + "0"},
		provider.LabelExpires: {"", "-1", "0", "1e9", "+1000000000", "01000000000"}, provider.LabelKeyID: {"", "K1", strings.Repeat("k", 17)}, provider.LabelSig: {"", "short"},
	} {
		for _, v := range bad {
			l := o.Labels()
			l[key] = v
			if got := provider.OwnerFromLabels(provider.AccountKey{}, l); got != (provider.Owner{}) {
				t.Errorf("%s=%q gave %+v", key, v, got)
			}
		}
	}
}

type lister struct {
	provider.Provider
	rows []provider.Sandbox
	err  error
}

func (l lister) List(context.Context, string) iter.Seq2[provider.Sandbox, error] {
	return func(yield func(provider.Sandbox, error) bool) {
		for _, r := range l.rows {
			if !yield(r, nil) {
				return
			}
		}
		if l.err != nil {
			yield(provider.Sandbox{}, l.err)
		}
	}
}

func TestFind(t *testing.T) {
	row := func(id, lease string, p provider.Phase) provider.Sandbox {
		return provider.Sandbox{ID: id, Phase: p, RawLabels: map[string]string{provider.LabelLease: lease}}
	}
	l := lister{rows: []provider.Sandbox{row("1", "a", provider.PhaseReady), row("2", "b", provider.PhaseReady), row("3", "b", provider.PhaseReady),
		row("4", "d", provider.PhaseReady), row("5", "d", provider.PhaseGone), row("6", "e", provider.PhaseGone)}}
	if sb, ok, err := provider.Find(t.Context(), l, "", "a"); !ok || err != nil || sb.ID != "1" {
		t.Errorf("a: %v %v %v", sb.ID, ok, err)
	}
	if _, ok, err := provider.Find(t.Context(), l, "", "b"); ok || err == nil {
		t.Error("duplicate lease was adopted")
	}
	if _, ok, err := provider.Find(t.Context(), l, "", "d"); ok || err == nil {
		t.Error("a copy was adopted, because the other one is gone")
	}
	for _, id := range []string{"c", "e"} {
		if _, ok, err := provider.Find(t.Context(), l, "", id); ok || err != nil {
			t.Error("invented a sandbox")
		}
	}
	l.err = errors.New("cut")
	if _, ok, err := provider.Find(t.Context(), l, "", "a"); ok || err == nil {
		t.Error("a cut list must not count as an answer")
	}
}

func TestJailAndCommand(t *testing.T) {
	for p, ok := range map[string]bool{
		"/w/b/f": true, "/w/b/a/b": true, "/w/b": false, "/w/bad": false, "/w/b/../x": false, "/w/b//f": false, "w/b/f": false, "/w/b/a\nb": false,
	} {
		if (provider.JailPath("/w/b", p) == nil) != ok {
			t.Errorf("JailPath(%q) = %v", p, !ok)
		}
	}
	for _, w := range []string{"", "/", "rel", "/a/"} {
		if provider.JailPath(w, "/a/b") == nil {
			t.Errorf("work dir %q accepted", w)
		}
	}
	good := provider.Command{CallID: "l-1", Script: "true", Timeout: time.Second}
	if err := provider.CheckCommand(good, provider.MaxCommandBytes); err != nil {
		t.Error(err)
	}
	for _, change := range []func(*provider.Command){
		func(c *provider.Command) { c.CallID = "" }, func(c *provider.Command) { c.CallID = "A_b" }, func(c *provider.Command) { c.Script = "a\x00" },
		func(c *provider.Command) { c.Script = strings.Repeat("x", 101) }, func(c *provider.Command) { c.Timeout = 0 }, func(c *provider.Command) { c.Timeout = time.Hour },
	} {
		c := good
		change(&c)
		if provider.CheckCommand(c, 100) == nil {
			t.Errorf("accepted %.40v", c)
		}
	}
	if provider.CeilSeconds(1100*time.Millisecond, 1, 600) != 2 || provider.CeilSeconds(0, 1, 600) != 1 || provider.CeilSeconds(time.Hour, 1, 600) != 600 {
		t.Error("CeilSeconds")
	}
}

func TestNamedWantsTheExactID(t *testing.T) {
	for _, tt := range []struct {
		asked, named string
		ok           bool
	}{{"a", "a", true}, {"a", "b", false}, {"a", "", false}, {"", "", false}, {"a", "A", false}, {"a", "a ", false}} {
		err := provider.Named("boat", "delete", tt.asked, tt.named)
		if f := provider.AsFault(err); (err == nil) != tt.ok || !tt.ok && (f.Code != provider.CodeWrongSandbox || f.Effect != provider.EffectUncertain || f.Outage()) {
			t.Errorf("%q for %q: %v", tt.named, tt.asked, err)
		}
	}
}

func TestOutage(t *testing.T) {
	for want, faults := range map[bool][]provider.Fault{
		true: {
			{Kind: provider.FaultRetryable}, {Kind: provider.FaultCanceled}, {Kind: provider.FaultRetryable, Status: 500}, {Kind: provider.FaultRetryable, Status: 599}, {Kind: provider.FaultRetryable, Status: 408},
			{Kind: provider.FaultRateLimited, Effect: provider.EffectRejected, Status: 429},
		},
		false: {
			{Status: 503}, {Kind: provider.FaultRetryable, Status: 200},
			{Kind: provider.FaultRetryable, Status: 600},
			{Kind: provider.FaultRetryable, Effect: provider.EffectAccepted},
			{Kind: provider.FaultInactive, Status: 502}, {Kind: provider.FaultConfig},
		},
	} {
		for _, f := range faults {
			if f.Outage() != want {
				t.Errorf("%+v: outage = %v", f, !want)
			}
		}
	}
}

func TestFaultText(t *testing.T) {
	f := &provider.Fault{Provider: "boat", Op: "create", Kind: provider.FaultFunds, Status: 402, Code: "payment_required"}
	if f.Error() != "boat create: funds (HTTP 402) payment_required" {
		t.Error(f.Error())
	}
	if provider.AsFault(fmt.Errorf("x: %w", f)) != f || provider.AsFault(context.Canceled).Kind != provider.FaultCanceled || provider.AsFault(errors.New("x")).Kind != provider.FaultTerminal || provider.AsFault(nil) != nil {
		t.Error("AsFault")
	}
	if got := provider.SafeCode("a\x1b[31m b" + strings.Repeat("c", 99)); len(got) != 64 || strings.ContainsAny(got, "\x1b[ ") {
		t.Errorf("SafeCode = %q", got)
	}
	now := time.Now()
	if w := (&provider.Fault{RetryAfter: time.Second, RetryAt: now.Add(5 * time.Second)}).Wait(now); w != 5*time.Second {
		t.Errorf("Wait = %s", w)
	}
}

func TestPosture(t *testing.T) {
	type row struct {
		Posture provider.Posture `json:"posture,omitempty"`
	}
	for p, want := range map[provider.Posture]string{provider.PostureStrict: `{}`, provider.PostureAgentProxy: `{"posture":"agent_proxy"}`, provider.PostureAgentLogin: `{"posture":"agent_login"}`} {
		raw, err := json.Marshal(row{p})
		var back row
		if err != nil || string(raw) != want || json.Unmarshal(raw, &back) != nil || back.Posture != p {
			t.Errorf("%d: %s %v, back %d", p, raw, err, back.Posture)
		}
		if got, ok := provider.ParsePosture(p.String()); !ok || got != p {
			t.Errorf("%q: %d", p, got)
		}
	}
	if _, err := json.Marshal(row{provider.PostureAgentLogin + 1}); err == nil {
		t.Error("wrote a posture that nobody knows")
	}
	got := row{provider.PostureAgentProxy}
	if err := json.Unmarshal([]byte(`{"posture":"root"}`), &got); err == nil {
		t.Errorf("read a posture that nobody knows as %q", got.Posture)
	}
	if (provider.Traits{}).Posture != provider.PostureStrict {
		t.Error("an Adapter that says nothing isn't strict")
	}
}

// touched fails a test that lets a request through, and lists one sandbox.
type touched struct {
	provider.Provider
	calls []string
	sb    provider.Sandbox
}

func (c *touched) call(op string, ref provider.Ref) { c.calls = append(c.calls, op+" "+ref.ID) }

func (*touched) Traits() provider.Traits { return provider.Traits{Provider: "x"} }

func (c *touched) Inspect(_ context.Context, ref provider.Ref) (provider.Observation, error) {
	c.call("inspect", ref)
	return provider.Observation{Ref: ref}, nil
}

func (c *touched) List(context.Context, string) iter.Seq2[provider.Sandbox, error] {
	return func(yield func(provider.Sandbox, error) bool) {
		other := c.sb
		other.ID = "other"
		_ = yield(c.sb, nil) && yield(other, nil)
	}
}

func (c *touched) Exec(_ context.Context, ref provider.Ref, _ provider.Command) (provider.ExecResult, error) {
	c.call("exec", ref)
	return provider.ExecResult{}, nil
}

func (c *touched) Put(_ context.Context, ref provider.Ref, _ string, _ io.ReaderAt, _ int64) error {
	c.call("put", ref)
	return nil
}

func (c *touched) Get(_ context.Context, ref provider.Ref, _ string, _ io.Writer, _ int64) (int64, error) {
	c.call("get", ref)
	return 0, nil
}

func (c *touched) Delete(_ context.Context, ref provider.Ref, _ string) (provider.Observation, error) {
	c.call("delete", ref)
	return provider.Observation{Ref: ref}, nil
}

func TestProtect(t *testing.T) {
	owner := provider.Owner{Lease: "l1", Sig: "s"}
	labels := map[string]string{provider.LabelLease: "l1"}
	c := &touched{sb: provider.Sandbox{ID: "golden", Owner: owner, RawLabels: labels}}
	if provider.Protect(c, nil) != provider.Provider(c) {
		t.Error("a wrapper that protects nothing")
	}
	p, ctx := provider.Protect(c, []string{"golden"}), t.Context()
	all := func(ref provider.Ref) map[string]error {
		_, inspect := p.Inspect(ctx, ref)
		_, exec := p.Exec(ctx, ref, provider.Command{})
		_, get := p.Get(ctx, ref, "", nil, 0)
		_, remove := p.Delete(ctx, ref, "k")
		return map[string]error{"inspect": inspect, "exec": exec, "put": p.Put(ctx, ref, "", nil, 0), "get": get, "delete": remove}
	}
	for op, err := range all(provider.Ref{ID: "golden", DeleteOp: "op"}) {
		if f := provider.AsFault(err); f == nil || f.Code != provider.CodeProtected || f.Effect != provider.EffectRejected || f.Kind != provider.FaultIsolation {
			t.Errorf("%s: %v", op, err)
		}
	}
	if len(c.calls) != 0 {
		t.Errorf("the cloud saw %v", c.calls)
	}
	for op, err := range all(provider.Ref{ID: "other"}) {
		if err != nil {
			t.Errorf("%s: %v", op, err)
		}
	}
	if len(c.calls) != 5 {
		t.Errorf("the cloud saw %v", c.calls)
	}
	var rows []provider.Sandbox
	for sb, err := range p.List(ctx, "p") {
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, sb)
	}
	if len(rows) != 2 || rows[0].Owner != (provider.Owner{}) || rows[0].RawLabels[provider.LabelLease] != "l1" || rows[1].Owner != owner {
		t.Errorf("%+v", rows)
	}
}
