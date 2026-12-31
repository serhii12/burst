package provider_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"strings"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func TestMain(m *testing.M) { providertest.Main(m) }

func TestZeroValuesAreSafe(t *testing.T) {
	var (
		f  provider.Fault
		b  provider.Backstop
		p  provider.Phase
		s  provider.Size
		er provider.ExecResult
	)
	if f.Kind != provider.FaultTerminal || f.Effect != provider.EffectUncertain || b != provider.BackstopNone || p != provider.PhaseUnknown || s != provider.SizeUnset || er.Completed {
		t.Fatal("a zero value is not the safe one")
	}
}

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
			{Kind: provider.FaultRateLimited, Effect: provider.EffectRejected, Status: 429}, {Kind: provider.FaultRetryable, Effect: provider.EffectRejected},
		},
		false: {
			{}, {Status: 503}, {Kind: provider.FaultRetryable, Status: 200}, {Kind: provider.FaultRetryable, Status: 404}, {Kind: provider.FaultRetryable, Status: 409},
			{Kind: provider.FaultRetryable, Status: 302}, {Kind: provider.FaultRetryable, Status: 600}, {Kind: provider.FaultRetryable, Status: 999},
			{Kind: provider.FaultRetryable, Effect: provider.EffectAccepted}, {Kind: provider.FaultCanceled, Status: 200}, {Kind: provider.FaultRateLimited, Status: 409},
			{Kind: provider.FaultGone, Status: 404}, {Kind: provider.FaultInactive, Status: 502}, {Kind: provider.FaultConfig}, {Kind: provider.FaultAuth, Status: 401}, {Kind: provider.FaultIsolation},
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
