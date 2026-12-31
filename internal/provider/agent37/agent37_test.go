package agent37

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func TestMain(m *testing.M) { providertest.Main(m) }

func adapter(t *testing.T, c *providertest.Cloud, change func(*Config)) *Adapter {
	t.Helper()
	cfg := Config{
		Account: provider.AccountKey{Provider: "agent37", AccountID: "a37"}, Key: func() string { return providertest.Key },
		UserAgent: "burst/test", ControlURL: c.URL, SandboxURL: c.URL2, Transport: c.Transport, Type: "vm", Region: "eu",
	}
	if change != nil {
		change(&cfg)
	}
	a, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func spec(t *testing.T) provider.Spec {
	o, err := providertest.TestKeyring(t).Sign(provider.Owner{Provider: "agent37", AccountID: "a37", Pool: "p0123456789abcdef", Lease: provider.NewLeaseID(), Expires: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	return provider.Spec{Owner: o, Attempt: 1, Size: provider.SizeSmall, TTL: time.Hour}
}

func TestConformance(t *testing.T) {
	for _, mount := range []bool{true, false} {
		t.Run(fmt.Sprintf("mount_path=%v", mount), func(t *testing.T) {
			t.Parallel()
			c := providertest.NewAgent37(t)
			c.BootPolls, c.NoMountPath = 1, !mount
			wire := providertest.Refusing(t, func(r *http.Request) string {
				if strings.HasSuffix(c.URL2, r.URL.Host) { // the sandbox plane has a header of its own
					return "X-Agent37-Key"
				}
				return "Authorization"
			})
			refused := adapter(t, c, func(c *Config) { c.Key, c.Transport = func() string { return providertest.BadKey }, wire })
			providertest.Conformance(t, providertest.Harness{Provider: adapter(t, c, nil), Keys: providertest.TestKeyring(t), Pool: provider.NewPoolID(), Sizes: []int{0, 1, 73729, 1<<20 + 1}, Rejected: refused, Sent: wire.Sent, Secret: providertest.BadKey})
			for _, r := range c.Requests("", "") {
				if strings.HasSuffix(r.Path, "/stop") || strings.Contains(r.Path, "/v1/files") {
					t.Errorf("called %s", r.Path)
				}
			}
			for _, r := range c.Requests("POST", "/exec") {
				b := r.JSON()
				if b["background"] != nil || b["user"] != nil {
					t.Errorf("exec sends %v", b)
				}
			}
		})
	}
}

func TestCreateBody(t *testing.T) {
	c := providertest.NewAgent37(t)
	s := spec(t)
	if _, err := adapter(t, c, nil).Create(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	r := c.Requests("POST", "/v1/instances")[0]
	b := r.JSON()
	for k, want := range map[string]any{"type": "vm", "region": "eu", "template": "agent37-ubuntu", "auto_sleep": true, "idle_timeout_seconds": 300.0, "auto_delete_seconds": 3600.0, "auto_wake": false, "network": "deny-all", "name": "b-" + s.Owner.Lease} {
		if b[k] != want {
			t.Errorf("%s = %v, want %v", k, b[k], want)
		}
	}
	if bud, ok := b["budget"].(map[string]any); !ok || bud["monthly_cap_micros"] != 0.0 || bud["credit_micros"] != 0.0 {
		t.Errorf("budget %v", bud)
	}
	for _, bad := range []string{"env", "public_ports", "mount_path"} {
		if _, ok := b[bad]; ok {
			t.Errorf("sends %s", bad)
		}
	}
	if meta, _ := json.Marshal(b["metadata"]); len(meta) > 4<<10 || r.Header.Get("Idempotency-Key") != s.Owner.Lease+"-1" {
		t.Errorf("metadata has %d bytes, key %q", len(meta), r.Header.Get("Idempotency-Key"))
	}
}

func TestCreateIsNeverResent(t *testing.T) {
	c := providertest.NewAgent37(t)
	a := adapter(t, c, func(cfg *Config) {
		cfg.Transport = &providertest.FaultyTransport{Base: c.Transport, After: func(int, *http.Request) error { return io.ErrUnexpectedEOF }}
	})
	_, err := a.Create(t.Context(), spec(t))
	if f := provider.AsFault(err); f.Effect != provider.EffectUncertain || len(c.Requests("POST", "/v1/instances")) != 1 {
		t.Errorf("%+v after %d requests", f, len(c.Requests("POST", "/v1/instances")))
	}
}

func TestPreflight(t *testing.T) {
	obj := func(on bool) any { return map[string]any{"enabled": on, "amount_usd": 5} }
	tests := []struct {
		name  string
		topUp any
		tier  string
		allow bool
		kind  provider.FaultKind
		ok    bool
	}{
		{"off", obj(false), "", false, 0, true}, {"on", obj(true), "", false, provider.FaultConfig, false}, {"on and allowed", obj(true), "", true, 0, true},
		{"plain true", true, "", false, provider.FaultConfig, false}, {"plain false", false, "", false, 0, true}, {"null", nil, "", false, provider.FaultConfig, false},
		{"unknown form", "maybe", "", false, provider.FaultConfig, false}, {"past due", obj(false), "past_due", true, provider.FaultFunds, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := providertest.NewAgent37(t)
			c.AutoTopUp, c.Tier = tt.topUp, tt.tier
			info, err := adapter(t, c, func(c *Config) { c.AllowAutoTopUp = tt.allow }).Preflight(t.Context())
			if tt.ok {
				if err != nil || info.MemoryLimitMiB != 40<<10 || (len(info.Warnings) > 0) != tt.allow {
					t.Errorf("%+v %v", info, err)
				}
			} else if f := provider.AsFault(err); f == nil || f.Kind != tt.kind {
				t.Errorf("%v", err)
			}
		})
	}
}

func TestErrorEnvelopes(t *testing.T) {
	c := providertest.NewAgent37(t)
	a := adapter(t, c, nil)
	nested := func(code string) any { return map[string]any{"error": map[string]any{"code": code, "message": "x"}} }
	flat := func(code string) any { return map[string]any{"error": code} }
	exec := func() error {
		_, err := a.Exec(t.Context(), provider.Ref{ID: "i"}, provider.Command{CallID: "l-1", Script: "x", Timeout: time.Second})
		return err
	}
	create := func() error { _, err := a.Create(t.Context(), spec(t)); return err }
	tests := []struct {
		call   func() error
		status int
		body   any
		code   string
		kind   provider.FaultKind
		effect provider.FaultEffect
	}{
		{exec, 404, flat("not_found"), "not_found", provider.FaultGone, provider.EffectRejected},
		{exec, 503, flat("instance_saturated"), "instance_saturated", provider.FaultRetryable, provider.EffectUncertain},
		{exec, 504, nested("try_again"), "try_again", provider.FaultRetryable, provider.EffectUncertain},
		{exec, 402, flat("instance_suspended"), "instance_suspended", provider.FaultFunds, provider.EffectRejected},
		{exec, 502, flat("container_unavailable"), "container_unavailable", provider.FaultInactive, provider.EffectUncertain},
		{create, 409, nested("instance_limit_reached"), "instance_limit_reached", provider.FaultCapacity, provider.EffectRejected},
		{create, 503, nested("no_capacity"), "no_capacity", provider.FaultCapacity, provider.EffectRejected},
		{create, 502, nested("provisioning_failed"), "provisioning_failed", provider.FaultRetryable, provider.EffectUncertain},
		{create, 403, nested("ip_not_allowed"), "ip_not_allowed", provider.FaultAuth, provider.EffectRejected},
		{create, 402, nested("insufficient_balance"), "insufficient_balance", provider.FaultFunds, provider.EffectRejected},
		{create, 500, "text", "", provider.FaultRetryable, provider.EffectUncertain},
	}
	for _, tt := range tests {
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			w.Header().Set("Retry-After", "30") // keeps the client from trying again here
			providertest.WriteJSON(w, tt.status, tt.body)
			return true
		}
		if f := provider.AsFault(tt.call()); f.Kind != tt.kind || f.Effect != tt.effect || f.Code != tt.code {
			t.Errorf("%s: %+v", tt.code, f)
		}
	}
	c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
		providertest.WriteJSON(w, 200, map[string]any{"exit_code": 0, "stdout": "a...b", "truncated": true})
		return true
	}
	if f := provider.AsFault(exec()); f == nil || f.Kind != provider.FaultTerminal {
		t.Errorf("truncated: %+v", f)
	}
	providertest.RefusesLongOutput(t, a, provider.Ref{ID: "i"}, func(stdout string) {
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			providertest.WriteJSON(w, 200, map[string]any{"exit_code": 0, "stdout": stdout, "stderr": "", "truncated": false})
			return true
		}
	})
}

func TestListIsStreamedAndMustBeComplete(t *testing.T) {
	c := providertest.NewAgent37(t)
	a := adapter(t, c, nil)
	row := `{"id":"x%d","status":"running","created":1781222400,"metadata":{"burst.pool":"%s","pad":"` + strings.Repeat("x", 2000) + `"}}`
	send := func(n int, end string) {
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			io.WriteString(w, `{"note":{"data":[1]},"data":[`)
			for i := range n {
				if i > 0 {
					io.WriteString(w, ",")
				}
				pool := "other"
				if i%1000 == 0 {
					pool = "p0123456789abcdef"
				}
				fmt.Fprintf(w, row, i, pool)
			}
			io.WriteString(w, end)
			return true
		}
	}
	count := func() (n int, peak uint64, err error) {
		var m runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&m)
		base := m.HeapAlloc
		for sb, e := range a.List(t.Context(), "p0123456789abcdef") {
			if e != nil {
				return n, peak, e
			}
			if sb.Created.Year() != 2026 {
				t.Errorf("created %s", sb.Created)
			}
			n++
			runtime.GC()
			runtime.ReadMemStats(&m)
			peak = max(peak, m.HeapAlloc-min(base, m.HeapAlloc))
		}
		return n, peak, nil
	}
	send(5000, `]}`)
	n, peak, err := count()
	if n != 5 || err != nil || peak > 4<<20 {
		t.Errorf("%d rows, %d live bytes for a 10 MB list, %v", n, peak, err)
	}
	for _, end := range []string{`,{"id":"y","metadata":{"Env":"a","env":"b"}}]}`, `],"more":false,"info":{"a":[1]}}`, `],"has_more":null} `} {
		send(3, end)
		if _, _, err := count(); err != nil {
			t.Errorf("%s: %v", end, err)
		}
	}
	// Two words about further rows, or one in an unknown spelling, are no clear end.
	for _, end := range []string{`],"more":false,"HAS_MORE":true}`, `],"more":false,"has_more":true}`, `],"more":false,"has_more":false}`, `],"has_more":null,"more":null}`, `],"HAS_MORE":true}`,
		"],\"more\":false,\"HA\u017f_MORE\":true}", "],\"HA\u017f_MORE\":true}", "],\"ha\u017fMore\":true}", "],\"next_cur\u017for\":\"B\"}", `],"has-more":true}`,
		`],"HAS_MORE":false}`, `],"More":false}`, `],"hasMore":true}`, `],"more":false,"next_cursor":"B"}`, `],"nextCursor":"B"}`} {
		send(3, end)
		if _, _, err := count(); err == nil {
			t.Errorf("a list that ends with %q counts as complete", end)
		}
	}
	for _, end := range []string{"", ",", `,{"id":`, "]", `],"more":`, `],"more":true}`, `],"has_more":true}`, `],"data":[]}`, `]}{"data":[]}`, `]} x`,
		`],"more":true,"more":false}`, `],"has_more":true,"HAS_MORE":false}`, `],"info":{"a":1,"a":2}}`, `,{"id":"y","id":"z"}]}`, `,{"id":"y","metadata":{"burst.pool":"a","burst.pool":"b"}}]}`} {
		send(3, end)
		if _, _, err := count(); err == nil {
			t.Errorf("a list that ends with %q counts as complete", end)
		}
	}
	// One huge row must not fill the memory before it fails.
	c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
		io.WriteString(w, `{"data":[{"id":"x","metadata":{"pad":"`)
		for range 64 {
			io.WriteString(w, strings.Repeat("x", 1<<20))
		}
		io.WriteString(w, `"}}]}`)
		return true
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if _, _, err := count(); err == nil || !strings.Contains(err.Error(), "too large") {
		t.Errorf("a 64 MB row: %v", err)
	}
	if runtime.ReadMemStats(&after); after.TotalAlloc-before.TotalAlloc > 80<<20 { // the server side sends 64 MB
		t.Errorf("%d MB for one bad row", (after.TotalAlloc-before.TotalAlloc)>>20)
	}
	c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
		io.WriteString(w, `{"items":[]}`)
		return true
	}
	if _, _, err := count(); err == nil {
		t.Error("a list without data counts as empty")
	}
}

// TestWatchdogWithoutTimeout runs the wrapper in each plain shell of this machine. dash has no job
// control without a terminal, so it can't make the process group itself.
func TestWatchdogWithoutTimeout(t *testing.T) {
	shells := []string{"sh"}
	if _, err := exec.LookPath("dash"); err == nil {
		shells = append(shells, "dash")
	}
	for name, hide := range map[string]string{"timeout": "", "bash only": "timeout() { return 127; }\n"} {
		for _, shell := range shells {
			t.Run(name+"/"+shell, func(t *testing.T) {
				t.Parallel()
				g := providertest.NewShellGuest(t)
				g.Shell = []string{shell, "-c"}
				run := func(script string, limit int64) (provider.ExecResult, time.Duration) {
					t.Helper()
					began := time.Now()
					res, err := g.Exec(t.Context(), provider.Command{Script: hide + wrap(script, limit), Timeout: 15 * time.Second})
					if err != nil {
						t.Error(err)
					}
					return res, time.Since(began)
				}
				if res, took := run("echo \"it's up\"; sleep 20", 1); res.Exit == 0 || string(res.Stdout) != "it's up\n" || took > 9*time.Second {
					t.Errorf("%+v after %s", res, took)
				}
				if res, took := run("exit 5", 30); res.Exit != 5 || took > 9*time.Second {
					t.Errorf("%+v after %s", res, took)
				}
				// A child of the script dies with it, although the script itself only waits.
				if res, took := run(`echo x > started; bash -c "sleep 6 && echo x > late" >/dev/null 2>&1; true`, 3); res.Exit == 0 || took > 11*time.Second {
					t.Errorf("%+v after %s", res, took)
				}
				if res, _ := run("sleep 5; [ -f started ] && [ ! -e late ] && echo stopped", 12); string(res.Stdout) != "stopped\n" {
					t.Errorf("the child outlived the time limit: %+v", res)
				}
				if hide == "" {
					return // GNU timeout has its own rule for what outlives the script
				}
				// The script ends at the first signal, but its child takes no notice of it.
				if res, took := run(`echo x > armed; bash -c "trap \"\" TERM; sleep 9; echo x > stubborn" >/dev/null 2>&1; true`, 1); res.Exit != 124 || len(res.Stderr) != 0 || took > 11*time.Second {
					t.Errorf("%+v after %s", res, took)
				}
				if res, _ := run("sleep 10; [ -f armed ] && [ ! -e stubborn ] && echo stopped", 14); string(res.Stdout) != "stopped\n" {
					t.Errorf("the stubborn child outlived the time limit: %+v", res)
				}
			})
		}
	}
}

func TestQuotedScriptLimit(t *testing.T) {
	c := providertest.NewAgent37(t)
	a := adapter(t, c, nil)
	script := strings.Repeat("'", 40<<10) // four bytes each after quoting
	if _, err := a.Exec(t.Context(), provider.Ref{ID: "i"}, provider.Command{CallID: "l-1", Script: script, Timeout: time.Second}); provider.AsFault(err).Effect != provider.EffectRejected || len(c.Requests("", "")) != 0 {
		t.Errorf("%v", err)
	}
	if err := a.Put(t.Context(), provider.Ref{ID: "i", WorkDir: "/w/burst"}, "/etc/x", bytes.NewReader(nil), 0); err == nil {
		t.Error("path jail")
	}
}

func TestConfigRules(t *testing.T) {
	good := Config{Account: provider.AccountKey{Provider: "agent37", AccountID: "w"}, Key: func() string { return "k" }, Type: "vm", Region: "us"}
	if _, err := New(good); err != nil {
		t.Fatal(err)
	}
	for i, change := range []func(*Config){
		func(c *Config) { c.Type = "default" }, func(c *Config) { c.Region = "mars" }, func(c *Config) { c.Allow = []string{"fd00::/8"} },
		func(c *Config) { c.Allow = []string{"2001:db8::1"} }, func(c *Config) { c.DiskGB = 1 }, func(c *Config) { c.OpenNetwork, c.Allow = true, []string{"a.com"} }, func(c *Config) { c.Parallel = 9 },
		func(c *Config) { c.Parallel = 3 }, func(c *Config) { c.Size, c.DiskGB = provider.SizeSmall, 61 }, func(c *Config) { c.Type = "performance" },
		func(c *Config) { c.Type, c.Template = "performance", "agent37-ubuntu" }, func(c *Config) { c.Type, c.Template = "performance", "agent37-android" },
	} {
		c := good
		change(&c)
		if _, err := New(c); err == nil {
			t.Errorf("rule %d is missing", i)
		}
	}
}

func TestPreflightNeedsClearBilling(t *testing.T) {
	refused := func(name string, change map[string]any, kind provider.FaultKind) {
		t.Helper()
		c := providertest.NewAgent37(t)
		c.Billing = change
		if info, err := adapter(t, c, nil).Preflight(t.Context()); provider.AsFault(err) == nil || provider.AsFault(err).Kind != kind {
			t.Errorf("%s: %+v %v", name, info, err)
		}
	}
	refused("no memory limit", map[string]any{"memory_limit_gb": nil}, provider.FaultConfig)
	refused("zero memory limit", map[string]any{"memory_limit_gb": 0}, provider.FaultConfig)
	refused("no word about top-up", map[string]any{"auto_top_up": nil}, provider.FaultConfig)
	refused("top-up without a state", map[string]any{"auto_top_up": map[string]any{"amount_usd": 5}}, provider.FaultConfig)

	c := providertest.NewAgent37(t)
	info, err := adapter(t, c, nil).Preflight(t.Context())
	if err != nil || !info.PaidPlan || info.Plan != "tier 1" || !slices.Equal(info.Balance, []string{"$42.50 left"}) || len(info.Warnings) != 0 {
		t.Errorf("%+v %v", info, err)
	}
	c.Billing = map[string]any{"tier": 0, "balance_usd": 0.4}
	if info, err = adapter(t, c, nil).Preflight(t.Context()); err != nil || info.PaidPlan || len(info.Warnings) != 1 {
		t.Errorf("the free credit: %+v %v", info, err)
	}
}

func TestDiskIsNeverClamped(t *testing.T) {
	c := providertest.NewAgent37(t)
	a := adapter(t, c, func(c *Config) { c.DiskGB = 80 }) // the size comes later
	s := spec(t)
	if _, err := a.Create(t.Context(), s); provider.AsFault(err) == nil || provider.AsFault(err).Kind != provider.FaultConfig || len(c.Requests("", "")) != 0 {
		t.Errorf("small with 80 GB: %v", err)
	}
	s.Size = provider.SizeMedium
	if _, err := a.Create(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(c.Requests("POST", "/v1/instances")[0].Body), `"disk":80`) {
		t.Error("the disk size changed")
	}
}

func TestNetworkForms(t *testing.T) {
	for want, change := range map[string]func(*Config){
		`"network":"deny-all"`: nil, `"network":"allow-all"`: func(c *Config) { c.OpenNetwork = true }, `"network":{"allow":["a.com"]}`: func(c *Config) { c.Allow = []string{"a.com"} },
	} {
		c := providertest.NewAgent37(t)
		if _, err := adapter(t, c, change).Create(t.Context(), spec(t)); err != nil {
			t.Fatal(err)
		}
		if body := string(c.Requests("POST", "/v1/instances")[0].Body); !strings.Contains(body, want) {
			t.Errorf("%s is not in %s", want, body)
		}
	}
}

func TestOnlyADeletedInstanceIsGone(t *testing.T) {
	c := providertest.NewAgent37(t)
	a := adapter(t, c, nil)
	for _, tt := range []struct {
		status int
		code   string
		gone   bool
	}{{404, "not_found", true}, {409, "auto_wake_disabled", false}, {502, "container_unavailable", false}, {503, "wake_failed", false}} {
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			w.Header().Set("Retry-After", "30")
			providertest.WriteJSON(w, tt.status, map[string]any{"error": map[string]any{"code": tt.code}})
			return true
		}
		del, _ := a.Delete(t.Context(), provider.Ref{ID: "i"}, "k")
		look, _ := a.Inspect(t.Context(), provider.Ref{ID: "i"})
		if (del.Phase == provider.PhaseGone) != tt.gone || (look.Phase == provider.PhaseGone) != tt.gone {
			t.Errorf("%s: delete %s, inspect %s", tt.code, del.Phase, look.Phase)
		}
	}
}

// TestSettledRefusalIsNotRepeated: "no capacity" comes as a 5xx, but it surely
// changed nothing, so the caller hears it at once.
func TestSettledRefusalIsNotRepeated(t *testing.T) {
	c := providertest.NewAgent37(t)
	a := adapter(t, c, nil)
	c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
		providertest.WriteJSON(w, 503, map[string]any{"error": "no_capacity"})
		return true
	}
	_, err := a.Exec(t.Context(), provider.Ref{ID: "i"}, provider.Command{CallID: "l-1", Script: "x", Timeout: time.Second})
	if f := provider.AsFault(err); f.Kind != provider.FaultCapacity || f.Effect != provider.EffectRejected || len(c.Requests("", "")) != 1 {
		t.Errorf("%+v after %d requests", f, len(c.Requests("", "")))
	}
}

// TestQueuedCommandNeverWakesASleeper lets commands wait behind the Pacer until
// their cutoff has passed. None may leave, neither a command nor a file part.
func TestQueuedCommandNeverWakesASleeper(t *testing.T) {
	c := providertest.NewAgent37(t)
	pacer := httpx.NewPacer(1, 0, 0)
	a := adapter(t, c, func(c *Config) { c.Pacer = pacer })
	ref := provider.Ref{ID: "i", WorkDir: "/w/burst"}
	for name, call := range map[string]func() error{
		"exec": func() error {
			_, err := a.Exec(t.Context(), ref, provider.Command{CallID: "l-1", Script: "x", Timeout: time.Second})
			return err
		},
		"put": func() error {
			return a.Put(t.Context(), ref, "/w/burst/f", bytes.NewReader(make([]byte, 1<<20)), 1<<20)
		},
		"get": func() error { _, err := a.Get(t.Context(), ref, "/w/burst/f", io.Discard, 10); return err },
	} {
		release, err := pacer.Acquire(t.Context(), false)
		if err != nil {
			t.Fatal(err)
		}
		time.AfterFunc(120*time.Millisecond, release)
		ref.NotAfter = time.Now().Add(40 * time.Millisecond)
		if f := provider.AsFault(call()); f == nil || f.Code != provider.CodeTooLate || f.Effect != provider.EffectRejected {
			t.Errorf("%s: %v", name, f)
		}
	}
	if n := len(c.Requests("", "")); n != 0 {
		t.Errorf("%d requests left after the cutoff", n)
	}
}

// TestAnUnclearErrorProvesNothing: a code that comes twice, or no JSON at all, leaves
// open whether the machine still exists.
func TestAnUnclearErrorProvesNothing(t *testing.T) {
	c := providertest.NewAgent37(t)
	providertest.ProvesNothing(t, adapter(t, c, nil), provider.Ref{ID: "i"}, "auto_wake_disabled", "not_found", func(status int, body string) {
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			w.WriteHeader(status)
			w.Write([]byte(body))
			return true
		}
	})
}

// TestAnswersNameTheirInstance: the Adapter hands on the ID of the reply, and never fills
// in the one that was asked for.
func TestAnswersNameTheirInstance(t *testing.T) {
	c := providertest.NewAgent37(t)
	a := adapter(t, c, nil)
	for _, id := range []string{"other", ""} {
		for _, done := range []bool{true, false} {
			c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
				fmt.Fprintf(w, `{"id":%q,"status":"deleted","deleted":%v}`, id, done)
				return true
			}
			if obs, err := a.Inspect(t.Context(), provider.Ref{ID: "i"}); err != nil || obs.Ref.ID != id {
				t.Errorf("inspect: %+v %v", obs, err)
			}
			obs, err := a.Inspect(t.Context(), provider.Ref{ID: "i", DeleteOp: "deleted"})
			providertest.RefusesReply(t, "a deletion that runs", id, obs, err)
			obs, err = a.Delete(t.Context(), provider.Ref{ID: "i"}, "k")
			providertest.RefusesReply(t, fmt.Sprintf("delete, done=%v", done), id, obs, err)
		}
	}
}
