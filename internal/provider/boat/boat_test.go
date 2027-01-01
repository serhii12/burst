package boat

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func TestMain(m *testing.M) { providertest.Main(m) }

func adapter(t *testing.T, c *providertest.Cloud, change func(*Config)) *Adapter {
	t.Helper()
	cfg := Config{
		Account: provider.AccountKey{Provider: "boat", AccountID: "org_1"}, Key: func() string { return providertest.Key },
		UserAgent: "burst/test", Endpoint: c.URL, Transport: c.Transport, Org: "org_1",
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

func spec(t *testing.T, ttl time.Duration) provider.Spec {
	o, err := providertest.TestKeyring(t).Sign(provider.Owner{Provider: "boat", AccountID: "org_1", Pool: "p0123456789abcdef", Lease: provider.NewLeaseID(), Expires: time.Now().Add(ttl)})
	if err != nil {
		t.Fatal(err)
	}
	return provider.Spec{Owner: o, Attempt: 1, Size: provider.SizeMedium, TTL: ttl}
}

func TestConformance(t *testing.T) {
	for _, mode := range []string{"signed links", "inbound closed", "links disabled", "fork", "login", "login fork"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			c := providertest.NewBoat(t)
			c.BootPolls, c.DeletePolls, c.InboundClosed = 1, 2, mode == "inbound closed"
			c.Tier, c.NetPolls = "500", 2
			a := adapter(t, c, func(c *Config) {
				if c.DisablePresigned = mode == "links disabled"; c.DisablePresigned { // and the whole way with network rules
					c.Egress, c.InboundClosed = []string{"registry.npmjs.org", "github.com"}, true
				}
				if strings.HasSuffix(mode, "fork") {
					c.ForkOf = providertest.Template
				}
				if strings.HasPrefix(mode, "login") {
					agents(c)
				}
			})
			p := provider.Provider(a)
			if strings.HasPrefix(mode, "login") {
				c.AddAgentEnvironment()
				c.AddAgentTemplate()
			}
			if strings.HasSuffix(mode, "fork") {
				if mode == "fork" {
					c.AddTemplate()
				}
				c.WipePolls = 2
				p = provider.Protect(a, []string{providertest.Template})
			}
			sizes := []int{0, 1, directMax, directMax + 1, 9 << 20}
			if mode == "signed links" {
				sizes[4] = 20 << 20 // the other two share the way in pieces
			}
			wire := providertest.Refusing(t, func(*http.Request) string { return "Authorization" })
			refused := adapter(t, c, func(c *Config) { c.Key, c.Transport = func() string { return providertest.BadKey }, wire })
			providertest.Conformance(t, providertest.Harness{Provider: p, Keys: providertest.TestKeyring(t), Pool: provider.NewPoolID(), Sizes: sizes, Rejected: refused, Sent: wire.Sent, Secret: providertest.BadKey})
			links, signed := len(c.Requests("POST", "-url")), len(c.Requests("", "/signed/"))
			switch mode {
			case "signed links", "fork", "login", "login fork":
				if links != 4 || signed != 4 {
					t.Errorf("%d links, %d signed calls for two large files", links, signed)
				}
			case "inbound closed":
				if links != 4 || signed != 0 {
					t.Errorf("%d links, %d signed calls", links, signed)
				}
			case "links disabled":
				if links != 0 || signed != 0 {
					t.Errorf("%d links, %d signed calls", links, signed)
				}
			}
			if strings.HasSuffix(mode, "fork") {
				if left := c.Alive(); len(left) != 1 || left[0] != providertest.Template || len(c.Requests("POST", "/fork")) != 2 {
					t.Errorf("left %v after %d forks", left, len(c.Requests("POST", "/fork")))
				}
			}
			for _, r := range c.Requests("", "/api/v1/") {
				if r.Header.Get("X-Boat-Org") != "org_1" {
					t.Fatalf("%s has no org header", r.Path)
				}
			}
			for _, r := range c.Requests("DELETE", "") {
				if !strings.HasSuffix(r.Path, r.Header.Get("X-Ascii-Confirm-Delete")) {
					t.Error("confirmation header")
				}
			}
			if len(c.Requests("GET", "/deletion-operations/bdop_")) < 2 {
				t.Error("the delete operation was not polled")
			}
		})
	}
}

func TestCreateBody(t *testing.T) {
	c := providertest.NewBoat(t)
	c.Tier = "500"
	if _, err := adapter(t, c, nil).Create(t.Context(), spec(t, time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := adapter(t, c, func(c *Config) { c.From, c.Egress = "node22", []string{"github.com"} }).Create(t.Context(), spec(t, time.Hour)); err != nil {
		t.Fatal(err)
	}
	reqs := c.Requests("POST", "/sandboxes")
	for i, r := range reqs {
		for _, want := range []string{`"noEnv":true`, `"snapshots":false`, `"monitoring":false`, `"failFast":true`, `"ttlSeconds":3720`, `"type":"default"`} {
			if !strings.Contains(string(r.Body), want) {
				t.Errorf("%d misses %s", i, want)
			}
		}
		if (strings.Contains(string(r.Body), `"keepFiles":false`)) != (i == 1) {
			t.Errorf("%d: keepFiles in %s", i, r.Body)
		}
		for _, bad := range []string{"environment", "env", "count", "setupScript", "prompt"} {
			if _, ok := r.JSON()[bad]; ok {
				t.Errorf("sends %s", bad)
			}
		}
	}
	if n, ok := reqs[1].JSON()["network"].(map[string]any); !ok || n["mode"] != "allow" {
		t.Errorf("network %v", n)
	}
}

func TestIsolationIsCheckedInTheReply(t *testing.T) {
	c := providertest.NewBoat(t)
	a := adapter(t, c, nil)
	created, err := a.Create(t.Context(), spec(t, time.Hour))
	if err != nil || created.Ref.ID == "" {
		t.Fatal(created, err)
	}
	for _, code := range []string{"holds_creator_logins", "isolation_unproven"} {
		c.HoldsLogins, c.LoginsUnknown = true, code == "isolation_unproven" // a missing flag proves nothing
		obs, err := a.Inspect(t.Context(), created.Ref)
		if f := provider.AsFault(err); f == nil || f.Kind != provider.FaultIsolation || f.Code != code || obs.Phase == provider.PhaseReady {
			t.Errorf("%s: %+v %v", code, obs, err)
		}
	}
}

func TestPreflight(t *testing.T) {
	c := providertest.NewBoat(t)
	for name, change := range map[string]func(*Config){
		"machine class": func(c *Config) { c.Size = provider.SizeLarge }, "egress": func(c *Config) { c.Egress = []string{"x.com"} }, "inbound": func(c *Config) { c.InboundClosed = true },
	} {
		if _, err := adapter(t, c, change).Preflight(t.Context()); provider.AsFault(err) == nil || provider.AsFault(err).Kind != provider.FaultConfig {
			t.Errorf("%s: %v", name, err)
		}
	}
	info, err := adapter(t, c, func(c *Config) { c.Size = provider.SizeMedium }).Preflight(t.Context())
	if err != nil || !info.PaidPlan || info.Plan != "box_20" || info.VerifiedID != "org_1" || info.Starts != (provider.StartLimits{PerMinute: 12, PerHour: 60, PerDay: 200, UsedHour: 3, UsedDay: 3}) ||
		strings.Join(info.Balance, ", ") != "87.5 included VM hours left, $3.25 in the wallet" {
		t.Errorf("%+v %v", info, err)
	}
	if r := c.Requests("GET", "/limits")[0]; r.Query.Get("include") != "features" {
		t.Errorf("%v", r.Query)
	}
}

func TestExecReplies(t *testing.T) {
	c := providertest.NewBoat(t)
	a := adapter(t, c, nil)
	base := func() map[string]any {
		return map[string]any{"ok": true, "type": "command.finished", "exitCode": 0, "stdout": "x"}
	}
	tests := []struct {
		name   string
		change func(map[string]any)
		kind   provider.FaultKind
	}{
		{"not ok", func(m map[string]any) { m["ok"] = false }, provider.FaultTerminal},
		{"wrong type", func(m map[string]any) { m["type"] = "command.started" }, provider.FaultTerminal},
		{"stdout cut", func(m map[string]any) { m["stdoutTruncated"] = true }, provider.FaultTerminal},
		{"stderr cut", func(m map[string]any) { m["stderrTruncated"] = true }, provider.FaultTerminal},
		{"oom", func(m map[string]any) { m["oomKilled"] = true }, provider.FaultTerminal},
		{"timeout", func(m map[string]any) { m["timedOut"] = true }, provider.FaultRetryable},
		{"no exit code", func(m map[string]any) { m["exitCode"] = nil }, provider.FaultRetryable},
	}
	for _, tt := range tests {
		m := base()
		tt.change(m)
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			providertest.WriteJSON(w, 200, m)
			return true
		}
		res, err := a.Exec(t.Context(), provider.Ref{ID: "bx_aaaaaaaa"}, provider.Command{CallID: "l-1", Script: "x", Timeout: time.Second})
		if f := provider.AsFault(err); f == nil || f.Kind != tt.kind || res.Completed {
			t.Errorf("%s: %+v %v", tt.name, res, err)
		}
	}
	providertest.RefusesLongOutput(t, a, provider.Ref{ID: "bx_aaaaaaaa"}, func(stdout string) {
		m := base()
		m["stdout"], m["stdoutTruncated"], m["stderrTruncated"], m["timedOut"] = stdout, false, false, false
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			providertest.WriteJSON(w, 200, m)
			return true
		}
	})
}

func TestErrorMapping(t *testing.T) {
	c := providertest.NewBoat(t)
	a := adapter(t, c, nil)
	tests := []struct {
		status int
		code   string
		extra  map[string]any
		after  string
		kind   provider.FaultKind
		effect provider.FaultEffect
		wait   time.Duration
	}{
		{429, "rate_limited", map[string]any{"retryAfterSeconds": 33}, "", provider.FaultRateLimited, provider.EffectRejected, 33 * time.Second},
		{429, "rate_limited", map[string]any{"retryAfterSeconds": 33}, "55", provider.FaultRateLimited, provider.EffectRejected, 55 * time.Second},
		{503, "no_ready_machine", map[string]any{"retryAfterSeconds": 5}, "5", provider.FaultCapacity, provider.EffectRejected, 5 * time.Second},
		{503, "service_unavailable", nil, "120", provider.FaultCapacity, provider.EffectUncertain, 120 * time.Second},
		{403, "machine_class_plan_required", nil, "", provider.FaultConfig, provider.EffectRejected, 0},
		{402, "payment_required", nil, "", provider.FaultFunds, provider.EffectRejected, 0},
		{403, "org_suspended", nil, "", provider.FaultFunds, provider.EffectRejected, 0},
		{429, "trial_compute_limit_reached", nil, "", provider.FaultFunds, provider.EffectRejected, 0},
		{409, "sandbox_restoring", nil, "7", provider.FaultRetryable, provider.EffectRejected, 7 * time.Second},
		{400, "machine_not_running", nil, "", provider.FaultInactive, provider.EffectRejected, 0},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprint(tt.code, tt.after), func(t *testing.T) {
			c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
				e := providertest.BoatError(tt.status, tt.code)
				for k, v := range tt.extra {
					e[k] = v
				}
				if tt.after != "" {
					w.Header().Set("Retry-After", tt.after)
				}
				providertest.WriteJSON(w, tt.status, e)
				return true
			}
			_, err := a.Create(t.Context(), spec(t, time.Hour))
			if f := provider.AsFault(err); f.Kind != tt.kind || f.Effect != tt.effect || f.RetryAfter != tt.wait || f.Code != tt.code {
				t.Errorf("%+v", f)
			}
		})
	}
}

func TestArchivedAndPagedList(t *testing.T) {
	c := providertest.NewBoat(t)
	a := adapter(t, c, nil)
	for range 3 {
		if _, err := a.Create(t.Context(), spec(t, time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	c.SetState(c.Alive()[0], "archived")
	n, inactive := 0, 0
	for sb, err := range a.List(t.Context(), "p0123456789abcdef") {
		if err != nil {
			t.Fatal(err)
		}
		if n++; sb.Phase == provider.PhaseInactive {
			inactive++
		}
	}
	if n != 3 || inactive != 1 || len(c.Requests("GET", "/sandboxes")) != 2 {
		t.Errorf("%d rows, %d inactive", n, inactive)
	}
}

// TestListNeedsAClearEnd: only a page that says so ends a list. Any other one
// may hide a sandbox, and then nobody may count it as gone.
func TestListNeedsAClearEnd(t *testing.T) {
	c := providertest.NewBoat(t)
	a := adapter(t, c, nil)
	for name, tt := range map[string]struct {
		page string
		ok   bool
	}{
		"end":                    {`"sandboxes":[],"pageInfo":{"hasMore":false,"nextCursor":null,"limit":100}`, true},
		"more without a cursor":  {`"sandboxes":[],"pageInfo":{"hasMore":true,"nextCursor":null}`, false},
		"more, empty cursor":     {`"sandboxes":[],"pageInfo":{"hasMore":true,"nextCursor":""}`, false},
		"more, no cursor field":  {`"sandboxes":[],"pageInfo":{"hasMore":true}`, false},
		"end without a cursor":   {`"sandboxes":[],"pageInfo":{"hasMore":false}`, false},
		"a cursor but no more":   {`"sandboxes":[],"pageInfo":{"hasMore":false,"nextCursor":"x"}`, false},
		"no hasMore":             {`"sandboxes":[],"pageInfo":{"nextCursor":null}`, false},
		"hasMore is null":        {`"sandboxes":[],"pageInfo":{"hasMore":null,"nextCursor":null}`, false},
		"hasMore is a text":      {`"sandboxes":[],"pageInfo":{"hasMore":"false","nextCursor":null}`, false},
		"no pageInfo":            {`"sandboxes":[]`, false},
		"pageInfo is null":       {`"sandboxes":[],"pageInfo":null`, false},
		"cursor in an old place": {`"sandboxes":[],"nextCursor":null`, false},
		"hasMore twice":          {`"sandboxes":[],"pageInfo":{"hasMore":true,"hasMore":false,"nextCursor":null}`, false},
		"hasMore in two cases":   {`"sandboxes":[],"pageInfo":{"hasMore":true,"hasmore":false,"nextCursor":null}`, false},
		"hasMore with a long s":  {`"sandboxes":[],"pageInfo":{"hasMore":false,"haſMore":true,"nextCursor":null}`, false},
		"cursor twice":           {`"sandboxes":[],"pageInfo":{"hasMore":false,"nextCursor":"B","nextCursor":null}`, false},
		"pageInfo twice":         {`"sandboxes":[],"pageInfo":{"hasMore":true,"nextCursor":"B"},"pageInfo":{"hasMore":false,"nextCursor":null}`, false},
		"a row with two IDs":     {`"sandboxes":[{"id":"a","id":"b"}],"pageInfo":{"hasMore":false,"nextCursor":null}`, false},
		"no sandboxes":           {`"pageInfo":{"hasMore":false,"nextCursor":null}`, false},
	} {
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			w.Write([]byte(`{"ok":true,"type":"sandbox.list",` + tt.page + `}`))
			return true
		}
		before := len(c.Requests("GET", ""))
		_, found, err := provider.Find(t.Context(), a, "p0123456789abcdef", "l")
		if (err == nil) != tt.ok || found || len(c.Requests("GET", ""))-before != 1 {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestPreflightTellsTheUsedStarts(t *testing.T) {
	c := providertest.NewBoat(t)
	for _, tt := range []struct {
		minute map[string]any
		used   int
	}{
		{map[string]any{"limit": 12, "used": 0, "remaining": 1}, 11}, // the careful number
		{map[string]any{"limit": 12, "used": 7}, 7},
	} {
		c.Limits = map[string]any{"starts": map[string]any{"minute": tt.minute}}
		info, err := adapter(t, c, nil).Preflight(t.Context())
		if err != nil || info.Starts != (provider.StartLimits{PerMinute: 12, UsedMinute: tt.used}) {
			t.Errorf("%v: %+v %v", tt.minute, info.Starts, err)
		}
	}
}

func TestSignedUploadFailureIsNotHidden(t *testing.T) {
	c := providertest.NewBoat(t)
	a := adapter(t, c, nil)
	obs, err := a.Create(t.Context(), spec(t, time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
		if strings.HasPrefix(r.URL.Path, "/signed/") {
			w.WriteHeader(500)
			return true
		}
		return false
	}
	big := make([]byte, directMax+1)
	if err := a.Put(t.Context(), obs.Ref, workDir+"/f", bytes.NewReader(big), int64(len(big))); err == nil || strings.Contains(err.Error(), "sig=") {
		t.Errorf("%v", err)
	}
}

func TestConfigRules(t *testing.T) {
	good := Config{Account: provider.AccountKey{Provider: "boat", AccountID: "w"}, Key: func() string { return "k" }}
	for i, change := range []func(*Config){func(c *Config) { c.From = "bsh_x" }, func(c *Config) { c.DenyEgress, c.Egress = true, []string{"a"} }, func(c *Config) { c.Key = nil },
		func(c *Config) { c.ForkOf, c.From = "bx_abcdef23", "node22" }, func(c *Config) { c.ForkOf = "bx_abcdef2" }, func(c *Config) { c.ForkOf = "bx_abcdef234" },
		func(c *Config) { c.ForkOf = "bx_abcdef2/" }, func(c *Config) { c.ForkOf = "bx_abc/ef23" }, func(c *Config) { c.ForkOf = "bx_abc?ef23" }, func(c *Config) { c.ForkOf = "bx_abc ef23" },
		func(c *Config) { c.ForkOf = "bx_abcdef23\n" }, func(c *Config) { c.ForkOf = "../abcdef23" }, func(c *Config) { c.ForkOf = "BX_ABCDEF23" }, func(c *Config) { c.ForkOf = "bx_abcdel10" }, func(c *Config) { c.ForkOf = "abcdef23" },
		func(c *Config) { c.Egress = []string{"a", ""} }, func(c *Config) { c.Egress = []string{"a", "b", "a"} },
		func(c *Config) { c.Environment = "a" }, func(c *Config) { c.AllowGithub = true }, func(c *Config) { c.AllowProviderAgents = "login" }, func(c *Config) { c.AllowProviderAgents, c.Environment = "proxy", "a" },
		func(c *Config) { c.AllowProviderAgents, c.Environment = "Login", "a" }, func(c *Config) { c.AllowProviderAgents, c.Environment = "login", "a b" },
		func(c *Config) { c.AllowProviderAgents, c.Environment = "login", strings.Repeat("a", 121) }} {
		c := good
		change(&c)
		if _, err := New(c); err == nil {
			t.Errorf("rule %d is missing", i)
		}
	}
}

// TestErrorForms covers what BoatError doesn't build: a plain string as "error",
// and details that say whether another try helps.
func TestErrorForms(t *testing.T) {
	c := providertest.NewBoat(t)
	a := adapter(t, c, nil)
	details := func(code string, again bool) string {
		return fmt.Sprintf(`{"ok":false,"error":{"code":%q,"message":"x","status":409,"details":{"retryable":%v,"retryAfter":9}}}`, code, again)
	}
	for _, tt := range []struct {
		status int
		body   string
		code   string
		kind   provider.FaultKind
		effect provider.FaultEffect
		wait   time.Duration
	}{
		{403, `{"error":"plan_required","perk":"networkControls","requiredPlanDollars":500}`, "plan_required", provider.FaultConfig, provider.EffectRejected, 0},
		{429, `{"error":"slow","retryAfter":44}`, "slow", provider.FaultRateLimited, provider.EffectRejected, 44 * time.Second},
		{401, `{"error":"api_key_expired"}`, "api_key_expired", provider.FaultAuth, provider.EffectRejected, 0},
		{409, details("sandbox_direct_failed", true), "sandbox_direct_failed", provider.FaultRetryable, provider.EffectRejected, 9 * time.Second},
		{409, details("sandbox_direct_failed", false), "sandbox_direct_failed", provider.FaultTerminal, provider.EffectRejected, 9 * time.Second},
		{504, details("sandbox_unresponsive", true), "sandbox_unresponsive", provider.FaultRetryable, provider.EffectUncertain, 9 * time.Second},
		{504, details("sandbox_unresponsive", false), "sandbox_unresponsive", provider.FaultTerminal, provider.EffectUncertain, 9 * time.Second},
		{403, `{"code":"plan_required","error":7,"retryAfterSeconds":"soon"}`, "plan_required", provider.FaultConfig, provider.EffectRejected, 0},
		{409, `{"code":"sandbox_deleted","error":{"code":"sandbox_not_ready"}}`, "sandbox_deleted", provider.FaultRetryable, provider.EffectUncertain, 0},
		{404, `{"code":"not_found","error":"Sandbox not found"}`, "not_found", provider.FaultGone, provider.EffectRejected, 0},
		{502, `<html>`, "", provider.FaultRetryable, provider.EffectUncertain, 0},
	} {
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			w.WriteHeader(tt.status)
			w.Write([]byte(tt.body))
			return true
		}
		_, err := a.Exec(t.Context(), provider.Ref{ID: "bx_aaaaaaaa"}, provider.Command{CallID: "l-1", Script: "x", Timeout: time.Second})
		if f := provider.AsFault(err); f.Code != tt.code || f.Kind != tt.kind || f.Effect != tt.effect || f.RetryAfter != tt.wait {
			t.Errorf("%s: %+v", tt.body, f)
		}
	}
}

func TestPreflightKnowsWhetherAStartIsPossible(t *testing.T) {
	gone := func(limit int) map[string]any { return map[string]any{"limit": limit, "used": limit, "remaining": 0} }
	for name, tt := range map[string]struct {
		limits map[string]any
		change func(*Config)
		kind   provider.FaultKind
		wait   time.Duration
	}{
		"minute used up":         {map[string]any{"starts": map[string]any{"minute": gone(12)}}, nil, provider.FaultRateLimited, time.Minute},
		"day used up":            {map[string]any{"starts": map[string]any{"minute": gone(12), "day": gone(200)}}, nil, provider.FaultRateLimited, 15 * time.Minute},
		"no remaining field":     {map[string]any{"starts": map[string]any{"hour": map[string]any{"limit": 60, "used": 60}}}, nil, provider.FaultRateLimited, 5 * time.Minute},
		"all sandboxes in use":   {map[string]any{"canStart": false, "activeSandboxes": 100, "maxActiveSandboxes": 100}, nil, provider.FaultCapacity, time.Minute},
		"blocked by the owner":   {map[string]any{"canStart": false, "startBlockedReason": "billing_past_due"}, nil, provider.FaultFunds, 0},
		"class not in the reply": {map[string]any{"machineTypes": []any{}}, func(c *Config) { c.Size = provider.SizeMedium }, provider.FaultConfig, 0},
		"another team":           {map[string]any{"teamId": "team_b"}, func(c *Config) { c.Org = "team_a" }, provider.FaultConfig, 0},
		"no team at all":         {map[string]any{"teamId": ""}, nil, provider.FaultConfig, 0},
		"old envelope":           {map[string]any{"type": "limits"}, nil, provider.FaultTerminal, 0},
	} {
		c := providertest.NewBoat(t)
		c.Limits = tt.limits
		_, err := adapter(t, c, tt.change).Preflight(t.Context())
		if f := provider.AsFault(err); f == nil || f.Kind != tt.kind || f.RetryAfter != tt.wait {
			t.Errorf("%s: %v", name, err)
		}
	}
	c := providertest.NewBoat(t)
	c.Limits = map[string]any{"starts": map[string]any{"unlimited": true, "minute": gone(12)}}
	if info, err := adapter(t, c, nil).Preflight(t.Context()); err != nil || info.Starts != (provider.StartLimits{}) {
		t.Errorf("unlimited: %+v %v", info, err)
	}
}

func TestOnlyADeletedSandboxIsGone(t *testing.T) {
	c := providertest.NewBoat(t)
	a := adapter(t, c, nil)
	for _, tt := range []struct {
		status int
		code   string
		gone   bool
	}{
		{404, "not_found", true}, {410, "gone", true}, {409, "sandbox_deleted", true}, {409, "sandbox_archived", false}, {409, "sandbox_stopped", false},
		{409, "sandbox_deleting", false}, {404, "sandbox_archived", false}, {409, "machine_not_running", false}, {409, "sandbox_not_ready", false}, {403, "api_key_sandbox_forbidden", false},
	} {
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			providertest.WriteJSON(w, tt.status, providertest.BoatError(tt.status, tt.code))
			return true
		}
		del, delErr := a.Delete(t.Context(), provider.Ref{ID: "bx_aaaaaaaa"}, "k")
		look, lookErr := a.Inspect(t.Context(), provider.Ref{ID: "bx_aaaaaaaa"})
		if (del.Phase == provider.PhaseGone) != tt.gone || (look.Phase == provider.PhaseGone) != tt.gone || (delErr == nil) != tt.gone || (lookErr == nil) != tt.gone {
			t.Errorf("%d %s: delete %s (%v), inspect %s (%v)", tt.status, tt.code, del.Phase, delErr, look.Phase, lookErr)
		}
	}
}

func TestBlockedDeletionIsNoProgress(t *testing.T) {
	c := providertest.NewBoat(t)
	a := adapter(t, c, nil)
	for _, tt := range []struct {
		status string
		phase  provider.Phase
		ok     bool
	}{{"processing", provider.PhaseRemoving, true}, {"blocked", provider.PhaseUnknown, false}, {"completed", provider.PhaseGone, true}} {
		obs, err := a.Create(t.Context(), spec(t, time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		del, err := a.Delete(t.Context(), obs.Ref, "k")
		if err != nil || del.Phase != provider.PhaseRemoving {
			t.Fatalf("%+v %v", del, err)
		}
		c.DeleteStatus = tt.status
		look, err := a.Inspect(t.Context(), del.Ref)
		if look.Phase != tt.phase || (err == nil) != tt.ok || look.Ref.DeleteOp != del.Ref.DeleteOp {
			t.Errorf("%s: %+v %v", tt.status, look, err)
		}
		c.DeleteStatus = ""
	}
}

func TestDegradedSandboxIsUnhealthy(t *testing.T) {
	c := providertest.NewBoat(t)
	a := adapter(t, c, nil)
	obs, err := a.Create(t.Context(), spec(t, time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	for state, want := range map[string]bool{"": false, "degraded": true} {
		c.SetState(obs.Ref.ID, state)
		look, err := a.Inspect(t.Context(), obs.Ref)
		if err != nil || look.Unhealthy != want {
			t.Errorf("%q: %+v %v", state, look, err)
		}
		for sb, err := range a.List(t.Context(), "p0123456789abcdef") {
			if err != nil || sb.Unhealthy != want {
				t.Errorf("%q: %+v %v", state, sb, err)
			}
		}
	}
}

func TestCreateIsNeverResent(t *testing.T) {
	c := providertest.NewBoat(t)
	a := adapter(t, c, func(cfg *Config) {
		cfg.Transport = &providertest.FaultyTransport{Base: c.Transport, After: func(int, *http.Request) error { return http.ErrAbortHandler }}
	})
	_, err := a.Create(t.Context(), spec(t, time.Hour))
	if f := provider.AsFault(err); f.Effect != provider.EffectUncertain || len(c.Requests("POST", "/sandboxes")) != 1 {
		t.Errorf("%+v after %d requests", f, len(c.Requests("POST", "/sandboxes")))
	}
}

func TestDownloadInPieces(t *testing.T) {
	c := providertest.NewBoat(t)
	a := adapter(t, c, func(c *Config) { c.DisablePresigned = true })
	obs, err := a.Create(t.Context(), spec(t, time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	size := int64(directMax + 10)
	if err := a.Put(t.Context(), obs.Ref, workDir+"/f", bytes.NewReader(make([]byte, size)), size); err != nil {
		t.Fatal(err)
	}
	// All bytes are home when the last cleanup step fails.
	c.Hook = func(w http.ResponseWriter, _ *http.Request, body []byte) bool {
		if bytes.Contains(body, []byte("rm -rf")) {
			providertest.WriteJSON(w, 500, providertest.BoatError(500, "internal"))
			return true
		}
		return false
	}
	var got bytes.Buffer
	if n, err := a.Get(t.Context(), obs.Ref, workDir+"/f", &got, size); err != nil || n != size {
		t.Errorf("a complete download failed on its cleanup: %d %v", n, err)
	}
	c.Hook = nil
	res, err := a.Exec(t.Context(), obs.Ref, provider.Command{CallID: "l-1", Script: "ln -s /etc/hosts " + workDir + "/link", Timeout: time.Minute})
	if err != nil || res.Exit != 0 {
		t.Fatal(res, err)
	}
	if n, err := a.Get(t.Context(), obs.Ref, workDir+"/link", &got, size); err == nil {
		t.Errorf("read %d bytes through a symlink", n)
	}
}

// TestAnUnclearErrorProvesNothing: a 409 says "not ready" and "deleted" at once. Both
// readings are possible, so the sandbox may still exist.
func TestAnUnclearErrorProvesNothing(t *testing.T) {
	for _, template := range []string{"", providertest.Template} {
		c := providertest.NewBoat(t)
		a := adapter(t, c, func(c *Config) { c.ForkOf = template })
		providertest.ProvesNothing(t, a, provider.Ref{ID: "bx_aaaaaaaa"}, "sandbox_not_ready", "sandbox_deleted", func(status int, body string) {
			c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
				w.WriteHeader(status)
				w.Write([]byte(body))
				return true
			}
		})
	}
}

// TestAnswersNameTheirSandbox: the caller compares the ID, so the Adapter must hand on
// what the reply says, and never fill in what was asked for.
func TestAnswersNameTheirSandbox(t *testing.T) {
	c := providertest.NewBoat(t)
	a := adapter(t, c, nil)
	asked := provider.Ref{ID: "bx_aaaaaaaa"}
	running := provider.Ref{ID: asked.ID, DeleteOp: "bdop_" + strings.Repeat("0", 32)}
	for _, id := range []string{"bx_bbbbbbbb", "", "BX_AAAAAAAA"} {
		for _, status := range []string{"completed", "processing", "blocked"} {
			c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
				body := `{"ok":true,"type":"sandbox.info","sandbox":{"id":"` + id + `","state":"ready","holdsCreatorLogins":false}}`
				if strings.Contains(r.URL.Path, "/deletion-operations/") {
					body = `{"ok":true,"type":"deletion.operation","operation":{"id":"op","status":"` + status + `","targetId":"` + id + `"}}`
				} else if r.Method == "DELETE" {
					body = `{"ok":true,"type":"sandbox.deleting","operation":{"id":"op","status":"` + status + `","targetId":"` + id + `"}}`
				}
				w.Write([]byte(body))
				return true
			}
			if obs, err := a.Inspect(t.Context(), asked); err != nil || obs.Ref.ID != id {
				t.Errorf("inspect: %+v %v", obs, err)
			}
			obs, err := a.Inspect(t.Context(), running)
			providertest.RefusesReply(t, "operation "+status, id, obs, err)
			obs, err = a.Delete(t.Context(), asked, "k")
			providertest.RefusesReply(t, "delete "+status, id, obs, err)
		}
	}
}

// TestOnlyItsOwnDeletionIsAProof: the reply is about the right sandbox, but not about the
// operation in question, or not about the deletion of a sandbox at all.
func TestOnlyItsOwnDeletionIsAProof(t *testing.T) {
	c := providertest.NewBoat(t)
	a := adapter(t, c, nil)
	const id = "bx_aaaaaaaa"
	op, other := "bdop_"+strings.Repeat("0", 32), "bdop_"+strings.Repeat("1", 32)
	for name, tt := range map[string]struct {
		operation string
		inspect   bool // it proves what an Inspect of op wants to know
		remove    bool // and what a Delete wants
	}{
		"its own":            {`"id":"` + op + `","kind":"sandbox"`, true, true},
		"no operation ID":    {`"id":"","kind":"sandbox"`, false, false},
		"no ID field":        {`"kind":"sandbox"`, false, false},
		"another operation":  {`"id":"` + other + `","kind":"sandbox"`, false, true}, // a Delete learns its ID only now
		"in other letters":   {`"id":"` + strings.ToUpper(op) + `","kind":"sandbox"`, false, true},
		"a create":           {`"id":"` + op + `","kind":"create"`, false, false},
		"a snapshot":         {`"id":"` + op + `","kind":"snapshot"`, false, false},
		"no kind":            {`"id":"` + op + `"`, false, false},
		"a create elsewhere": {`"id":"` + other + `","kind":"create"`, false, false},
	} {
		for status, phase := range map[string]provider.Phase{"completed": provider.PhaseGone, "processing": provider.PhaseRemoving} {
			c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
				kind := "deletion.operation"
				if r.Method == "DELETE" {
					kind = "sandbox.deleting"
				}
				w.Write([]byte(`{"ok":true,"type":"` + kind + `","operation":{` + tt.operation + `,"status":"` + status + `","targetId":"` + id + `"}}`))
				return true
			}
			obs, err := a.Inspect(t.Context(), provider.Ref{ID: id, DeleteOp: op})
			providertest.ProvesDeletion(t, name+", inspect "+status, tt.inspect, phase, obs, err)
			obs, err = a.Delete(t.Context(), provider.Ref{ID: id}, "k")
			providertest.ProvesDeletion(t, name+", delete "+status, tt.remove, phase, obs, err)
		}
	}
}

// boxed is a sandbox of the cloud with the labels of owner. more are its other fields.
func boxed(t *testing.T, owner provider.Owner, state, more string) string {
	t.Helper()
	labels, err := json.Marshal(owner.Labels())
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf(`{"id":"bx_aaaaaaaa","state":%q,"labels":%s,"createdAt":"2026-12-31T00:00:00Z"%s}`, state, labels, more)
}

// rulesReply answers for the route of the network rules, which also has the lists of who may connect.
func rulesReply(w http.ResponseWriter, id, rules string) {
	fmt.Fprintf(w, `{"ok":true,"type":"network.info","network":%s,"sandbox":{"id":%q,"state":"ready"}}`, rules, id)
}

// TestOnlyProvenNetworkRulesRunAJob: a profile with rules takes a sandbox only when the cloud
// says that exactly these rules hold. A second look only follows a first one that is fine.
func TestOnlyProvenNetworkRulesRunAJob(t *testing.T) {
	deny := func(c *Config) { c.DenyEgress = true }
	allow := func(c *Config) { c.Egress = []string{"b.com", "https://a.com/x"} }
	inbound := func(c *Config) { c.InboundClosed = true }
	both := func(c *Config) { c.DenyEgress, c.InboundClosed = true, true }
	const (
		unproven, mismatch, loose = "network_unproven", "network_mismatch", "network_not_enforced"
		denied                    = `"mode":"deny","allow":[],"status":"enforced","updatedAt":null`
		listed                    = `"mode":"allow","status":"enforced","updatedAt":"2026-12-31T00:00:00Z"`
	)
	with := func(rules string) string { return `,"holdsCreatorLogins":false,"network":{` + rules + `}` }
	for name, tt := range map[string]struct {
		change func(*Config)
		more   string // after the labels
		phase  provider.Phase
		code   string
	}{
		"denied":                       {deny, with(denied), provider.PhaseReady, ""},
		"denied, news in the reply":    {deny, with(denied + `,"apiBound":null,"source":"sandbox","later":{"a":1}`), provider.PhaseReady, ""},
		"denied, empty extra lists":    {deny, with(denied + `,"httpsAllow":[],"inboundAllow":[],"inbound":"open"`), provider.PhaseReady, ""},
		"allowed in another order":     {allow, with(listed + `,"allow":["https://a.com/x","b.com"]`), provider.PhaseReady, ""},
		"inbound closed, open way out": {inbound, with(`"mode":"open","allow":[],"status":"enforced","updatedAt":null,"inbound":"boat-only"`), provider.PhaseReady, ""},
		"inbound closed, no way out":   {inbound, with(denied + `,"inbound":"boat-only"`), provider.PhaseReady, ""},
		"both":                         {both, with(denied + `,"inbound":"boat-only"`), provider.PhaseReady, ""},
		"no rules wanted":              {nil, with(`"mode":7`), provider.PhaseReady, ""},
		"no rules wanted or sent":      {nil, `,"holdsCreatorLogins":false`, provider.PhaseReady, ""},

		"pending":                 {deny, with(`"status":"pending"`), provider.PhasePending, ""},
		"pending with other ones": {deny, with(`"mode":"open","allow":["x"],"status":"pending","updatedAt":null`), provider.PhasePending, ""},

		"no network":            {deny, `,"holdsCreatorLogins":false`, provider.PhaseUnknown, unproven},
		"network in other case": {deny, `,"holdsCreatorLogins":false,"Network":{` + denied + `}`, provider.PhaseUnknown, unproven},
		"network is null":       {deny, `,"holdsCreatorLogins":false,"network":null`, provider.PhaseUnknown, unproven},
		"network is a list":     {deny, `,"holdsCreatorLogins":false,"network":[]`, provider.PhaseUnknown, unproven},
		"network is a text":     {deny, `,"holdsCreatorLogins":false,"network":"deny"`, provider.PhaseUnknown, unproven},
		"no status":             {deny, with(`"mode":"deny","allow":[],"updatedAt":null`), provider.PhaseUnknown, unproven},
		"status in other case":  {deny, with(`"mode":"deny","allow":[],"Status":"enforced","updatedAt":null`), provider.PhaseUnknown, unproven},
		"status is null":        {deny, with(`"mode":"deny","allow":[],"status":null,"updatedAt":null`), provider.PhaseUnknown, unproven},
		"status is a flag":      {deny, with(`"mode":"deny","allow":[],"status":true,"updatedAt":null`), provider.PhaseUnknown, unproven},
		"status none":           {deny, with(`"mode":"deny","allow":[],"status":"none","updatedAt":null`), provider.PhaseUnknown, loose},
		"status empty":          {deny, with(`"mode":"deny","allow":[],"status":"","updatedAt":null`), provider.PhaseUnknown, loose},
		"status unknown":        {deny, with(`"mode":"deny","allow":[],"status":"Enforced","updatedAt":null`), provider.PhaseUnknown, loose},
		"no updatedAt":          {deny, with(`"mode":"deny","allow":[],"status":"enforced"`), provider.PhaseUnknown, unproven},
		"updatedAt is a number": {deny, with(`"mode":"deny","allow":[],"status":"enforced","updatedAt":7`), provider.PhaseUnknown, unproven},
		"no mode":               {deny, with(`"allow":[],"status":"enforced","updatedAt":null`), provider.PhaseUnknown, unproven},
		"mode is null":          {deny, with(`"mode":null,"allow":[],"status":"enforced","updatedAt":null`), provider.PhaseUnknown, unproven},
		"mode open":             {deny, with(`"mode":"open","allow":[],"status":"enforced","updatedAt":null`), provider.PhaseUnknown, mismatch},
		"no allow":              {deny, with(`"mode":"deny","status":"enforced","updatedAt":null`), provider.PhaseUnknown, unproven},
		"allow is null":         {deny, with(`"mode":"deny","allow":null,"status":"enforced","updatedAt":null`), provider.PhaseUnknown, unproven},
		"allow is a text":       {deny, with(`"mode":"deny","allow":"","status":"enforced","updatedAt":null`), provider.PhaseUnknown, unproven},
		"denied but one entry":  {deny, with(`"mode":"deny","allow":["a.com"],"status":"enforced","updatedAt":null`), provider.PhaseUnknown, mismatch},

		"httpsAllow with an entry":   {deny, with(denied + `,"httpsAllow":["a.com"]`), provider.PhaseUnknown, mismatch},
		"httpsAllow with a null":     {deny, with(denied + `,"httpsAllow":[null]`), provider.PhaseUnknown, mismatch},
		"httpsAllow is null":         {deny, with(denied + `,"httpsAllow":null`), provider.PhaseUnknown, unproven},
		"inboundAllow with an entry": {both, with(denied + `,"inbound":"boat-only","inboundAllow":["1.2.3.4"]`), provider.PhaseUnknown, mismatch},
		"inboundAllow is an object":  {deny, with(denied + `,"inboundAllow":{}`), provider.PhaseUnknown, unproven},
		"httpsAllow of an asked one": {allow, with(listed + `,"allow":["b.com","https://a.com/x"],"httpsAllow":["b.com"]`), provider.PhaseUnknown, mismatch},

		"inboundAllow in other case":  {deny, with(denied + `,"InboundAllow":["1.2.3.4"]`), provider.PhaseUnknown, unproven},
		"httpsAllow in other case":    {deny, with(denied + `,"HTTPSALLOW":["a.com"]`), provider.PhaseUnknown, unproven},
		"inbound in other case":       {deny, with(denied + `,"Inbound":"open"`), provider.PhaseUnknown, unproven},
		"an empty rule in other case": {deny, with(denied + `,"InboundAllow":[]`), provider.PhaseUnknown, unproven},

		"one entry less":         {allow, with(listed + `,"allow":["b.com"]`), provider.PhaseUnknown, mismatch},
		"one entry more":         {allow, with(listed + `,"allow":["b.com","https://a.com/x","c.com"]`), provider.PhaseUnknown, mismatch},
		"another entry":          {allow, with(listed + `,"allow":["b.com","https://a.com/X"]`), provider.PhaseUnknown, mismatch},
		"an entry twice":         {allow, with(listed + `,"allow":["b.com","b.com"]`), provider.PhaseUnknown, unproven},
		"an entry is null":       {allow, with(listed + `,"allow":["b.com",null]`), provider.PhaseUnknown, unproven},
		"an entry is empty":      {allow, with(listed + `,"allow":["b.com",""]`), provider.PhaseUnknown, unproven},
		"an entry is a number":   {allow, with(listed + `,"allow":["b.com",7]`), provider.PhaseUnknown, unproven},
		"allowed but denied":     {allow, with(denied), provider.PhaseUnknown, mismatch},
		"inbound missing":        {inbound, with(denied), provider.PhaseUnknown, mismatch},
		"inbound open":           {inbound, with(denied + `,"inbound":"open"`), provider.PhaseUnknown, mismatch},
		"inbound is null":        {inbound, with(denied + `,"inbound":null`), provider.PhaseUnknown, unproven},
		"inbound unknown":        {deny, with(denied + `,"inbound":"some"`), provider.PhaseUnknown, unproven},
		"inbound with a list":    {inbound, with(`"mode":"allow","allow":["a.com"],"status":"enforced","updatedAt":null,"inbound":"boat-only"`), provider.PhaseUnknown, mismatch},
		"inbound, open and more": {inbound, with(`"mode":"open","allow":["a.com"],"status":"enforced","updatedAt":null,"inbound":"boat-only"`), provider.PhaseUnknown, mismatch},

		"logins win over the network": {deny, `,"holdsCreatorLogins":true,"network":{` + denied + `}`, provider.PhaseUnknown, "holds_creator_logins"},
		"logins in other case":        {nil, `,"HOLDSCREATORLOGINS":false`, provider.PhaseUnknown, "isolation_unproven"},
		"logins are null":             {nil, `,"holdsCreatorLogins":null`, provider.PhaseUnknown, "isolation_unproven"},
		"logins are a text":           {nil, `,"holdsCreatorLogins":"false"`, provider.PhaseUnknown, "isolation_unproven"},
	} {
		t.Run(name, func(t *testing.T) {
			c := providertest.NewBoat(t)
			owner := spec(t, time.Hour).Owner
			c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
				if strings.HasSuffix(r.URL.Path, "/network") {
					_, rules, _ := strings.Cut(tt.more, `"network":{`)
					rulesReply(w, "bx_aaaaaaaa", `{"httpsAllow":[],"inboundAllow":[],`+strings.TrimSuffix(rules, "}")+"}")
					return true
				}
				w.Write([]byte(`{"ok":true,"type":"sandbox.info","sandbox":` + boxed(t, owner, "ready", tt.more) + `}`))
				return true
			}
			obs, err := adapter(t, c, tt.change).Inspect(t.Context(), provider.Ref{ID: "bx_aaaaaaaa"})
			f := provider.AsFault(err)
			if (f == nil) != (tt.code == "") || f != nil && (f.Kind != provider.FaultIsolation || f.Effect != provider.EffectAccepted || f.Code != tt.code) {
				t.Errorf("%v, want the code %q", err, tt.code)
			}
			if obs.Phase != tt.phase || obs.Owner != owner || obs.Ref.ID != "bx_aaaaaaaa" || obs.Created.IsZero() || (obs.Reason == "network_pending") != (tt.phase == provider.PhasePending) {
				t.Errorf("%+v", obs) // without the owner nobody could delete it
			}
			looks := 1
			if tt.change != nil && tt.phase == provider.PhaseReady && !strings.Contains(tt.more, "httpsAllow") {
				looks = 2
			}
			if n := len(c.Requests("", "")); n != looks {
				t.Errorf("%d requests for one look", n)
			}
		})
	}
}

// TestHiddenListsNeverRunAJob: a sandbox object leaves out who may connect, and that proves nothing.
func TestHiddenListsNeverRunAJob(t *testing.T) {
	const (
		rules    = `"mode":"deny","allow":[],"inbound":"open","status":"enforced","updatedAt":null`
		id       = "bx_aaaaaaaa"
		unproven = "network_unproven"
	)
	for name, tt := range map[string]struct {
		id, rules string
		phase     provider.Phase
		code      string
	}{
		"both empty":         {id, rules + `,"httpsAllow":[],"inboundAllow":[]`, provider.PhaseReady, ""},
		"pending by now":     {id, `"status":"pending","httpsAllow":[],"inboundAllow":[]`, provider.PhasePending, ""},
		"an HTTPS source":    {id, rules + `,"httpsAllow":["192.0.43.8"],"inboundAllow":[]`, provider.PhaseUnknown, "network_mismatch"},
		"an inbound source":  {id, rules + `,"httpsAllow":[],"inboundAllow":["192.0.43.7"]`, provider.PhaseUnknown, "network_mismatch"},
		"other rules by now": {id, `"mode":"open","allow":[],"status":"enforced","updatedAt":null,"httpsAllow":[],"inboundAllow":[]`, provider.PhaseUnknown, "network_mismatch"},
		"one still missing":  {id, rules + `,"inboundAllow":[]`, provider.PhaseUnknown, unproven},
		"both still missing": {id, rules, provider.PhaseUnknown, unproven},
		"one is null":        {id, rules + `,"httpsAllow":null,"inboundAllow":[]`, provider.PhaseUnknown, unproven},
		"another sandbox":    {"bx_bbbbbbbb", rules + `,"httpsAllow":[],"inboundAllow":[]`, provider.PhaseUnknown, provider.CodeWrongSandbox},
		"no such route":      {"", "", provider.PhaseUnknown, unproven},
	} {
		c := providertest.NewBoat(t)
		owner := spec(t, time.Hour).Owner
		c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
			switch {
			case !strings.HasSuffix(r.URL.Path, "/network"):
				w.Write([]byte(`{"ok":true,"type":"sandbox.info","sandbox":` + boxed(t, owner, "ready", `,"holdsCreatorLogins":false,"network":{`+rules+`}`) + `}`))
			case tt.id == "":
				providertest.WriteJSON(w, 404, providertest.BoatError(404, "not_found"))
			default:
				rulesReply(w, tt.id, "{"+tt.rules+"}")
			}
			return true
		}
		obs, err := adapter(t, c, func(c *Config) { c.DenyEgress = true }).Inspect(t.Context(), provider.Ref{ID: id})
		f := provider.AsFault(err)
		if (f == nil) != (tt.code == "") || f != nil && (f.Code != tt.code || tt.code != provider.CodeWrongSandbox && f.Kind != provider.FaultIsolation) {
			t.Errorf("%s: %v, want the code %q", name, err, tt.code)
		}
		if obs.Phase != tt.phase || obs.Owner != owner || obs.Ref.ID != id {
			t.Errorf("%s: %+v", name, obs) // without the owner nobody could delete it
		}
		if q := c.Requests("GET", "/network"); len(q) != 1 || q[0].Query.Get("include") != "inboundAllow,httpsAllow" {
			t.Errorf("%s: %+v", name, q)
		}
	}
}

// TestAnOddCutoffHidesNoOwner: without the owner, a sandbox with one bad field could never be deleted.
func TestAnOddCutoffHidesNoOwner(t *testing.T) {
	for _, template := range []string{"", providertest.Template} {
		for _, at := range []string{`"soon"`, `7`, `""`, `{}`, `"2026-12-31"`} {
			c := providertest.NewBoat(t)
			owner := spec(t, time.Hour).Owner
			body := boxed(t, owner, "ready", `,"holdsCreatorLogins":false,"wipePendingUntilRestart":false,"variables":[],"archiveAfter":`+at)
			c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
				if strings.HasSuffix(r.URL.Path, "/sandboxes") {
					w.Write([]byte(`{"ok":true,"type":"sandbox.list","sandboxes":[` + body + `],"pageInfo":{"hasMore":false,"nextCursor":null}}`))
				} else {
					w.Write([]byte(`{"ok":true,"type":"sandbox.info","sandbox":` + body + `}`))
				}
				return true
			}
			a := adapter(t, c, func(c *Config) { c.ForkOf = template })
			obs, err := a.Inspect(t.Context(), provider.Ref{ID: "bx_aaaaaaaa"})
			if f := provider.AsFault(err); f == nil || f.Kind != provider.FaultIsolation || f.Effect != provider.EffectAccepted || f.Code != "no_cutoff" || obs.Phase != provider.PhaseUnknown || obs.Owner != owner {
				t.Errorf("%s: %+v %v", at, obs, err)
			}
			if sb, found, err := provider.Find(t.Context(), a, owner.Pool, owner.Lease); err != nil || !found || sb.Owner != owner {
				t.Errorf("%s in a list: %+v %v %v", at, sb, found, err)
			}
		}
	}
}

// TestACreateReplyProvesNoNetworkRules: it may say "ready" and leave the rules out. With rules to
// prove, the sandbox isn't usable before a look at it.
func TestACreateReplyProvesNoNetworkRules(t *testing.T) {
	for name, tt := range map[string]struct {
		change func(*Config)
		more   string
		phase  provider.Phase
		code   string
	}{
		"logins twice":             {nil, `,"holdsCreatorLogins":true,"holdsCreatorLogins":false`, provider.PhaseUnknown, "ambiguous_reply"},
		"logins in two spellings":  {nil, `,"holdsCreatorLogins":false,"HoldsCreatorLogins":true`, provider.PhaseUnknown, "ambiguous_reply"},
		"rules wanted":             {func(c *Config) { c.DenyEgress = true }, `,"holdsCreatorLogins":false`, provider.PhasePending, ""},
		"rules wanted, bad ones":   {func(c *Config) { c.InboundClosed = true }, `,"holdsCreatorLogins":false,"network":7`, provider.PhasePending, ""},
		"no rules wanted":          {nil, `,"holdsCreatorLogins":false`, provider.PhaseReady, ""},
		"rules wanted, but logins": {func(c *Config) { c.DenyEgress = true }, `,"holdsCreatorLogins":true`, provider.PhaseUnknown, "holds_creator_logins"},
		"rules wanted, no word":    {func(c *Config) { c.DenyEgress = true }, ``, provider.PhaseUnknown, "isolation_unproven"},
	} {
		c := providertest.NewBoat(t)
		s := spec(t, time.Hour)
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			w.WriteHeader(http.StatusAccepted)
			w.Write([]byte(`{"ok":true,"type":"sandbox.created","sandbox":` + boxed(t, s.Owner, "ready", tt.more) + `}`))
			return true
		}
		obs, err := adapter(t, c, tt.change).Create(t.Context(), s)
		code := ""
		if f := provider.AsFault(err); f != nil {
			code = f.Code
		}
		id, owner := "bx_aaaaaaaa", s.Owner
		if tt.code == "ambiguous_reply" { // nothing in it counts, so the caller must look for the sandbox
			id, owner = "", provider.Owner{}
			if f := provider.AsFault(err); f != nil && f.Effect != provider.EffectUncertain {
				t.Errorf("%s: %+v", name, f)
			}
		}
		if obs.Phase != tt.phase || code != tt.code || obs.Ref.ID != id || obs.Owner != owner || len(c.Requests("", "")) != 1 {
			t.Errorf("%s: %+v %v", name, obs, err)
		}
		obs, err = adapter(t, c, func(c *Config) { c.ProtectedIDs = []string{"bx_aaaaaaaa"} }).Create(t.Context(), s)
		if f := provider.AsFault(err); f == nil || f.Effect != provider.EffectUncertain || obs != (provider.Observation{}) {
			t.Errorf("%s, and protected: %+v %v", name, obs, err)
		}
	}
}

// TestABrokenCreateReplyNamesNoProtectedSandbox: the ID of a broken reply helps to delete the new
// sandbox, but a protected one could never be deleted.
func TestABrokenCreateReplyNamesNoProtectedSandbox(t *testing.T) {
	const id = "bx_aaaaaaaa"
	for _, broken := range []string{`"createdAt":"soon"`, `"createdAt":7`, `"labels":7`, `"state":{}`} {
		for _, protected := range []bool{false, true} {
			c := providertest.NewBoat(t)
			c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
				w.WriteHeader(http.StatusAccepted)
				w.Write([]byte(`{"ok":true,"type":"sandbox.created","sandbox":{"id":"` + id + `",` + broken + `}}`))
				return true
			}
			want := provider.Observation{Ref: provider.Ref{ID: id}}
			a := adapter(t, c, func(c *Config) {
				if protected {
					c.ProtectedIDs, want = []string{id}, provider.Observation{}
				}
			})
			obs, err := a.Create(t.Context(), spec(t, time.Hour))
			if f := provider.AsFault(err); f == nil || f.Effect != provider.EffectUncertain || f.Code != "bad_reply" || obs != want {
				t.Errorf("%s, protected %v: %+v %v", broken, protected, obs, err)
			}
		}
	}
}

// TestAWrongIDGetsNoSecondRequest: a reply about another sandbox must not send burst to that one.
func TestAWrongIDGetsNoSecondRequest(t *testing.T) {
	const id, protected = "bx_aaaaaaaa", "bx_zzzzzzzz"
	for _, template := range []string{"", providertest.Template} {
		for _, tt := range []struct{ asked, named, code string }{
			{id, protected, provider.CodeWrongSandbox},
			{id, "bx_bbbbbbbb", provider.CodeWrongSandbox},
			{id, "", provider.CodeWrongSandbox},
			{protected, protected, provider.CodeProtected},
		} {
			c := providertest.NewBoat(t)
			s := spec(t, time.Hour)
			more, _ := json.Marshal(s.Owner.Expires.Add(ttlMargin))
			body := boxed(t, s.Owner, "ready", `,"holdsCreatorLogins":false,"wipePendingUntilRestart":false,"variables":[],"archiveAfter":`+string(more)+
				`,"network":{"mode":"deny","allow":[],"inbound":"open","status":"enforced","updatedAt":null}`)
			c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
				if strings.HasSuffix(r.URL.Path, "/network") {
					rulesReply(w, tt.named, `{"mode":"deny","allow":[],"httpsAllow":[],"inboundAllow":[],"inbound":"open","status":"enforced","updatedAt":null}`)
				} else {
					w.Write([]byte(`{"ok":true,"type":"sandbox.info","sandbox":` + strings.Replace(body, id, tt.named, 1) + `}`))
				}
				return true
			}
			a := adapter(t, c, func(c *Config) { c.ForkOf, c.DenyEgress, c.ProtectedIDs = template, true, []string{protected} })
			obs, err := a.Inspect(t.Context(), provider.Ref{ID: tt.asked})
			if f := provider.AsFault(err); f == nil || f.Code != tt.code || obs.Phase != provider.PhaseUnknown || obs.Ref.ID != tt.named {
				t.Errorf("%+v, template %q: %+v %v", tt, template, obs, err)
			}
			if n := len(c.Requests("GET", "/network")); n != 0 || len(c.Requests("", "")) != 1 {
				t.Errorf("%+v, template %q: %d looks at the network rules of %q", tt, template, n, tt.named)
			}
		}
	}
}

// TestNoRuleHidesASandboxFromTheList: a reaper must see each sandbox, whatever the cloud says
// about its isolation.
func TestNoRuleHidesASandboxFromTheList(t *testing.T) {
	c := providertest.NewBoat(t)
	owner := spec(t, time.Hour).Owner
	for _, more := range []string{``, `,"network":7`, `,"network":{"allow":null,"status":[]}`, `,"holdsCreatorLogins":"maybe","network":null`} {
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			w.Write([]byte(`{"ok":true,"type":"sandbox.list","sandboxes":[` + boxed(t, owner, "ready", more) + `],"pageInfo":{"hasMore":false,"nextCursor":null}}`))
			return true
		}
		sb, found, err := provider.Find(t.Context(), adapter(t, c, func(c *Config) { c.DenyEgress = true }), owner.Pool, owner.Lease)
		if err != nil || !found || sb.Owner != owner || sb.Phase != provider.PhaseReady {
			t.Errorf("%s: %+v %v %v", more, sb, found, err)
		}
	}
}
