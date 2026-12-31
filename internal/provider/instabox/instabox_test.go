package instabox

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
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
		Account: provider.AccountKey{Provider: "instabox", AccountID: providertest.ProjectID}, Key: func() string { return providertest.Key },
		UserAgent: "burst/test", Endpoint: c.URL, Transport: c.Transport, TemplateID: "agent-browser",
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

func spec(t *testing.T, ttl time.Duration, attempt int) provider.Spec {
	o, err := providertest.TestKeyring(t).Sign(provider.Owner{Provider: "instabox", AccountID: providertest.ProjectID, Pool: "p0123456789abcdef", Lease: provider.NewLeaseID(), Expires: time.Now().Add(ttl)})
	if err != nil {
		t.Fatal(err)
	}
	return provider.Spec{Owner: o, Attempt: attempt, Size: provider.SizeSmall, TTL: ttl}
}

func TestConformance(t *testing.T) {
	c := providertest.NewInstabox(t)
	c.BootPolls, c.DeletePolls = 1, 2
	a := adapter(t, c, func(c *Config) {
		c.AllowDomains, c.AllowCIDRs = []string{"registry.npmjs.org", "github.com"}, []string{"10.0.0.0/8"}
	})
	wire := providertest.Refusing(t, func(*http.Request) string { return "X-API-Key" })
	refused := adapter(t, c, func(c *Config) { c.Key, c.Transport = func() string { return providertest.BadKey }, wire })
	providertest.Conformance(t, providertest.Harness{Provider: a, Keys: providertest.TestKeyring(t), Pool: provider.NewPoolID(), Rejected: refused, Secret: providertest.BadKey})
	providertest.RefusedOnce(t, wire)
	for _, r := range c.Requests("", "") {
		for _, verb := range []string{"/start", "/resume", "/suspend", "/wake", "/fork", "/restore"} {
			if strings.HasSuffix(r.Path, verb) {
				t.Errorf("called %s", r.Path)
			}
		}
		if r.Method == "DELETE" && (r.Header.Get("X-Confirm-Delete") == "" || r.Header.Get("Idempotency-Key") == "") {
			t.Error("delete misses a header")
		}
	}
}

func TestCreateBody(t *testing.T) {
	allowed := []string{"name", "orgid", "templateid", "vcpus", "memmib", "metadata", "deleteafterseconds", "failfast", "secrets", "envsecrets", "vault", "autosuspendafterseconds", "networkpolicy"}
	tests := []struct {
		name    string
		tier    string
		ttl     time.Duration
		suspend bool
	}{{"paid and long", "pro", 45 * time.Minute, true}, {"paid and short", "pro", 20 * time.Minute, false}, {"free", "free", 45 * time.Minute, false}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := providertest.NewInstabox(t)
			c.Tier = tt.tier
			a := adapter(t, c, func(c *Config) { c.AllowDomains = []string{"github.com"} })
			info, err := a.Preflight(t.Context())
			if err != nil || info.PaidPlan != (tt.tier != "free") {
				t.Fatalf("%+v %v", info, err)
			}
			s := spec(t, tt.ttl, 1)
			if _, err := a.Create(t.Context(), s); err != nil {
				t.Fatal(err)
			}
			r := c.Requests("POST", "/v1/machines")[0]
			b := r.JSON()
			for k := range b {
				if !slices.Contains(allowed, strings.ToLower(k)) {
					t.Errorf("sends %s", k)
				}
			}
			for _, want := range []string{`"secrets":[]`, `"envSecrets":[]`, `"vault":false`, `"failFast":true`, `"templateId":"agent-browser"`} {
				if !strings.Contains(string(r.Body), want) {
					t.Errorf("body misses %s", want)
				}
			}
			if b["deleteAfterSeconds"] != (tt.ttl + 5*time.Minute).Seconds() {
				t.Errorf("deleteAfterSeconds %v", b["deleteAfterSeconds"])
			}
			if v, ok := b["autoSuspendAfterSeconds"]; ok != tt.suspend || ok && v != 0.0 {
				t.Errorf("autoSuspendAfterSeconds %v %v", v, ok)
			}
			if r.Header.Get("Idempotency-Key") != s.Owner.Lease+"-1" {
				t.Error("idempotency key")
			}
			if len(c.Requests("GET", "/v1/orgs")) != 1 || len(c.Requests("GET", "/v1/usage")) != 1 {
				t.Error("preflight calls")
			}
		})
	}
}

func TestPreflightRefusals(t *testing.T) {
	c := providertest.NewInstabox(t)
	c.Tier = "free"
	if _, err := adapter(t, c, func(c *Config) { c.Size = provider.SizeSmall }).Preflight(t.Context()); provider.AsFault(err).Kind != provider.FaultConfig {
		t.Errorf("a size that the plan lacks: %v", err)
	}
	if _, err := adapter(t, c, func(c *Config) { c.Account.AccountID = "ws_other" }).Preflight(t.Context()); provider.AsFault(err).Kind != provider.FaultConfig {
		t.Errorf("another workspace: %v", err)
	}
}

func opReply(id, kind, machine, state, code string) map[string]any {
	op := map[string]any{"id": id, "machineId": machine, "type": kind, "state": state}
	if code != "" {
		op["error"] = map[string]any{"code": code, "retryable": true}
	}
	return op
}

func TestFailedOperationNeedsANewKey(t *testing.T) {
	c := providertest.NewInstabox(t)
	machine := ""
	a := adapter(t, c, nil)
	c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
		if _, id, ok := strings.Cut(r.URL.Path, "/operations/"); ok {
			kind := map[bool]string{true: "delete", false: "create"}[id == "op_2"]
			providertest.WriteJSON(w, 200, opReply(id, kind, machine, "failed", "no_capacity"))
			return true
		}
		return false
	}
	s := spec(t, time.Hour, 1)
	obs, err := a.Create(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	machine = obs.Ref.ID
	failed, err := a.Inspect(t.Context(), obs.Ref)
	if f := provider.AsFault(err); f.Kind != provider.FaultCapacity || f.Effect != provider.EffectRejected || failed.Phase != provider.PhaseFailed {
		t.Errorf("%+v %+v", failed, f)
	}
	s.Attempt = 2
	a.Create(t.Context(), s)
	reqs := c.Requests("POST", "/v1/machines")
	if a, b := reqs[0].Header.Get("Idempotency-Key"), reqs[1].Header.Get("Idempotency-Key"); a == b {
		t.Errorf("both attempts use %q", a)
	}
	// A failed delete operation must not look like "still removing".
	obs.Ref.DeleteOp = "op_2"
	if o, err := a.Inspect(t.Context(), obs.Ref); provider.AsFault(err) == nil || provider.AsFault(err).Kind != provider.FaultTerminal || o.Phase != provider.PhaseFailed {
		t.Errorf("failed delete: %+v %v", o, err)
	}
	// Trouble with the reading of an operation says nothing about the operation.
	c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
		w.Header().Set("Retry-After", "30")
		providertest.WriteJSON(w, 429, map[string]any{"error": map[string]any{"code": "rate_limited", "retryable": true}})
		return true
	}
	obs.Ref.DeleteOp = ""
	if o, err := a.Inspect(t.Context(), obs.Ref); o.Phase == provider.PhaseFailed || provider.AsFault(err) == nil || provider.AsFault(err).Op == "create" {
		t.Errorf("a rate limit looks like a failed create: %+v %v", o, err)
	}
}

func TestMachineWithoutADeleteTimeIsRefused(t *testing.T) {
	c := providertest.NewInstabox(t)
	a := adapter(t, c, nil)
	c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
		providertest.WriteJSON(w, 200, map[string]any{"id": "m_x", "state": "running", "runtime": map[string]any{"ready": true}, "deleteAt": nil, "vault": false})
		return true
	}
	if _, err := a.Inspect(t.Context(), provider.Ref{ID: "m_" + strings.Repeat("a", 26)}); provider.AsFault(err) == nil || provider.AsFault(err).Kind != provider.FaultConfig || provider.AsFault(err).Code != "no_delete_at" {
		t.Errorf("%v", err)
	}
}

func TestExecReplies(t *testing.T) {
	c := providertest.NewInstabox(t)
	a := adapter(t, c, nil)
	for field, kind := range map[string]provider.FaultKind{"truncated": provider.FaultTerminal, "oomKilled": provider.FaultTerminal, "invalidUtf8": provider.FaultTerminal, "timedOut": provider.FaultRetryable} {
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			providertest.WriteJSON(w, 200, map[string]any{"exitCode": 0, "stdout": "x", field: true})
			return true
		}
		res, err := a.Exec(t.Context(), provider.Ref{ID: "m"}, provider.Command{CallID: "l-1", Script: "x", Timeout: time.Second})
		if f := provider.AsFault(err); f == nil || f.Kind != kind || res.Completed {
			t.Errorf("%s: %+v %v", field, res, err)
		}
	}
	providertest.RefusesLongOutput(t, a, provider.Ref{ID: "m"}, func(stdout string) {
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			providertest.WriteJSON(w, 200, map[string]any{"exitCode": 0, "stdout": stdout, "stderr": "", "truncated": false, "timedOut": false})
			return true
		}
	})
}

// TestBrokenTextIsNoOutput: JSON can't carry a byte that is no UTF-8, and the cloud says so. The
// output with a stand-in for that byte must not pass for the real one.
func TestBrokenTextIsNoOutput(t *testing.T) {
	c := providertest.NewInstabox(t)
	a := adapter(t, c, nil)
	made, err := a.Create(t.Context(), spec(t, time.Hour, 1))
	if err != nil {
		t.Fatal(err)
	}
	for script, code := range map[string]string{`printf 'a\377b'`: "invalid_utf8", `printf 'a\377b' >&2`: "invalid_utf8", `printf 'a\303\251b'`: ""} {
		res, err := a.Exec(t.Context(), made.Ref, provider.Command{CallID: "l-1", Script: script, Timeout: time.Minute})
		if f := provider.AsFault(err); (f == nil) != (code == "") || f != nil && (f.Kind != provider.FaultTerminal || f.Code != code) || res.Completed != (code == "") {
			t.Errorf("%s: %+v %v", script, res, err)
		}
	}
}

func TestErrorMapping(t *testing.T) {
	at := time.Now().Add(90 * time.Second).UTC().Truncate(time.Second)
	tests := []struct {
		name   string
		status int
		err    map[string]any
		kind   provider.FaultKind
		effect provider.FaultEffect
		wait   time.Duration
	}{
		{"rate", 429, map[string]any{"code": "rate_limited", "retryable": true, "retryAfterSeconds": 30, "retryAt": at}, provider.FaultRateLimited, provider.EffectRejected, 87 * time.Second},
		{"slots", 429, map[string]any{"code": "quota_exceeded", "retryable": true}, provider.FaultRetryable, provider.EffectRejected, 0},
		{"cap", 429, map[string]any{"code": "quota_exceeded", "retryable": false}, provider.FaultConfig, provider.EffectRejected, 0},
		{"capacity", 503, map[string]any{"code": "no_capacity", "retryable": true, "retryAfterSeconds": 60}, provider.FaultCapacity, provider.EffectRejected, 59 * time.Second},
		{"cooldown", 409, map[string]any{"code": "machine_cooldown", "retryAfterSeconds": 20}, provider.FaultRateLimited, provider.EffectRejected, 19 * time.Second},
		{"field", 400, map[string]any{"code": "unknown_field"}, provider.FaultConfig, provider.EffectRejected, 0},
		{"money", 402, map[string]any{"code": "credit_exhausted"}, provider.FaultFunds, provider.EffectRejected, 0},
		{"wrong template", 403, map[string]any{"code": "template_job_only"}, provider.FaultConfig, provider.EffectRejected, 0},
		{"stopped", 409, map[string]any{"code": "machine_not_running"}, provider.FaultInactive, provider.EffectRejected, 0},
		{"no such template", 404, map[string]any{"code": "not_found"}, provider.FaultConfig, provider.EffectRejected, 0},
		{"conflict", 409, map[string]any{"code": "operation_conflict", "retryable": true}, provider.FaultRetryable, provider.EffectRejected, 0},
	}
	c := providertest.NewInstabox(t)
	a := adapter(t, c, nil)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
				providertest.WriteJSON(w, tt.status, map[string]any{"error": tt.err})
				return true
			}
			before := len(c.Requests("POST", ""))
			_, err := a.Create(t.Context(), spec(t, time.Hour, 1))
			f := provider.AsFault(err)
			if n := len(c.Requests("POST", "")) - before; n != 1 {
				t.Errorf("sent %d times", n)
			}
			if f.Kind != tt.kind || f.Effect != tt.effect || f.Wait(time.Now()) < tt.wait {
				t.Errorf("%+v waits %s", f, f.Wait(time.Now()))
			}
		})
	}
}

func TestConfigRules(t *testing.T) {
	good := Config{Account: provider.AccountKey{Provider: "instabox", AccountID: "w"}, Key: func() string { return "k" }, TemplateID: "agent-browser"}
	for i, change := range []func(*Config){func(c *Config) { c.SnapshotID = "s" }, func(c *Config) { c.TemplateID = "" }, func(c *Config) { c.Account.AccountID = "" }, func(c *Config) { c.AllowCIDRs = make([]string, 51) },
		func(c *Config) { c.AllowDomains = []string{"a.com", ""} }, func(c *Config) { c.AllowDomains = []string{"a.com", "a.com"} }, func(c *Config) { c.AllowCIDRs = []string{"10.0.0.0/8", "10.0.0.0/8"} }, func(c *Config) { c.AllowCIDRs = []string{""} }} {
		c := good
		change(&c)
		if _, err := New(c); err == nil {
			t.Errorf("rule %d is missing", i)
		}
	}
}

func TestSnapshotKeepsItsOwnSize(t *testing.T) {
	c := providertest.NewInstabox(t)
	c.Tier = "free" // its size list has no small machine
	a := adapter(t, c, func(c *Config) { c.TemplateID, c.SnapshotID, c.Size = "", "snap_1", provider.SizeSmall })
	if _, err := a.Preflight(t.Context()); err != nil {
		t.Errorf("the size of the plan was compared with a snapshot: %v", err)
	}
	if _, err := a.Create(t.Context(), spec(t, time.Hour, 1)); err != nil {
		t.Errorf("a locked snapshot refused the size: %v", err)
	}
	b := c.Requests("POST", "/v1/machines")[0].JSON()
	for _, k := range []string{"vcpus", "memMiB", "templateId"} {
		if _, ok := b[k]; ok {
			t.Errorf("a snapshot create sends %s", k)
		}
	}
}

func TestPreflightReadsTheWorkspace(t *testing.T) {
	when := time.Now().UTC().Format(time.RFC3339)
	for name, change := range map[string]map[string]any{"card required": {"cardRequired": true}, "card missing": {"cardMissingAt": when}, "disabled": {"disabledAt": when}} {
		c := providertest.NewInstabox(t)
		c.Org = change
		if _, err := adapter(t, c, nil).Preflight(t.Context()); provider.AsFault(err) == nil || provider.AsFault(err).Kind != provider.FaultFunds || !strings.Contains(err.Error(), "https://dashboard.instabox.sh") {
			t.Errorf("%s: %v", name, err)
		}
	}
	// The plan says itself whether a machine may stay awake. The tier doesn't.
	for _, on := range []bool{true, false} {
		c := providertest.NewInstabox(t)
		c.Org = map[string]any{"limits": map[string]any{"alwaysOn": on}}
		a := adapter(t, c, nil)
		info, err := a.Preflight(t.Context())
		if err != nil || !slices.Contains(info.Balance, "$12.50 credit left") || !slices.Contains(info.Balance, "1 of 500 machines in use") {
			t.Errorf("%+v %v", info, err)
		}
		if _, err := a.Create(t.Context(), spec(t, time.Hour, 1)); err != nil {
			t.Fatal(err)
		}
		if _, sent := c.Requests("POST", "/v1/machines")[0].JSON()["autoSuspendAfterSeconds"]; sent != on {
			t.Errorf("alwaysOn %v, but autoSuspendAfterSeconds sent = %v", on, sent)
		}
	}
}

func TestOnlyADeletedMachineIsGone(t *testing.T) {
	c := providertest.NewInstabox(t)
	a := adapter(t, c, nil)
	for _, tt := range []struct {
		status int
		code   string
		gone   bool
	}{{404, "not_found", true}, {409, "machine_not_running", false}, {409, "operation_conflict", false}, {403, "forbidden", false}} {
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			providertest.WriteJSON(w, tt.status, map[string]any{"error": map[string]any{"code": tt.code}})
			return true
		}
		ref := provider.Ref{ID: "m_" + strings.Repeat("a", 26)}
		del, _ := a.Delete(t.Context(), ref, "k")
		look, _ := a.Inspect(t.Context(), ref)
		if (del.Phase == provider.PhaseGone) != tt.gone || (look.Phase == provider.PhaseGone) != tt.gone {
			t.Errorf("%s: delete %s, inspect %s", tt.code, del.Phase, look.Phase)
		}
	}
}

func TestForgottenDeleteOperation(t *testing.T) {
	c := providertest.NewInstabox(t)
	a := adapter(t, c, nil)
	obs, err := a.Create(t.Context(), spec(t, time.Hour, 1))
	if err != nil {
		t.Fatal(err)
	}
	ref := provider.Ref{ID: obs.Ref.ID, DeleteOp: "op_forgotten"}
	if o, err := a.Inspect(t.Context(), ref); o.Phase != provider.PhaseFailed || err == nil {
		t.Errorf("the machine still runs: %+v %v", o, err)
	}
	c.SetState(ref.ID, "deleting")
	if o, err := a.Inspect(t.Context(), ref); o.Phase != provider.PhaseRemoving || err != nil {
		t.Errorf("deleting: %+v %v", o, err)
	}
	c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
		if strings.Contains(r.URL.Path, "/operations/") {
			return false
		}
		w.Write([]byte(`{"id":"","state":"deleted"}`))
		return true
	}
	o, err := a.Inspect(t.Context(), ref)
	providertest.RefusesReply(t, "forgotten operation, nameless machine", "", o, err)
	c.Hook = nil
	ref.ID = "m_" + strings.Repeat("z", 26)
	if o, err := a.Inspect(t.Context(), ref); o.Phase != provider.PhaseGone || err != nil {
		t.Errorf("gone: %+v %v", o, err)
	}
}

func TestCreateIsNeverResent(t *testing.T) {
	c := providertest.NewInstabox(t)
	a := adapter(t, c, func(cfg *Config) {
		cfg.Transport = &providertest.FaultyTransport{Base: c.Transport, After: func(int, *http.Request) error { return http.ErrAbortHandler }}
	})
	_, err := a.Create(t.Context(), spec(t, time.Hour, 1))
	if f := provider.AsFault(err); f.Effect != provider.EffectUncertain || len(c.Requests("POST", "/v1/machines")) != 1 {
		t.Errorf("%+v after %d requests", f, len(c.Requests("POST", "/v1/machines")))
	}
}

// TestListNeedsAClearEnd: a page without its cursor field may hide a sandbox.
func TestListNeedsAClearEnd(t *testing.T) {
	c := providertest.NewInstabox(t)
	a := adapter(t, c, nil)
	for page, ok := range map[string]bool{
		`{"machines":[],"nextCursor":null}`:                                        true,
		`{"machines":[]}`:                                                          false,
		`{"machines":[],"nextCursor":""}`:                                          false,
		`{"machines":[],"nextCursor":7}`:                                           false,
		`{"nextCursor":null}`:                                                      false,
		`{"machines":null,"nextCursor":null}`:                                      false,
		`{}`:                                                                       false,
		`{"machines":[],"nextCursor":"B","nextCursor":null}`:                       false,
		`{"machines":[],"nextCursor":"B","nextcursor":null}`:                       false,
		`{"machines":[],"nextCursor":null,"nextCurſor":"B"}`:                       false,
		`{"machines":[{"id":"a"}],"machines":[],"nextCursor":null}`:                false,
		`{"machines":[{"id":"a","metadata":{"x":"1","x":"2"}}],"nextCursor":null}`: false,
	} {
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			w.Write([]byte(page))
			return true
		}
		if _, found, err := provider.Find(t.Context(), a, "p0123456789abcdef", "l"); (err == nil) != ok || found {
			t.Errorf("%s: %v", page, err)
		}
	}
}

// TestRetryWaitsForTheBody: the header allows a retry after a second, but the
// body names a time. A read may be repeated, so only the wait can stop it.
func TestRetryWaitsForTheBody(t *testing.T) {
	c := providertest.NewInstabox(t)
	a := adapter(t, c, nil)
	for _, status := range []int{429, 503} {
		at := time.Now().Add(90 * time.Second).UTC()
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			w.Header().Set("Retry-After", "1")
			providertest.WriteJSON(w, status, map[string]any{"error": map[string]any{"code": "slow_down", "retryable": true, "retryAt": at}})
			return true
		}
		before, start := len(c.Requests("GET", "")), time.Now()
		_, err := a.Inspect(t.Context(), provider.Ref{ID: "m_" + strings.Repeat("a", 26)})
		if n := len(c.Requests("GET", "")) - before; n != 1 || time.Since(start) > time.Second || provider.AsFault(err).Wait(time.Now()) < 85*time.Second {
			t.Errorf("%d: %d requests in %s, %+v", status, n, time.Since(start), err)
		}
	}
}

// TestAnUnclearErrorProvesNothing: a code that comes twice, or no JSON at all, leaves
// open whether the machine still exists.
func TestAnUnclearErrorProvesNothing(t *testing.T) {
	c := providertest.NewInstabox(t)
	providertest.ProvesNothing(t, adapter(t, c, nil), provider.Ref{ID: "m_" + strings.Repeat("a", 26)}, "machine_not_running", "not_found", func(status int, body string) {
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			w.WriteHeader(status)
			w.Write([]byte(body))
			return true
		}
	})
}

// TestAnswersNameTheirMachine: the Adapter hands on the ID of the reply, and never fills
// in the one that was asked for. Its operations name a machine too.
func TestAnswersNameTheirMachine(t *testing.T) {
	c := providertest.NewInstabox(t)
	a := adapter(t, c, nil)
	asked := "m_" + strings.Repeat("a", 26)
	for _, id := range []string{"m_" + strings.Repeat("b", 26), ""} {
		for _, state := range []string{"succeeded", "running", "failed"} {
			c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
				if r.Method == "DELETE" || strings.Contains(r.URL.Path, "/operations/") {
					w.Write([]byte(`{"id":"op","machineId":"` + id + `","state":"` + state + `"}`))
				} else {
					w.Write([]byte(`{"id":"` + id + `","state":"deleted"}`))
				}
				return true
			}
			if obs, err := a.Inspect(t.Context(), provider.Ref{ID: asked}); err != nil || obs.Ref.ID != id {
				t.Errorf("inspect: %+v %v", obs, err)
			}
			for op, ref := range map[string]provider.Ref{"delete operation": {ID: asked, DeleteOp: "op"}, "create operation": {ID: asked, CreateOp: "op"}} {
				obs, err := a.Inspect(t.Context(), ref)
				providertest.RefusesReply(t, op+" "+state, id, obs, err)
			}
			obs, err := a.Delete(t.Context(), provider.Ref{ID: asked}, "k")
			providertest.RefusesReply(t, "delete "+state, id, obs, err)
		}
	}
}

// TestOnlyItsOwnDeletionIsAProof: the reply is about the right machine, but not about the
// operation in question, or that one is no deletion.
func TestOnlyItsOwnDeletionIsAProof(t *testing.T) {
	c := providertest.NewInstabox(t)
	a := adapter(t, c, nil)
	id := "m_" + strings.Repeat("a", 26)
	type want struct {
		operation string
		inspect   bool // it proves what an Inspect of op_1 wants to know
		remove    bool // and what a Delete wants
	}
	tests := map[string]want{
		"its own":            {`"id":"op_1","type":"delete"`, true, true},
		"no operation ID":    {`"id":"","type":"delete"`, false, false},
		"no ID field":        {`"type":"delete"`, false, false},
		"another operation":  {`"id":"op_2","type":"delete"`, false, true}, // a Delete learns its ID only now
		"no type":            {`"id":"op_1"`, false, false},
		"a create elsewhere": {`"id":"op_2","type":"create"`, false, false},
	}
	for _, kind := range []string{"create", "start", "stop", "suspend", "resume", "restore", "resize", "move", "migrate", "DELETE"} {
		tests["type "+kind] = want{`"id":"op_1","type":"` + kind + `"`, false, false}
	}
	for name, tt := range tests {
		for state, phase := range map[string]provider.Phase{"succeeded": provider.PhaseGone, "running": provider.PhaseRemoving} {
			c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
				w.Write([]byte(`{` + tt.operation + `,"machineId":"` + id + `","state":"` + state + `"}`))
				return true
			}
			obs, err := a.Inspect(t.Context(), provider.Ref{ID: id, DeleteOp: "op_1"})
			providertest.ProvesDeletion(t, name+", inspect "+state, tt.inspect, phase, obs, err)
			obs, err = a.Delete(t.Context(), provider.Ref{ID: id}, "k")
			providertest.ProvesDeletion(t, name+", delete "+state, tt.remove, phase, obs, err)
		}
	}
}

// TestACreateIsNoDeletion takes the operation of a real create for the one of a deletion. The
// machine itself says that it is ready.
func TestACreateIsNoDeletion(t *testing.T) {
	c := providertest.NewInstabox(t)
	a := adapter(t, c, nil)
	made, err := a.Create(t.Context(), spec(t, time.Hour, 1))
	if err != nil {
		t.Fatal(err)
	}
	if obs, err := a.Inspect(t.Context(), made.Ref); err != nil || obs.Phase != provider.PhaseReady {
		t.Fatalf("%+v %v", obs, err)
	}
	obs, err := a.Inspect(t.Context(), provider.Ref{ID: made.Ref.ID, DeleteOp: made.Ref.CreateOp})
	providertest.ProvesDeletion(t, "a create", false, provider.PhaseGone, obs, err)
}

// boxed is a running machine of the cloud with the labels of owner. more are its other fields.
func boxed(t *testing.T, owner provider.Owner, more string) string {
	t.Helper()
	labels, err := json.Marshal(owner.Labels())
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf(`{"id":"m_x","state":"running","runtime":{"ready":true},"metadata":%s,"createdAt":"2026-12-31T00:00:00Z","deleteAt":%q%s}`, labels, owner.Expires.Add(5*time.Minute).Format(time.RFC3339), more)
}

// TestOnlyAProvenIsolationRunsAJob: each ready machine needs a clear "no vault", and a profile
// with a restricted network also exactly its own policy.
func TestOnlyAProvenIsolationRunsAJob(t *testing.T) {
	closed := func(c *Config) { c.Restricted = true }
	domains := func(c *Config) { c.AllowDomains = []string{"b.com", "a.com"} }
	both := func(c *Config) { c.AllowDomains, c.AllowCIDRs = []string{"a.com"}, []string{"10.0.0.0/8"} }
	const (
		attached, isolation, unproven, mismatch = "vault_attached", "isolation_unproven", "network_unproven", "network_mismatch"
		none                                    = `,"vault":false`
	)
	with := func(policy string) string { return none + `,"networkPolicy":{` + policy + `}` }
	for name, tt := range map[string]struct {
		change func(*Config)
		more   string // after the labels
		code   string
	}{
		"open":                      {nil, none, ""},
		"open, whatever the policy": {nil, none + `,"networkPolicy":7`, ""},
		"closed":                    {closed, with(`"outbound":"restricted"`), ""},
		"closed, empty lists":       {closed, with(`"outbound":"restricted","allowDomains":[],"allowCidrs":[]`), ""},
		"domains in another order":  {domains, with(`"outbound":"restricted","allowDomains":["a.com","b.com"]`), ""},
		"domains and ranges":        {both, with(`"outbound":"restricted","allowDomains":["a.com"],"allowCidrs":["10.0.0.0/8"]`), ""},

		"a vault":              {nil, `,"vault":true`, attached},
		"no word about one":    {nil, ``, isolation},
		"vault is null":        {nil, `,"vault":null`, isolation},
		"vault is a text":      {nil, `,"vault":"false"`, isolation},
		"vault is a number":    {nil, `,"vault":0`, isolation},
		"vault in other case":  {nil, `,"VAULT":false`, isolation},
		"vault wins":           {closed, `,"vault":true,"networkPolicy":{"outbound":"open"}`, attached},
		"no policy":            {closed, none, unproven},
		"policy in other case": {closed, none + `,"networkpolicy":{"outbound":"restricted"}`, unproven},
		"policy is null":       {closed, none + `,"networkPolicy":null`, unproven},
		"policy is a list":     {closed, none + `,"networkPolicy":[]`, unproven},
		"policy is a text":     {closed, none + `,"networkPolicy":"restricted"`, unproven},
		"an unknown field":     {closed, with(`"outbound":"restricted","allowPorts":[22]`), unproven},
		"a field in caps":      {closed, with(`"outbound":"restricted","AllowDomains":["x.com"]`), unproven},
		"no outbound":          {closed, with(``), unproven},
		"outbound is null":     {closed, with(`"outbound":null`), unproven},
		"outbound is a flag":   {closed, with(`"outbound":false`), unproven},
		"outbound open":        {closed, with(`"outbound":"open"`), mismatch},
		"outbound unknown":     {closed, with(`"outbound":"Restricted"`), mismatch},
		"domains are null":     {closed, with(`"outbound":"restricted","allowDomains":null`), unproven},
		"ranges are null":      {closed, with(`"outbound":"restricted","allowCidrs":null`), unproven},
		"domains are a text":   {domains, with(`"outbound":"restricted","allowDomains":"a.com"`), unproven},
		"a domain is null":     {domains, with(`"outbound":"restricted","allowDomains":["a.com",null]`), unproven},
		"a domain is empty":    {domains, with(`"outbound":"restricted","allowDomains":["a.com",""]`), unproven},
		"a domain twice":       {domains, with(`"outbound":"restricted","allowDomains":["a.com","a.com"]`), unproven},
		"a range is a number":  {both, with(`"outbound":"restricted","allowDomains":["a.com"],"allowCidrs":[10]`), unproven},
		"more than asked for":  {closed, with(`"outbound":"restricted","allowDomains":["a.com"]`), mismatch},
		"a range too many":     {domains, with(`"outbound":"restricted","allowDomains":["a.com","b.com"],"allowCidrs":["0.0.0.0/0"]`), mismatch},
		"one domain less":      {domains, with(`"outbound":"restricted","allowDomains":["a.com"]`), mismatch},
		"no domains at all":    {domains, with(`"outbound":"restricted"`), mismatch},
		"another range":        {both, with(`"outbound":"restricted","allowDomains":["a.com"],"allowCidrs":["10.0.0.0/7"]`), mismatch},
	} {
		t.Run(name, func(t *testing.T) {
			c := providertest.NewInstabox(t)
			owner := spec(t, time.Hour, 1).Owner
			c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
				w.Write([]byte(boxed(t, owner, tt.more)))
				return true
			}
			obs, err := adapter(t, c, tt.change).Inspect(t.Context(), provider.Ref{ID: "m_" + strings.Repeat("a", 26)})
			f, phase := provider.AsFault(err), provider.PhaseReady
			if tt.code != "" {
				phase = provider.PhaseUnknown
			}
			if (f == nil) != (tt.code == "") || f != nil && (f.Kind != provider.FaultIsolation || f.Effect != provider.EffectAccepted || f.Code != tt.code) {
				t.Errorf("%v, want the code %q", err, tt.code)
			}
			if obs.Phase != phase || obs.Owner != owner || obs.Ref.ID != "m_x" || obs.Created.IsZero() || obs.Cutoff.IsZero() {
				t.Errorf("%+v", obs) // without the owner nobody could delete it
			}
			if n := len(c.Requests("", "")); n != 1 {
				t.Errorf("%d requests for one look", n)
			}
		})
	}
}

// TestIsolationIsNoQuestionOfADeletion: the operation is forgotten, and the machine itself
// answers. Its vault changes nothing about what is left to delete.
func TestIsolationIsNoQuestionOfADeletion(t *testing.T) {
	c := providertest.NewInstabox(t)
	a := adapter(t, c, func(c *Config) { c.Restricted = true })
	made, err := a.Create(t.Context(), spec(t, time.Hour, 1))
	if err != nil {
		t.Fatal(err)
	}
	c.Drift = func(view map[string]any) { view["vault"] = true }
	obs, err := a.Inspect(t.Context(), provider.Ref{ID: made.Ref.ID, DeleteOp: "op_forgotten"})
	if f := provider.AsFault(err); f == nil || f.Code != "operation_forgotten" || obs.Phase != provider.PhaseFailed {
		t.Errorf("%+v %v", obs, err)
	}
}

// TestNoPolicyHidesAMachineFromTheList: a reaper must see each machine, whatever the cloud says
// about its isolation.
func TestNoPolicyHidesAMachineFromTheList(t *testing.T) {
	c := providertest.NewInstabox(t)
	owner := spec(t, time.Hour, 1).Owner
	for _, more := range []string{``, `,"vault":"maybe","networkPolicy":7`, `,"vault":true,"networkPolicy":{"outbound":null,"allowDomains":"x"}`} {
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			w.Write([]byte(`{"machines":[` + boxed(t, owner, more) + `],"nextCursor":null}`))
			return true
		}
		sb, found, err := provider.Find(t.Context(), adapter(t, c, func(c *Config) { c.Restricted = true }), owner.Pool, owner.Lease)
		if err != nil || !found || sb.Owner != owner || sb.Phase != provider.PhaseReady {
			t.Errorf("%s: %+v %v %v", more, sb, found, err)
		}
	}
}
