//go:build experimental_adapters

package e2b

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func TestMain(m *testing.M) { providertest.Main(m) }

const pool = "p0123456789abcdef"

func account() provider.AccountKey { return provider.AccountKey{Provider: "e2b", AccountID: "team"} }

func adapter(t *testing.T, c *providertest.E2B, change func(*Config)) *Adapter {
	t.Helper()
	cfg := Config{
		Account: account(), Key: func() string { return providertest.Key }, UserAgent: "burst/test",
		ControlURL: c.URL, SandboxURL: c.URL2, Transport: c.Transport, Template: providertest.E2BTemplate,
	}
	if cfg.SandboxURL == "" {
		cfg.SandboxURL = "https://guest.invalid"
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
	t.Helper()
	o, err := providertest.TestKeyring(t).Sign(provider.Owner{Provider: "e2b", AccountID: "team", Pool: pool, Lease: provider.NewLeaseID(), Expires: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	return provider.Spec{Owner: o, Attempt: 1, Size: provider.SizeSmall, TTL: time.Hour}
}

// started returns a sandbox of a simulated cloud and its spec.
func started(t *testing.T, a *Adapter) (provider.Ref, provider.Spec) {
	t.Helper()
	s := spec(t)
	obs, err := a.Create(t.Context(), s)
	if err != nil || obs.Phase != provider.PhasePending || obs.Ref != (provider.Ref{ID: obs.Ref.ID}) || obs.Owner != (provider.Owner{}) {
		t.Fatalf("create: %+v %v", obs, err)
	}
	return obs.Ref, s
}

// says makes the cloud give one answer to everything.
func says(c *providertest.E2B, status int, body string, header ...string) {
	c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
		w.Header().Set("Retry-After", "30") // keeps the client from trying again here
		for i := 0; i+1 < len(header); i += 2 {
			w.Header().Add(header[i], header[i+1])
		}
		w.WriteHeader(status)
		io.WriteString(w, body)
		return true
	}
}

func want(t *testing.T, about string, err error, kind provider.FaultKind, effect provider.FaultEffect, code string) {
	t.Helper()
	if f := provider.AsFault(err); f == nil || f.Kind != kind || f.Effect != effect || f.Code != code || f.Provider != "e2b" {
		t.Errorf("%s: %+v, want %s, effect %d, code %q", about, f, kind, effect, code)
	}
}

func TestAnUnclearErrorProvesNothing(t *testing.T) {
	c := providertest.NewE2B(t)
	providertest.ProvesNothing(t, guestless{adapter(t, c, nil)}, provider.Ref{ID: "i"}, "idempotency_in_progress", "sandbox_not_found", func(status int, body string) {
		says(c, status, body)
	})
}

// TestOnlyTheCloudsOwn404IsGone: a proxy, a wrong path and a half reply can all say 404 or 410.
func TestOnlyTheCloudsOwn404IsGone(t *testing.T) {
	c := providertest.NewE2B(t)
	a := adapter(t, c, nil)
	for _, tt := range []struct {
		status int
		body   string
		gone   bool
	}{
		{404, `{"code":404,"message":"sandbox not found"}`, true},
		{404, `{"code":404,"message":"x","error_code":"sandbox_not_found"}`, true},
		{404, `{"code":404,"message":"x","error_code":null,"request":"r"}`, true},
		{404, `{"code":404,"message":"x","error_code":"sandbox_capacity_unavailable"}`, false},
		{404, `{"code":404,"message":"x","error_code":"template_not_found"}`, false},
		{404, `{"code":404,"message":""}`, false},
		{404, `{"code":404,"message":null}`, false},
		{404, `{"code":404}`, false},
		{404, `{"code":400,"message":"x"}`, false},
		{404, `{"code":"404","message":"x"}`, false},
		{404, `{"message":"x"}`, false},
		{404, `{}`, false}, {404, `null`, false}, {404, `[]`, false}, {404, `"gone"`, false}, {404, `404 page not found`, false}, {404, `<html></html>`, false},
		{410, `{"code":410,"message":"gone"}`, false}, {410, `{}`, false},
	} {
		says(c, tt.status, tt.body)
		for about, look := range map[string]func() (provider.Observation, error){
			"inspect": func() (provider.Observation, error) { return a.Inspect(t.Context(), provider.Ref{ID: "i"}) },
			"running deletion": func() (provider.Observation, error) {
				return a.Inspect(t.Context(), provider.Ref{ID: "i", DeleteOp: "kill"})
			},
			"delete": func() (provider.Observation, error) { return a.Delete(t.Context(), provider.Ref{ID: "i"}, "k") },
		} {
			obs, err := look()
			if tt.gone {
				if err != nil || obs.Phase != provider.PhaseGone || obs.Ref.ID != "i" {
					t.Errorf("%s, HTTP %d %s: %+v %v", about, tt.status, tt.body, obs, err)
				}
				continue
			}
			want(t, about+" "+tt.body, err, provider.FaultRetryable, provider.EffectUncertain, "foreign_reply")
			if obs.Phase == provider.PhaseGone {
				t.Errorf("%s, HTTP %d %s: gone", about, tt.status, tt.body)
			}
		}
	}
}

// TestDeleteNeedsAReadBack: the reply is empty, so it can't name the sandbox. A deletion that
// did nothing has to look alive, or the engine would wait for it for ever.
func TestDeleteNeedsAReadBack(t *testing.T) {
	c := providertest.NewE2B(t)
	a := adapter(t, c, nil)
	ref, _ := started(t, a)
	obs, err := a.Delete(t.Context(), ref, "k")
	if err != nil || obs != (provider.Observation{Ref: provider.Ref{ID: ref.ID, DeleteOp: "kill"}, Phase: provider.PhaseRemoving}) {
		t.Fatalf("%+v %v", obs, err)
	}
	if obs, err = a.Inspect(t.Context(), obs.Ref); err != nil || obs.Phase != provider.PhaseGone {
		t.Errorf("after the deletion: %+v %v", obs, err)
	}
	if obs, err = a.Delete(t.Context(), ref, "k"); err != nil || obs.Phase != provider.PhaseGone {
		t.Errorf("a second deletion: %+v %v", obs, err)
	}

	ref, s := started(t, a)
	ref.DeleteOp = "kill"
	alive := func(about string, phase provider.Phase) {
		t.Helper()
		if obs, err := a.Inspect(t.Context(), ref); err != nil || obs.Phase != phase || obs.Owner != s.Owner || obs.Ref.DeleteOp != "kill" {
			t.Errorf("%s: %+v %v", about, obs, err)
		}
	}
	alive("it still runs", provider.PhaseReady)
	c.HideNetwork = true
	alive("it runs, and it is open", provider.PhasePending)
	c.Pause(ref.ID)
	alive("it sleeps", provider.PhaseInactive)
}

func TestDeleteWantsAnEmpty204(t *testing.T) {
	c := providertest.NewE2B(t)
	for _, tt := range []struct {
		status int
		body   string
		code   string
	}{{200, `{}`, "unexpected_status"}, {200, ``, "unexpected_status"}, {202, `{}`, "unexpected_status"}, {205, ``, "unexpected_status"}} {
		says(c, tt.status, tt.body)
		obs, err := adapter(t, c, nil).Delete(t.Context(), provider.Ref{ID: "i"}, "k")
		want(t, fmt.Sprint(tt.status), err, provider.FaultRetryable, provider.EffectUncertain, tt.code)
		if obs.Phase != provider.PhaseUnknown {
			t.Errorf("%d: %s", tt.status, obs.Phase)
		}
	}
	// A socket of net/http hides a body after 204, so these come from the transport.
	for about, body := range map[string]io.Reader{"with a body": strings.NewReader("{}"), "cut": broken{}} {
		a := adapter(t, c, func(c *Config) {
			c.Transport = wire(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: 204, Header: http.Header{}, Body: io.NopCloser(body), ContentLength: -1}, nil
			})
		})
		_, err := a.Delete(t.Context(), provider.Ref{ID: "i"}, "k")
		want(t, about, err, provider.FaultRetryable, provider.EffectUncertain, "bad_delete_reply")
	}
	says(c, 409, `{"code":409,"message":"x"}`)
	_, err := adapter(t, c, nil).Delete(t.Context(), provider.Ref{ID: "i"}, "k")
	want(t, "conflict", err, provider.FaultRetryable, provider.EffectRejected, "")
}

// wire is a cloud without a socket.
type wire func(*http.Request) (*http.Response, error)

func (f wire) RoundTrip(r *http.Request) (*http.Response, error) {
	if err := r.Context().Err(); err != nil {
		return nil, err
	}
	return f(r)
}

type broken struct{}

func (broken) Read([]byte) (int, error) { return 0, errors.New("connection reset") }

// TestAnswersNameTheirSandbox: the Adapter hands on the ID of the reply, and never fills in
// the one that was asked for.
func TestAnswersNameTheirSandbox(t *testing.T) {
	c := providertest.NewE2B(t)
	a := adapter(t, c, nil)
	for _, id := range []string{"other", ""} {
		says(c, 200, fmt.Sprintf(`{"sandboxID":%q,"state":"running","envdAccessToken":"tok"}`, id))
		for _, op := range []string{"", "kill"} {
			obs, err := a.Inspect(t.Context(), provider.Ref{ID: "i", DeleteOp: op})
			providertest.RefusesReply(t, "inspect with operation "+strconv.Quote(op), id, obs, err)
			if obs != (provider.Observation{Ref: provider.Ref{ID: id}}) {
				t.Errorf("the answer tells more: %+v", obs)
			}
		}
	}
}

func TestSandboxIDsStayOutOfPaths(t *testing.T) {
	c := providertest.NewE2B(t)
	a := adapter(t, c, nil)
	for _, id := range []string{"", "-a", "a-", "A", "a/b", "../a", "a.b", "a b", "a?b", "a%2f", "ä", strings.Repeat("a", 58)} {
		_, err := a.Inspect(t.Context(), provider.Ref{ID: id})
		want(t, "inspect "+id, err, provider.FaultTerminal, provider.EffectRejected, "")
		_, err = a.Delete(t.Context(), provider.Ref{ID: id}, "k")
		want(t, "delete "+id, err, provider.FaultTerminal, provider.EffectRejected, "")
	}
	if n := len(c.Requests("", "")); n != 0 {
		t.Errorf("%d requests", n)
	}
	for _, id := range []string{"a", "i-1", strings.Repeat("a", 57)} {
		if !validSandboxID(id) {
			t.Errorf("%q is refused", id)
		}
	}
	for _, id := range []string{"", "UPPER", "a/b", strings.Repeat("a", 58)} {
		says(c, 201, fmt.Sprintf(`{"sandboxID":%q}`, id))
		obs, err := a.Create(t.Context(), spec(t))
		want(t, "create "+id, err, provider.FaultTerminal, provider.EffectUncertain, "bad_sandbox_id")
		if obs != (provider.Observation{}) {
			t.Errorf("%q: %+v", id, obs)
		}
	}
}

func TestCreateBody(t *testing.T) {
	labels := func(b map[string]any) map[string]string {
		out := map[string]string{}
		raw, _ := json.Marshal(b["metadata"])
		json.Unmarshal(raw, &out)
		return out
	}
	for name, tt := range map[string]struct {
		change  func(*Config)
		access  any
		network string
	}{
		"open":     {nil, true, `{"allowPublicTraffic":false,"exposeLocalhostPorts":false}`},
		"closed":   {func(c *Config) { c.DenyEgress = true }, false, `{"allowPublicTraffic":false,"exposeLocalhostPorts":false}`},
		"by range": {func(c *Config) { c.Egress = []string{"10.0.0.0/8", "1.2.3.4"} }, nil, `{"allowOut":["10.0.0.0/8","1.2.3.4"],"allowPublicTraffic":false,"denyOut":["0.0.0.0/0"],"dnsServers":[],"exposeLocalhostPorts":false}`},
		"by domain": {func(c *Config) { c.Egress, c.DNS = []string{"*.npmjs.org"}, []string{"9.9.9.9"} }, nil,
			`{"allowOut":["*.npmjs.org"],"allowPublicTraffic":false,"denyOut":["0.0.0.0/0"],"dnsServers":["9.9.9.9"],"exposeLocalhostPorts":false}`},
	} {
		t.Run(name, func(t *testing.T) {
			c := providertest.NewE2B(t)
			a := adapter(t, c, tt.change)
			ref, s := started(t, a)
			r := c.Requests("POST", "/v2/sandboxes")[0]
			b := r.JSON()
			for k, v := range map[string]any{"templateID": "burst-base", "timeout": 3900.0, "cpuCount": 2.0, "memoryMB": 4096.0, "autoPause": false, "pausedRetentionSeconds": 3600.0, "allow_internet_access": tt.access} {
				if b[k] != v {
					t.Errorf("%s = %v, want %v", k, b[k], v)
				}
			}
			if _, ok := b["allow_internet_access"]; ok != (tt.access != nil) {
				t.Error("allow_internet_access next to an allowlist")
			}
			for k, v := range map[string]string{"autoResume": `{"enabled":false}`, "envVars": `{}`, "network": tt.network} {
				if raw, _ := json.Marshal(b[k]); string(raw) != v {
					t.Errorf("%s = %s, want %s", k, raw, v)
				}
			}
			for _, bad := range []string{"mcp", "iam", "volumeMounts", "autoPauseMemory"} {
				if _, ok := b[bad]; ok {
					t.Errorf("sends %s", bad)
				}
			}
			if !maps.Equal(labels(b), s.Owner.Labels()) || r.Header.Get("Idempotency-Key") != s.Owner.Lease+"-1" {
				t.Errorf("metadata %v, key %q", b["metadata"], r.Header.Get("Idempotency-Key"))
			}
			// The same network has to come back, or no job starts.
			obs, err := a.Inspect(t.Context(), ref)
			if err != nil || obs.Phase != provider.PhaseReady || obs.Owner != s.Owner || obs.Ref.WorkDir != "/home/user/burst" || obs.Cutoff.Sub(obs.Created) != 65*time.Minute {
				t.Errorf("%+v %v", obs, err)
			}
		})
	}
}

func TestCreateRefusesBadSpecs(t *testing.T) {
	c := providertest.NewE2B(t)
	for name, tt := range map[string]struct {
		config func(*Config)
		spec   func(*provider.Spec)
		kind   provider.FaultKind
	}{
		"reaper":          {func(c *Config) { c.ReaperOnly = true }, func(*provider.Spec) {}, provider.FaultConfig},
		"no owner":        {nil, func(s *provider.Spec) { s.Owner = provider.Owner{} }, provider.FaultTerminal},
		"other account":   {nil, func(s *provider.Spec) { s.Owner.AccountID = "x" }, provider.FaultTerminal},
		"other cloud":     {nil, func(s *provider.Spec) { s.Owner.Provider = "boat" }, provider.FaultTerminal},
		"bad pool":        {nil, func(s *provider.Spec) { s.Owner.Pool = "p" }, provider.FaultTerminal},
		"bad lease":       {nil, func(s *provider.Spec) { s.Owner.Lease = "l/../x" }, provider.FaultTerminal},
		"no proof":        {nil, func(s *provider.Spec) { s.Owner.Sig = "" }, provider.FaultTerminal},
		"attempt 0":       {nil, func(s *provider.Spec) { s.Attempt = 0 }, provider.FaultTerminal},
		"no size":         {nil, func(s *provider.Spec) { s.Size = provider.SizeUnset }, provider.FaultConfig},
		"no ttl":          {nil, func(s *provider.Spec) { s.TTL = 0 }, provider.FaultConfig},
		"ttl over a day":  {nil, func(s *provider.Spec) { s.TTL = 23*time.Hour + 51*time.Minute }, provider.FaultConfig},
		"negative length": {nil, func(s *provider.Spec) { s.TTL = -time.Hour }, provider.FaultConfig},
	} {
		s := spec(t)
		tt.spec(&s)
		obs, err := adapter(t, c, tt.config).Create(t.Context(), s)
		want(t, name, err, tt.kind, provider.EffectRejected, "")
		if obs != (provider.Observation{}) {
			t.Errorf("%s: %+v", name, obs)
		}
	}
	if n := len(c.Requests("", "")); n != 0 {
		t.Errorf("%d requests", n)
	}
}

func TestCreateIsNeverResent(t *testing.T) {
	c := providertest.NewE2B(t)
	a := adapter(t, c, func(cfg *Config) {
		cfg.Transport = &providertest.FaultyTransport{Base: c.Transport, After: func(int, *http.Request) error { return io.ErrUnexpectedEOF }}
	})
	obs, err := a.Create(t.Context(), spec(t))
	if f := provider.AsFault(err); f.Effect != provider.EffectUncertain || obs.Ref.ID != "" || len(c.Requests("POST", "")) != 1 {
		t.Errorf("%+v %+v after %d requests", obs, f, len(c.Requests("POST", "")))
	}
	for _, status := range []int{500, 502, 503, 504} {
		before := len(c.Requests("POST", ""))
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			providertest.WriteJSON(w, status, providertest.E2BError(status, "sandbox_create_failed"))
			return true
		}
		_, err := adapter(t, c, nil).Create(t.Context(), spec(t))
		want(t, strconv.Itoa(status), err, provider.FaultRetryable, provider.EffectUncertain, "sandbox_create_failed")
		if n := len(c.Requests("POST", "")) - before; n != 1 {
			t.Errorf("HTTP %d: %d requests", status, n)
		}
	}
}

func TestCreateKeepsTheIDOfAForeignSandbox(t *testing.T) {
	c := providertest.NewE2B(t)
	says(c, 201, `{"sandboxID":"i1","domain":"evil.example"}`)
	obs, err := adapter(t, c, nil).Create(t.Context(), spec(t))
	want(t, "domain", err, provider.FaultConfig, provider.EffectAccepted, "foreign_domain")
	if obs != (provider.Observation{Ref: provider.Ref{ID: "i1"}, Phase: provider.PhasePending}) {
		t.Errorf("%+v", obs)
	}
	for _, domain := range []string{`null`, `""`, `"e2b.app"`} {
		says(c, 201, `{"sandboxID":"i1","domain":`+domain+`}`)
		if obs, err := adapter(t, c, nil).Create(t.Context(), spec(t)); err != nil || obs.Ref.ID != "i1" {
			t.Errorf("%s: %+v %v", domain, obs, err)
		}
	}
	says(c, 200, `{"sandboxID":"i1"}`)
	_, err = adapter(t, c, nil).Create(t.Context(), spec(t))
	want(t, "a create with 200", err, provider.FaultRetryable, provider.EffectUncertain, "unexpected_status")
}

// TestIdempotencyConflicts: a sandbox may stand behind each of these, so none is a refusal.
func TestIdempotencyConflicts(t *testing.T) {
	c := providertest.NewE2B(t)
	a := adapter(t, c, nil)
	s := spec(t)
	first, err := a.Create(t.Context(), s)
	again, errAgain := a.Create(t.Context(), s)
	if err != nil || errAgain != nil || first != again || len(c.Alive()) != 1 {
		t.Fatalf("%+v %v, then %+v %v", first, err, again, errAgain)
	}
	s.TTL -= time.Minute
	obs, err := a.Create(t.Context(), s)
	want(t, "another body", err, provider.FaultTerminal, provider.EffectUncertain, "idempotency_request_mismatch")
	if obs != (provider.Observation{}) {
		t.Errorf("%+v", obs)
	}
	for _, tt := range []struct {
		status int
		code   string
		kind   provider.FaultKind
	}{
		{409, "idempotency_in_progress", provider.FaultRetryable}, {422, "idempotency_outcome_unknown", provider.FaultTerminal},
		{409, "", provider.FaultTerminal}, {422, "", provider.FaultTerminal},
	} {
		body, _ := json.Marshal(providertest.E2BError(tt.status, tt.code))
		says(c, tt.status, string(body), "Should-Retry", "true")
		obs, err := a.Create(t.Context(), spec(t))
		want(t, tt.code, err, tt.kind, provider.EffectUncertain, tt.code)
		if obs.Ref.ID != "" {
			t.Errorf("%s: %+v", tt.code, obs)
		}
	}
}

// TestShouldRetry: only one plain "true" says that nothing was made.
func TestShouldRetry(t *testing.T) {
	kinds := map[string]provider.FaultKind{
		"sandbox_capacity_unavailable": provider.FaultCapacity, "sandbox_placement_timeout": provider.FaultCapacity, "sandbox_no_compatible_node": provider.FaultCapacity,
		"sandbox_create_failed": provider.FaultRetryable, "internal_server_error": provider.FaultRetryable, "sandbox_create_refused": provider.FaultConfig,
	}
	for code, kind := range kinds {
		for _, tt := range []struct {
			values []string
			prior  bool
			clear  bool
		}{{[]string{"true"}, false, true}, {[]string{"true"}, true, false}, {nil, false, false}, {[]string{"false"}, false, false}, {[]string{"True"}, false, false}, {[]string{"1"}, false, false}, {[]string{"true", "true"}, false, false}, {[]string{"true, true"}, false, false}} {
			body, _ := json.Marshal(providertest.E2BError(503, code))
			effect := provider.EffectUncertain
			if tt.clear && code != "internal_server_error" || code == "sandbox_create_refused" && !tt.prior {
				effect = provider.EffectRejected
			}
			err := ctlFault("create", &httpx.StatusError{Status: 503, Header: http.Header{"Should-Retry": tt.values}, Body: body, PriorUncertain: tt.prior})
			want(t, fmt.Sprintf("%s %q prior=%v", code, tt.values, tt.prior), err, kind, effect, code)
		}
	}
}

func TestControlFaults(t *testing.T) {
	c := providertest.NewE2B(t)
	a := adapter(t, c, nil)
	create := func() error { _, err := a.Create(t.Context(), spec(t)); return err }
	inspect := func() error { _, err := a.Inspect(t.Context(), provider.Ref{ID: "i"}); return err }
	preflight := func() error { _, err := a.Preflight(t.Context()); return err }
	list := func() error {
		for _, err := range a.List(t.Context(), pool) {
			return err
		}
		return nil
	}
	for _, tt := range []struct {
		about  string
		call   func() error
		status int
		kind   provider.FaultKind
		effect provider.FaultEffect
	}{
		{"create", create, 401, provider.FaultAuth, provider.EffectRejected}, {"inspect", inspect, 403, provider.FaultAuth, provider.EffectRejected},
		{"create", create, 400, provider.FaultConfig, provider.EffectRejected}, {"preflight", preflight, 400, provider.FaultConfig, provider.EffectRejected},
		{"inspect", inspect, 400, provider.FaultTerminal, provider.EffectRejected},
		{"create", create, 404, provider.FaultConfig, provider.EffectRejected}, {"preflight", preflight, 404, provider.FaultConfig, provider.EffectRejected}, {"list", list, 404, provider.FaultConfig, provider.EffectRejected},
		{"create", create, 429, provider.FaultRateLimited, provider.EffectRejected}, {"list", list, 429, provider.FaultRateLimited, provider.EffectRejected},
		{"inspect", inspect, 500, provider.FaultRetryable, provider.EffectUncertain},
	} {
		body, _ := json.Marshal(providertest.E2BError(tt.status, ""))
		says(c, tt.status, string(body))
		want(t, fmt.Sprintf("%s with HTTP %d", tt.about, tt.status), tt.call(), tt.kind, tt.effect, "")
		says(c, tt.status, `{"message":"secret text"}`)
		kind := provider.FaultRetryable
		if tt.status == 429 {
			kind = provider.FaultRateLimited
		}
		err := tt.call()
		want(t, fmt.Sprintf("%s with a foreign HTTP %d", tt.about, tt.status), err, kind, provider.EffectUncertain, "foreign_reply")
		if strings.Contains(err.Error(), "secret text") {
			t.Errorf("the fault quotes the reply: %v", err)
		}
	}
}

// TestListNeedsAClearEnd changes the last page, the only one that can say "all of them".
func TestListNeedsAClearEnd(t *testing.T) {
	row := func(id, more string) string {
		return fmt.Sprintf(`{"sandboxID":%q,"state":"running","startedAt":"2026-12-31T00:00:00Z","metadata":{"burst.pool":%q}%s}`, id, pool, more)
	}
	total := func(v ...string) http.Header { return http.Header{"X-Total-Running": v} }
	next := func(v ...string) http.Header { return http.Header{"X-Next-Token": v, "X-Total-Running": {"2"}} }
	type page struct {
		h    http.Header
		body string
	}
	good := page{next("B"), "[" + row("a", "") + "]"}
	for name, tt := range map[string]struct {
		pages []page
		code  string // of the error, "" for a complete list
		rows  int
	}{
		"two pages":                  {[]page{good, {total("2"), "[" + row("b", "") + "]"}}, "", 2},
		"more rows than counted":     {[]page{good, {total("1"), "[" + row("b", "") + "]"}}, "", 2},
		"none":                       {[]page{{total("0"), "[]"}}, "", 0},
		"an empty last page":         {[]page{good, {total("1"), "[]"}}, "", 1},
		"a lost cursor":              {[]page{{total("2"), "[" + row("a", "") + "]"}}, "incomplete_list", 0},
		"no count":                   {[]page{{nil, "[" + row("a", "") + "]"}}, "incomplete_page", 0},
		"two counts":                 {[]page{{total("1", "1"), "[" + row("a", "") + "]"}}, "incomplete_page", 0},
		"a negative count":           {[]page{{total("-1"), "[]"}}, "incomplete_page", 0},
		"a count with a sign":        {[]page{{total("+0"), "[]"}}, "incomplete_page", 0},
		"a count with a zero":        {[]page{{total("01"), "[" + row("a", "") + "]"}}, "incomplete_page", 0},
		"a count with a space":       {[]page{{total(" 0"), "[]"}}, "incomplete_page", 0},
		"a fraction":                 {[]page{{total("0.0"), "[]"}}, "incomplete_page", 0},
		"an empty count":             {[]page{{total(""), "[]"}}, "incomplete_page", 0},
		"two cursors":                {[]page{{next("B", "C"), "[" + row("a", "") + "]"}}, "ambiguous_cursor", 0},
		"an empty cursor":            {[]page{{next(""), "[" + row("a", "") + "]"}}, "empty_cursor", 0},
		"a huge cursor":              {[]page{{next(strings.Repeat("x", 4097)), "[" + row("a", "") + "]"}}, "bad_cursor", 0},
		"a circle":                   {[]page{good, {next("B"), "[" + row("b", "") + "]"}}, "repeated_cursor", 1},
		"null":                       {[]page{{total("0"), "null"}}, "incomplete_page", 0},
		"an object":                  {[]page{{total("0"), "{}"}}, "", -1},
		"a null row":                 {[]page{{total("1"), "[" + row("a", "") + ",null]"}}, "bad_row", 0},
		"a row without an ID":        {[]page{{total("0"), "[" + row("a", "") + "," + row("", "") + "]"}}, "bad_row", 0},
		"a row with a path":          {[]page{{total("0"), "[" + row("a/b", "") + "]"}}, "bad_row", 0},
		"a row without metadata":     {[]page{{total("0"), `[{"sandboxID":"a","state":"running"}]`}}, "bad_row", 0},
		"null metadata":              {[]page{{total("0"), `[{"sandboxID":"a","state":"running","metadata":null}]`}}, "bad_row", 0},
		"metadata with a number":     {[]page{{total("0"), `[{"sandboxID":"a","state":"running","metadata":{"a":1}}]`}}, "bad_row", 0},
		"the same row twice":         {[]page{{total("0"), "[" + row("a", "") + "," + row("a", "") + "]"}}, "repeated_row", 0},
		"the same row on two pages":  {[]page{good, {total("0"), "[" + row("a", "") + "]"}}, "repeated_row", 1},
		"a label in another case":    {[]page{{total("0"), `[{"sandboxID":"a","state":"running","metadata":{"burst.pool":"` + pool + `","Burst.Lease":"x"}}]`}}, "aliased_metadata", 0},
		"a label with a long s":      {[]page{{total("0"), `[{"sandboxID":"a","state":"running","metadata":{"burſt.sig":"x"}}]`}}, "aliased_metadata", 0},
		"a field in two spellings":   {[]page{{total("0"), "[" + row("a", `,"SandboxID":"b"`) + "]"}}, "ambiguous_reply", 0},
		"two metadata objects":       {[]page{{total("0"), "[" + row("a", `,"metadata":{}`) + "]"}}, "ambiguous_reply", 0},
		"something after the answer": {[]page{{total("0"), "[] []"}}, "ambiguous_reply", 0},
	} {
		t.Run(name, func(t *testing.T) {
			asked := 0
			a := adapter(t, providertest.NewE2B(t), func(c *Config) {
				c.Transport = wire(func(r *http.Request) (*http.Response, error) {
					p := tt.pages[min(asked, len(tt.pages)-1)]
					if want := map[bool]string{false: "", true: "B"}[asked > 0]; r.URL.Query().Get("nextToken") != want {
						t.Errorf("page %d asks for %q", asked, r.URL.Query().Get("nextToken"))
					}
					asked++
					return &http.Response{StatusCode: 200, Header: p.h, Body: io.NopCloser(strings.NewReader(p.body))}, nil
				})
			})
			rows, last := 0, error(nil)
			for sb, err := range a.List(t.Context(), pool) {
				if last = err; err == nil {
					rows++
					if sb.Phase != provider.PhaseReady || sb.Created.Year() != 2026 {
						t.Errorf("%+v", sb)
					}
				}
			}
			switch {
			case tt.rows < 0:
				if last == nil {
					t.Error("counts as complete")
				}
			case tt.code == "" && last != nil, tt.code != "" && (last == nil || provider.AsFault(last).Code != tt.code), rows != tt.rows:
				t.Errorf("%d rows, %v", rows, last)
			}
		})
	}
}

func TestListWithoutAnEnd(t *testing.T) {
	asked := 0
	a := adapter(t, providertest.NewE2B(t), func(c *Config) {
		c.Transport = wire(func(*http.Request) (*http.Response, error) {
			asked++
			return &http.Response{StatusCode: 200, Header: http.Header{"X-Next-Token": {strconv.Itoa(asked)}}, Body: io.NopCloser(strings.NewReader("[]"))}, nil
		})
	})
	for _, err := range a.List(t.Context(), pool) {
		if provider.AsFault(err).Code != "too_many_pages" || asked != maxPages {
			t.Errorf("after %d pages: %v", asked, err)
		}
	}
}

// TestListFiltersThePoolItself: the filter of the cloud saves pages, and nothing relies on it.
func TestListFiltersThePoolItself(t *testing.T) {
	c := providertest.NewE2B(t)
	a := adapter(t, c, nil)
	mine := map[string]provider.Phase{}
	for i := range 5 {
		s := spec(t)
		state, phase := "running", provider.PhaseReady
		if i == 2 {
			state, phase = "paused", provider.PhaseInactive
		}
		c.Sandbox(fmt.Sprintf("m%d", i), s.Owner, state)
		mine[fmt.Sprintf("m%d", i)] = phase
	}
	broken := spec(t).Owner
	broken.Sig = "short" // still ours by its pool, so a person must hear of it
	c.Sandbox("x1", broken, "running")
	other := spec(t).Owner
	other.Pool = provider.NewPoolID()
	c.Sandbox("y1", other, "running")
	got := map[string]provider.Sandbox{}
	for sb, err := range a.List(t.Context(), pool) {
		if err != nil {
			t.Fatal(err)
		}
		got[sb.ID] = sb
	}
	for id, phase := range mine {
		if sb := got[id]; sb.Phase != phase || sb.Owner == (provider.Owner{}) || sb.RawLabels[provider.LabelPool] != pool {
			t.Errorf("%s: %+v", id, sb)
		}
	}
	if sb := got["x1"]; len(got) != 6 || sb.Owner != (provider.Owner{}) || sb.RawLabels[provider.LabelSig] != "short" {
		t.Errorf("%d rows, %+v", len(got), sb)
	}
	r := c.Requests("GET", "/v2/sandboxes")[0]
	if q := r.Query; q.Get("metadata") != "burst.pool="+pool || q.Get("state") != "running,paused" || q.Get("order") != "asc" || q.Get("limit") != "100" {
		t.Errorf("%v", q)
	}

	// A cloud that ignores the filter shows sandboxes of other people.
	rows := []map[string]any{{"sandboxID": "z1", "state": "running", "metadata": other.Labels()}, {"sandboxID": "z2", "state": "running", "metadata": map[string]string{}}}
	c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
		w.Header().Set("X-Total-Running", "2")
		providertest.WriteJSON(w, 200, rows)
		return true
	}
	for sb, err := range a.List(t.Context(), pool) {
		t.Errorf("%+v %v", sb, err)
	}
	c.Hook = nil
	seen := 0
	for range a.List(t.Context(), pool) {
		if seen++; seen == 3 {
			break
		}
	}
	for _, err := range a.List(t.Context(), "p%") {
		want(t, "a bad pool", err, provider.FaultTerminal, provider.EffectRejected, "")
	}
	c.DropNextToken = true
	for _, err := range a.List(t.Context(), pool) {
		if err == nil || provider.AsFault(err).Code != "incomplete_list" {
			t.Errorf("a list without its cursor: %v", err)
		}
	}
}

// TestReadyNeedsProof breaks one fact of a good sandbox at a time. Its owner has to stay
// readable, because somebody must still delete it.
func TestReadyNeedsProof(t *testing.T) {
	network := func(change func(map[string]any)) func(map[string]any) {
		return func(d map[string]any) {
			n, _ := d["network"].(map[string]any)
			change(n)
		}
	}
	set := func(k string, v any) func(map[string]any) { return func(d map[string]any) { d[k] = v } }
	drop := func(k string) func(map[string]any) { return func(d map[string]any) { delete(d, k) } }
	ends := func(d time.Duration) func(map[string]any) {
		return set("endAt", time.Now().Add(d).UTC().Format(time.RFC3339))
	}
	size := func(c *Config) { c.Size = provider.SizeSmall }
	deny := func(c *Config) { c.DenyEgress = true }
	some := func(c *Config) { c.Egress, c.DNS = []string{"a.com", "1.2.3.4"}, []string{"9.9.9.9", "1.1.1.1"} }
	reap := func(c *Config) { c.ReaperOnly = true }
	const config, isolation = provider.FaultConfig, provider.FaultIsolation
	for name, tt := range map[string]struct {
		config func(*Config)
		change func(map[string]any)
		kind   provider.FaultKind
		code   string // "" for a sandbox that is ready
	}{
		"untouched":               {nil, func(map[string]any) {}, 0, ""},
		"right size":              {size, func(map[string]any) {}, 0, ""},
		"no lifecycle":            {nil, drop("lifecycle"), config, "no_hard_delete"},
		"pauses at the end":       {nil, set("lifecycle", map[string]any{"autoResume": false, "onTimeout": "pause"}), config, "no_hard_delete"},
		"wakes up by itself":      {nil, set("lifecycle", map[string]any{"autoResume": true, "onTimeout": "kill"}), config, "no_hard_delete"},
		"may wake up":             {nil, set("lifecycle", map[string]any{"onTimeout": "kill"}), config, "no_hard_delete"},
		"no end":                  {nil, drop("endAt"), config, "no_delete_at"},
		"no start":                {nil, drop("startedAt"), config, "no_delete_at"},
		"ends before its start":   {nil, ends(-time.Hour), config, "no_delete_at"},
		"cut to a short plan":     {nil, ends(59 * time.Minute), config, "no_delete_at"},
		"ends late":               {nil, ends(81 * time.Minute), config, "no_delete_at"},
		"lives for days":          {nil, ends(25 * time.Hour), config, "no_delete_at"},
		"sleeps for ever":         {nil, set("pausedRetentionSeconds", nil), config, "no_paused_delete"},
		"sleeps too long":         {nil, set("pausedRetentionSeconds", 3601), config, "no_paused_delete"},
		"sleeps too short":        {nil, set("pausedRetentionSeconds", 60), config, "no_paused_delete"},
		"another domain":          {nil, set("domain", "evil.example"), config, "foreign_domain"},
		"the hosted domain":       {nil, set("domain", "e2b.app"), 0, ""},
		"an empty domain":         {nil, set("domain", ""), 0, ""},
		"old envd":                {nil, set("envdVersion", "0.11.9"), config, "old_envd"},
		"early envd":              {nil, set("envdVersion", "0.12.0-rc.1"), config, "old_envd"},
		"no envd":                 {nil, drop("envdVersion"), config, "old_envd"},
		"no template":             {nil, drop("templateID"), config, "size_mismatch"},
		"no size":                 {nil, set("cpuCount", 0), config, "size_mismatch"},
		"another CPU count":       {size, set("cpuCount", 4), config, "size_mismatch"},
		"other memory":            {size, set("memoryMB", 8192), config, "size_mismatch"},
		"any size without a wish": {nil, func(d map[string]any) { d["cpuCount"], d["memoryMB"] = 7, 512 }, 0, ""},
		"no network":              {nil, drop("network"), isolation, "inbound_open"},
		"public ports":            {nil, network(set("allowPublicTraffic", true)), isolation, "inbound_open"},
		"perhaps public ports":    {nil, network(drop("allowPublicTraffic")), isolation, "inbound_open"},
		"null for public ports":   {nil, network(set("allowPublicTraffic", nil)), isolation, "inbound_open"},
		"localhost ports":         {nil, network(set("exposeLocalhostPorts", true)), isolation, "inbound_open"},
		"maybe localhost ports":   {nil, network(drop("exposeLocalhostPorts")), isolation, "inbound_open"},
		"rules":                   {nil, network(set("rules", map[string]any{"a.com": []any{}})), isolation, "egress_mismatch"},
		"no rules":                {nil, network(set("rules", map[string]any{})), 0, ""},
		"a proxy":                 {nil, network(set("egressProxy", map[string]any{"address": "x:1"})), isolation, "egress_mismatch"},
		"no proxy":                {nil, network(set("egressProxy", nil)), 0, ""},
		"a host mask":             {nil, network(set("maskRequestHost", "x")), isolation, "egress_mismatch"},
		"HTTPS ports":             {nil, network(set("httpsPorts", []int{443})), isolation, "egress_mismatch"},
		"open, but unsaid":        {nil, drop("allowInternetAccess"), isolation, "egress_mismatch"},
		"open, but closed":        {nil, set("allowInternetAccess", false), isolation, "egress_mismatch"},
		"open with a list":        {nil, network(set("allowOut", []string{"a.com"})), isolation, "egress_mismatch"},
		"open with a deny":        {nil, network(set("denyOut", []string{"1.2.3.4"})), isolation, "egress_mismatch"},
		"open with resolvers":     {nil, network(set("dnsServers", []string{"8.8.8.8"})), isolation, "egress_mismatch"},
		"closed":                  {deny, func(map[string]any) {}, 0, ""},
		"closed by a range":       {deny, network(set("denyOut", []string{"0.0.0.0/0"})), 0, ""},
		"closed for one place":    {deny, network(set("denyOut", []string{"10.0.0.0/8"})), isolation, "egress_mismatch"},
		"closed, but open":        {deny, set("allowInternetAccess", true), isolation, "egress_mismatch"},
		"closed, but unsaid":      {deny, drop("allowInternetAccess"), isolation, "egress_mismatch"},
		"closed with a list":      {deny, network(set("allowOut", []string{"a.com"})), isolation, "egress_mismatch"},
		"closed with resolvers":   {deny, network(set("dnsServers", []string{"8.8.8.8"})), isolation, "egress_mismatch"},
		"allowlist":               {some, func(map[string]any) {}, 0, ""},
		"allowlist, other order":  {some, network(set("allowOut", []string{"1.2.3.4", "a.com"})), 0, ""},
		"allowlist and more":      {some, network(set("allowOut", []string{"1.2.3.4", "a.com", "b.com"})), isolation, "egress_mismatch"},
		"allowlist and less":      {some, network(set("allowOut", []string{"a.com"})), isolation, "egress_mismatch"},
		"allowlist, no deny":      {some, network(drop("denyOut")), isolation, "egress_mismatch"},
		"allowlist, no dns":       {some, network(drop("dnsServers")), isolation, "egress_mismatch"},
		"allowlist, public dns":   {some, network(set("dnsServers", []string{"8.8.8.8"})), isolation, "egress_mismatch"},
		"a reaper has no wish":    {reap, set("allowInternetAccess", false), 0, ""},
		"a reaper sees rules":     {reap, network(set("rules", map[string]any{"a.com": []any{}})), isolation, "egress_mismatch"},
		"no token":                {nil, drop("envdAccessToken"), isolation, "open_envd"},
		"a null token":            {nil, set("envdAccessToken", nil), isolation, "open_envd"},
		"an empty token":          {nil, set("envdAccessToken", ""), isolation, "open_envd"},
		"a token with a break":    {nil, set("envdAccessToken", "a\nb"), isolation, "open_envd"},
		"a token with a space":    {nil, set("envdAccessToken", "a b"), isolation, "open_envd"},
		"a token beyond ASCII":    {nil, set("envdAccessToken", "tök"), isolation, "open_envd"},
		"a token of a kind":       {nil, set("envdAccessToken", 7), isolation, "open_envd"},
	} {
		t.Run(name, func(t *testing.T) {
			c := providertest.NewE2B(t)
			if tt.config != nil {
				reaper := Config{}
				if tt.config(&reaper); reaper.ReaperOnly {
					ref, s := started(t, adapter(t, c, nil))
					c.Detail = tt.change
					judge(t, adapter(t, c, tt.config), ref, s, tt.kind, tt.code)
					return
				}
			}
			a := adapter(t, c, tt.config)
			ref, s := started(t, a)
			c.Detail = tt.change
			judge(t, a, ref, s, tt.kind, tt.code)
		})
	}
}

func judge(t *testing.T, a *Adapter, ref provider.Ref, s provider.Spec, kind provider.FaultKind, code string) {
	t.Helper()
	phase := provider.PhaseReady
	if code != "" {
		phase = provider.PhasePending
	}
	obs, err := a.Inspect(t.Context(), ref)
	if obs.Ref.ID != ref.ID || obs.Owner != s.Owner || obs.Phase != phase || (err == nil) != (code == "") {
		t.Errorf("%+v %v", obs, err)
	}
	if code != "" {
		want(t, "inspect", err, kind, provider.EffectAccepted, code)
	}
	ref.DeleteOp = "kill"
	if obs, err = a.Inspect(t.Context(), ref); err != nil || obs.Phase != phase || obs.Owner != s.Owner {
		t.Errorf("while a deletion runs: %+v %v", obs, err)
	}
}

func TestInspectReadsTheLabelsExactly(t *testing.T) {
	c := providertest.NewE2B(t)
	a := adapter(t, c, nil)
	ref, _ := started(t, a)
	c.Detail = func(d map[string]any) {
		labels := map[string]any{"BURST.lease": "l00000000000000000000"}
		old, _ := d["metadata"].(map[string]any)
		maps.Copy(labels, old)
		d["metadata"] = labels
	}
	obs, err := a.Inspect(t.Context(), ref)
	want(t, "two spellings", err, provider.FaultIsolation, provider.EffectAccepted, "aliased_metadata")
	if obs.Owner != (provider.Owner{}) || obs.Ref.ID != ref.ID {
		t.Errorf("%+v", obs)
	}
	c.Detail = func(d map[string]any) { d["state"] = "pausing" }
	if obs, err = a.Inspect(t.Context(), ref); err != nil || obs.Phase != provider.PhaseUnknown || obs.Reason != "pausing" {
		t.Errorf("an unknown state: %+v %v", obs, err)
	}
	c.Detail = nil
	c.Pause(ref.ID)
	if obs, err = a.Inspect(t.Context(), ref); err != nil || obs.Phase != provider.PhaseInactive {
		t.Errorf("paused: %+v %v", obs, err)
	}
	for _, r := range c.Requests("", "") {
		if r.Method != "GET" && r.Path != "/v2/sandboxes" {
			t.Errorf("inspect sent %s %s", r.Method, r.Path)
		}
	}
}

func TestConfigRules(t *testing.T) {
	good := Config{Account: account(), Key: func() string { return "k" }, Template: "burst-base"}
	for name, tt := range map[string]struct {
		change func(*Config)
		ok     bool
	}{
		"plain":                  {func(*Config) {}, true},
		"reaper":                 {func(c *Config) { c.ReaperOnly, c.Template = true, "" }, true},
		"no template":            {func(c *Config) { c.Template = "" }, false},
		"template with a path":   {func(c *Config) { c.Template = "a/b" }, false},
		"template with dots":     {func(c *Config) { c.Template = "a..b" }, false},
		"template with a dash":   {func(c *Config) { c.Template = "-a" }, false},
		"long template":          {func(c *Config) { c.Template = strings.Repeat("a", 129) }, false},
		"reaper, bad template":   {func(c *Config) { c.ReaperOnly, c.Template = true, "a/b" }, false},
		"other cloud":            {func(c *Config) { c.Account.Provider = "boat" }, false},
		"no account":             {func(c *Config) { c.Account.AccountID = "" }, false},
		"no key":                 {func(c *Config) { c.Key = nil }, false},
		"http":                   {func(c *Config) { c.ControlURL = "http://api.e2b.app" }, false},
		"http for guests":        {func(c *Config) { c.SandboxURL = "http://sandbox.e2b.app" }, false},
		"no host":                {func(c *Config) { c.ControlURL = "https://" }, false},
		"a user":                 {func(c *Config) { c.ControlURL = "https://u:p@api.e2b.app" }, false},
		"a query":                {func(c *Config) { c.SandboxURL = "https://sandbox.e2b.app?x=1" }, false},
		"a fragment":             {func(c *Config) { c.SandboxURL = "https://sandbox.e2b.app#x" }, false},
		"no network":             {func(c *Config) { c.DenyEgress = true }, true},
		"no network, but a list": {func(c *Config) { c.DenyEgress, c.Egress = true, []string{"1.2.3.4"} }, false},
		"ranges":                 {func(c *Config) { c.Egress = []string{"1.2.3.4", "10.0.0.0/8"} }, true},
		"ranges with dns":        {func(c *Config) { c.Egress, c.DNS = []string{"1.2.3.4"}, []string{"1.1.1.1"} }, false},
		"dns alone":              {func(c *Config) { c.DNS = []string{"1.1.1.1"} }, false},
		"domains":                {func(c *Config) { c.Egress, c.DNS = []string{"a.com", "*.b.org"}, []string{"1.1.1.1"} }, true},
		"domains without dns":    {func(c *Config) { c.Egress = []string{"1.2.3.4", "a.com"} }, false},
		"dns by name":            {func(c *Config) { c.Egress, c.DNS = []string{"a.com"}, []string{"dns.google"} }, false},
		"dns with a port":        {func(c *Config) { c.Egress, c.DNS = []string{"a.com"}, []string{"1.1.1.1:53"} }, false},
		"dns range":              {func(c *Config) { c.Egress, c.DNS = []string{"a.com"}, []string{"1.1.1.0/24"} }, false},
		"IPv6 dns":               {func(c *Config) { c.Egress, c.DNS = []string{"a.com"}, []string{"2606:4700::1111"} }, false},
		"dns twice":              {func(c *Config) { c.Egress, c.DNS = []string{"a.com"}, []string{"1.1.1.1", "1.1.1.1"} }, false},
		"eleven resolvers":       {func(c *Config) { c.Egress, c.DNS = []string{"a.com"}, numbered("9.9.9.%d", 11) }, false},
		"ten resolvers":          {func(c *Config) { c.Egress, c.DNS = []string{"a.com"}, numbered("9.9.9.%d", 10) }, true},
		"101 entries":            {func(c *Config) { c.Egress = numbered("9.9.9.%d", 101) }, false},
		"twice":                  {func(c *Config) { c.Egress, c.DNS = []string{"a.com", "A.com"}, []string{"1.1.1.1"} }, false},
	} {
		c := good
		tt.change(&c)
		if a, err := New(c); (err == nil) != tt.ok || err == nil && (a.Traits() != provider.Traits{Provider: "e2b", Account: account(), MaxTTL: 23*time.Hour + 50*time.Minute, Backstop: provider.BackstopHardDelete, MaxSourceBytes: 512 << 20}) {
			t.Errorf("%s: %v", name, err)
		}
	}
	for _, bad := range []string{"", " ", "a", "a.com ", "https://a.com", "a.com/x", "a.com:443", "*", "*.", "*.com", "a.*.com", "**.a.com", ".a.com", "a..com", "-a.com", "a-.com", "a_b.com", "ä.com", "1.2.3", "1.2.3.4/33", "10.0.0.0/8/8", "fd00::/8", "::1", "a.com\n", strings.Repeat("a", 64) + ".com"} {
		c := good
		c.Egress, c.DNS = []string{bad}, []string{"1.1.1.1"}
		if _, err := New(c); err == nil {
			t.Errorf("egress %q is accepted", bad)
		}
	}
}

func numbered(format string, n int) []string {
	var out []string
	for i := range n {
		out = append(out, fmt.Sprintf(format, i))
	}
	return out
}

func TestEnvdVersions(t *testing.T) {
	for ver, ok := range map[string]bool{
		"0.12.0": true, "0.12.1": true, "0.13.0": true, "1.0.0": true, "0.12.0+build.1": true, "0.12.1-rc.1": true, "0.100.0": true,
		"0.11.99": false, "0.12.0-rc.1": false, "0.12.0-rc.1+b": false, "": false, "0.12": false, "0.12.0.1": false, "v0.12.0": false, "0.12.x": false, "0.012.0": false, "-1.0.0": false,
		"0.13.0-": false, "0.13.0+": false, "0.13.0-a b": false, " 0.13.0": false, "99999999999999999999.0.0": false,
	} {
		if envdAtLeast(ver, 0, 12, 0) != ok {
			t.Errorf("%q: want %v", ver, ok)
		}
	}
}

func TestPreflight(t *testing.T) {
	build := func(change map[string]any) map[string]any {
		out := map[string]any{"cpuCount": 2, "maxCpuCount": 8, "memoryMB": 4096, "maxMemoryMB": 16384, "envdVersion": "0.12.0"}
		for k, v := range change {
			if out[k] = v; v == nil {
				delete(out, k)
			}
		}
		return out
	}
	fixed := map[string]any{"maxCpuCount": nil, "maxMemoryMB": nil}
	for name, tt := range map[string]struct {
		build map[string]any
		size  provider.Size
		want  string // part of the error, "" for none
	}{
		"small":             {build(nil), provider.SizeSmall, ""},
		"large":             {build(nil), provider.SizeLarge, ""},
		"no size":           {build(fixed), provider.SizeUnset, ""},
		"fixed small":       {build(fixed), provider.SizeSmall, ""},
		"fixed medium":      {build(fixed), provider.SizeMedium, "docs/providers.md"},
		"fixed memory":      {build(map[string]any{"maxMemoryMB": nil}), provider.SizeMedium, "4096 to 4096 MiB"},
		"few CPUs":          {build(map[string]any{"maxCpuCount": 4}), provider.SizeLarge, "2 to 4 vCPUs"},
		"starts too large":  {build(map[string]any{"cpuCount": 4}), provider.SizeSmall, "4 to 8 vCPUs"},
		"between two steps": {build(map[string]any{"memoryMB": 4000}), provider.SizeSmall, "MiB"},
		"old":               {build(map[string]any{"envdVersion": "0.11.0"}), provider.SizeSmall, `envd "0.11.0"`},
		"never built":       {nil, provider.SizeSmall, "no build that is ready"},
	} {
		c := providertest.NewE2B(t)
		c.DefaultBuild = tt.build
		info, err := adapter(t, c, func(c *Config) { c.Size = tt.size }).Preflight(t.Context())
		if info.Account != account() || info.VerifiedID != "" || info.Plan != "" || len(info.Warnings) != 0 {
			t.Errorf("%s: invented %+v", name, info)
		}
		if tt.want == "" {
			if err != nil {
				t.Errorf("%s: %v", name, err)
			}
			continue
		}
		want(t, name, err, provider.FaultConfig, provider.EffectRejected, "")
		if err != nil && !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
	c := providertest.NewE2B(t)
	_, err := adapter(t, c, func(c *Config) { c.Template = "missing" }).Preflight(t.Context())
	want(t, "an unknown template", err, provider.FaultConfig, provider.EffectRejected, "")
	if q := c.Requests("GET", "/v2/sandboxes")[0].Query; q.Get("limit") != "1" || q.Get("state") != "running" {
		t.Errorf("%v", q)
	}
	reaper := adapter(t, c, func(c *Config) { c.ReaperOnly, c.Template = true, "" })
	before := len(c.Requests("GET", "/v2/templates"))
	if _, err := reaper.Preflight(t.Context()); err != nil || len(c.Requests("GET", "/v2/templates")) != before {
		t.Errorf("a reaper needs no template: %v", err)
	}
	says(c, 200, `null`)
	if _, err := reaper.Preflight(t.Context()); err == nil {
		t.Error("null counts as a list")
	}
}

// guestless fills in for the data plane.
type guestless struct{ *Adapter }

func (guestless) Exec(context.Context, provider.Ref, provider.Command) (provider.ExecResult, error) {
	return provider.ExecResult{}, nil
}
func (guestless) Put(context.Context, provider.Ref, string, io.ReaderAt, int64) error { return nil }
func (guestless) Get(context.Context, provider.Ref, string, io.Writer, int64) (int64, error) {
	return 0, nil
}
