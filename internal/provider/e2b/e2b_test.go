package e2b

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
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
		ControlURL: c.URL, SandboxURL: c.URL2, Transport: c.Transport, Template: providertest.E2BTemplate, Size: provider.SizeSmall,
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

func TestConformance(t *testing.T) {
	c := providertest.NewE2B(t)
	providertest.Conformance(t, providertest.Harness{Provider: adapter(t, c, nil), Keys: providertest.TestKeyring(t), Pool: provider.NewPoolID()})
	for _, r := range c.Requests("", "") {
		for _, bad := range []string{"connect", "resume", "pause", "timeout", "refreshes", "fork", "snapshots"} {
			if strings.HasSuffix(r.Path, "/"+bad) {
				t.Errorf("called %s", r.Path)
			}
		}
	}
	if left := c.Alive(); len(left) != 0 {
		t.Errorf("left %v", left)
	}
}

func TestAnUnclearErrorProvesNothing(t *testing.T) {
	c := providertest.NewE2B(t)
	providertest.ProvesNothing(t, adapter(t, c, nil), provider.Ref{ID: "i"}, "idempotency_in_progress", "sandbox_not_found", func(status int, body string) {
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
		{404, `{"Code":404,"message":"x"}`, false}, {404, `{"code":404,"Message":"x"}`, false}, {404, `{"CODE":404,"MESSAGE":"x"}`, false},
		{404, `{"code":404,"message":"x","Error_Code":"sandbox_not_found"}`, false}, {404, `{"code":404,"me\u017f\u017fage":"x"}`, false},
		{404, "{\"code\":404,\"message\":\"\xff\"}", false}, {404, "{\"code\":404,\"message\":\"x\",\"\xff\":1}", false},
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
			for k, v := range map[string]any{"templateID": "burst-base", "timeout": 3900.0, "autoPause": false, "pausedRetentionSeconds": 3600.0, "allow_internet_access": tt.access} {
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
			for _, bad := range []string{"cpuCount", "memoryMB", "mcp", "iam", "volumeMounts", "autoPauseMemory"} {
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
		"reaper":         {func(c *Config) { c.ReaperOnly = true }, func(*provider.Spec) {}, provider.FaultConfig},
		"another size":   {nil, func(s *provider.Spec) { s.Size = provider.SizeLarge }, provider.FaultConfig},
		"size unchecked": {func(c *Config) { c.Size = provider.SizeUnset }, func(s *provider.Spec) { s.Size = provider.SizeLarge }, provider.FaultConfig},
		"no owner":       {nil, func(s *provider.Spec) { s.Owner = provider.Owner{} }, provider.FaultTerminal},
		"other account":  {nil, func(s *provider.Spec) { s.Owner.AccountID = "x" }, provider.FaultTerminal},
		"other cloud":    {nil, func(s *provider.Spec) { s.Owner.Provider = "boat" }, provider.FaultTerminal},
		"bad pool":       {nil, func(s *provider.Spec) { s.Owner.Pool = "p" }, provider.FaultTerminal},
		"bad lease":      {nil, func(s *provider.Spec) { s.Owner.Lease = "l/../x" }, provider.FaultTerminal},
		"no proof":       {nil, func(s *provider.Spec) { s.Owner.Sig = "" }, provider.FaultTerminal},
		"attempt 0":      {nil, func(s *provider.Spec) { s.Attempt = 0 }, provider.FaultTerminal},
		"no size":        {nil, func(s *provider.Spec) { s.Size = provider.SizeUnset }, provider.FaultConfig},
		"no ttl":         {nil, func(s *provider.Spec) { s.TTL = 0 }, provider.FaultConfig},
		"ttl over a day": {nil, func(s *provider.Spec) { s.TTL = 23*time.Hour + 51*time.Minute }, provider.FaultConfig},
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
		}{{[]string{"true"}, false, true}, {[]string{"true"}, true, false}, {nil, false, false}, {[]string{"false"}, false, false}, {[]string{"True"}, false, false}, {[]string{"true", "true"}, false, false}} {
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

// TestShouldRetryIsAboutCreates: the header clears a create that made no sandbox. Next to any
// other answer it says nothing about what has happened.
func TestShouldRetryIsAboutCreates(t *testing.T) {
	c := providertest.NewE2B(t)
	a := adapter(t, c, nil)
	for _, code := range []string{"sandbox_capacity_unavailable"} {
		body, _ := json.Marshal(providertest.E2BError(503, code))
		says(c, 503, string(body), "Should-Retry", "true")
		for about, call := range map[string]func() error{
			"delete":    func() error { _, err := a.Delete(t.Context(), provider.Ref{ID: "i"}, "k"); return err },
			"inspect":   func() error { _, err := a.Inspect(t.Context(), provider.Ref{ID: "i"}); return err },
			"read-back": func() error { _, err := a.Inspect(t.Context(), provider.Ref{ID: "i", DeleteOp: "kill"}); return err },
			"preflight": func() error { _, err := a.Preflight(t.Context()); return err },
			"list": func() error {
				for _, err := range a.List(t.Context(), pool) {
					return err
				}
				return nil
			},
		} {
			want(t, about+" with "+code, call(), provider.FaultRetryable, provider.EffectUncertain, code)
		}
		if _, err := a.Create(t.Context(), spec(t)); provider.AsFault(err).Effect != provider.EffectRejected {
			t.Errorf("create with %s: %+v", code, err)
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
		{"create", create, 429, provider.FaultRateLimited, provider.EffectRejected},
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
		"loose spaces":               {[]page{{total("1"), `[ { "sandboxID" : "a" , "state" : "running" , "startedAt" : "2026-12-31T00:00:00Z" , "metadata" : { "burst.pool" : "` + pool + `" } } ]`}}, "", 1},
		"a null label":               {[]page{{total("0"), `[{"sandboxID":"a","state":"running","metadata":{"burst.pool":"` + pool + `","a":null}}]`}}, "bad_row", 0},
		"a null label of the pool":   {[]page{{total("1"), `[{"sandboxID":"a","state":"running","metadata":{"burst.pool":null}}]`}}, "bad_row", 0},
		"a null label elsewhere":     {[]page{{total("2"), "[" + row("a", "") + `,{"sandboxID":"b","state":"running","metadata":{"burst.pool":"other","a":null}}]`}}, "bad_row", 0},
		"a label with an object":     {[]page{{total("0"), `[{"sandboxID":"a","state":"running","metadata":{"a":{}}}]`}}, "bad_row", 0},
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
	sizeless := func(c *Config) { c.Size = provider.SizeUnset }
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
		"no envd":                 {nil, drop("envdVersion"), config, "old_envd"},
		"no template":             {nil, drop("templateID"), config, "size_mismatch"},
		"no size":                 {nil, set("cpuCount", 0), config, "size_mismatch"},
		"another CPU count":       {nil, set("cpuCount", 4), config, "size_mismatch"},
		"other memory":            {nil, set("memoryMB", 8192), config, "size_mismatch"},
		"any size without a wish": {sizeless, func(d map[string]any) { d["cpuCount"], d["memoryMB"] = 7, 512 }, 0, ""},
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
			ref, s := started(t, adapter(t, c, func(c *Config) {
				if tt.config != nil {
					tt.config(c)
				}
				c.ReaperOnly, c.Size = false, provider.SizeSmall
			}))
			c.Detail = tt.change
			judge(t, adapter(t, c, tt.config), ref, s, tt.kind, tt.code)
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
		"IPv6 dns":               {func(c *Config) { c.Egress, c.DNS = []string{"a.com"}, []string{"2606:4700::1111"} }, false},
		"dns twice":              {func(c *Config) { c.Egress, c.DNS = []string{"a.com"}, []string{"1.1.1.1", "1.1.1.1"} }, false},
		"eleven resolvers":       {func(c *Config) { c.Egress, c.DNS = []string{"a.com"}, numbered("9.9.9.%d", 11) }, false},
		"ten resolvers":          {func(c *Config) { c.Egress, c.DNS = []string{"a.com"}, numbered("9.9.9.%d", 10) }, true},
		"101 entries":            {func(c *Config) { c.Egress = numbered("9.9.9.%d", 101) }, false},
		"twice":                  {func(c *Config) { c.Egress, c.DNS = []string{"a.com", "A.com"}, []string{"1.1.1.1"} }, false},
	} {
		c := good
		tt.change(&c)
		if a, err := New(c); (err == nil) != tt.ok || err == nil && !reflect.DeepEqual(a.Traits(), provider.Traits{Provider: "e2b", Account: account(), MaxTTL: 23*time.Hour + 50*time.Minute, Backstop: provider.BackstopHardDelete, MaxSourceBytes: 512 << 20}) {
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
		"0.12.0": true, "0.12.1": true, "0.12.0+build.1": true, "0.12.1-rc.1": true, "0.100.0": true,
		"0.11.99": false, "0.12.0-rc.1": false, "0.12.0-rc.1+b": false, "0.12": false, "0.12.0.1": false, "0.12.x": false, "0.012.0": false,
		"0.13.0-": false, "0.13.0+": false, "0.13.0-a b": false,
	} {
		if envdAtLeast(ver, 0, 12, 0) != ok {
			t.Errorf("%q: want %v", ver, ok)
		}
	}
}

func TestPreflight(t *testing.T) {
	build := func(change map[string]any) map[string]any {
		out := map[string]any{"cpuCount": 2, "memoryMB": 4096, "envdVersion": "0.12.0"}
		for k, v := range change {
			out[k] = v
		}
		return out
	}
	resizable := map[string]any{"maxCpuCount": 8, "maxMemoryMB": 16384}
	for name, tt := range map[string]struct {
		build map[string]any
		size  provider.Size
		want  string // part of the error, "" for none
	}{
		"small":                {build(nil), provider.SizeSmall, ""},
		"medium":               {build(map[string]any{"cpuCount": 4, "memoryMB": 8192}), provider.SizeMedium, ""},
		"large":                {build(map[string]any{"cpuCount": 8, "memoryMB": 16384}), provider.SizeLarge, ""},
		"resizable small":      {build(resizable), provider.SizeSmall, ""},
		"no size":              {build(nil), provider.SizeUnset, ""},
		"another size":         {build(nil), provider.SizeMedium, "docs/providers.md"},
		"within its maxima":    {build(resizable), provider.SizeLarge, "2 vCPUs and 4096 MiB, so size large (8 vCPUs, 16384 MiB)"},
		"only the CPUs fit":    {build(map[string]any{"cpuCount": 4, "maxMemoryMB": 8192}), provider.SizeMedium, "4 vCPUs and 4096 MiB"},
		"only the memory fits": {build(map[string]any{"memoryMB": 8192, "maxCpuCount": 4}), provider.SizeMedium, "2 vCPUs and 8192 MiB"},
		"too large":            {build(map[string]any{"cpuCount": 4}), provider.SizeSmall, "4 vCPUs and 4096 MiB"},
		"old":                  {build(map[string]any{"envdVersion": "0.11.0"}), provider.SizeSmall, `envd "0.11.0"`},
		"never built":          {nil, provider.SizeSmall, "no build that is ready"},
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

// guestCalls are the three ways into a sandbox.
func guestCalls(t *testing.T, a *Adapter, ref provider.Ref) map[string]func() error {
	file := workDir + "/f"
	return map[string]func() error{
		"exec": func() error {
			_, err := a.Exec(t.Context(), ref, provider.Command{CallID: "l-1", Script: "true", Timeout: time.Second})
			return err
		},
		"put": func() error { return a.Put(t.Context(), ref, file, strings.NewReader("x"), 1) },
		"get": func() error { _, err := a.Get(t.Context(), ref, file, io.Discard, 10); return err },
	}
}

func TestGuestCallsAreCheckedAtHome(t *testing.T) {
	c := providertest.NewE2B(t)
	a := adapter(t, c, nil)
	good := provider.Ref{ID: "i", WorkDir: workDir}
	cmd := provider.Command{CallID: "l-1", Script: "true", Timeout: time.Second}
	for op, call := range guestCalls(t, adapter(t, c, func(c *Config) { c.ReaperOnly = true }), good) {
		want(t, "reaper, "+op, call(), provider.FaultConfig, provider.EffectRejected, "")
	}
	for op, call := range guestCalls(t, a, provider.Ref{ID: "../x", WorkDir: workDir}) {
		want(t, "bad ID, "+op, call(), provider.FaultTerminal, provider.EffectRejected, "")
	}
	for _, dir := range []string{"", "/", "/home/user", "/work/burst"} {
		calls := guestCalls(t, a, provider.Ref{ID: "i", WorkDir: dir})
		want(t, "put in "+dir, calls["put"](), provider.FaultTerminal, provider.EffectRejected, "")
		want(t, "get in "+dir, calls["get"](), provider.FaultTerminal, provider.EffectRejected, "")
	}
	for name, change := range map[string]func(*provider.Command){
		"no UTF-8": func(c *provider.Command) { c.Script = "echo \xff" },
	} {
		bad := cmd
		change(&bad)
		_, err := a.Exec(t.Context(), good, bad)
		want(t, name, err, provider.FaultTerminal, provider.EffectRejected, "")
	}
	want(t, "negative size", a.Put(t.Context(), good, workDir+"/f", strings.NewReader(""), -1), provider.FaultTerminal, provider.EffectRejected, "")
	want(t, "no source", a.Put(t.Context(), good, workDir+"/f", nil, 1), provider.FaultTerminal, provider.EffectRejected, "")
	_, err := a.Get(t.Context(), good, workDir+"/f", io.Discard, -1)
	want(t, "negative limit", err, provider.FaultTerminal, provider.EffectRejected, "")
	_, err = a.Get(t.Context(), good, workDir+"/f", nil, 1)
	want(t, "no target", err, provider.FaultTerminal, provider.EffectRejected, "")
	if n := len(c.Requests("", "")); n != 0 {
		t.Errorf("%d requests", n)
	}
}

// TestGuestCallsNeedAReadySandbox: a collect goes on after a failed look, as long as the owner
// is right. So each guest call has to find out by itself that the sandbox is open.
func TestGuestCallsNeedAReadySandbox(t *testing.T) {
	gone := func(c *providertest.E2B, id string) { c.Kill(id) }
	for name, tt := range map[string]struct {
		change func(*providertest.E2B, string)
		kind   provider.FaultKind
		code   string
	}{
		"open":     {func(c *providertest.E2B, _ string) { c.HideNetwork = true }, provider.FaultIsolation, "inbound_open"},
		"old":      {func(c *providertest.E2B, _ string) { c.EnvdVersion = "0.11.0" }, provider.FaultConfig, "old_envd"},
		"paused":   {func(c *providertest.E2B, id string) { c.Pause(id) }, provider.FaultInactive, "paused"},
		"gone":     {gone, provider.FaultGone, "sandbox_gone"},
		"starting": {func(c *providertest.E2B, _ string) { c.Detail = func(d map[string]any) { d["state"] = "starting" } }, provider.FaultRetryable, "not_ready"},
		"unclear":  {func(c *providertest.E2B, _ string) { says(c, 404, `{}`) }, provider.FaultRetryable, "foreign_reply"},
		"no key":   {func(c *providertest.E2B, _ string) { says(c, 401, `{"code":401,"message":"x"}`) }, provider.FaultAuth, ""},
		"another":  {func(c *providertest.E2B, _ string) { says(c, 200, `{"sandboxID":"other"}`) }, provider.FaultTerminal, "wrong_sandbox"},
	} {
		t.Run(name, func(t *testing.T) {
			c := providertest.NewE2B(t)
			a := adapter(t, c, nil)
			ref, _ := started(t, a)
			ref.WorkDir = workDir
			tt.change(c, ref.ID)
			for _, op := range []string{"", "kill"} { // a deletion that runs may not hide a flaw here
				ref.DeleteOp = op
				for op, call := range guestCalls(t, a, ref) {
					err := call()
					want(t, op, err, tt.kind, provider.EffectRejected, tt.code)
					if f := provider.AsFault(err); f != nil && f.Op != op {
						t.Errorf("%s: the fault is about %s", op, f.Op)
					}
				}
			}
			if n := len(c.Requests("", "/files")) + len(c.Requests("", "/process")); n != 0 {
				t.Errorf("%d requests reached the guest", n)
			}
		})
	}
}

// TestDataPlaneAsksTheControlPlane: the edge has one answer for a sandbox that is gone, that
// sleeps or that stumbled. The Pacer has one slot, so a call that keeps its turn hangs here.
func TestDataPlaneAsksTheControlPlane(t *testing.T) {
	bad := func(w http.ResponseWriter) {
		providertest.WriteJSON(w, 502, map[string]any{"code": 502, "message": "x", "sandboxId": "i"})
	}
	page := func(w http.ResponseWriter) { w.WriteHeader(502); io.WriteString(w, "<html></html>") }
	word := func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "application/connect+json")
		w.Write(providertest.E2BFrame(2, map[string]any{"error": map[string]any{"code": "unavailable", "message": "x"}}))
	}
	for name, answer := range map[string]func(http.ResponseWriter){"502": bad, "502 page": page, "unavailable": word} {
		for state, tt := range map[string]struct {
			change func(*providertest.E2B, string)
			status int // of the control plane from then on, 0 for its real answer
			kind   provider.FaultKind
			code   string
		}{
			"gone":    {func(c *providertest.E2B, id string) { c.Kill(id) }, 0, provider.FaultGone, "sandbox_gone"},
			"paused":  {func(c *providertest.E2B, id string) { c.Pause(id) }, 0, provider.FaultInactive, "paused"},
			"running": {func(*providertest.E2B, string) {}, 0, provider.FaultRetryable, map[string]string{"502": "", "502 page": "foreign_reply", "unavailable": "unavailable"}[name]},
			"down":    {func(*providertest.E2B, string) {}, 503, provider.FaultRetryable, map[string]string{"502": "", "502 page": "foreign_reply", "unavailable": "unavailable"}[name]},
		} {
			for _, op := range []string{"exec", "put", "get"} {
				if name == "unavailable" && op != "exec" {
					continue
				}
				t.Run(name+"/"+state+"/"+op, func(t *testing.T) {
					c := providertest.NewE2B(t)
					a := adapter(t, c, func(c *Config) { c.Pacer = httpx.NewPacer(1, 0, 0) })
					ref, _ := started(t, a)
					ref.WorkDir = workDir
					broke := false
					c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
						switch {
						case r.Header.Get("E2b-Sandbox-Id") != "":
							broke = true
							tt.change(c, ref.ID)
							answer(w)
							return true
						case broke && tt.status != 0:
							providertest.WriteJSON(w, tt.status, providertest.E2BError(tt.status, ""))
							return true
						}
						return false
					}
					effect := provider.EffectUncertain
					if op == "get" && (state == "gone" || state == "paused") {
						effect = provider.EffectRejected
					}
					want(t, "fault", guestCalls(t, a, ref)[op](), tt.kind, effect, tt.code)
					if looks, sent := len(c.Requests("GET", "/sandboxes/"+ref.ID)), len(c.Requests("", "/files"))+len(c.Requests("", "/process")); looks != 2 || sent != 1 {
						t.Errorf("%d looks and %d guest requests, want 2 and 1", looks, sent)
					}
				})
			}
		}
	}
}

func TestEnvdFaults(t *testing.T) {
	c := providertest.NewE2B(t)
	a := adapter(t, c, nil)
	ref, _ := started(t, a)
	ref.WorkDir = workDir
	calls := guestCalls(t, a, ref)
	const open, rejected = provider.EffectUncertain, provider.EffectRejected
	ops := []string{"exec", "put", "get"}
	for _, tt := range []struct {
		status int
		ops    []string
		kind   provider.FaultKind
		effect provider.FaultEffect
		code   string
	}{
		{400, ops, provider.FaultTerminal, rejected, ""},
		{401, ops, provider.FaultRetryable, rejected, "access_refused"}, {403, ops, provider.FaultRetryable, rejected, "access_refused"},
		{402, ops, provider.FaultRetryable, open, "foreign_reply"}, {410, ops, provider.FaultRetryable, open, "foreign_reply"},
		{404, []string{"exec"}, provider.FaultConfig, rejected, "old_envd"}, {404, []string{"put", "get"}, provider.FaultTerminal, rejected, "not_found"},
		{406, ops, provider.FaultTerminal, rejected, "encoded_reply"},
		{429, []string{"exec", "put"}, provider.FaultRateLimited, open, ""}, {429, []string{"get"}, provider.FaultRateLimited, rejected, ""},
		{507, ops, provider.FaultTerminal, open, "no_space"},
		{500, ops, provider.FaultRetryable, open, ""},
	} {
		for body, foreign := range map[string]bool{fmt.Sprintf(`{"code":%d,"message":"SECRET"}`, tt.status): false, `{"code":404,"message":"SECRET"}`: tt.status != 404, `{}`: true, `SECRET`: true} {
			c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
				if r.Header.Get("E2b-Sandbox-Id") == "" {
					return false
				}
				w.WriteHeader(tt.status)
				io.WriteString(w, body)
				return true
			}
			for _, op := range tt.ops {
				before := len(c.Requests("", "/files")) + len(c.Requests("", "/process"))
				err := calls[op]()
				kind, effect, code := tt.kind, tt.effect, tt.code
				if foreign {
					if kind, effect, code = provider.FaultRetryable, open, "foreign_reply"; tt.status == 429 {
						kind = provider.FaultRateLimited
					}
				}
				want(t, fmt.Sprintf("%s, HTTP %d %s", op, tt.status, body), err, kind, effect, code)
				if err != nil && strings.Contains(err.Error(), "SECRET") {
					t.Errorf("the fault quotes the reply: %v", err)
				}
				if n := len(c.Requests("", "/files")) + len(c.Requests("", "/process")) - before; n != 1 {
					t.Errorf("%s, HTTP %d: %d requests", op, tt.status, n)
				}
			}
		}
	}
}

func TestExecRepliesOfAnotherKind(t *testing.T) {
	c := providertest.NewE2B(t)
	a := adapter(t, c, nil)
	ref, _ := started(t, a)
	exec := guestCalls(t, a, ref)["exec"]
	whole := reply(message(begin), message(exitZero), trailer(`{}`))
	for name, tt := range map[string]struct {
		status int
		header http.Header
		ok     bool
	}{
		"good":             {200, http.Header{"Content-Type": {"application/connect+json; charset=utf-8"}, "Connect-Content-Encoding": {"identity"}}, true},
		"proto":            {200, http.Header{"Content-Type": {"application/connect+proto"}}, false},
		"broken type":      {200, http.Header{"Content-Type": {";"}}, false},
		"gzip":             {200, http.Header{"Content-Type": {streamType}, "Content-Encoding": {"gzip"}}, false},
		"gzip in messages": {200, http.Header{"Content-Type": {streamType}, "Connect-Content-Encoding": {"gzip"}}, false},
		"another success":  {202, http.Header{"Content-Type": {streamType}}, false},
	} {
		c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
			if r.Header.Get("E2b-Sandbox-Id") == "" {
				return false
			}
			maps.Copy(w.Header(), tt.header)
			w.WriteHeader(tt.status)
			w.Write(whole)
			return true
		}
		if err := exec(); tt.ok {
			if err != nil {
				t.Errorf("%s: %v", name, err)
			}
		} else {
			want(t, name, err, provider.FaultRetryable, provider.EffectUncertain, "foreign_reply")
		}
	}
}

// unread is a body that nobody may touch.
type unread struct{ t *testing.T }

func (u unread) Read([]byte) (int, error) {
	u.t.Error("the body was read")
	return 0, io.EOF
}

// TestHeadersThatDisagree: a second value of a header can contradict the first one, so the body
// may be anything.
func TestHeadersThatDisagree(t *testing.T) {
	const page, squeezed, inside = "Content-Type", "Content-Encoding", "Connect-Content-Encoding"
	const ackType = "application/json"
	for name, tt := range map[string]struct {
		op     string
		header string
		values []string
		code   string
	}{
		"exec, two types":                 {"exec", page, []string{streamType, "text/html"}, "foreign_reply"},
		"exec, no type":                   {"exec", page, nil, "foreign_reply"},
		"exec, gzip comes second":         {"exec", squeezed, []string{"identity", "gzip"}, "foreign_reply"},
		"exec, messages with gzip second": {"exec", inside, []string{"identity", "gzip"}, "foreign_reply"},
		"put, two types":                  {"put", page, []string{ackType, "text/html"}, "foreign_reply"},
		"put, gzip":                       {"put", squeezed, []string{"gzip"}, "foreign_reply"},
		"put, gzip comes second":          {"put", squeezed, []string{"identity", "gzip"}, "foreign_reply"},
		"put, a transfer with gzip":       {"put", "Transfer-Encoding", []string{"identity", "gzip"}, "foreign_reply"},
		"get, two types":                  {"get", page, []string{fileType, "text/html"}, "foreign_reply"},
		"get, gzip comes second":          {"get", squeezed, []string{"identity", "gzip"}, "encoded_reply"},
	} {
		t.Run(name, func(t *testing.T) {
			a := offline(t, func(r *http.Request) (*http.Response, error) {
				if r.URL.Host == "api.e2b.app" {
					return ready(), nil
				}
				resp := good(200, map[string]string{"exec": streamType, "put": ackType, "get": fileType}[tt.op], unread{t}, -1)
				resp.Header[tt.header] = tt.values
				return resp, nil
			})
			err := guestCalls(t, a, provider.Ref{ID: "i", WorkDir: workDir})[tt.op]()
			if f := provider.AsFault(err); f == nil || f.Code != tt.code {
				t.Errorf("%+v, want code %q", f, tt.code)
			} else if tt.op != "get" && f.Effect != provider.EffectUncertain {
				t.Errorf("%+v, want an open effect", f)
			}
		})
	}
}

func TestFileReplies(t *testing.T) {
	c := providertest.NewE2B(t)
	a := adapter(t, c, nil)
	ref, _ := started(t, a)
	ref.WorkDir = workDir
	calls := guestCalls(t, a, ref)
	answer := func(status int, header http.Header, body string) {
		c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
			if r.Header.Get("E2b-Sandbox-Id") == "" {
				return false
			}
			maps.Copy(w.Header(), header)
			w.WriteHeader(status)
			io.WriteString(w, body)
			return true
		}
	}
	entry := func(path, kind, name string) string {
		return fmt.Sprintf(`{"path":%q,"type":%q,"name":%q}`, path, kind, name)
	}
	good := entry(workDir+"/f", "file", "f")
	for body, code := range map[string]string{
		"[" + good + "]":                         "-",
		"[]":                                     "wrong_file",
		"[" + good + "," + good + "]":            "wrong_file",
		"[" + entry("/etc/f", "file", "f") + "]": "wrong_file",
		"[" + entry(workDir+"/f", "dir", "f") + "]":                          "wrong_file",
		"[" + entry(workDir+"/f", "file", "") + "]":                          "wrong_file",
		`[{"path":"a","Path":"` + workDir + `/f","type":"file","name":"f"}]`: "ambiguous_reply",
	} {
		if answer(200, nil, body); code == "-" {
			if err := calls["put"](); err != nil {
				t.Errorf("%s: %v", body, err)
			}
		} else if f := provider.AsFault(calls["put"]()); f == nil || f.Code != code || f.Effect != provider.EffectUncertain {
			t.Errorf("%s: %+v", body, f)
		}
	}
	for name, tt := range map[string]struct {
		header http.Header
		ok     bool
	}{
		"JSON":          {http.Header{"Content-Type": {"application/json; charset=utf-8"}, "Content-Encoding": {"Identity"}}, true},
		"no type":       {http.Header{"Content-Type": nil}, true},
		"in pieces":     {http.Header{"Transfer-Encoding": {"chunked"}}, true},
		"an error page": {http.Header{"Content-Type": {"text/html"}}, false},
		"broken type":   {http.Header{"Content-Type": {";"}}, false},
	} {
		if answer(200, tt.header, "["+good+"]"); tt.ok {
			if err := calls["put"](); err != nil {
				t.Errorf("put, %s: %v", name, err)
			}
		} else {
			want(t, "put, "+name, calls["put"](), provider.FaultRetryable, provider.EffectUncertain, "foreign_reply")
		}
	}
	for name, tt := range map[string]struct {
		status int
		header http.Header
		code   string
	}{
		"plain":         {200, http.Header{"Content-Type": {"application/octet-stream"}, "Content-Encoding": {"Identity"}}, "-"},
		"gzip":          {200, http.Header{"Content-Encoding": {"gzip"}}, "encoded_reply"},
		"an error page": {200, http.Header{"Content-Type": {"text/html; charset=utf-8"}}, "foreign_reply"},
		"JSON":          {200, http.Header{"Content-Type": {"Application/JSON"}}, "foreign_reply"},
		"broken type":   {200, http.Header{"Content-Type": {";"}}, "foreign_reply"},
		"a part":        {206, http.Header{"Content-Type": {"application/octet-stream"}}, "foreign_reply"},
	} {
		if answer(tt.status, tt.header, "data"); tt.code == "-" {
			if err := calls["get"](); err != nil {
				t.Errorf("%s: %v", name, err)
			}
		} else if f := provider.AsFault(calls["get"]()); f == nil || f.Code != tt.code {
			t.Errorf("%s: %+v", name, f)
		}
	}
}

// TestSecretsStayPut follows the key and the token through everything that can be printed.
func TestSecretsStayPut(t *testing.T) {
	const token, traffic = "SENTINEL-envd-token", "SENTINEL-traffic-token"
	c := providertest.NewE2B(t)
	a := adapter(t, c, nil)
	ref, _ := started(t, a)
	ref.WorkDir = workDir
	var printed strings.Builder
	log := slog.New(slog.NewJSONHandler(&printed, nil))
	show := func(v any) {
		fmt.Fprintf(&printed, "%v %+v %#v %s\n", v, v, v, v)
		raw, _ := json.Marshal(v)
		printed.Write(raw)
		log.Info("x", "v", v)
	}
	var d sandboxDetail
	if err := json.Unmarshal([]byte(`{"envdAccessToken":"`+token+`","trafficAccessToken":"`+traffic+`"}`), &d); err != nil || d.Token.empty() || d.Token.reveal() != token {
		t.Fatalf("%v", err)
	}
	for _, v := range []any{d, &d, d.Token, &d.Token, []accessToken{d.Token}, map[string]accessToken{"a": d.Token}, struct{ t accessToken }{d.Token}} {
		show(v)
	}
	if !strings.Contains(printed.String(), redacted) {
		t.Error("nothing was redacted, so this proves nothing")
	}
	c.Detail = func(d map[string]any) { d["envdAccessToken"], d["trafficAccessToken"] = token, traffic }
	c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool { // the guest gives its token back as a code
		if r.Header.Get("E2b-Sandbox-Id") == "" {
			return false
		}
		w.Header().Set("Content-Type", streamType)
		w.Write(providertest.E2BFrame(2, map[string]any{"error": map[string]any{"code": token, "message": token}}))
		return true
	}
	echoed := guestCalls(t, a, ref)["exec"]()
	want(t, "an echoed token", echoed, provider.FaultRetryable, provider.EffectUncertain, "unknown_connect_error")
	show(echoed)
	c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
		if r.Header.Get("E2b-Sandbox-Id") == "" {
			return false
		}
		if r.Header.Get("X-Access-Token") != token || strings.Contains(r.URL.String(), "SENTINEL") {
			t.Errorf("%s %s with the token %q", r.Method, r.URL, r.Header.Get("X-Access-Token"))
		}
		providertest.WriteJSON(w, 500, map[string]any{"code": 500, "message": token + providertest.Key})
		return true
	}
	obs, err := a.Inspect(t.Context(), ref)
	if err != nil {
		t.Fatal(err)
	}
	show(obs)
	show(a)
	for op, call := range guestCalls(t, a, ref) {
		err := call()
		if err == nil {
			t.Errorf("%s: no fault to look at", op)
		}
		for ; err != nil; err = errors.Unwrap(err) {
			show(err)
		}
	}
	for _, secret := range []string{"SENTINEL", providertest.Key} {
		if strings.Contains(printed.String(), secret) {
			t.Errorf("%s was printed", secret)
		}
	}
	for _, r := range c.Requests("", "") {
		if control := r.Header.Get("E2b-Sandbox-Id") == ""; control == (r.Header.Get("X-API-Key") == "") || control == (r.Header.Get("X-Access-Token") != "") {
			t.Errorf("%s %s has the credentials of the other plane", r.Method, r.Path)
		}
	}
}

// offline is an Adapter on a cloud without a socket.
func offline(t *testing.T, w wire) *Adapter {
	t.Helper()
	a, err := New(Config{Account: account(), Key: func() string { return "k" }, Template: "burst-base", Transport: w, Size: provider.SizeSmall})
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func good(status int, kind string, body io.Reader, size int64) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {kind}}, Body: io.NopCloser(body), ContentLength: size}
}

// ready is the detail of a sandbox that may work. It has no labels.
func ready() *http.Response {
	now := time.Now().UTC()
	return good(200, "application/json", strings.NewReader(fmt.Sprintf(`{"sandboxID":"i","templateID":"t","state":"running","startedAt":%q,"endAt":%q,"envdVersion":"0.12.0","envdAccessToken":"tok",
"allowInternetAccess":true,"cpuCount":2,"memoryMB":4096,"network":{"allowPublicTraffic":false,"exposeLocalhostPorts":false},"lifecycle":{"autoResume":false,"onTimeout":"kill"},"pausedRetentionSeconds":3600}`,
		now.Format(time.RFC3339), now.Add(time.Hour).Format(time.RFC3339))), -1)
}

// TestNothingLeavesAfterALateLook: the look at the sandbox takes a while. A cancel or the cutoff
// during that time has to keep the guest call at home.
func TestNothingLeavesAfterALateLook(t *testing.T) {
	stop := errors.New("canceled")
	for _, op := range []string{"exec", "put", "get"} {
		for name, tt := range map[string]struct {
			cancel, cutoff time.Duration
			kind           provider.FaultKind
			code           string
			looks          int
		}{
			"cancel during the look": {5 * time.Second, time.Hour, provider.FaultCanceled, "", 1},
			"cancel before it":       {0, time.Hour, provider.FaultCanceled, "", 0},
			"cutoff during the look": {time.Hour, 5 * time.Second, provider.FaultTerminal, provider.CodeTooLate, 1},
			"cutoff before it":       {time.Hour, 0, provider.FaultTerminal, provider.CodeTooLate, 0},
		} {
			t.Run(op+"/"+name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					looks := 0
					a := offline(t, func(r *http.Request) (*http.Response, error) {
						if r.URL.Host != "api.e2b.app" {
							t.Errorf("sent %s %s", r.Method, r.URL)
							return nil, io.ErrUnexpectedEOF
						}
						looks++
						time.Sleep(10 * time.Second)
						return ready(), nil
					})
					start := time.Now()
					ctx := provider.WithHalt(t.Context(), func() error {
						if time.Since(start) >= tt.cancel {
							return stop
						}
						return nil
					})
					ref := provider.Ref{ID: "i", WorkDir: workDir, NotAfter: start.Add(tt.cutoff)}
					var err error
					switch op {
					case "exec":
						_, err = a.Exec(ctx, ref, provider.Command{CallID: "l-1", Script: "true", Timeout: time.Second})
					case "put":
						err = a.Put(ctx, ref, workDir+"/f", strings.NewReader("x"), 1)
					default:
						_, err = a.Get(ctx, ref, workDir+"/f", io.Discard, 1)
					}
					want(t, "fault", err, tt.kind, provider.EffectRejected, tt.code)
					if looks != tt.looks || tt.kind == provider.FaultCanceled && !errors.Is(err, stop) {
						t.Errorf("%d looks, %v", looks, err)
					}
				})
			})
		}
	}
}

// TestNoRequestCanBeRewound: net/http sends a request again by itself when it can rewind the
// body and a kept connection turns out to be dead.
func TestNoRequestCanBeRewound(t *testing.T) {
	sent := 0
	a := offline(t, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "api.e2b.app" && r.Method == "GET" {
			return ready(), nil
		}
		if sent++; r.GetBody != nil {
			t.Errorf("%s %s can be sent twice", r.Method, r.URL.Path)
		}
		return nil, io.ErrUnexpectedEOF
	})
	calls := guestCalls(t, a, provider.Ref{ID: "i", WorkDir: workDir})
	calls["create"] = func() error { _, err := a.Create(t.Context(), spec(t)); return err }
	for op, call := range calls {
		want(t, op, call(), provider.FaultRetryable, provider.EffectUncertain, "")
	}
	if sent != 4 {
		t.Errorf("%d requests for 4 calls", sent)
	}
}

// TestExecEndsTheWholeCommand: envd kills one PID at its deadline, so the command has to end
// its children by itself before that.
func TestExecEndsTheWholeCommand(t *testing.T) {
	c := providertest.NewE2B(t)
	a := adapter(t, c, nil)
	ref, _ := started(t, a)
	for _, tt := range []struct {
		about, script  string
		timeout        time.Duration
		seconds, limit string
		exit           int
		stdout, stderr string
	}{
		{"overdue", `trap "" TERM; (trap "" TERM; sleep 3; echo late > "$HOME/late") & echo begun; wait`, time.Second, "1", "6000", 124, "begun\n", ""},
		{"overdue in a crowd", `i=0; while [ $i -lt 60 ]; do sleep 30 & i=$((i+1)); done; sleep 30; echo late > "$HOME/late"`, time.Second, "1", "6000", 124, "", ""},
		{"no late marker", `sleep 3; ls "$HOME"`, 5 * time.Second, "5", "10000", 0, "", ""},
		{"done after its shell", `(sleep 0.3; echo done) & exit 7`, 5 * time.Second, "5", "10000", 7, "done\n", ""},
		{"its own 124", "exit 124", time.Second, "1", "6000", 124, "", ""},
		{"a signal", "kill -9 $$", time.Second, "1", "6000", 137, "", ""},
		{"text", "printf '%s\\n' \"it's \\$1\" '$(x) \\'\necho \"two  words\" >&2\nexit 7", 1100 * time.Millisecond, "2", "7000", 7, "it's $1\n$(x) \\\n", "two  words\n"},
	} {
		res, err := a.Exec(t.Context(), ref, provider.Command{CallID: "l-1", Script: tt.script, Timeout: tt.timeout})
		if err != nil || !res.Completed || res.Exit != tt.exit || string(res.Stdout) != tt.stdout || string(res.Stderr) != tt.stderr {
			t.Errorf("%s: completed=%v, exit %d, stdout %q, stderr %q, %v", tt.about, res.Completed, res.Exit, res.Stdout, res.Stderr, err)
		}
		calls := c.Requests("POST", "/process.Process/Start")
		call := calls[len(calls)-1]
		var sent struct {
			Process struct {
				Cmd  string
				Args []string
			}
		}
		if err := json.Unmarshal(call.Body[headSize:], &sent); err != nil {
			t.Fatal(err)
		}
		if want := []string{"--noprofile", "--norc", "-p", "-c", execSupervisor, "burst", tt.script, tt.seconds}; sent.Process.Cmd != "bash" || !slices.Equal(sent.Process.Args, want) {
			t.Errorf("%s: sends %q %q", tt.about, sent.Process.Cmd, sent.Process.Args)
		}
		if got := call.Header.Get("Connect-Timeout-Ms"); got != tt.limit {
			t.Errorf("%s: envd gets %s ms, want %s", tt.about, got, tt.limit)
		}
	}
}

// TestAShellCanLeaveSomethingBehind: the deadline is for a command whose shell still runs. What the
// shell leaves behind belongs to the sandbox, and only envd's own limit cuts off its output.
func TestAShellCanLeaveSomethingBehind(t *testing.T) {
	exec := func(t *testing.T, script string) (*Adapter, provider.Ref, provider.ExecResult, error) {
		a := adapter(t, providertest.NewE2B(t), nil)
		ref, _ := started(t, a)
		res, err := a.Exec(t.Context(), ref, provider.Command{CallID: "l-1", Script: script, Timeout: time.Second})
		return a, ref, res, err
	}
	t.Run("quiet", func(t *testing.T) {
		t.Parallel()
		file := t.TempDir() + "/pid"
		a, ref, res, err := exec(t, "sh -c 'echo $$ > \"$1\"; exec sleep 20' x '"+file+"' >/dev/null 2>&1 & until [ -s '"+file+"' ]; do sleep 0.01; done; exit 7")
		if err != nil || !res.Completed || res.Exit != 7 {
			t.Errorf("%+v %v", res, err)
		}
		raw, _ := os.ReadFile(file)
		pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
		if err != nil || syscall.Kill(pid, 0) != nil {
			t.Fatalf("process %q ended with its shell", raw)
		}
		if _, err := a.Delete(t.Context(), ref, "k"); err != nil || syscall.Kill(pid, 0) == nil {
			t.Errorf("it outlives the sandbox: %v", err)
		}
	})
	t.Run("holds the output for a while", func(t *testing.T) {
		t.Parallel()
		if _, _, res, err := exec(t, "(sleep 2.5; echo late) & exit 7"); err != nil || !res.Completed || res.Exit != 7 || string(res.Stdout) != "late\n" {
			t.Errorf("%+v %v", res, err)
		}
	})
	t.Run("holds the output for too long", func(t *testing.T) {
		t.Parallel()
		_, _, _, err := exec(t, "(sleep 9; echo late) & exit 7")
		want(t, "fault", err, provider.FaultRetryable, provider.EffectUncertain, "timed_out")
	})
}

// TestSupervisorIgnoresTheTemplate: a template can set what each Bash reads at its start. That is
// for the script, and must not reach the supervisor.
func TestSupervisorIgnoresTheTemplate(t *testing.T) {
	startup := t.TempDir() + "/startup"
	if err := os.WriteFile(startup, []byte("set -e\nwait() { exit 77; }\ntrap 'exit 78' EXIT\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, bash := range []string{"bash", "/bin/bash"} {
		version, err := exec.Command(bash, "--noprofile", "--norc", "-c", `printf %s "$BASH_VERSION"`).Output()
		if err != nil {
			t.Fatal(err)
		}
		for _, hostile := range []string{"BASH_ENV=" + startup, "SHELLOPTS=errexit", "BASHOPTS=extdebug", "POSIXLY_CORRECT=1", "BASH_FUNC_wait%%=() { exit 77; }", "wait=() { exit 77; }"} {
			t.Run(fmt.Sprintf("%s %s, ", filepath.Base(bash), version)+strings.SplitN(hostile, "=", 2)[0], func(t *testing.T) {
				t.Parallel()
				env := []string{"PATH=/usr/bin:/bin", "HOME=/nowhere", hostile}
				run := func(name string, args ...string) (string, int) {
					t.Helper()
					held, hold, err := os.Pipe()
					if err != nil {
						t.Fatal(err)
					}
					defer held.Close()
					cmd := exec.CommandContext(t.Context(), name, args...)
					cmd.Env, cmd.ExtraFiles = env, []*os.File{hold, hold} // the supervisor takes fd 3, so fd 4 shows who is left
					out, err := cmd.CombinedOutput()
					if _, failed := errors.AsType[*exec.ExitError](err); err != nil && !failed {
						t.Fatal(err)
					}
					hold.Close()
					held.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
					if _, err := held.Read(make([]byte, 1)); err != io.EOF {
						t.Errorf("%q: a process is left: %v", args[len(args)-2:], err)
					}
					return string(out), cmd.ProcessState.ExitCode()
				}
				supervised := func(script string) (string, int) {
					frame, err := startFrame(script, 1)
					var sent struct{ Process struct{ Args []string } }
					if err = errors.Join(err, json.Unmarshal(frame[headSize:], &sent)); err != nil {
						t.Fatal(err)
					}
					return run(bash, sent.Process.Args...)
				}
				for script, want := range map[string]int{"true": 0, "exit 3": 3, "sleep 2": 124} {
					if out, exit := supervised(script); exit != want || out != "" {
						t.Errorf("%q: exit %d, %q", script, exit, out)
					}
				}
				own := regexp.MustCompile(`(?m)^(_|SHLVL|SHELLOPTS|BASHOPTS)=.*\n`)
				plain, _ := run("/bin/sh", "-c", "env | LC_ALL=C sort")
				if seen, _ := supervised("env | LC_ALL=C sort"); own.ReplaceAllString(seen, "") != own.ReplaceAllString(plain, "") || strings.Contains(seen, "OPTS=") {
					t.Errorf("the script sees\n%swant\n%s", seen, plain)
				}
			})
		}
	}
}

func TestDeleteEndsTheCommand(t *testing.T) {
	c := providertest.NewE2B(t)
	a := adapter(t, c, nil)
	ref, _ := started(t, a)
	file := t.TempDir() + "/pid"
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ended := make(chan error, 1)
	go func() {
		_, err := a.Exec(ctx, ref, provider.Command{CallID: "l-1", Script: "echo $$ > '" + file + "'; exec sleep 20", Timeout: 20 * time.Second})
		ended <- err
	}()
	pid := 0
	for deadline := time.Now().Add(10 * time.Second); pid == 0 && time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		raw, _ := os.ReadFile(file)
		pid, _ = strconv.Atoi(strings.TrimSpace(string(raw)))
	}
	cancel()
	want(t, "canceled", <-ended, provider.FaultCanceled, provider.EffectUncertain, "")
	if pid == 0 || syscall.Kill(pid, 0) != nil {
		t.Fatalf("process %d ended with the client", pid)
	}
	if _, err := a.Delete(t.Context(), ref, "k"); err != nil {
		t.Fatal(err)
	}
	if syscall.Kill(pid, 0) == nil {
		syscall.Kill(pid, syscall.SIGKILL)
		t.Error("the command goes on without its sandbox")
	}
}

// TestACanceledWatchdogKillsNothing: a group gets its signal one process after the other, so the
// watchdog could see its sleep die first and take that for the deadline. A crowd makes that likely.
func TestACanceledWatchdogKillsNothing(t *testing.T) {
	dir := t.TempDir()
	if err := errors.Join(syscall.Mkfifo(dir+"/ready", 0o600), os.WriteFile(dir+"/sleep", []byte(`#!/bin/sh
i=0; while [ $i -lt 200 ]; do /bin/sleep 20 & i=$((i+1)); done
echo > "${0%/*}/ready"
wait $!
`), 0o700)); err != nil {
		t.Fatal(err)
	}
	for _, bash := range slices.Repeat([]string{"bash", "/bin/bash"}, 3) {
		cmd := exec.CommandContext(t.Context(), bash, "--noprofile", "--norc", "-p", "-c", execSupervisor, "burst", "/bin/sleep 20 >/dev/null 2>&1 & echo $!; read -r _ < '"+dir+"/ready'; exit 7", "20")
		cmd.Env = []string{"PATH=" + dir + ":/usr/bin:/bin"}
		out, _ := cmd.Output()
		pid, err := strconv.Atoi(strings.TrimSpace(string(out)))
		if err != nil {
			t.Fatal(err)
		}
		if left := syscall.Kill(pid, syscall.SIGKILL); left != nil || cmd.ProcessState.ExitCode() != 7 {
			t.Errorf("%s: %v, and the process that the command left behind: %v", bash, cmd.ProcessState, left)
		}
	}
}

func TestAScriptIsNoOption(t *testing.T) {
	for name, sh := range map[string]string{"Bash in its POSIX mode": "/bin/bash --posix", "dash": "/bin/dash"} {
		t.Run(name, func(t *testing.T) {
			if file, _, _ := strings.Cut(sh, " "); exec.Command(file, "-c", "true").Run() != nil {
				t.Skipf("no %s here", file)
			}
			for _, script := range []string{"-e 2>/dev/null\necho hi", "+x 2>/dev/null\necho hi", "-- 2>/dev/null\necho hi", "echo hi"} {
				out, err := exec.CommandContext(t.Context(), "bash", "-p", "-c", strings.ReplaceAll(execSupervisor, "/bin/sh", sh), "burst", script, "5").CombinedOutput()
				if err != nil || string(out) != "hi\n" {
					t.Errorf("%q: %q, %v", script, out, err)
				}
			}
		})
	}
}

// waiting is a reply that has begun and never ends by itself.
type waiting struct {
	ctx  func() <-chan struct{}
	head io.Reader
}

func (w waiting) Read(p []byte) (int, error) {
	if n, err := w.head.Read(p); n > 0 || !errors.Is(err, io.EOF) {
		return n, err
	}
	<-w.ctx()
	return 0, context.Canceled
}

// TestASilentCommandEnds: the guest never says that the command ran out of time.
func TestASilentCommandEnds(t *testing.T) {
	for name, tt := range map[string]struct {
		patience, after time.Duration
		kind            provider.FaultKind
		code            string
	}{
		"its own limit":        {time.Hour, 25 * time.Second, provider.FaultRetryable, "timed_out"},
		"the one of the calls": {5 * time.Second, 5 * time.Second, provider.FaultCanceled, ""},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				a := offline(t, func(r *http.Request) (*http.Response, error) {
					if r.URL.Host == "api.e2b.app" {
						return ready(), nil
					}
					if got := r.Header.Get("Connect-Timeout-Ms"); got != "15000" {
						t.Errorf("envd gets %s ms", got)
					}
					return good(200, streamType, waiting{r.Context().Done, bytes.NewReader(message(begin))}, -1), nil
				})
				ctx, cancel := context.WithTimeout(t.Context(), tt.patience)
				defer cancel()
				start := time.Now()
				_, err := a.Exec(ctx, provider.Ref{ID: "i"}, provider.Command{CallID: "l-1", Script: "sleep 99", Timeout: 10 * time.Second})
				want(t, "fault", err, tt.kind, provider.EffectUncertain, tt.code)
				if time.Since(start) != tt.after {
					t.Errorf("after %s", time.Since(start))
				}
			})
		})
	}
}

// zeros is a file that needs no memory.
type zeros struct{}

func (zeros) ReadAt(p []byte, _ int64) (int, error) { clear(p); return len(p), nil }

const largeFile = 20 << 20

// fileCloud takes and gives a large file without keeping it, and counts the looks.
func fileCloud(t testing.TB, looks *int) wire {
	return func(r *http.Request) (*http.Response, error) {
		switch {
		case r.URL.Host == "api.e2b.app":
			*looks++
			return ready(), nil
		case r.URL.Path != "/files":
			return good(200, streamType, bytes.NewReader(reply(message(begin), message(exitZero), trailer(`{}`))), -1), nil
		case r.Method == "GET":
			return good(200, fileType, io.NewSectionReader(zeros{}, 0, largeFile), largeFile), nil
		}
		if n, err := io.Copy(io.Discard, r.Body); n != r.ContentLength || err != nil {
			t.Errorf("the upload has %d bytes, %v", n, err)
		}
		return good(200, "application/json", strings.NewReader(`[{"path":"`+workDir+`/f","name":"f","type":"file"}]`), -1), nil
	}
}

func TestLargeFilesAreStreamed(t *testing.T) {
	looks := 0
	a := offline(t, fileCloud(t, &looks))
	ref := provider.Ref{ID: "i", WorkDir: workDir}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if err := a.Put(t.Context(), ref, workDir+"/f", zeros{}, largeFile); err != nil {
		t.Error(err)
	}
	if n, err := a.Get(t.Context(), ref, workDir+"/f", io.Discard, largeFile); err != nil || n != largeFile {
		t.Errorf("%d bytes, %v", n, err)
	}
	if runtime.ReadMemStats(&after); after.TotalAlloc-before.TotalAlloc > 1<<20 || looks != 2 {
		t.Errorf("%d KiB of memory and %d looks for 40 MiB", (after.TotalAlloc-before.TotalAlloc)>>10, looks)
	}
}

// BenchmarkGuestCalls shows the price of the look before each call, next to the look alone.
func BenchmarkGuestCalls(b *testing.B) {
	looks := 0
	a, err := New(Config{Account: account(), Key: func() string { return "k" }, Template: "burst-base", Transport: fileCloud(b, &looks)})
	if err != nil {
		b.Fatal(err)
	}
	ref := provider.Ref{ID: "i", WorkDir: workDir}
	for _, bench := range []struct {
		name  string
		bytes int64
		call  func() error
	}{
		{"look", 0, func() error { _, err := a.Inspect(b.Context(), ref); return err }},
		{"exec", 0, func() error {
			_, err := a.Exec(b.Context(), ref, provider.Command{CallID: "l-1", Script: "true", Timeout: time.Second})
			return err
		}},
		{"put", largeFile, func() error { return a.Put(b.Context(), ref, workDir+"/f", zeros{}, largeFile) }},
		{"get", largeFile, func() error { _, err := a.Get(b.Context(), ref, workDir+"/f", io.Discard, largeFile); return err }},
	} {
		b.Run(bench.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(bench.bytes)
			looks = 0
			for b.Loop() {
				if err := bench.call(); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(looks)/float64(b.N), "looks/op")
		})
	}
}
