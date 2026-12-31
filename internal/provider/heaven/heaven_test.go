package heaven

import (
	"bytes"
	"context"
	"encoding/base64"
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
		Account: provider.AccountKey{Provider: "heaven", AccountID: providertest.ProjectID}, Key: func() string { return providertest.Key },
		UserAgent: "burst/test", Endpoint: c.URL, Transport: c.Transport,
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
	o, err := providertest.TestKeyring(t).Sign(provider.Owner{Provider: "heaven", AccountID: providertest.ProjectID, Pool: "p0123456789abcdef", Lease: provider.NewLeaseID(), Expires: time.Now().Add(ttl)})
	if err != nil {
		t.Fatal(err)
	}
	return provider.Spec{Owner: o, Attempt: 1, Size: provider.SizeMedium, TTL: ttl}
}

func TestConformance(t *testing.T) {
	for name, sizes := range map[string][]int{"plain": nil, "growing": {0, 1, 1<<20 + 1}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c := providertest.NewHeaven(t)
			c.BootPolls, c.DeletePolls, c.Growing = 2, 2, name == "growing"
			wire := providertest.Refusing(t, func(*http.Request) string { return "Authorization" })
			refused := adapter(t, c, func(c *Config) { c.Key, c.Transport = func() string { return providertest.BadKey }, wire })
			providertest.Conformance(t, providertest.Harness{Provider: adapter(t, c, nil), Keys: providertest.TestKeyring(t), Pool: provider.NewPoolID(), Sizes: sizes, Rejected: refused, Secret: providertest.BadKey})
			providertest.RefusedOnce(t, wire)
			for _, r := range c.Requests("", "") {
				if r.Query.Get("project") != providertest.ProjectID {
					t.Errorf("%s %s has no project guard", r.Method, r.Path)
				}
			}
		})
	}
}

func TestCreateBody(t *testing.T) {
	c := providertest.NewHeaven(t)
	s := spec(t, time.Hour)
	if _, err := adapter(t, c, func(c *Config) { c.Outbound = "domains:github.com" }).Create(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	snap := adapter(t, c, func(c *Config) { c.Snapshot = "snap" })
	info, err := snap.Preflight(t.Context())
	if err != nil || info.SnapshotSize != provider.SizeSmall {
		t.Fatalf("%+v %v", info, err)
	}
	if _, err := snap.Create(t.Context(), spec(t, time.Hour)); err != nil {
		t.Fatal(err)
	}
	reqs := c.Requests("POST", "/v2/sandboxes")
	b := reqs[0].JSON()
	if b["size"] != "medium" || b["outbound"] != "domains:github.com" || b["stop_after_seconds"] != 3720.0 || b["idle_timeout_seconds"] != 600.0 ||
		b["wait_seconds"] != 0.0 || b["budget_micros"] != 48600.0 || b["name"] != "b-"+s.Owner.Lease || reqs[0].Header.Get("Idempotency-Key") != s.Owner.Lease+"-1" {
		t.Errorf("%v", b)
	}
	b = reqs[1].JSON()
	for _, k := range []string{"size", "nested", "outbound", "template", "template_digest"} {
		if _, ok := b[k]; ok {
			t.Errorf("a snapshot create sends %s", k)
		}
	}
	if b["snapshot"] != "snap" || b["budget_micros"] != 24300.0 { // the small size of the snapshot
		t.Errorf("%v", b)
	}
	if len(c.Requests("GET", "/v2/project")) != 1 || len(c.Requests("GET", "/v2/snapshots")) != 1 {
		t.Error("preflight calls")
	}
}

func TestPreflightRefusals(t *testing.T) {
	c := providertest.NewHeaven(t)
	if _, err := adapter(t, c, func(c *Config) { c.Snapshot = "gone" }).Preflight(t.Context()); provider.AsFault(err).Kind != provider.FaultConfig {
		t.Errorf("missing snapshot: %v", err)
	}
	reply := map[string]any{"project": map[string]any{"id": providertest.ProjectID}, "actions": []string{"create", "status", "exec", "delete"}}
	c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
		providertest.WriteJSON(w, 200, reply)
		return true
	}
	if _, err := adapter(t, c, nil).Preflight(t.Context()); err == nil || !strings.Contains(err.Error(), "files") {
		t.Errorf("missing permission: %v", err)
	}
	// Each of these is needed on the way of an ordinary job.
	all := []string{"create", "idle", "pause", "status", "exec", "result", "files", "delete"}
	for _, gone := range all {
		reply["actions"] = slices.DeleteFunc(slices.Clone(all), func(a string) bool { return a == gone })
		if _, err := adapter(t, c, nil).Preflight(t.Context()); err == nil || !strings.Contains(err.Error(), `"`+gone+`"`) {
			t.Errorf("a key without %s passed (%v)", gone, err)
		}
	}
	reply["actions"] = all
	if _, err := adapter(t, c, nil).Preflight(t.Context()); err != nil {
		t.Errorf("a key with just enough permissions: %v", err)
	}
	reply["project"] = map[string]any{"id": "22222222-2222-3333-4444-555555555555"}
	if _, err := adapter(t, c, nil).Preflight(t.Context()); provider.AsFault(err).Kind != provider.FaultConfig {
		t.Errorf("other project: %v", err)
	}
}

func TestExecReplies(t *testing.T) {
	enc := base64.StdEncoding.EncodeToString
	tests := []struct {
		name string
		job  map[string]any
		kind provider.FaultKind
		out  string
	}{
		{"canceled with exit 0", map[string]any{"state": "cancelled", "exit_code": 0}, provider.FaultRetryable, ""},
		{"unknown", map[string]any{"state": "unknown", "exit_code": nil}, provider.FaultRetryable, ""},
		{"truncated", map[string]any{"state": "finished", "exit_code": 0, "truncated": true}, provider.FaultTerminal, ""},
		{"silently short", map[string]any{"state": "finished", "exit_code": 0, "stdout": "ab", "stdout_bytes": 9}, provider.FaultTerminal, ""},
		{"base64 flips both", map[string]any{"state": "finished", "exit_code": 0, "encoding": "base64", "stdout": enc([]byte("a\xff")), "stderr": enc([]byte("err"))}, 0, "a\xff"},
	}
	c := providertest.NewHeaven(t)
	a := adapter(t, c, nil)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
				providertest.WriteJSON(w, 200, tt.job)
				return true
			}
			res, err := a.Exec(t.Context(), provider.Ref{ID: "sb-1"}, provider.Command{CallID: "l-1", Script: "x", Timeout: time.Second})
			if tt.out != "" {
				if err != nil || string(res.Stdout) != tt.out || string(res.Stderr) != "err" {
					t.Errorf("%+v %v", res, err)
				}
				return
			}
			if f := provider.AsFault(err); f == nil || f.Kind != tt.kind || f.Effect != provider.EffectUncertain || res.Completed {
				t.Errorf("%+v %v", res, err)
			}
		})
	}
	for _, encoding := range []string{"utf-8", "base64"} {
		providertest.RefusesLongOutput(t, a, provider.Ref{ID: "sb-1"}, func(stdout string) {
			size := len(stdout)
			if encoding == "base64" {
				stdout = enc([]byte(stdout))
			}
			c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
				providertest.WriteJSON(w, 200, map[string]any{"state": "finished", "exit_code": 0, "encoding": encoding, "stdout": stdout, "stdout_bytes": size, "truncated": false})
				return true
			}
		})
	}
	n := len(c.Requests("", ""))
	if _, err := a.Exec(t.Context(), provider.Ref{ID: "x"}, provider.Command{CallID: "l-1", Script: strings.Repeat("x", maxScript+1), Timeout: time.Second}); err == nil || len(c.Requests("", "")) != n {
		t.Errorf("a script above 64 KiB was sent (%v)", err)
	}
}

func TestErrorMapping(t *testing.T) {
	tests := []struct {
		status int
		code   string
		extra  map[string]any
		after  string
		kind   provider.FaultKind
		effect provider.FaultEffect
		wait   time.Duration
	}{
		{429, "too_many_starts", map[string]any{"retry_after_seconds": 40}, "", provider.FaultRateLimited, provider.EffectRejected, 40 * time.Second},
		{429, "too_many_sandboxes", map[string]any{"retry_after_seconds": 40}, "50", provider.FaultCapacity, provider.EffectRejected, 50 * time.Second},
		{402, "insufficient_credit", nil, "", provider.FaultFunds, provider.EffectRejected, 0},
		{409, "domain_filter_unavailable", nil, "", provider.FaultConfig, provider.EffectRejected, 0},
		{409, "sandbox_busy", nil, "", provider.FaultCapacity, provider.EffectRejected, 0},
		{409, "name_taken", map[string]any{"outcome_unknown": true}, "", provider.FaultTerminal, provider.EffectUncertain, 0},
		{401, "unauthenticated", nil, "", provider.FaultAuth, provider.EffectRejected, 0},
		{400, "invalid_request", nil, "", provider.FaultTerminal, provider.EffectRejected, 0},
		{408, "request_incomplete", nil, "", provider.FaultRetryable, provider.EffectRejected, 0},
		{404, "not_found", nil, "", provider.FaultConfig, provider.EffectRejected, 0},
		{503, "unavailable", nil, "60", provider.FaultRetryable, provider.EffectUncertain, time.Minute},
	}
	c := providertest.NewHeaven(t)
	a := adapter(t, c, nil)
	for _, tt := range tests {
		t.Run(tt.code, func(t *testing.T) {
			c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
				e := map[string]any{"code": tt.code, "message": "\x1b[31mhostile"}
				for k, v := range tt.extra {
					e[k] = v
				}
				if tt.after != "" {
					w.Header().Set("Retry-After", tt.after)
				}
				providertest.WriteJSON(w, tt.status, map[string]any{"error": e})
				return true
			}
			_, err := a.Create(t.Context(), spec(t, time.Hour))
			f := provider.AsFault(err)
			if f.Kind != tt.kind || f.Effect != tt.effect || f.RetryAfter != tt.wait || f.Code != tt.code || strings.Contains(err.Error(), "hostile") {
				t.Errorf("%+v", f)
			}
		})
	}
}

func TestLostRepliesAndRedirects(t *testing.T) {
	c := providertest.NewHeaven(t)
	s := spec(t, time.Hour)
	a := adapter(t, c, func(cfg *Config) {
		cfg.Transport = &providertest.FaultyTransport{Base: c.Transport, After: func(n int, _ *http.Request) error {
			if n == 1 {
				return http.ErrAbortHandler
			}
			return nil
		}}
	})
	// The engine looks for the sandbox. The Adapter never sends a second create.
	_, err := a.Create(t.Context(), s)
	if f := provider.AsFault(err); f == nil || f.Effect != provider.EffectUncertain || len(c.Requests("POST", "/v2/sandboxes")) != 1 || len(c.Alive()) != 1 {
		t.Errorf("%d creates made %v (%v)", len(c.Requests("POST", "/v2/sandboxes")), c.Alive(), err)
	}
	obs, err := a.Create(t.Context(), s)
	if err != nil || obs.Ref.ID != c.Alive()[0] || obs.Ref.CreateOp == "" {
		t.Errorf("%+v %v", obs, err)
	}
	c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
		http.Redirect(w, r, "https://evil.invalid/", http.StatusTemporaryRedirect)
		return true
	}
	if _, err := a.Inspect(t.Context(), obs.Ref); err == nil {
		t.Error("followed a redirect")
	}
}

func TestListShowsFailedAndUnhealthy(t *testing.T) {
	c := providertest.NewHeaven(t)
	a := adapter(t, c, nil)
	for i, state := range []string{"failed", "not_responding", "paused", "", "stopped"} {
		s := spec(t, time.Hour)
		if _, err := a.Create(t.Context(), s); err != nil {
			t.Fatal(err)
		}
		c.SetState(c.Alive()[i], state)
	}
	var got []string
	for sb, err := range a.List(t.Context(), "p0123456789abcdef") {
		if err != nil {
			t.Fatal(err)
		}
		text := sb.Phase.String()
		if sb.Unhealthy {
			text += "!"
		}
		got = append(got, text)
	}
	if !slices.Equal(got, []string{"failed", "ready!", "inactive", "ready", "inactive"}) {
		t.Errorf("%v", got)
	}
	if n := len(c.Requests("GET", "/v2/sandboxes")); n != 3 {
		t.Errorf("%d pages", n)
	}
	c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
		providertest.WriteJSON(w, 200, map[string]any{"sandboxes": []any{}, "next_cursor": "same"})
		return true
	}
	_, _, err := provider.Find(t.Context(), a, "p0123456789abcdef", "l")
	if err == nil || !strings.Contains(err.Error(), "repeated_cursor") {
		t.Errorf("endless list: %v", err)
	}
}

func TestDeleteOfAQueuedSandbox(t *testing.T) {
	c := providertest.NewHeaven(t)
	c.BootPolls, c.DeletePolls = 100, 1
	a := adapter(t, c, nil)
	obs, err := a.Create(t.Context(), spec(t, time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	del, err := a.Delete(t.Context(), obs.Ref, "k")
	if err != nil || del.Phase != provider.PhaseRemoving || len(c.Requests("POST", "/cancel")) != 1 {
		t.Fatalf("%+v %v", del, err)
	}
	// "failed" after an accepted delete means gone. Without the receipt it doesn't.
	c.SetState(obs.Ref.ID, "failed")
	if o, _ := a.Inspect(t.Context(), del.Ref); o.Phase != provider.PhaseGone {
		t.Errorf("with receipt: %s", o.Phase)
	}
	if o, _ := a.Inspect(t.Context(), obs.Ref); o.Phase != provider.PhaseFailed {
		t.Errorf("without receipt: %s", o.Phase)
	}
}

func TestTransferAbortsAfterAnError(t *testing.T) {
	c := providertest.NewHeaven(t)
	a := adapter(t, c, nil)
	obs, err := a.Create(t.Context(), spec(t, time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	obs.Ref.WorkDir = workDir
	c.Hook = func(w http.ResponseWriter, _ *http.Request, body []byte) bool {
		if bytes.Contains(body, []byte(`"commit"`)) {
			providertest.WriteJSON(w, 409, map[string]any{"error": map[string]any{"code": "changed", "message": "x"}})
			return true
		}
		return false
	}
	if err := a.Put(t.Context(), obs.Ref, workDir+"/f", bytes.NewReader(make([]byte, 2<<20)), 2<<20); err == nil {
		t.Fatal("no error")
	}
	reqs := c.Requests("POST", "/transfer")
	var steps []string
	for _, r := range reqs {
		b := r.JSON()
		tr, _ := b["transfer"].(map[string]any)
		steps = append(steps, fmt.Sprint(tr["step"]))
		if (b["run"] == nil) != (tr["step"] == "start") {
			t.Errorf("step %v has run %v", tr["step"], b["run"])
		}
	}
	if want := []string{"start", "chunk", "chunk", "chunk", "chunk", "commit", "abort"}; !slices.Equal(steps, want) {
		t.Errorf("%v", steps)
	}
}

func TestConfigRules(t *testing.T) {
	good := Config{Account: provider.AccountKey{Provider: "heaven", AccountID: providertest.ProjectID}, Key: func() string { return "k" }}
	if _, err := New(good); err != nil {
		t.Error(err)
	}
	for i, change := range []func(*Config){
		func(c *Config) { c.Account.AccountID = "x" }, func(c *Config) { c.Key = nil }, func(c *Config) { c.Snapshot, c.Outbound = "s", "off" },
		func(c *Config) { c.Snapshot, c.Template, c.TemplateDigest = "s", "a", "b" }, func(c *Config) { c.Template = "a" }, func(c *Config) { c.Outbound = "integrations" },
		func(c *Config) { c.MaxBudgetUSD = -1 }, func(c *Config) { c.Snapshot = "Bad Name" },
	} {
		c := good
		change(&c)
		if _, err := New(c); err == nil {
			t.Errorf("rule %d is missing", i)
		}
	}
}

func TestWallet(t *testing.T) {
	c := providertest.NewHeaven(t)
	info, err := adapter(t, c, nil).Preflight(t.Context())
	if err != nil || len(info.Balance) != 0 || len(c.Requests("GET", "/wallet")) != 0 {
		t.Errorf("asked for a wallet that the key can't see: %+v %v", info, err)
	}
	c.Actions = append(c.Actions, "wallet")
	c.WalletMicros = 4_990_000
	if info, err = adapter(t, c, nil).Preflight(t.Context()); err != nil || !slices.Equal(info.Balance, []string{"$4.99 left"}) {
		t.Errorf("%+v %v", info, err)
	}
	c.WalletMicros = 0
	if _, err = adapter(t, c, nil).Preflight(t.Context()); provider.AsFault(err) == nil || provider.AsFault(err).Kind != provider.FaultFunds {
		t.Errorf("an empty wallet: %v", err)
	}
	c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
		if strings.HasSuffix(r.URL.Path, "/wallet") {
			w.WriteHeader(500)
			return true
		}
		return false
	}
	if info, err = adapter(t, c, nil).Preflight(t.Context()); err != nil || len(info.Warnings) != 1 {
		t.Errorf("a broken wallet page must only warn: %+v %v", info, err)
	}
}

// TestTransferReplies answers the transfer steps by hand. next gets each request
// and the number of times that its step was sent before.
func TestTransferReplies(t *testing.T) {
	type req struct {
		Transfer struct {
			Step   string
			Offset int64
		}
		Run string
	}
	type reply = map[string]any
	data := base64.StdEncoding.EncodeToString([]byte("abcd"))
	big := int64(directMax + 1) // the limit that selects the transfer
	tests := []struct {
		name  string
		next  func(q req, before int) reply
		want  string // error code, "" for success
		sends int    // of the step that matters
		step  string
	}{
		{"growing start names the run", func(q req, n int) reply {
			switch {
			case q.Transfer.Step == "start" && n == 0:
				return reply{"run": "r1", "offset": 0, "size": 0, "growing": true}
			case q.Run != "r1":
				t.Errorf("%s repeats without the run", q.Transfer.Step)
			}
			return reply{"run": "r1", "offset": q.Transfer.Offset, "size": 4, "data": data}
		}, "", 2, "start"},
		{"growing with data is a chunk", func(q req, _ int) reply {
			if q.Transfer.Step == "start" {
				return reply{"run": "r1", "offset": 0, "size": 4}
			}
			return reply{"run": "r1", "offset": 0, "size": 4, "data": data, "growing": true}
		}, "", 1, "chunk"},
		{"growing without data waits", func(q req, n int) reply {
			if q.Transfer.Step == "start" {
				return reply{"run": "r1", "offset": 0, "size": 4}
			}
			if n == 0 {
				return reply{"run": "r1", "offset": 0, "size": 4, "growing": true}
			}
			return reply{"run": "r1", "offset": 0, "size": 4, "data": data}
		}, "", 2, "chunk"},
		{"no run", func(req, int) reply { return reply{"offset": 0, "size": 4} }, "wrong_run", 1, "start"},
		{"another run", func(q req, _ int) reply {
			if q.Transfer.Step == "start" {
				return reply{"run": "r1", "offset": 0, "size": 4}
			}
			return reply{"run": "r2", "offset": 0, "size": 4, "data": data}
		}, "wrong_run", 1, "chunk"},
		{"negative size", func(req, int) reply { return reply{"run": "r1", "offset": 0, "size": -1} }, "bad_size", 0, "chunk"},
		{"too large", func(req, int) reply { return reply{"run": "r1", "offset": 0, "size": big + 1} }, "too_large", 0, "chunk"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := providertest.NewHeaven(t)
			a := adapter(t, c, nil)
			sent := map[string]int{}
			c.Hook = func(w http.ResponseWriter, _ *http.Request, body []byte) bool {
				var q req
				json.Unmarshal(body, &q)
				if q.Transfer.Step == "abort" {
					providertest.WriteJSON(w, 200, reply{"run": "r1", "offset": 0, "size": 0})
					return true
				}
				n := sent[q.Transfer.Step]
				sent[q.Transfer.Step]++
				providertest.WriteJSON(w, 200, tt.next(q, n))
				return true
			}
			var got bytes.Buffer
			_, err := a.Get(t.Context(), provider.Ref{ID: "sb-1", WorkDir: workDir}, workDir+"/f", &got, big)
			if tt.want == "" && (err != nil || got.String() != "abcd") || tt.want != "" && (provider.AsFault(err) == nil || provider.AsFault(err).Code != tt.want) {
				t.Errorf("%q %v", got.String(), err)
			}
			if sent[tt.step] != tt.sends {
				t.Errorf("sent %s %d times", tt.step, sent[tt.step])
			}
		})
	}
}

func TestCommitNeedsTheDigest(t *testing.T) {
	c := providertest.NewHeaven(t)
	a := adapter(t, c, nil)
	obs, err := a.Create(t.Context(), spec(t, time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	obs.Ref.WorkDir = workDir
	c.Hook = func(w http.ResponseWriter, _ *http.Request, body []byte) bool {
		if bytes.Contains(body, []byte(`"commit"`)) {
			providertest.WriteJSON(w, 200, map[string]any{"run": "run-" + obs.Ref.ID, "offset": 0, "size": 0, "committed": true})
			return true
		}
		return false
	}
	if err := a.Put(t.Context(), obs.Ref, workDir+"/f", bytes.NewReader(make([]byte, 2<<20)), 2<<20); provider.AsFault(err) == nil || provider.AsFault(err).Code != "not_committed" {
		t.Errorf("a commit without a digest passed: %v", err)
	}
}

func TestOnlyADeletedSandboxIsGone(t *testing.T) {
	c := providertest.NewHeaven(t)
	a := adapter(t, c, nil)
	for _, tt := range []struct {
		status int
		code   string
		gone   bool
	}{{404, "not_found", true}, {409, "wrong_state", false}, {409, "disk_lost", false}, {503, "unavailable", false}, {403, "forbidden", false}} {
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			w.Header().Set("Retry-After", "30")
			providertest.WriteJSON(w, tt.status, map[string]any{"error": map[string]any{"code": tt.code, "message": "x"}})
			return true
		}
		del, delErr := a.Delete(t.Context(), provider.Ref{ID: "sb-1"}, "k")
		look, lookErr := a.Inspect(t.Context(), provider.Ref{ID: "sb-1"})
		for op, o := range map[string]provider.Observation{"delete": del, "inspect": look} {
			if (o.Phase == provider.PhaseGone) != tt.gone {
				t.Errorf("%s with %s: %s", op, tt.code, o.Phase)
			}
		}
		if (delErr == nil) != tt.gone || (lookErr == nil) != tt.gone {
			t.Errorf("%s: %v, %v", tt.code, delErr, lookErr)
		}
	}
}

// TestListNeedsAClearEnd: a page without its cursor field may hide a sandbox.
func TestListNeedsAClearEnd(t *testing.T) {
	c := providertest.NewHeaven(t)
	a := adapter(t, c, nil)
	for page, ok := range map[string]bool{
		`{"sandboxes":[],"next_cursor":null}`:                                       true,
		`{"sandboxes":[]}`:                                                          false,
		`{"sandboxes":[],"next_cursor":""}`:                                         false,
		`{"sandboxes":[],"next_cursor":7}`:                                          false,
		`{"next_cursor":null}`:                                                      false,
		`{"sandboxes":null,"next_cursor":null}`:                                     false,
		`{}`:                                                                        false,
		`{"sandboxes":[],"next_cursor":"B","next_cursor":null}`:                     false,
		`{"sandboxes":[],"next_cursor":"B","NEXT_CURSOR":null}`:                     false,
		`{"sandboxes":[],"next_cursor":null,"next_curſor":"B"}`:                     false,
		`{"sandboxes":[],"next_cursor":"B","next\u005fcursor":null}`:                false,
		`{"sandboxes":[{"sandbox":"a"}],"sandboxes":[],"next_cursor":null}`:         false,
		`{"sandboxes":[{"sandbox":"a","sandbox":"b"}],"next_cursor":null}`:          false,
		`{"sandboxes":[{"labels":{"Env":"a","env":"b"}}],"next_cursor":null}`:       true,
		`{"sandboxes":[{"labels":{"env":"a","env":"b"}}],"next_cursor":null}`:       false,
		`{"sandboxes":[],"next_cursor":null,"info":{"deep":[{"a":1,"b":2,"a":3}]}}`: false,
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

// TestAnUnclearErrorProvesNothing: a code that comes twice, or no JSON at all, leaves
// open whether the sandbox still exists.
func TestAnUnclearErrorProvesNothing(t *testing.T) {
	c := providertest.NewHeaven(t)
	providertest.ProvesNothing(t, adapter(t, c, nil), provider.Ref{ID: "sb-1"}, "wrong_state", "not_found", func(status int, body string) {
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			w.WriteHeader(status)
			w.Write([]byte(body))
			return true
		}
	})
}

// TestAnswersNameTheirSandbox: the Adapter hands on the ID of the reply, and never fills
// in the one that was asked for.
func TestAnswersNameTheirSandbox(t *testing.T) {
	c := providertest.NewHeaven(t)
	a := adapter(t, c, nil)
	for _, id := range []string{"sb-2", ""} {
		for _, state := range []string{"deleted", "deleting", "failed"} {
			c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
				w.Write([]byte(`{"sandbox":"` + id + `","state":"` + state + `"}`))
				return true
			}
			if obs, err := a.Inspect(t.Context(), provider.Ref{ID: "sb-1"}); err != nil || obs.Ref.ID != id {
				t.Errorf("inspect: %+v %v", obs, err)
			}
			obs, err := a.Inspect(t.Context(), provider.Ref{ID: "sb-1", DeleteOp: deleteMark})
			providertest.RefusesReply(t, "a deletion that runs, "+state, id, obs, err)
			obs, err = a.Delete(t.Context(), provider.Ref{ID: "sb-1"}, "k")
			providertest.RefusesReply(t, "delete "+state, id, obs, err)
		}
	}
}

// TestAnInspectFitsIntoItsTime: the cloud holds its answer back for wait_seconds. A caller with
// less time than that must still hear it.
func TestAnInspectFitsIntoItsTime(t *testing.T) {
	c := providertest.NewHeaven(t)
	a := adapter(t, c, nil)
	for _, tt := range []struct {
		time time.Duration // zero for no limit
		op   string
		wait string
	}{{0, "", "10"}, {0, deleteMark, "5"}, {time.Minute, "", "10"}, {2900 * time.Millisecond, "", "1"}, {2900 * time.Millisecond, deleteMark, "1"}, {900 * time.Millisecond, "", "0"}} {
		ctx, cancel := t.Context(), func() {}
		if tt.time > 0 {
			ctx, cancel = context.WithTimeout(ctx, tt.time)
		}
		a.Inspect(ctx, provider.Ref{ID: "sb-0001", DeleteOp: tt.op})
		cancel()
		reqs := c.Requests("GET", "/v2/sandboxes/")
		if got := reqs[len(reqs)-1].Query.Get("wait_seconds"); got != tt.wait {
			t.Errorf("%+v: the cloud may wait for %s seconds", tt, got)
		}
	}
}
