package daytona

import (
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func answer(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), ContentLength: int64(len(body))}
}

func inner(t *testing.T, of map[string]any, name string) map[string]any {
	t.Helper()
	v, ok := of[name].(map[string]any)
	if !ok {
		t.Errorf("%s is no object", name)
		return map[string]any{}
	}
	return v
}

func TestAnUnclearErrorProvesNothing(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	providertest.ProvesNothing(t, adapter(t, c, nil), provider.Ref{ID: "sbx_1"}, "CONFLICT", "NOT_FOUND", func(status int, body string) {
		says(c, "", status, body)
	})
}

// TestNoRefusalIsADeletion: these replies are clear, and still none of them says that the sandbox is gone.
func TestNoRefusalIsADeletion(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	for _, tt := range []struct {
		status       int
		code, source string
		kind         provider.FaultKind
		want         string
	}{
		{404, "NOT_FOUND", "DAYTONA_API", provider.FaultRetryable, "unproven_404"}, {404, "NOT_FOUND", "DAYTONA_ROUTER", provider.FaultRetryable, "unproven_404"},
		{404, "NOT_FOUND", "DAYTONA_PROXY", provider.FaultRetryable, "foreign_reply"}, {410, "GONE", "DAYTONA_API", provider.FaultConfig, "route_retired"},
	} {
		says(c, "", tt.status, envelope(tt.code, tt.source))
		obs, err := adapter(t, c, nil).Inspect(t.Context(), provider.Ref{ID: "sbx_1"})
		same(t, "inspect "+tt.source, provider.AsFault(err), tt.kind, unsure, tt.want)
		if obs != (provider.Observation{Ref: provider.Ref{ID: "sbx_1"}}) {
			t.Errorf("%+v", obs)
		}
		obs, err = adapter(t, c, nil).Delete(t.Context(), provider.Ref{ID: "sbx_1"}, "k")
		same(t, "delete "+tt.source, provider.AsFault(err), tt.kind, unsure, tt.want)
		if obs != (provider.Observation{Ref: provider.Ref{ID: "sbx_1"}}) {
			t.Errorf("%+v", obs)
		}
	}
}

func TestAcceptedDeleteIsNotProof(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	for status, proof := range map[string]bool{"deleting": true, "deleted": true, "running": false, "": false, "gone": false} {
		says(c, "/sandboxes/", 202, fmt.Sprintf(`{"id":"sbx_1","status":%q}`, status))
		obs, err := a.Delete(t.Context(), provider.Ref{ID: "sbx_1", CreateOp: "x"}, "k")
		providertest.ProvesDeletion(t, "a delete that says "+status, proof, provider.PhaseRemoving, obs, err)
		if proof && obs.Ref != (provider.Ref{ID: "sbx_1"}) {
			t.Errorf("%s: the cloud has no operation to follow: %+v", status, obs.Ref)
		}
	}
	for about, body := range map[string]string{"no ID": `{"status":"deleting"}`, "no status": `{"id":"sbx_1"}`, "twice": `{"id":"sbx_1","status":"running","status":"deleting"}`, "nothing": ``, "a list": `[]`} {
		says(c, "/sandboxes/", 202, body)
		obs, err := a.Delete(t.Context(), provider.Ref{ID: "sbx_1"}, "k")
		providertest.ProvesDeletion(t, about, false, 0, obs, err)
	}
	says(c, "/sandboxes/", 200, `{"id":"sbx_1","status":"deleting"}`)
	_, err := a.Delete(t.Context(), provider.Ref{ID: "sbx_1"}, "k")
	same(t, "another success", provider.AsFault(err), provider.FaultRetryable, unsure, "unexpected_status")
}

// A deletion is never sent again by the client, because the engine does that with its own count.
func TestDeleteIsSentOnce(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	for _, status := range []int{502, 503, 504} {
		before := len(c.Requests("DELETE", ""))
		c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
			if r.Method != "DELETE" {
				return false
			}
			providertest.WriteJSON(w, status, providertest.DaytonaError("BAD_GATEWAY", "DAYTONA_API"))
			return true
		}
		_, err := adapter(t, c, nil).Delete(t.Context(), provider.Ref{ID: "sbx_1"}, "k")
		if f := provider.AsFault(err); f == nil || !f.Outage() || len(c.Requests("DELETE", ""))-before != 1 {
			t.Errorf("HTTP %d: %+v, %d requests", status, f, len(c.Requests("DELETE", ""))-before)
		}
	}
}

func sandboxJSON(id, status string, more string) string {
	return fmt.Sprintf(`{"id":%q,"status":%q,"version":3,"port_map":[],"labels":{}%s}`, id, status, more)
}

func TestDeletedNeedsDateAndVersion(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	for body, phase := range map[string]provider.Phase{
		sandboxJSON("sbx_1", "deleted", `,"deleted_at":"2027-01-01T10:00:00Z"`):                                                   provider.PhaseGone,
		sandboxJSON("sbx_1", "deleted", ``):                                                                                       provider.PhaseRemoving,
		sandboxJSON("sbx_1", "deleted", `,"deleted_at":null`):                                                                     provider.PhaseRemoving,
		strings.Replace(sandboxJSON("sbx_1", "deleted", `,"deleted_at":"2027-01-01T10:00:00Z"`), `"version":3`, `"version":0`, 1): provider.PhaseRemoving,
		sandboxJSON("sbx_1", "deleting", `,"deleted_at":"2027-01-01T10:00:00Z"`):                                                  provider.PhaseRemoving,
		sandboxJSON("sbx_1", "Deleted", `,"deleted_at":"2027-01-01T10:00:00Z"`):                                                   provider.PhaseUnknown,
		sandboxJSON("sbx_1", "purged", `,"deleted_at":"2027-01-01T10:00:00Z"`):                                                    provider.PhaseUnknown,
	} {
		says(c, "/sandboxes/", 200, body)
		if obs, err := a.Inspect(t.Context(), provider.Ref{ID: "sbx_1"}); err != nil || obs.Phase != phase || obs.Ref.ID != "sbx_1" {
			t.Errorf("%s: %+v %v, want %s", body, obs, err, phase)
		}
	}
	for about, body := range map[string]string{
		"no version":    strings.Replace(sandboxJSON("sbx_1", "deleted", `,"deleted_at":"2027-01-01T10:00:00Z"`), `"version":3,`, ``, 1),
		"below zero":    strings.Replace(sandboxJSON("sbx_1", "deleted", `,"deleted_at":"2027-01-01T10:00:00Z"`), `"version":3`, `"version":-3`, 1),
		"no date":       sandboxJSON("sbx_1", "deleted", `,"deleted_at":"yesterday"`),
		"other case":    sandboxJSON("sbx_1", "deleted", `,"Deleted_At":"2027-01-01T10:00:00Z"`),
		"said twice":    sandboxJSON("sbx_1", "running", `,"status":"deleted","deleted_at":"2027-01-01T10:00:00Z"`),
		"half a letter": sandboxJSON("sbx_1", "deleted", `,"deleted_at":"2027-01-01T10:00:00Z","name":"\ud83d"`),
	} {
		says(c, "/sandboxes/", 200, body)
		obs, err := a.Inspect(t.Context(), provider.Ref{ID: "sbx_1"})
		providertest.ProvesDeletion(t, about, false, 0, obs, err)
	}
}

func TestAnswersNameTheirSandbox(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	for sent, named := range map[string]string{"sbx_2": "sbx_2", "": "", "../sbx_1": "", "SBX_1": "SBX_1", "sbx_1 ": "", "search": ""} {
		for _, status := range []string{"running", "deleted"} {
			says(c, "/sandboxes/", 200, sandboxJSON(sent, status, `,"deleted_at":"2027-01-01T10:00:00Z"`))
			obs, err := a.Inspect(t.Context(), provider.Ref{ID: "sbx_1", WorkDir: "/w"})
			providertest.RefusesReply(t, "inspect", named, obs, err)
			if obs != (provider.Observation{Ref: provider.Ref{ID: named}}) {
				t.Errorf("the answer tells more: %+v", obs)
			}
		}
		says(c, "/sandboxes/", 202, fmt.Sprintf(`{"id":%q,"status":"deleting"}`, sent))
		obs, err := a.Delete(t.Context(), provider.Ref{ID: "sbx_1"}, "k")
		providertest.RefusesReply(t, "delete", named, obs, err)
	}
	// The second read stands for the same sandbox as the first one.
	c.Hook = nil
	a = adapter(t, c, nil)
	ref, _ := started(t, a)
	reads := 0
	c.Detail = func(sandbox map[string]any) {
		if reads++; reads == 2 {
			sandbox["id"] = "sbx_2"
		}
	}
	obs, err := a.Inspect(t.Context(), ref)
	providertest.RefusesReply(t, "the second read", "sbx_2", obs, err)
}

func TestSandboxIDsStayOutOfPaths(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	for _, id := range []string{"", "a/b", "..", "search", "gpu", "a%2fb", "a b", strings.Repeat("a", 129)} {
		_, err := a.Inspect(t.Context(), provider.Ref{ID: id})
		same(t, "inspect "+id, provider.AsFault(err), provider.FaultTerminal, sure, "")
		_, err = a.Delete(t.Context(), provider.Ref{ID: id}, "k")
		same(t, "delete "+id, provider.AsFault(err), provider.FaultTerminal, sure, "")
		_, err = a.Exec(t.Context(), provider.Ref{ID: id}, command("true"))
		same(t, "exec "+id, provider.AsFault(err), provider.FaultTerminal, sure, "")
	}
	if n := len(c.Requests("", "")); n != 0 {
		t.Errorf("%d requests", n)
	}
	for _, id := range []string{"", "a/b", "search"} {
		says(c, "/sandboxes", 202, fmt.Sprintf(`{"id":%q,"status":"pending"}`, id))
		obs, err := a.Create(t.Context(), spec(t))
		same(t, "create "+id, provider.AsFault(err), provider.FaultTerminal, unsure, "bad_sandbox_id")
		if obs != (provider.Observation{}) {
			t.Errorf("%q: %+v", id, obs)
		}
	}
}

// TestCreateBodyIsClosed: each field here keeps the sandbox from living longer, costing more or
// knowing more than it should.
func TestCreateBodyIsClosed(t *testing.T) {
	for about, tt := range map[string]struct {
		change  func(*Config)
		network string
	}{
		"closed": {nil, `{"allow_cidrs":[],"allow_domains":[],"block_all":true,"passthrough_domains":[]}`},
		"open":   {func(c *Config) { c.Network = "allow-all" }, `{"allow_cidrs":[],"allow_domains":null,"block_all":false,"passthrough_domains":[]}`},
		"by lists": {func(c *Config) {
			c.Domains, c.Passthrough, c.CIDRs = []string{"a.example", "b.example"}, []string{"b.example"}, []string{"10.0.0.0/8"}
		}, `{"allow_cidrs":["10.0.0.0/8"],"allow_domains":["a.example","b.example"],"block_all":true,"passthrough_domains":["b.example"]}`},
	} {
		t.Run(about, func(t *testing.T) {
			c := providertest.NewDaytona(t, false)
			a := adapter(t, c, tt.change)
			ref, s := started(t, a)
			r := c.Requests("POST", "/sandboxes")[0]
			body := map[string]json.RawMessage{}
			if err := json.Unmarshal(r.Body, &body); err != nil {
				t.Fatal(err)
			}
			labels := map[string]string{}
			if err := json.Unmarshal(body["labels"], &labels); err != nil || !maps.Equal(labels, s.Owner.Labels()) {
				t.Errorf("labels %s %v", body["labels"], err)
			}
			delete(body, "labels")
			want := map[string]string{
				"name": `"b-` + s.Owner.Lease + `"`, "idempotency_key": `"` + s.Owner.Lease + `-1"`, "image": `"` + providertest.DaytonaImage + `"`, "user": `"burst"`,
				"cpu": "1", "cores_max": "1", "memory_mib": "4096", "memory_max_mib": "4096", "disk_mib": "10240", "disk_max_mib": "10240", "persistent": "false", "spot": "false", "kvm": "false",
				"create_timeout_seconds": "120", "wait_seconds": "0", "lifecycle_policy": `{"timeout_seconds":3720,"on_timeout":"delete","idle_expiry_seconds":-1,"wake_on_request":false}`,
			}
			for field, value := range want {
				if string(body[field]) != value {
					t.Errorf("%s = %s, want %s", field, body[field], value)
				}
			}
			var network any
			json.Unmarshal(body["network_policy"], &network)
			if raw, _ := json.Marshal(network); string(raw) != tt.network {
				t.Errorf("network_policy = %s, want %s", raw, tt.network)
			}
			if len(body) != len(want)+1 {
				t.Errorf("sends %v", slices.Sorted(maps.Keys(body)))
			}
			if r.Header.Get("Idempotency-Key") != s.Owner.Lease+"-1" {
				t.Errorf("key %q", r.Header.Get("Idempotency-Key"))
			}
			// The same network has to come back, or no job starts.
			for _, rules := range []bool{false, true} {
				c.OpenAsRules = rules
				if obs, err := a.Inspect(t.Context(), ref); err != nil || obs.Phase != provider.PhaseReady || obs.Owner != s.Owner || obs.Cutoff.Sub(obs.Created) != 62*time.Minute {
					t.Errorf("%+v %v", obs, err)
				}
			}
		})
	}
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, func(c *Config) { c.Region = "eu" })
	for size, want := range map[provider.Size]string{provider.SizeMedium: "2 2 8192 8192", provider.SizeLarge: "4 4 16384 16384"} {
		s := spec(t)
		s.Size, s.Attempt = size, 7
		if _, err := a.Create(t.Context(), s); err != nil {
			t.Fatal(err)
		}
		all := c.Requests("POST", "/sandboxes")
		b := all[len(all)-1].JSON()
		if got := fmt.Sprint(b["cpu"], " ", b["cores_max"], " ", b["memory_mib"], " ", b["memory_max_mib"]); got != want || b["region_id"] != "eu" || b["idempotency_key"] != s.Owner.Lease+"-7" {
			t.Errorf("%s: %s, want %s, %v", size, got, want, b)
		}
	}
}

func TestCreateRefusesBadSpecs(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	for about, tt := range map[string]struct {
		config func(*Config)
		spec   func(*provider.Spec)
		kind   provider.FaultKind
	}{
		"reaper":         {func(c *Config) { c.ReaperOnly = true }, func(*provider.Spec) {}, provider.FaultConfig},
		"no owner":       {nil, func(s *provider.Spec) { s.Owner = provider.Owner{} }, provider.FaultTerminal},
		"other account":  {nil, func(s *provider.Spec) { s.Owner.AccountID = "x" }, provider.FaultTerminal},
		"no proof":       {nil, func(s *provider.Spec) { s.Owner.Sig = "" }, provider.FaultTerminal},
		"attempt 0":      {nil, func(s *provider.Spec) { s.Attempt = 0 }, provider.FaultTerminal},
		"no size":        {nil, func(s *provider.Spec) { s.Size = provider.SizeUnset }, provider.FaultConfig},
		"no ttl":         {nil, func(s *provider.Spec) { s.TTL = 0 }, provider.FaultConfig},
		"ttl over a day": {nil, func(s *provider.Spec) { s.TTL = 23*time.Hour + 51*time.Minute }, provider.FaultConfig},
	} {
		s := spec(t)
		tt.spec(&s)
		obs, err := adapter(t, c, tt.config).Create(t.Context(), s)
		same(t, about, provider.AsFault(err), tt.kind, sure, "")
		if obs != (provider.Observation{}) {
			t.Errorf("%s: %+v", about, obs)
		}
	}
	if n := len(c.Requests("", "")); n != 0 {
		t.Errorf("%d requests", n)
	}
	// An org can lower the limit, and the cloud would cut the life of the sandbox without a word.
	c.OrgMaxTimeout = 3719
	_, err := adapter(t, c, nil).Create(t.Context(), spec(t))
	same(t, "a low limit of the org", provider.AsFault(err), provider.FaultConfig, sure, "")
	late := spec(t)
	late.Owner = specFor(t, -time.Minute).Owner
	c.OrgMaxTimeout = 86400
	_, err = adapter(t, c, nil).Create(t.Context(), late)
	same(t, "after the expiry", provider.AsFault(err), provider.FaultTerminal, sure, provider.CodeTooLate)
	if n := len(c.Requests("POST", "")); n != 0 {
		t.Errorf("%d creates", n)
	}
}

func TestCreateIsNeverResent(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, func(cfg *Config) {
		cfg.Transport = &providertest.FaultyTransport{Base: c.Transport, After: func(_ int, r *http.Request) error {
			if r.Method == "POST" {
				return io.ErrUnexpectedEOF
			}
			return nil
		}}
	})
	obs, err := a.Create(t.Context(), spec(t))
	same(t, "a lost reply", provider.AsFault(err), provider.FaultRetryable, unsure, "")
	if obs.Ref.ID != "" || len(c.Requests("POST", "")) != 1 || len(c.Alive()) != 1 {
		t.Errorf("%+v after %d requests, alive %v", obs, len(c.Requests("POST", "")), c.Alive())
	}
	for status, kind := range map[int]provider.FaultKind{500: provider.FaultRetryable, 502: provider.FaultRetryable, 503: provider.FaultCapacity} {
		before := len(c.Requests("POST", ""))
		c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
			if r.Method == "POST" {
				providertest.WriteJSON(w, status, providertest.DaytonaError("SERVICE_UNAVAILABLE", "DAYTONA_API"))
			}
			return r.Method == "POST"
		}
		_, err := adapter(t, c, nil).Create(t.Context(), spec(t))
		same(t, fmt.Sprint(status), provider.AsFault(err), kind, unsure, "service_unavailable")
		if n := len(c.Requests("POST", "")) - before; n != 1 {
			t.Errorf("HTTP %d: %d requests", status, n)
		}
	}
}

func TestIdempotencyConflictIsUncertain(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	s := spec(t)
	first, err := a.Create(t.Context(), s)
	again, errAgain := a.Create(t.Context(), s)
	if err != nil || errAgain != nil || first != again || len(c.Alive()) != 1 {
		t.Fatalf("%+v %v, then %+v %v", first, err, again, errAgain)
	}
	s.TTL -= time.Minute
	c.T = quiet{t} // the document doesn't name this reply
	_, err = a.Create(t.Context(), s)
	same(t, "another body", provider.AsFault(err), provider.FaultTerminal, unsure, "idempotency_key_reused")
}

// quiet drops the complaints of a simulator that has to break its own document.
type quiet struct{ testing.TB }

func (quiet) Errorf(string, ...any) {}

func TestStaleReadStaysPending(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	c.StaleVersion = 2
	a := adapter(t, c, nil)
	ref, s := started(t, a)
	for read := range 2 {
		if obs, err := a.Inspect(t.Context(), ref); err != nil || obs.Phase != provider.PhasePending || obs.Owner != s.Owner {
			t.Errorf("read %d: %+v %v", read, obs, err)
		}
	}
	if n := len(c.Requests("", "/network-policy")); n != 0 {
		t.Errorf("%d looks at the policy for an old read", n)
	}
	if obs, err := a.Inspect(t.Context(), ref); err != nil || obs.Phase != provider.PhaseReady {
		t.Errorf("%+v %v", obs, err)
	}
}

// flawed wants a sandbox that is ours and that never gets a command.
func flawed(t *testing.T, a *Adapter, ref provider.Ref, o provider.Owner, kind provider.FaultKind, code string) {
	t.Helper()
	obs, err := a.Inspect(t.Context(), ref)
	same(t, "inspect", provider.AsFault(err), kind, provider.EffectAccepted, code)
	if obs.Phase == provider.PhaseReady || obs.Owner != o || obs.Ref != ref {
		t.Errorf("%s: %+v", code, obs)
	}
	ref.WorkDir = "/work/burst"
	if _, err := a.Exec(t.Context(), ref, command("true")); provider.AsFault(err) == nil || provider.AsFault(err).Kind != provider.FaultIsolation || provider.AsFault(err).Effect != sure {
		t.Errorf("%s: a command after it: %v", code, err)
	}
}

func TestShortenedLifetimeIsNotReady(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	ref, s := started(t, a)
	c.OrgMaxTimeout = 3000 // it changes after the check before the create
	flawed(t, a, ref, s.Owner, provider.FaultConfig, "bad_delete_time")
	c.OrgMaxTimeout = 86400
	life := func(field string, value any) func(map[string]any) {
		return func(sandbox map[string]any) {
			if policy, ok := sandbox["lifecycle_policy"].(map[string]any); ok {
				policy[field] = value
			}
		}
	}
	at := func(after time.Duration) string { return s.Owner.Expires.Add(after).Format(time.RFC3339) }
	for about, tt := range map[string]struct {
		detail func(map[string]any)
		code   string
	}{
		"one second early": {life("timeout_at", at(-time.Second)), "bad_delete_time"},
		"on time":          {life("timeout_at", at(0)), ""},
		"ten minutes late": {life("timeout_at", at(10*time.Minute)), ""},
		"too late":         {life("timeout_at", at(10*time.Minute+time.Second)), "bad_delete_time"},
		"it only stops":    {life("on_timeout", "stop"), "no_native_delete"},
		"it does nothing":  {life("on_timeout", nil), "no_native_delete"},
		"no policy":        {func(s map[string]any) { s["lifecycle_policy"] = nil }, "no_native_delete"},
		"persistent":       {func(s map[string]any) { s["persistent"] = true }, "not_ephemeral"},
		"no word about it": {func(s map[string]any) { delete(s, "persistent") }, "not_ephemeral"},
		"spot":             {func(s map[string]any) { s["spot"] = true }, "not_ephemeral"},
		"no word of spot":  {func(s map[string]any) { s["spot"] = nil }, "not_ephemeral"},
		"kvm":              {func(s map[string]any) { s["kvm"] = true }, "not_ephemeral"},
	} {
		c.Detail = tt.detail
		if tt.code != "" {
			t.Log(about)
			flawed(t, a, ref, s.Owner, provider.FaultConfig, tt.code)
		} else if obs, err := a.Inspect(t.Context(), ref); err != nil || obs.Phase != provider.PhaseReady {
			t.Errorf("%s: %+v %v", about, obs, err)
		}
	}
	c.Detail = life("timeout_at", nil)
	if obs, err := a.Inspect(t.Context(), ref); err != nil || obs.Phase != provider.PhasePending || obs.Reason != "deadline_pending" {
		t.Errorf("no deadline yet: %+v %v", obs, err)
	}
}

func TestIdleDefaultIsNotReady(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	c.ProjectIdleDefault = 900
	a := adapter(t, c, nil)
	ref, s := started(t, a)
	flawed(t, a, ref, s.Owner, provider.FaultConfig, "idle_armed")
	c.ProjectIdleDefault = 0
	for value, armed := range map[int]bool{0: true, 60: true, -1: false} {
		c.Detail = func(s map[string]any) { inner(t, s, "lifecycle_policy")["idle_expiry_seconds"] = value }
		if armed {
			flawed(t, a, ref, s.Owner, provider.FaultConfig, "idle_armed")
		} else if obs, err := a.Inspect(t.Context(), ref); err != nil || obs.Phase != provider.PhaseReady {
			t.Errorf("idle expiry %d: %+v %v", value, obs, err)
		}
	}
}

// TestAQueuedCreateHasADeadline: without one the cloud may start the sandbox a day after its lease.
func TestAQueuedCreateHasADeadline(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	c.BootPolls = 1000
	a := adapter(t, c, nil)
	ref, s := started(t, a)
	for range 5 {
		if obs, err := a.Inspect(t.Context(), ref); err != nil || obs.Phase != provider.PhasePending || obs.Owner != s.Owner {
			t.Errorf("%+v %v", obs, err)
		}
	}
	for about, change := range map[string]func(map[string]any){
		"none":      func(s map[string]any) { delete(s, "create_timeout_at") },
		"a day":     func(s map[string]any) { s["create_timeout_at"] = time.Now().Add(24 * time.Hour).Format(time.RFC3339) },
		"no create": func(s map[string]any) { s["created_at"] = nil },
	} {
		c.Detail = change
		t.Log(about)
		flawed(t, a, ref, s.Owner, provider.FaultConfig, "bad_create_deadline")
	}
}

func TestReadyNeedsBracketedAppliedPolicy(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, func(c *Config) { c.Domains = []string{"a.example", "b.example"} })
	ref, s := started(t, a)
	if obs, err := a.Inspect(t.Context(), ref); err != nil || obs.Phase != provider.PhaseReady {
		t.Fatalf("%+v %v", obs, err)
	}
	var order []string
	for _, r := range c.Requests("GET", "/sandboxes/") {
		order = append(order, strings.TrimPrefix(r.Path, "/sandboxes/"+ref.ID))
	}
	if !slices.Equal(order, []string{"", "/network-policy", ""}) {
		t.Errorf("looked at %q", order)
	}
	applied := func(field string, value any) func(map[string]any) {
		return func(p map[string]any) { inner(t, p, "applied")[field] = value }
	}
	both := func(field string, value any) func(map[string]any) {
		return func(p map[string]any) {
			inner(t, p, "applied")[field], inner(t, p, "desired")[field] = value, value
		}
	}
	for about, tt := range map[string]struct {
		change func(map[string]any)
		code   string // "" is ready, and one in brackets is pending
	}{
		"as sent":                    {func(map[string]any) {}, ""},
		"another order and spelling": {both("allow_domains", []string{"B.example", "a.Example"}), ""},
		"pending":                    {func(p map[string]any) { p["status"] = "pending" }, "(policy_pending)"},
		"no status":                  {func(p map[string]any) { p["status"] = nil }, "(policy_pending)"},
		"a new status":               {func(p map[string]any) { p["status"] = "almost" }, "(policy_pending)"},
		"pending, and wrong":         {func(p map[string]any) { p["status"], p["desired"] = "pending", nil }, "egress_mismatch"},
		"failed":                     {func(p map[string]any) { p["status"] = "failed" }, "policy_failed"},
		"an error":                   {func(p map[string]any) { p["error"] = "HOSTILE" }, "policy_failed"},
		"an older revision":          {func(p map[string]any) { p["applied_revision"] = 3 }, "egress_mismatch"},
		"no revision":                {func(p map[string]any) { p["applied_revision"] = nil }, "egress_mismatch"},
		"no start":                   {func(p map[string]any) { p["applied_start_id"] = nil }, "egress_mismatch"},
		"an empty start":             {func(p map[string]any) { p["applied_start_id"] = "" }, "egress_mismatch"},
		"nothing applied":            {func(p map[string]any) { p["applied"] = nil }, "egress_mismatch"},
		"open":                       {applied("block_all", false), "egress_mismatch"},
		"one domain more":            {applied("allow_domains", []string{"a.example", "b.example", "c.example"}), "egress_mismatch"},
		"names are not filtered":     {both("allow_domains", nil), "egress_mismatch"},
		"one range more":             {both("allow_cidrs", []string{"10.0.0.0/8"}), "egress_mismatch"},
		"one passthrough more":       {both("passthrough_domains", []string{"a.example"}), "egress_mismatch"},
		"another wish":               {func(p map[string]any) { inner(t, p, "desired")["allow_domains"] = []string{} }, "egress_mismatch"},
		"an unknown format":          {both("version", 9), "egress_proxy"},
	} {
		c.PolicyApplied = tt.change
		a := adapter(t, c, func(c *Config) { c.Domains = []string{"a.example", "b.example"} })
		if code, pending := strings.CutPrefix(tt.code, "("); tt.code == "" || pending {
			want := provider.PhaseReady
			if pending {
				want = provider.PhasePending
			}
			obs, err := a.Inspect(t.Context(), ref)
			if err != nil || obs.Phase != want || pending && obs.Reason+")" != code {
				t.Errorf("%s: %+v %v", about, obs, err)
			}
			if _, ok := a.admission(ref.ID); ok == pending {
				t.Errorf("%s: admitted %v", about, ok)
			}
			continue
		}
		t.Log(about)
		flawed(t, a, ref, s.Owner, provider.FaultIsolation, tt.code)
	}
	for about, change := range map[string]func(map[string]any){
		"no wish":     func(p map[string]any) { delete(p, "desired_revision") },
		"no block":    func(p map[string]any) { delete(inner(t, p, "applied"), "block_all") },
		"no ranges":   func(p map[string]any) { delete(inner(t, p, "applied"), "allow_cidrs") },
		"a null name": applied("allow_domains", []any{nil}),
	} {
		c.PolicyApplied = change
		obs, err := adapter(t, c, nil).Inspect(t.Context(), ref)
		same(t, about, provider.AsFault(err), provider.FaultTerminal, unsure, "incomplete_reply")
		if obs.Phase != provider.PhasePending || obs.Owner != s.Owner {
			t.Errorf("%s: %+v", about, obs)
		}
	}
	c.PolicyApplied = nil

	// Something changes between the two reads.
	for about, change := range map[string]func(map[string]any){
		"version": func(s map[string]any) { s["version"] = 4 },
		"status":  func(s map[string]any) { s["status"] = "stopping" },
		"labels":  func(s map[string]any) { s["labels"] = map[string]string{} },
		"toolbox": func(s map[string]any) { s["toolbox_proxy_url"] = "https://evil.example/toolbox" },
		"ports":   func(s map[string]any) { s["port_map"] = []any{map[string]any{}} },
		"old":     func(s map[string]any) { s["version"] = 0 },
	} {
		a := adapter(t, c, func(c *Config) { c.Domains = []string{"a.example", "b.example"} })
		reads := 0
		c.Detail = func(s map[string]any) {
			if reads++; reads == 2 {
				change(s)
			}
		}
		if obs, err := a.Inspect(t.Context(), ref); err != nil || obs.Phase != provider.PhasePending || obs.Reason != "changed_while_read" {
			t.Errorf("another %s in the second read: %+v %v", about, obs, err)
		}
		if _, ok := a.admission(ref.ID); ok {
			t.Errorf("another %s in the second read: admitted", about)
		}
	}
	c.Detail = nil
	says(c, "/network-policy", 503, envelope("SERVICE_UNAVAILABLE", "DAYTONA_API"))
	obs, err := adapter(t, c, nil).Inspect(t.Context(), ref)
	if f := provider.AsFault(err); f == nil || !f.Outage() || obs.Phase != provider.PhasePending || obs.Owner != s.Owner {
		t.Errorf("a policy that can't be read: %+v %+v", obs, f)
	}
}

func TestProxyIsIsolationFault(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	for _, network := range []string{"deny-all", "allow-all"} {
		c.OpenAsRules = true
		a := adapter(t, c, func(c *Config) { c.Network = network })
		for _, side := range []string{"desired", "applied"} {
			ref, s := started(t, a)
			c.PolicyApplied = func(p map[string]any) {
				inner(t, p, side)["outbound_proxy"] = map[string]any{"url": "https://proxy.example:443"}
			}
			flawed(t, a, ref, s.Owner, provider.FaultIsolation, "egress_proxy")
		}
		c.PolicyApplied = nil
	}
	// An open network must not pass where a closed one was asked for, in either form.
	ref, s := started(t, adapter(t, c, func(c *Config) { c.Network = "allow-all" }))
	for _, rules := range []bool{true, false} {
		c.OpenAsRules = rules
		flawed(t, adapter(t, c, nil), ref, s.Owner, provider.FaultIsolation, "egress_mismatch")
	}
}

func TestExposedPortsAreIsolationFaults(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	ref, s := started(t, a)
	for about, change := range map[string]func(map[string]any){
		"one": func(s map[string]any) {
			s["port_map"] = []any{map[string]any{"vm_port": 3000, "host_port": 3000, "proto": "tcp"}}
		},
		"a null":        func(s map[string]any) { s["port_map"] = nil },
		"no word of it": func(s map[string]any) { delete(s, "port_map") },
	} {
		t.Log(about)
		c.Detail = change
		flawed(t, a, ref, s.Owner, provider.FaultIsolation, "ports_exposed")
	}
}

// TestForkedOrImportedSandboxRejected: a copy has the labels of its source, so its proof is somebody else's.
func TestForkedOrImportedSandboxRejected(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	ref, s := started(t, a)
	for code, change := range map[string]func(map[string]any){
		"forked_sandbox":   func(s map[string]any) { s["forked_from"] = "sbx_0" },
		"imported_sandbox": func(s map[string]any) { s["imported_from"] = map[string]any{"platform": "v0", "id": "x"} },
	} {
		for _, status := range []string{"running", "booting", "failed", "stopped"} {
			c.Detail = func(s map[string]any) { change(s); s["status"] = status }
			flawed(t, a, ref, provider.Owner{}, provider.FaultIsolation, code)
			for sb, err := range a.List(t.Context(), pool) {
				if err != nil || sb.ID != ref.ID || sb.Owner != (provider.Owner{}) || sb.RawLabels[provider.LabelLease] != s.Owner.Lease || sb.Reason != code {
					t.Errorf("%s, %s: %+v %v", code, status, sb, err)
				}
			}
			if _, ok, err := provider.Find(t.Context(), a, pool, s.Owner.Lease); !ok || err != nil {
				t.Errorf("%s, %s: the row is hidden: %v", code, status, err)
			}
		}
	}
	c.Detail = func(s map[string]any) {
		raw, _ := json.Marshal(s["labels"])
		labels := map[string]any{"Burst.Lease": "l00000000000000000000"}
		json.Unmarshal(raw, &labels)
		s["labels"] = labels
	}
	flawed(t, a, ref, provider.Owner{}, provider.FaultIsolation, "no_owner_proof")
}

func TestPhases(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	_, s := started(t, a)
	for status, want := range map[string]struct{ inspect, list provider.Phase }{
		"pausing": {provider.PhaseInactive, provider.PhaseInactive}, "paused": {provider.PhaseInactive, provider.PhaseInactive}, "stopping": {provider.PhaseInactive, provider.PhaseInactive}, "stopped": {provider.PhaseInactive, provider.PhaseInactive},
		"failed": {provider.PhaseFailed, provider.PhaseFailed}, "lost": {provider.PhaseFailed, provider.PhaseFailed}, "hibernating": {provider.PhaseUnknown, provider.PhaseUnknown},
		"running": {provider.PhaseReady, provider.PhaseUnknown}, "booting": {provider.PhasePending, provider.PhasePending},
	} {
		id := "sbx_" + status
		c.Sandbox(id, s.Owner, status)
		obs, err := a.Inspect(t.Context(), provider.Ref{ID: id})
		if err != nil || obs.Phase != want.inspect || obs.Owner != s.Owner || obs.Unhealthy != (want.inspect == provider.PhaseInactive) {
			t.Errorf("%s: %+v %v", status, obs, err)
		}
		if status == "hibernating" && obs.Reason != "unknown_status" {
			t.Errorf("the reason repeats the cloud: %q", obs.Reason)
		}
		for sb, err := range a.List(t.Context(), pool) {
			if sb.ID == id && (err != nil || sb.Phase != want.list || sb.Unhealthy != obs.Unhealthy) {
				t.Errorf("%s in the list: %+v %v", status, sb, err)
			}
		}
		if obs, err := adapter(t, c, func(c *Config) { c.ReaperOnly = true }).Inspect(t.Context(), provider.Ref{ID: id}); err != nil || obs.Phase == provider.PhaseReady || obs.Owner != s.Owner {
			t.Errorf("%s for a reaper: %+v %v", status, obs, err)
		}
	}
	c.Detail = func(s map[string]any) { s["error"] = "boot_timed_out" }
	if obs, _ := a.Inspect(t.Context(), provider.Ref{ID: "sbx_failed"}); obs.Reason != "boot_timed_out" {
		t.Errorf("%+v", obs)
	}
}

// TestADeletionShowsNoFlaw: a fault would make the engine stop looking, and the sandbox would live on.
func TestADeletionShowsNoFlaw(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	ref, s := started(t, a)
	c.ProjectIdleDefault = 900
	says(c, "/sandboxes/"+ref.ID, 503, envelope("SERVICE_UNAVAILABLE", "DAYTONA_API"))
	a.Delete(t.Context(), ref, "k")
	c.Hook = nil
	before := len(c.Requests("", ""))
	if obs, err := a.Inspect(t.Context(), ref); err != nil || obs.Phase != provider.PhasePending || obs.Owner != s.Owner || len(c.Requests("", ""))-before != 1 {
		t.Errorf("%+v %v after %d requests", obs, err, len(c.Requests("", ""))-before)
	}
	ref.WorkDir = "/work/burst"
	_, err := a.Exec(t.Context(), ref, command("true"))
	same(t, "a command after a delete", provider.AsFault(err), provider.FaultInactive, sure, "sandbox_ended")
}

func TestATombstoneThatIsGoneStaysADebt(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	c.DeletedReadable = 1
	a := adapter(t, c, nil)
	ref, _ := started(t, a)
	if _, err := a.Delete(t.Context(), ref, "k"); err != nil {
		t.Fatal(err)
	}
	if obs, err := a.Inspect(t.Context(), ref); err != nil || obs.Phase != provider.PhaseGone {
		t.Errorf("%+v %v", obs, err)
	}
	obs, err := a.Inspect(t.Context(), ref)
	same(t, "after the record", provider.AsFault(err), provider.FaultRetryable, unsure, "unproven_404")
	if obs.Phase == provider.PhaseGone || provider.AsFault(err).Outage() {
		t.Errorf("%+v", obs)
	}
}

func rows(t *testing.T, a *Adapter) (ids []string, err error) {
	t.Helper()
	for sb, err := range a.List(t.Context(), pool) {
		if err != nil {
			return ids, err
		}
		ids = append(ids, sb.ID)
	}
	return ids, nil
}

func TestListWalksAllPages(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	for range 5 {
		started(t, a)
	}
	if ids, err := rows(t, a); err != nil || len(ids) != 5 || len(c.Requests("GET", "/search")) != 3 {
		t.Errorf("%v %v after %d requests", ids, err, len(c.Requests("GET", "/search")))
	}
	c.TotalRelation, c.TotalOffset = "gte", -1
	if ids, err := rows(t, a); err != nil || len(ids) != 5 {
		t.Errorf("a lower bound: %v %v", ids, err)
	}
	c.SearchLag = time.Hour
	c.TotalRelation, c.TotalOffset = "eq", 0
	if ids, err := rows(t, a); err != nil || len(ids) != 0 {
		t.Errorf("%v %v", ids, err)
	}
	for sb := range a.List(t.Context(), pool) {
		t.Errorf("%+v", sb)
	}
	for _, err := range a.List(t.Context(), "p") {
		same(t, "a bad pool", provider.AsFault(err), provider.FaultTerminal, sure, "")
	}
}

func TestListAsksForEveryStatus(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	started(t, a)
	if _, err := rows(t, a); err != nil {
		t.Fatal(err)
	}
	q := c.Requests("GET", "/search")[0].Query
	if len(q) != 4 || q.Get("labels") != `{"burst.pool":"`+pool+`"}` || q.Get("limit") != "200" || q.Get("sort") != "created_at" || q.Get("order") != "asc" {
		t.Errorf("asks for %v", q)
	}
}

func TestListFailsClosed(t *testing.T) {
	row := func(id string, more string) string {
		return fmt.Sprintf(`{"id":%q,"status":"running","labels":{"burst.pool":%q},"cursor":"c"%s}`, id, pool, more)
	}
	page := func(rows, tail string) string {
		return `{"sandboxes":[` + rows + `],"total":1,"total_relation":"eq"` + tail + `}`
	}
	const last = `,"next_cursor":null`
	many := strings.Repeat(row("sbx_1", "")+",", 200) + row("sbx_1", "")
	for about, tt := range map[string]struct{ body, code string }{
		"whole":            {page(row("sbx_1", ""), last), ""},
		"missing_cursor":   {page(row("sbx_1", ""), ""), "incomplete_page"},
		"empty_cursor":     {page(row("sbx_1", ""), `,"next_cursor":""`), "bad_cursor"},
		"number_as_cursor": {page(row("sbx_1", ""), `,"next_cursor":1`), "bad_cursor"},
		"cased_cursor":     {page(row("sbx_1", ""), `,"Next_Cursor":null`), "incomplete_page"},
		"short_walk":       {page("", last), "incomplete_list"},
		"long_walk":        {page(row("sbx_1", "")+","+row("sbx_2", ""), last), "incomplete_list"},
		"short_bound":      {strings.Replace(page("", last), `"eq"`, `"gte"`, 1), "incomplete_list"},
		"odd_relation":     {strings.Replace(page(row("sbx_1", ""), last), `"eq"`, `"about"`, 1), "incomplete_list"},
		"no_total":         {strings.Replace(page(row("sbx_1", ""), last), `"total":1,`, ``, 1), "incomplete_page"},
		"no_rows":          {`{"total":0,"total_relation":"eq","next_cursor":null}`, "incomplete_page"},
		"null_rows":        {`{"sandboxes":null,"total":0,"total_relation":"eq","next_cursor":null}`, "incomplete_page"},
		"null_row":         {page("null", last), "incomplete_page"},
		"duplicate_name":   {page(row("sbx_1", ""), `,"next_cursor":"x","next_cursor":null`), "ambiguous_reply"},
		"duplicate_row":    {page(row("sbx_1", "")+","+row("sbx_1", ""), last), "repeated_row"},
		"row_without_id":   {page(row("", ""), last), "bad_row"},
		"row_with_a_path":  {page(row("../x", ""), last), "bad_row"},
		"row_no_labels":    {page(strings.Replace(row("sbx_1", ""), `"labels"`, `"tags"`, 1), last), "bad_row"},
		"row_null_label":   {page(strings.Replace(row("sbx_1", ""), `"`+pool+`"`, `null`, 1), last), "bad_row"},
		"row_no_status":    {page(strings.Replace(row("sbx_1", ""), `"status"`, `"state"`, 1), last), "bad_row"},
		"row_no_cursor":    {page(strings.Replace(row("sbx_1", ""), `,"cursor":"c"`, ``, 1), last), "bad_row"},
		"row_cased_fork":   {page(row("sbx_1", `,"Forked_From":"sbx_0"`), last), "bad_row"},
		"oversized_page":   {page(many, last), "oversized_page"},
		"circle":           {page(row("sbx_1", ""), `,"next_cursor":"same"`), "repeated_row"},
		"empty_circle":     {page("", `,"next_cursor":"same"`), "repeated_cursor"},
		"broken_text":      {page(row("sbx_1", `,"name":"\ud800"`), last), "incomplete_reply"},
	} {
		t.Run(about, func(t *testing.T) {
			c := providertest.NewDaytona(t, false)
			says(c, "/search", 200, tt.body)
			_, err := rows(t, adapter(t, c, nil))
			if tt.code == "" {
				if err != nil {
					t.Error(err)
				}
				return
			}
			same(t, about, provider.AsFault(err), provider.FaultTerminal, unsure, tt.code)
			if err != nil && provider.AsFault(err).Outage() {
				t.Error("a broken list passes for an outage")
			}
		})
	}
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	started(t, a)
	c.OmitNextCursor = true
	_, err := rows(t, a)
	same(t, "the cloud leaves the last cursor out", provider.AsFault(err), provider.FaultTerminal, unsure, "incomplete_page")
	for status, code := range map[int]string{501: "SEARCH_NOT_CONFIGURED", 503: "SEARCH_UNAVAILABLE"} {
		says(c, "/search", status, envelope(code, "DAYTONA_API"))
		before := len(c.Requests("", ""))
		if _, err := rows(t, a); err == nil || len(c.Requests("", "/search")) < 1 {
			t.Errorf("HTTP %d: %v", status, err)
		}
		for _, r := range c.Requests("", "")[before:] {
			if r.Path != "/sandboxes/search" {
				t.Errorf("HTTP %d: fell back to %s", status, r.Path)
			}
		}
	}
}

func TestTheAdmittedStayFew(t *testing.T) {
	a := adapter(t, providertest.NewDaytona(t, false), nil)
	a.admit("first", time.Now())
	a.end("over")
	for i := range maxAdmitted {
		a.admit(fmt.Sprintf("sbx_%d", i), time.Now())
	}
	if len(a.admitted) != maxAdmitted {
		t.Errorf("%d admitted", len(a.admitted))
	}
	if _, ok := a.admission("over"); ok {
		t.Error("one that has ended stays longer than one that runs")
	}
	if _, ok := a.admission(fmt.Sprintf("sbx_%d", maxAdmitted-1)); !ok {
		t.Error("the newest had to go")
	}
	a.end("sbx_7")
	if a.admit("sbx_7", time.Now()); !a.ended("sbx_7") {
		t.Error("a late look opens a sandbox that is being deleted")
	}
}
