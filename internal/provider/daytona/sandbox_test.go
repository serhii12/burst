package daytona

import (
	"encoding/json"
	"errors"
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
	return fmt.Sprintf(`{"id":%q,`+documented+`,"status":%q,"version":3,"port_map":[],"labels":{}%s}`, id, status, more)
}

func TestDeletedNeedsDateAndVersion(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	for body, phase := range map[string]provider.Phase{
		sandboxJSON("sbx_1", "deleted", `,"deleted_at":"2027-01-01T10:00:00Z"`):                                                   provider.PhaseGone,
		sandboxJSON("sbx_1", "deleted", ``):                                                                                       provider.PhaseRemoving,
		sandboxJSON("sbx_1", "deleted", `,"deleted_at":null`):                                                                     provider.PhaseRemoving,
		strings.Replace(sandboxJSON("sbx_1", "deleted", `,"deleted_at":"2027-01-01T10:00:00Z"`), `"version":3`, `"version":0`, 1): provider.PhaseRemoving,
		sandboxJSON("sbx_1", "deleted", `,"deleted_at":"0001-01-01T00:00:00Z"`):                                                   provider.PhaseRemoving,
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
		"no version":           strings.Replace(sandboxJSON("sbx_1", "deleted", `,"deleted_at":"2027-01-01T10:00:00Z"`), `"version":3,`, ``, 1),
		"below zero":           strings.Replace(sandboxJSON("sbx_1", "deleted", `,"deleted_at":"2027-01-01T10:00:00Z"`), `"version":3`, `"version":-3`, 1),
		"no date":              sandboxJSON("sbx_1", "deleted", `,"deleted_at":"yesterday"`),
		"other case":           sandboxJSON("sbx_1", "deleted", `,"Deleted_At":"2027-01-01T10:00:00Z"`),
		"said twice":           sandboxJSON("sbx_1", "running", `,"status":"deleted","deleted_at":"2027-01-01T10:00:00Z"`),
		"one digit of an hour": sandboxJSON("sbx_1", "deleted", `,"deleted_at":"2027-01-01T1:00:00Z"`),
		"an offset of a day":   sandboxJSON("sbx_1", "deleted", `,"deleted_at":"2027-01-01T10:00:00+24:00"`),
		"a comma":              sandboxJSON("sbx_1", "deleted", `,"deleted_at":"2027-01-01T10:00:00,123Z"`),
		"no class":             strings.Replace(sandboxJSON("sbx_1", "deleted", `,"deleted_at":"2027-01-01T10:00:00Z"`), `"class":"linux",`, ``, 1),
		"no ports":             strings.Replace(sandboxJSON("sbx_1", "deleted", `,"deleted_at":"2027-01-01T10:00:00Z"`), `"port_map":[]`, `"port_map":null`, 1),
		"half a letter":        sandboxJSON("sbx_1", "deleted", `,"deleted_at":"2027-01-01T10:00:00Z","user":"\ud83d"`),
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

// TestABrokenCreateKeepsItsID: the sandbox is there, and without its ID nobody deletes it in time.
func TestABrokenCreateKeepsItsID(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	const whole = `{"id":"sbx_9","name":"n","region_id":"us","status":"pending","toolbox_proxy_url":"https://api.daytona.com/toolbox","wait_cap_seconds":60}`
	create := func(body string) (provider.Observation, error) {
		c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
			if r.Method != "POST" {
				return false
			}
			providertest.WriteJSON(w, 202, json.RawMessage(body))
			return true
		}
		return adapter(t, c, nil).Create(t.Context(), spec(t))
	}
	if obs, err := create(whole); err != nil || obs != (provider.Observation{Ref: provider.Ref{ID: "sbx_9"}, Phase: provider.PhasePending}) {
		t.Errorf("a whole reply: %+v %v", obs, err)
	}
	for _, change := range []string{
		`"name":"n",>`, `"region_id":"us",>`, `"status":"pending",>`, `"status":"pending">"status":false`, `,"wait_cap_seconds":60>`, `:60>:-1`, `:60>:"60"`, `"https://api.daytona.com/toolbox">null`,
		`:60>:60,"create_timeout_at":"2027-01-01T1:00:00Z"`, `:60>:60,"lifecycle_policy":{}`, `:60>:60,"lifecycle_policy":[]`,
	} {
		old, now, _ := strings.Cut(change, ">")
		obs, err := create(strings.Replace(whole, old, now, 1))
		same(t, change, provider.AsFault(err), provider.FaultTerminal, provider.EffectAccepted, "incomplete_reply")
		if obs.Ref.ID != "sbx_9" || obs.Phase == provider.PhaseReady {
			t.Errorf("%s: %+v", change, obs)
		}
	}
	for _, body := range []string{strings.Replace(whole, `"id"`, `"ID"`, 1), `{"id":"sbx_9","id":"sbx_8","status":"pending"}`, strings.Replace(whole, `"n"`, `"\ud800"`, 1)} {
		if obs, err := create(body); err == nil || obs != (provider.Observation{}) {
			t.Errorf("%s: an ID that nobody can trust: %+v %v", body, obs, err)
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

// TestSilenceIsNoStoppedTimer: only a null says that no idle timer runs.
func TestSilenceIsNoStoppedTimer(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	ref, s := started(t, a)
	for about, change := range map[string]func(life map[string]any){
		"no word about the time":  func(l map[string]any) { delete(l, "idle_timeout_at") },
		"the year 1":              func(l map[string]any) { l["idle_timeout_at"] = "0001-01-01T00:00:00Z" },
		"no word about the limit": func(l map[string]any) { delete(l, "idle_expiry_seconds") },
		"off, but a time":         func(l map[string]any) { l["idle_expiry_seconds"], l["idle_timeout_at"] = -1, "2027-01-01T10:00:00Z" },
	} {
		t.Log(about)
		c.Detail = func(s map[string]any) { change(inner(t, s, "lifecycle_policy")) }
		flawed(t, a, ref, s.Owner, provider.FaultConfig, "idle_armed")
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
		"year 1":    func(s map[string]any) { s["create_timeout_at"] = "0001-01-01T00:00:00Z" },
		"odd hour":  func(s map[string]any) { s["create_timeout_at"] = "2027-01-01T1:00:00Z" },
		"no date":   func(s map[string]any) { s["create_timeout_at"] = "soon" },
		"a number":  func(s map[string]any) { s["create_timeout_at"] = 1767261600 },
	} {
		c.Detail = change
		t.Log(about)
		flawed(t, a, ref, s.Owner, provider.FaultConfig, "bad_create_deadline")
		// Neither an old read nor a reaper looks away, and both still tell whose sandbox it is.
		old := func(s map[string]any) { change(s); s["version"] = 0 }
		for _, status := range []string{"queued", "pending", "assigned", "booting"} {
			for _, tt := range []struct {
				reaper bool
				detail func(map[string]any)
			}{{false, old}, {true, change}, {true, old}} {
				c.Detail = func(s map[string]any) { tt.detail(s); s["status"] = status }
				obs, err := adapter(t, c, func(c *Config) { c.ReaperOnly = tt.reaper }).Inspect(t.Context(), ref)
				same(t, fmt.Sprintf("%s, %s, reaper %v", about, status, tt.reaper), provider.AsFault(err), provider.FaultConfig, provider.EffectAccepted, "bad_create_deadline")
				if obs.Owner != s.Owner || obs.Phase != provider.PhasePending {
					t.Errorf("%s: %+v", status, obs)
				}
			}
		}
	}
	a.Delete(t.Context(), ref, "k")
	c.SetState(ref.ID, "booting")
	if obs, err := a.Inspect(t.Context(), ref); err != nil || obs.Owner != s.Owner {
		t.Errorf("a flaw keeps a deletion from ending: %+v %v", obs, err)
	}
	// A malformed deadline on the second read of a bracketed Inspect must not vanish behind changed_while_read.
	c2 := providertest.NewDaytona(t, false)
	a2 := adapter(t, c2, nil)
	ref2, s2 := started(t, a2)
	for _, status := range []string{"queued", "pending", "assigned", "booting"} {
		for _, ver := range []int{0, 5} {
			gets := 0
			c2.Detail = func(m map[string]any) {
				if gets++; gets == 1 {
					return
				}
				m["status"] = status
				m["version"] = ver
				m["create_timeout_at"] = "soon"
			}
			obs, err := a2.Inspect(t.Context(), ref2)
			same(t, fmt.Sprintf("second read %s v%d", status, ver), provider.AsFault(err), provider.FaultConfig, provider.EffectAccepted, "bad_create_deadline")
			if obs.Owner != s2.Owner || obs.Phase != provider.PhasePending {
				t.Errorf("second read %s v%d: %+v", status, ver, obs)
			}
		}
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
			if _, err := a.approved(ref.ID, 0, 0); (err != nil) != pending {
				t.Errorf("%s: admitted %v", about, err == nil)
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
		"no names":    func(p map[string]any) { delete(inner(t, p, "applied"), "allow_domains") },
		"no error":    func(p map[string]any) { delete(p, "error") },
		"odd error":   func(p map[string]any) { p["error"] = false },
		"null passes": applied("passthrough_domains", nil),
		"no passes":   func(p map[string]any) { delete(inner(t, p, "desired"), "passthrough_domains") },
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
		if _, err := a.approved(ref.ID, 0, 0); err == nil {
			t.Errorf("another %s in the second read: admitted", about)
		}
	}
	// What one read proves alone is no matter of a change.
	for code, change := range map[string]func(s, p map[string]any){
		"bad_toolbox_url": func(s, _ map[string]any) { s["toolbox_proxy_url"] = "https://evil.example/toolbox" },
		"ports_exposed":   func(s, _ map[string]any) { s["port_map"] = []any{map[string]any{}} },
		"policy_failed":   func(s, p map[string]any) { s["version"], p["status"] = 4, "failed" },
		"egress_mismatch": func(s, p map[string]any) { s["status"], p["desired"] = "stopping", nil },
	} {
		a := adapter(t, c, func(c *Config) { c.Domains = []string{"a.example", "b.example"} })
		reads, none := 0, map[string]any{}
		c.Detail = func(s map[string]any) {
			if reads++; reads == 2 {
				change(s, none)
			}
		}
		c.PolicyApplied = func(p map[string]any) { change(map[string]any{}, p) }
		flawed(t, a, ref, s.Owner, provider.FaultIsolation, code)
	}
	c.Detail, c.PolicyApplied = nil, nil
	says(c, "/network-policy", 503, envelope("SERVICE_UNAVAILABLE", "DAYTONA_API"))
	obs, err := adapter(t, c, nil).Inspect(t.Context(), ref)
	if f := provider.AsFault(err); f == nil || !f.Outage() || obs.Phase != provider.PhasePending || obs.Owner != s.Owner {
		t.Errorf("a policy that can't be read: %+v %+v", obs, f)
	}
}

// TestSilenceIsNoOpenNetwork: also an account that wants an open network gets it only when Daytona says so.
func TestSilenceIsNoOpenNetwork(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	open := func(c *Config) { c.Network = "allow-all" }
	for _, rules := range []bool{false, true} {
		c.OpenAsRules = rules
		ref, s := started(t, adapter(t, c, open))
		for about, change := range map[string]func(map[string]any){
			"no wish": func(p map[string]any) { delete(p, "desired") }, "nothing applied": func(p map[string]any) { delete(p, "applied") }, "neither": func(p map[string]any) { delete(p, "desired"); delete(p, "applied") },
			"no error": func(p map[string]any) { delete(p, "error") }, "a list": func(p map[string]any) { p["applied"] = []any{} },
		} {
			c.PolicyApplied = change
			a := adapter(t, c, open)
			obs, err := a.Inspect(t.Context(), ref)
			same(t, about, provider.AsFault(err), provider.FaultTerminal, unsure, "incomplete_reply")
			if _, err := a.Exec(t.Context(), provider.Ref{ID: ref.ID}, command("true")); obs.Phase == provider.PhaseReady || obs.Owner != s.Owner || err == nil {
				t.Errorf("%s: %+v, then a command: %v", about, obs, err)
			}
		}
		c.PolicyApplied = func(p map[string]any) { p["error"] = "" }
		if obs, err := adapter(t, c, open).Inspect(t.Context(), ref); err != nil || obs.Phase != provider.PhaseReady {
			t.Errorf("an empty error is none: %+v %v", obs, err)
		}
		c.PolicyApplied = nil
	}
	ref, s := started(t, adapter(t, c, func(c *Config) { c.Domains = []string{"k.example"} }))
	c.PolicyApplied = func(p map[string]any) { inner(t, p, "applied")["allow_domains"] = []string{"\u212a.example"} }
	flawed(t, adapter(t, c, func(c *Config) { c.Domains = []string{"k.example"} }), ref, s.Owner, provider.FaultIsolation, "egress_mismatch")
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
		"an odd one": func(s map[string]any) { s["port_map"] = []any{map[string]any{}} },
	} {
		t.Log(about)
		c.Detail = change
		flawed(t, a, ref, s.Owner, provider.FaultIsolation, "ports_exposed")
	}
	for about, change := range map[string]func(map[string]any){"a null": func(s map[string]any) { s["port_map"] = nil }, "no word of it": func(s map[string]any) { delete(s, "port_map") }} {
		c.Detail = change
		obs, err := a.Inspect(t.Context(), ref)
		same(t, about, provider.AsFault(err), provider.FaultTerminal, unsure, "incomplete_reply")
		if _, err := a.Exec(t.Context(), provider.Ref{ID: ref.ID}, command("true")); obs.Phase == provider.PhaseReady || err == nil {
			t.Errorf("%s: %+v, then a command: %v", about, obs, err)
		}
	}
}

// TestAnOddPortProvesNothing: in no state, and not for a reaper. Its owner stays, so that it gets deleted.
func TestAnOddPortProvesNothing(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	ref, s := started(t, adapter(t, c, nil))
	for _, status := range []string{"running", "queued", "booting", "stopped", "failed", "deleting", "deleted", "hibernating"} {
		for _, reaper := range []bool{false, true} {
			c.Detail = func(s map[string]any) {
				if s["status"], s["port_map"] = status, []any{map[string]any{}}; status == "deleted" {
					s["deleted_at"] = "2027-01-01T10:00:00Z"
				}
			}
			obs, err := adapter(t, c, func(c *Config) { c.ReaperOnly = reaper }).Inspect(t.Context(), ref)
			same(t, fmt.Sprintf("%s, reaper %v", status, reaper), provider.AsFault(err), provider.FaultIsolation, provider.EffectAccepted, "ports_exposed")
			if obs.Owner != s.Owner || obs.Phase != provider.PhasePending {
				t.Errorf("%s, reaper %v: %+v", status, reaper, obs)
			}
		}
	}
	_, err := rows(t, adapter(t, c, nil))
	same(t, "the list", provider.AsFault(err), provider.FaultTerminal, unsure, "bad_row")
}

// TestABadLookTakesTheAdmissionBack: the token of an earlier command is still good, so only the admission
// stops the next one.
func TestABadLookTakesTheAdmissionBack(t *testing.T) {
	second := func(change func(map[string]any)) func(*providertest.Daytona) {
		return func(c *providertest.Daytona) {
			reads := 0
			c.Detail = func(s map[string]any) {
				if reads++; reads == 2 {
					change(s)
				}
			}
		}
	}
	for about, tt := range map[string]struct {
		change func(*providertest.Daytona)
		code   string // of the fault, and "" for a sandbox that only isn't ready
	}{
		"the policy is pending": {func(c *providertest.Daytona) { c.PolicyStatus = "pending" }, ""},
		"an old read":           {func(c *providertest.Daytona) { c.Detail = func(s map[string]any) { s["version"] = 0 } }, ""},
		"it boots again": {func(c *providertest.Daytona) {
			c.Detail = func(s map[string]any) { s["status"] = "booting"; s["create_timeout_at"] = s["created_at"] }
		}, "bad_create_deadline"},
		"it has stopped":  {func(c *providertest.Daytona) { c.Detail = func(s map[string]any) { s["status"] = "stopped" } }, ""},
		"another version": {second(func(s map[string]any) { s["version"] = 4 }), ""},
		"a port": {second(func(s map[string]any) {
			s["port_map"] = []any{map[string]any{"vm_port": 1, "host_port": 1, "proto": "tcp"}}
		}), "ports_exposed"},
		"a change hides a flaw": {func(c *providertest.Daytona) {
			second(func(s map[string]any) { s["version"] = 4 })(c)
			c.PolicyStatus = "failed"
		}, "policy_failed"},
		"a broken policy": {func(c *providertest.Daytona) {
			c.PolicyApplied = func(p map[string]any) { delete(p, "desired_revision") }
		}, "incomplete_reply"},
		"a broken sandbox": {func(c *providertest.Daytona) { c.Detail = func(s map[string]any) { delete(s, "id") } }, "incomplete_reply"},
		"another sandbox":  {func(c *providertest.Daytona) { c.Detail = func(s map[string]any) { s["id"] = "sbx_2" } }, "wrong_sandbox"},
		"no answer": {func(c *providertest.Daytona) {
			says(c, "/network-policy", 503, envelope("SERVICE_UNAVAILABLE", "DAYTONA_API"))
		}, "service_unavailable"},
	} {
		t.Run(about, func(t *testing.T) {
			c := providertest.NewDaytona(t, false)
			a := adapter(t, c, nil)
			ref := admitted(t, a)
			if _, err := a.Exec(t.Context(), ref, command("true")); err != nil {
				t.Fatal(err)
			}
			tt.change(c)
			obs, err := a.Inspect(t.Context(), ref)
			if obs.Phase == provider.PhaseReady || (err != nil) != (tt.code != "") || err != nil && provider.AsFault(err).Code != tt.code {
				t.Errorf("%+v %v", obs, err)
			}
			c.Detail, c.PolicyApplied, c.PolicyStatus, c.Hook = nil, nil, "", nil
			_, err = a.Exec(t.Context(), ref, command("true"))
			same(t, "a command after it", provider.AsFault(err), provider.FaultIsolation, sure, "not_admitted")
			if n := len(c.Requests("POST", "/processes")); n != 1 {
				t.Errorf("%d commands", n)
			}
			if obs, err := a.Inspect(t.Context(), ref); err != nil || obs.Phase != provider.PhaseReady {
				t.Errorf("a good look: %+v %v", obs, err)
			}
			if _, err := a.Exec(t.Context(), ref, command("true")); err != nil {
				t.Error(err)
			}
		})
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
		for _, status := range []string{"running", "booting", "failed", "stopped", "deleting", "deleted"} {
			c.Detail = func(s map[string]any) {
				if change(s); status == "deleted" {
					s["deleted_at"] = "2027-01-01T10:00:00Z"
				}
				s["status"] = status
			}
			flawed(t, a, ref, provider.Owner{}, provider.FaultIsolation, code)
			for sb, err := range a.List(t.Context(), pool) {
				if err != nil || sb.ID != ref.ID || sb.Owner != (provider.Owner{}) || sb.RawLabels[provider.LabelLease] != s.Owner.Lease || sb.Reason != code {
					t.Errorf("%s, %s: %+v %v", code, status, sb, err)
				}
			}
			if _, ok, err := provider.Find(t.Context(), a, pool, s.Owner.Lease); ok != (status != "deleted") || err != nil {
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

// TestEachPageCounts: the first page knows of seventeen sandboxes, so an empty last one hides them.
func TestEachPageCounts(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	row := func(id string) string {
		return fmt.Sprintf(`{"id":%q,`+documented+`,"port_map":[],"status":"running","labels":{"burst.pool":%q},"cursor":"c"}`, id, pool)
	}
	for about, tt := range map[string]struct {
		first, last string // the count and its relation
		rows        [2]string
		good        bool
	}{
		"the same twice":      {`2,"eq"`, `2,"eq"`, [2]string{row("sbx_1"), row("sbx_2")}, true},
		"two bounds":          {`1,"gte"`, `2,"gte"`, [2]string{row("sbx_1"), row("sbx_2")}, true},
		"a bound, then exact": {`1,"gte"`, `2,"eq"`, [2]string{row("sbx_1"), row("sbx_2")}, true},
		"17, then none":       {`17,"eq"`, `0,"eq"`, [2]string{}, false},
		"17 or more":          {`17,"gte"`, `0,"eq"`, [2]string{}, false},
		"17 or more, twice":   {`17,"gte"`, `0,"gte"`, [2]string{}, false},
		"a new relation":      {`17,"about"`, `0,"eq"`, [2]string{}, false},
		"below zero":          {`-1,"gte"`, `0,"eq"`, [2]string{}, false},
		"too few at first":    {`0,"eq"`, `1,"eq"`, [2]string{row("sbx_1"), ""}, false},
		"none, then more":     {`0,"eq"`, `0,"gte"`, [2]string{"", row("sbx_1")}, false},
	} {
		c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
			if !strings.HasSuffix(r.URL.Path, "/search") {
				return false
			}
			count, rows, next := tt.first, tt.rows[0], `"x"`
			if r.URL.Query().Get("cursor") != "" {
				count, rows, next = tt.last, tt.rows[1], "null"
			}
			total, relation, _ := strings.Cut(count, ",")
			fmt.Fprintf(w, `{"sandboxes":[%s],"total":%s,"total_relation":%s,"next_cursor":%s}`, rows, total, relation, next)
			return true
		}
		ids, err := rows(t, a)
		if tt.good {
			if err != nil || len(ids) != 2 {
				t.Errorf("%s: %q %v", about, ids, err)
			}
			continue
		}
		same(t, about, provider.AsFault(err), provider.FaultTerminal, unsure, "incomplete_list")
	}
}

// TestAListHidesNoHalfTombstone: a lease whose only sandbox is gone has none, so the proof must be whole.
func TestAListHidesNoHalfTombstone(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	_, s := started(t, a)
	for about, tt := range map[string]struct {
		change func(map[string]any)
		want   provider.Phase
	}{
		"whole":            {func(map[string]any) {}, provider.PhaseGone},
		"version 0":        {func(s map[string]any) { s["version"] = 0 }, provider.PhaseRemoving},
		"no version":       {func(s map[string]any) { delete(s, "version") }, provider.PhaseRemoving},
		"no date":          {func(s map[string]any) { delete(s, "deleted_at") }, provider.PhaseRemoving},
		"no date, 0":       {func(s map[string]any) { delete(s, "deleted_at"); s["version"] = 0 }, provider.PhaseRemoving},
		"the date is null": {func(s map[string]any) { s["deleted_at"] = nil }, provider.PhaseRemoving},
	} {
		c.Detail = func(s map[string]any) {
			s["status"], s["deleted_at"] = "deleted", "2027-01-01T10:00:00Z"
			tt.change(s)
		}
		for sb, err := range a.List(t.Context(), pool) {
			if err != nil || sb.Phase != tt.want {
				t.Errorf("%s: %+v %v, want %s", about, sb, err, tt.want)
			}
		}
		if _, found, err := provider.Find(t.Context(), a, pool, s.Owner.Lease); err != nil || found != (tt.want != provider.PhaseGone) {
			t.Errorf("%s: found %v %v", about, found, err)
		}
	}
	c.Detail = func(s map[string]any) { s["status"], s["deleted_at"] = "deleted", "2027-01-01T1:00:00Z" }
	_, err := rows(t, a)
	same(t, "an odd date", provider.AsFault(err), provider.FaultTerminal, unsure, "bad_row")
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
		return fmt.Sprintf(`{"id":%q,`+documented+`,"port_map":[],"status":"running","labels":{"burst.pool":%q},"cursor":"c"%s}`, id, pool, more)
	}
	page := func(rows, tail string) string {
		return `{"sandboxes":[` + rows + `],"total":1,"total_relation":"eq"` + tail + `}`
	}
	const last = `,"next_cursor":null`
	ports := func(list string) string {
		return strings.Replace(row("sbx_1", ""), `"port_map":[]`, `"port_map":[`+list+`]`, 1)
	}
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
		"row_no_class":     {page(strings.Replace(row("sbx_1", ""), `"class":"linux",`, ``, 1), last), "bad_row"},
		"row_odd_cpu":      {page(strings.Replace(row("sbx_1", ""), `"cpu":1`, `"cpu":"1"`, 1), last), "bad_row"},
		"row_null_ports":   {page(strings.Replace(row("sbx_1", ""), `"port_map":[]`, `"port_map":null`, 1), last), "bad_row"},
		"row_with_a_port":  {page(ports(`{"vm_port":22,"host_port":22,"proto":"tcp"}`), last), ""},
		"row_empty_port":   {page(ports(`{}`), last), "bad_row"},
		"row_port_0":       {page(ports(`{"vm_port":0,"host_port":22,"proto":"tcp"}`), last), "bad_row"},
		"row_odd_proto":    {page(ports(`{"vm_port":22,"host_port":22,"proto":"icmp"}`), last), "bad_row"},
		"row_odd_deadline": {page(strings.Replace(row("sbx_1", `,"create_timeout_at":"soon"`), `"running"`, `"booting"`, 1), last), "bad_row"},
		"row_cased_fork":   {page(row("sbx_1", `,"Forked_From":"sbx_0"`), last), "bad_row"},
		"oversized_page":   {page(many, last), "oversized_page"},
		"circle":           {page(row("sbx_1", ""), `,"next_cursor":"same"`), "repeated_row"},
		"empty_circle":     {page("", `,"next_cursor":"same"`), "repeated_cursor"},
		"broken_text":      {page(row("sbx_1", `,"user":"\ud800"`), last), "incomplete_reply"},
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
	until := time.Now().Add(time.Hour)
	admit := func(id string) bool { return a.admit(id, a.changes, until) }
	admit("first")
	a.end("over")
	a.evict("shut")
	for i := range maxAdmitted {
		admit(fmt.Sprintf("sbx_%d", i))
	}
	if len(a.admitted) != maxAdmitted {
		t.Errorf("%d admitted", len(a.admitted))
	}
	for id, want := range map[string]bool{"over": false, "shut": false, "first": false, "sbx_0": true, fmt.Sprintf("sbx_%d", maxAdmitted-1): true} {
		if _, kept := a.admitted[id]; kept != want {
			t.Errorf("%s: kept %v, what runs stays longer than what has ended", id, kept)
		}
	}
	a.end("sbx_7")
	if _, err := a.approved("sbx_7", 0, 0); admit("sbx_7") || !errors.Is(err, barredEnded) {
		t.Errorf("a late look opens a sandbox that is being deleted: %v", err)
	}
}

// TestAnOldLookOpensNothing: two looks overlap, and the one that ends last has seen the older state.
func TestAnOldLookOpensNothing(t *testing.T) {
	a := adapter(t, providertest.NewDaytona(t, false), nil)
	until := time.Now().Add(time.Hour)
	seen, _ := a.glance("sbx_1")
	a.evict("sbx_1")
	if a.admit("sbx_1", seen, until) {
		t.Error("a look from before the flaw opens the sandbox")
	}
	seen, _ = a.glance("sbx_1")
	if !a.admit("sbx_1", seen, until) {
		t.Fatal("a look from after it does not")
	}
	first, err := a.approved("sbx_1", 0, 0)
	if err != nil || !a.admit("sbx_1", seen, until) {
		t.Fatal(err)
	}
	if again, err := a.approved("sbx_1", first.number, 0); err != nil || again.number != first.number {
		t.Errorf("a second good look ends the first admission: %+v %v", again, err)
	}
}
