package boat

import (
	"bytes"
	"encoding/json"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func forking(t *testing.T, change func(*Config)) (*providertest.Cloud, *Adapter) {
	t.Helper()
	c := providertest.NewBoat(t)
	c.Tier = "500"
	c.AddTemplate()
	return c, adapter(t, c, func(cfg *Config) {
		cfg.ForkOf = providertest.Template
		if change != nil {
			change(cfg)
		}
	})
}

func TestForkBody(t *testing.T) {
	for name, tt := range map[string]struct {
		change  func(*Config)
		network string
	}{
		"no rules": {nil, ""},
		"denied":   {func(c *Config) { c.DenyEgress = true }, `,"network":{"mode":"deny"}`},
		"inbound":  {func(c *Config) { c.InboundClosed = true }, `,"network":{"inbound":"boat-only"}`}, // this empties the hidden list of the template
	} {
		c, a := forking(t, tt.change)
		s := spec(t, time.Hour)
		obs, err := a.Create(t.Context(), s)
		if err != nil || obs.Phase != provider.PhasePending || obs.Ref.ID == "" || obs.Ref.ID == providertest.Template || obs.Ref.WorkDir != workDir {
			t.Fatalf("%s: %+v %v", name, obs, err)
		}
		labels, _ := json.Marshal(s.Owner.Labels())
		want := `{"type":"default","labels":` + string(labels) + `,"noEnv":true,"keepFiles":false,"env":{},"monitoring":false,"failFast":true,"ttlSeconds":3720` + tt.network + `}`
		sent := c.Requests("POST", "")
		if len(sent) != 1 || sent[0].Path != "/api/v1/sandboxes/"+providertest.Template+"/fork" || string(bytes.TrimSpace(sent[0].Body)) != want || sent[0].Header.Get("Idempotency-Key") != s.Owner.Lease+"-1" {
			t.Errorf("%s: %d requests, %s\nwant %s", name, len(sent), sent[0].Body, want)
		}
	}
}

// TestAForkWaitsForItsWipe: the cloud says "ready" and "no logins" before it has removed them.
func TestAForkWaitsForItsWipe(t *testing.T) {
	c, a := forking(t, nil)
	c.WipePolls = 2
	s := spec(t, time.Hour)
	made, err := a.Create(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	for look := range 3 {
		obs, err := a.Inspect(t.Context(), made.Ref)
		ready := look == 2
		if err != nil || (obs.Phase == provider.PhaseReady) != ready || (obs.Reason == "wipe_pending") == ready || obs.Owner != s.Owner {
			t.Errorf("look %d: %+v %v", look, obs, err)
		}
	}
}

// TestOnlyACleanForkRunsAJob changes one field at a time of a fork that is fine.
func TestOnlyACleanForkRunsAJob(t *testing.T) {
	deny := func(c *Config) { c.DenyEgress = true }
	rules := func(change func(map[string]any)) func(map[string]any) {
		return func(view map[string]any) {
			if n, ok := view["network"].(map[string]any); ok {
				change(n)
			}
		}
	}
	set := func(k string, v any) func(map[string]any) { return func(view map[string]any) { view[k] = v } }
	drop := func(k string) func(map[string]any) { return func(view map[string]any) { delete(view, k) } }
	hidden := func(k string) func(map[string]any) {
		return rules(func(n map[string]any) {
			if n[k] != nil { // only the route of the rules has it
				n[k] = []string{"192.0.43.8"}
			}
		})
	}
	for name, tt := range map[string]struct {
		change func(*Config)
		drift  func(map[string]any)
		phase  provider.Phase
		code   string
	}{
		"clean":                {nil, func(map[string]any) {}, provider.PhaseReady, ""},
		"clean, with rules":    {deny, func(map[string]any) {}, provider.PhaseReady, ""},
		"snapshots on":         {nil, set("snapshots", true), provider.PhaseReady, ""},
		"enforced but open":    {nil, rules(set("status", "enforced")), provider.PhaseReady, ""},
		"no inbound field":     {nil, rules(drop("inbound")), provider.PhaseReady, ""},
		"still wiping":         {nil, set("wipePendingUntilRestart", true), provider.PhasePending, ""},
		"wiping with logins":   {nil, func(v map[string]any) { v["wipePendingUntilRestart"], v["holdsCreatorLogins"] = true, true }, provider.PhasePending, ""},
		"rules pending":        {deny, rules(set("status", "pending")), provider.PhasePending, ""},
		"stopped by its TTL":   {nil, set("state", "archived"), provider.PhaseInactive, ""},
		"no word on the wipe":  {nil, drop("wipePendingUntilRestart"), provider.PhaseUnknown, "isolation_unproven"},
		"logins":               {nil, set("holdsCreatorLogins", true), provider.PhaseUnknown, "holds_creator_logins"},
		"no word on logins":    {nil, drop("holdsCreatorLogins"), provider.PhaseUnknown, "isolation_unproven"},
		"a variable":           {nil, set("variables", []string{"TEMPLATE_VAR"}), provider.PhaseUnknown, "inherited_variables"},
		"no word on variables": {nil, drop("variables"), provider.PhaseUnknown, "isolation_unproven"},
		"a template label": {nil, func(v map[string]any) {
			if own, ok := v["labels"].(map[string]any); ok {
				own = maps.Clone(own)
				own["probe.role"], v["labels"] = "template", own
			}
		}, provider.PhaseUnknown, "inherited_labels"},
		"no auto-stop":         {nil, set("archiveAfter", nil), provider.PhaseUnknown, "no_cutoff"},
		"a stop too soon":      {nil, set("archiveAfter", time.Now().Add(59*time.Minute)), provider.PhaseUnknown, "no_cutoff"},
		"a stop too late":      {nil, set("archiveAfter", time.Now().Add(81*time.Minute)), provider.PhaseUnknown, "no_cutoff"},
		"no network":           {nil, drop("network"), provider.PhaseUnknown, "network_unproven"},
		"a list of its source": {nil, rules(func(n map[string]any) { n["mode"], n["allow"], n["status"] = "allow", []string{"a.com"}, "enforced" }), provider.PhaseUnknown, "network_inherited"},
		"denied by its source": {nil, rules(func(n map[string]any) { n["mode"], n["status"] = "deny", "enforced" }), provider.PhaseUnknown, "network_inherited"},
		"closed by its source": {nil, rules(func(n map[string]any) { n["inbound"], n["status"] = "boat-only", "enforced" }), provider.PhaseUnknown, "network_inherited"},
		"rules not applied":    {deny, rules(func(n map[string]any) { n["mode"], n["status"] = "open", "none" }), provider.PhaseUnknown, "network_not_enforced"},
		"other rules":          {deny, rules(set("mode", "open")), provider.PhaseUnknown, "network_mismatch"},
		"a hidden HTTPS list":  {deny, hidden("httpsAllow"), provider.PhaseUnknown, "network_mismatch"},
		"and with no rules":    {nil, hidden("httpsAllow"), provider.PhaseUnknown, "network_mismatch"},
		"a hidden inbound one": {deny, hidden("inboundAllow"), provider.PhaseUnknown, "network_mismatch"},
		"no word on a list":    {deny, rules(drop("httpsAllow")), provider.PhaseUnknown, "network_unproven"},
	} {
		c, a := forking(t, tt.change)
		s := spec(t, time.Hour)
		made, err := a.Create(t.Context(), s)
		if err != nil {
			t.Fatal(err)
		}
		c.Drift = tt.drift
		obs, err := a.Inspect(t.Context(), made.Ref)
		f := provider.AsFault(err)
		if (f == nil) != (tt.code == "") || f != nil && (f.Kind != provider.FaultIsolation || f.Effect != provider.EffectAccepted || f.Code != tt.code) {
			t.Errorf("%s: %v, want the code %q", name, err, tt.code)
		}
		if obs.Phase != tt.phase || obs.Ref.ID != made.Ref.ID || obs.Owner != s.Owner {
			t.Errorf("%s: %+v", name, obs) // without the owner nobody could delete it
		}
	}
}

// TestAnOddFieldProvesNoFork has the replies that the OpenAPI document rules out.
func TestAnOddFieldProvesNoFork(t *testing.T) {
	const wipe, names = `,"holdsCreatorLogins":false,"wipePendingUntilRestart":false`, `,"variables":[]`
	for more, code := range map[string]string{
		wipe + `,"variables":null`: "isolation_unproven", wipe + `,"variables":[null]`: "isolation_unproven", wipe + `,"Variables":[]`: "isolation_unproven",
		wipe + names + `,"archiveAfter":null`:                                   "no_cutoff",
		`,"holdsCreatorLogins":false,"wipePendingUntilRestart":"false"` + names: "isolation_unproven",
		`,"holdsCreatorLogins":false,"wipePendingUntilRestart":null` + names:    "isolation_unproven",
		`,"holdsCreatorLogins":false,"WipePendingUntilRestart":false` + names:   "isolation_unproven",
		`,"holdsCreatorLogins":null,"wipePendingUntilRestart":false` + names:    "isolation_unproven",
	} {
		c, a := forking(t, nil)
		owner := spec(t, time.Hour).Owner
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			w.Write([]byte(`{"ok":true,"type":"sandbox.info","sandbox":` + boxed(t, owner, "ready", more) + `}`))
			return true
		}
		obs, err := a.Inspect(t.Context(), provider.Ref{ID: "bx_aaaaaaaa"})
		if f := provider.AsFault(err); f == nil || f.Kind != provider.FaultIsolation || f.Code != code || obs.Phase != provider.PhaseUnknown || obs.Owner != owner {
			t.Errorf("%s: %+v %v", more, obs, err)
		}
	}
}

// TestAForkReplyNamesOneNewSandbox: after any other reply the caller must look for the labels.
func TestAForkReplyNamesOneNewSandbox(t *testing.T) {
	const good = `"ok":true,"type":"sandbox.forking","status":"forking","id":"bx_aaaaaaaa"`
	for name, tt := range map[string]struct {
		status int
		body   string
		ok     bool
	}{
		"good":               {202, good + `,"sandbox":{"id":"bx_aaaaaaaa","state":"provisioning"}`, true},
		"ready at once":      {202, good + `,"sandbox":{"id":"bx_aaaaaaaa","state":"ready","holdsCreatorLogins":false}`, true},
		"no sandbox":         {202, good, true},
		"sandbox is null":    {202, good + `,"sandbox":null`, true},
		"HTTP 200":           {200, good, false},
		"another ID inside":  {202, good + `,"sandbox":{"id":"bx_bbbbbbbb"}`, false},
		"no ID inside":       {202, good + `,"sandbox":{"state":"ready"}`, false},
		"the template":       {202, strings.Replace(good, "bx_aaaaaaaa", providertest.Template, 1), false},
		"another template":   {202, strings.Replace(good, "bx_aaaaaaaa", "bx_zzzzzzzz", 1) + `,"sandbox":{"id":"bx_zzzzzzzz","state":"provisioning"}`, false},
		"and it is broken":   {202, strings.Replace(good, "bx_aaaaaaaa", "bx_zzzzzzzz", 1) + `,"sandbox":{"id":"bx_zzzzzzzz","createdAt":"soon"}`, false},
		"no ID":              {202, strings.Replace(good, "bx_aaaaaaaa", "", 1), false},
		"a path as ID":       {202, strings.Replace(good, "bx_aaaaaaaa", "../limits", 1), false},
		"two IDs":            {202, good + `,"ID":"bx_bbbbbbbb"`, false},
		"another type":       {202, strings.Replace(good, "sandbox.forking", "sandbox.created", 1), false},
		"another status":     {202, strings.Replace(good, `"status":"forking"`, `"status":"archiving"`, 1), false},
		"not ok":             {202, strings.Replace(good, "true", "false", 1), false},
		"a broken sandbox":   {202, good + `,"sandbox":7`, false},
		"a reply of no kind": {202, `"id":"bx_aaaaaaaa"`, false},
	} {
		c, a := forking(t, func(c *Config) { c.ProtectedIDs = []string{providertest.Template, "bx_zzzzzzzz"} })
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			w.WriteHeader(tt.status)
			w.Write([]byte("{" + tt.body + "}"))
			return true
		}
		obs, err := a.Create(t.Context(), spec(t, time.Hour))
		f := provider.AsFault(err)
		if tt.ok && (err != nil || obs.Ref.ID != "bx_aaaaaaaa" || obs.Phase != provider.PhasePending) || !tt.ok && (f == nil || f.Effect != provider.EffectUncertain || obs.Ref.ID != "") || len(c.Requests("POST", "")) != 1 {
			t.Errorf("%s: %+v %v", name, obs, err)
		}
	}
}

func TestALostForkIsFoundByItsLabels(t *testing.T) {
	c, _ := forking(t, nil)
	a := adapter(t, c, func(cfg *Config) {
		cfg.ForkOf = providertest.Template
		cfg.Transport = &providertest.FaultyTransport{Base: c.Transport, After: func(_ int, r *http.Request) error {
			if r.Method == "POST" {
				return http.ErrAbortHandler
			}
			return nil
		}}
	})
	s := spec(t, time.Hour)
	_, err := a.Create(t.Context(), s)
	if f := provider.AsFault(err); f == nil || f.Effect != provider.EffectUncertain || len(c.Requests("POST", "/fork")) != 1 {
		t.Errorf("%v after %d forks", err, len(c.Requests("POST", "/fork")))
	}
	sb, found, err := provider.Find(t.Context(), a, s.Owner.Pool, s.Owner.Lease)
	if err != nil || !found || sb.ID == providertest.Template || sb.Owner != s.Owner {
		t.Errorf("%+v %v %v", sb, found, err)
	}
}

func TestARefusedFork(t *testing.T) {
	for code, tt := range map[string]struct {
		status int
		kind   provider.FaultKind
	}{
		"not_found": {404, provider.FaultConfig}, "sandbox_deleted": {409, provider.FaultConfig}, "snapshots_disabled": {409, provider.FaultConfig}, "no_snapshot": {409, provider.FaultConfig},
		"snapshot_data_expired": {409, provider.FaultConfig}, "type_too_small": {409, provider.FaultConfig}, "no_ready_machine": {503, provider.FaultCapacity},
		"box_securing": {409, provider.FaultRetryable}, "sandbox_securing": {409, provider.FaultRetryable},
	} {
		c, a := forking(t, nil)
		c.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
			providertest.WriteJSON(w, tt.status, providertest.BoatError(tt.status, code))
			return true
		}
		_, err := a.Create(t.Context(), spec(t, time.Hour))
		if f := provider.AsFault(err); f == nil || f.Kind != tt.kind || f.Effect != provider.EffectRejected || f.Code != code {
			t.Errorf("%s: %v", code, err)
		}
	}
}

func TestPreflightLooksAtTheTemplate(t *testing.T) {
	deny := func(c *Config) { c.DenyEgress = true }
	set := func(k string, v any) func(map[string]any) { return func(view map[string]any) { view[k] = v } }
	listed := set("network", map[string]any{"mode": "allow", "allow": []string{"a.com"}, "status": "none", "updatedAt": nil})
	soon := time.Now().Add(71 * time.Hour).UTC()
	for name, tt := range map[string]struct {
		change  func(*Config)
		drift   func(map[string]any)
		code    string
		warning string
	}{
		"good":                 {nil, set("variables", []string{}), "", ""},
		"variables":            {nil, func(map[string]any) {}, "", "has variables"},
		"personal logins":      {nil, func(v map[string]any) { v["variables"], v["holdsCreatorLogins"] = []string{}, true }, "", "personal logins"},
		"its disk ends soon":   {nil, func(v map[string]any) { v["variables"], v["dataExpiresAt"] = []string{}, soon }, "", soon.Format(time.DateTime)},
		"rules, and own ones":  {deny, listed, "", "has variables"},
		"rules, and none":      {nil, listed, "template_network", ""},
		"no word on the rules": {nil, func(v map[string]any) { delete(v, "network") }, "template_network", ""},
		"a hidden list": {nil, func(v map[string]any) {
			if n, ok := v["network"].(map[string]any); ok && n["httpsAllow"] != nil {
				n["httpsAllow"] = []string{"192.0.43.8"}
			}
		}, "template_network", ""},
		"running":              {nil, set("state", "idle"), "template_running", ""},
		"stopping":             {nil, set("state", "archiving"), "template_running", ""},
		"snapshots off":        {nil, set("snapshots", false), "template_snapshots_off", ""},
		"no word on snapshots": {nil, func(v map[string]any) { delete(v, "snapshots") }, "template_snapshots_off", ""},
		"no finished snapshot": {nil, set("snapshotAvailable", false), "no_snapshot", ""},
		"no disk":              {nil, set("dataExpiredAt", "2026-12-31T00:00:00Z"), "snapshot_data_expired", ""},
		"a label of a lease":   {nil, set("labels", map[string]any{provider.LabelPool: "p0123456789abcdef"}), "template_labeled", ""},
		"another sandbox":      {nil, set("id", "bx_aaaaaaaa"), provider.CodeWrongSandbox, ""},
	} {
		c, a := forking(t, tt.change)
		c.Drift, c.Retention = tt.drift, map[string]any{"snapshotsOff": true}
		info, err := provider.Protect(a, []string{providertest.Template}).Preflight(t.Context())
		f, said := provider.AsFault(err), strings.Join(info.Warnings, "\n")
		if (f == nil) != (tt.code == "") || f != nil && (f.Code != tt.code || tt.code != provider.CodeWrongSandbox && f.Kind != provider.FaultConfig) || (said == "") != (tt.warning == "") || !strings.Contains(said, tt.warning) {
			t.Errorf("%s: %v, warnings %q", name, err, said)
		}
		if len(c.Requests("POST", "")) != 0 {
			t.Errorf("%s: a preflight made a sandbox", name)
		}
	}
	c := providertest.NewBoat(t)
	a := adapter(t, c, func(c *Config) { c.ForkOf = providertest.Template })
	if _, err := a.Preflight(t.Context()); provider.AsFault(err) == nil || provider.AsFault(err).Kind != provider.FaultConfig || provider.AsFault(err).Code != "template_gone" {
		t.Errorf("no template: %v", err)
	}
}

// TestPreflightTellsWhatHappensToADisk: with snapshots off for the account, a stop erases a fork.
func TestPreflightTellsWhatHappensToADisk(t *testing.T) {
	for name, tt := range map[string]struct {
		retention map[string]any
		down      bool
		warning   string
	}{
		"on":      {nil, false, "snapshotsOff is false"},
		"off":     {map[string]any{"snapshotsOff": true}, false, ""},
		"no word": {nil, false, "doesn't say"},
		"refused": {nil, true, "doesn't say"},
	} {
		c, a := forking(t, nil)
		c.Retention = tt.retention
		c.Drift = func(view map[string]any) { view["variables"] = []string{} }
		c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
			asked := strings.HasSuffix(r.URL.Path, "/account/data-retention")
			switch {
			case asked && tt.down:
				providertest.WriteJSON(w, 403, providertest.BoatError(403, "api_key_action_forbidden"))
			case asked && name == "no word":
				w.Write([]byte(`{"ok":true,"type":"data_retention.info","enabled":false,"enabledAt":null}`))
			default:
				return false
			}
			return true
		}
		info, err := a.Preflight(t.Context())
		said := strings.Join(info.Warnings, "\n")
		if err != nil || len(c.Requests("GET", "/api/v1/account/data-retention")) != 1 || (said == "") != (tt.warning == "") || !strings.Contains(said, tt.warning) {
			t.Errorf("%s: %q %v", name, said, err)
		}
	}
	c := providertest.NewBoat(t)
	if info, err := adapter(t, c, nil).Preflight(t.Context()); err != nil || len(info.Warnings) != 0 || len(c.Requests("", "data-retention")) != 0 {
		t.Errorf("no fork_of: %+v %v", info, err)
	}
}

// TestTheFenceOnlyLetsAPreflightThrough: the same Adapter that reads its template refuses every other
// call about it before a request leaves.
func TestTheFenceOnlyLetsAPreflightThrough(t *testing.T) {
	c, a := forking(t, nil)
	p, ref := provider.Protect(a, []string{providertest.Template}), provider.Ref{ID: providertest.Template, WorkDir: workDir}
	if _, err := p.Preflight(t.Context()); err != nil {
		t.Fatal(err)
	}
	before := len(c.Requests("", ""))
	_, inspect := p.Inspect(t.Context(), ref)
	_, exec := p.Exec(t.Context(), ref, provider.Command{CallID: "l-1", Script: "true", Timeout: time.Second})
	_, get := p.Get(t.Context(), ref, workDir+"/f", &bytes.Buffer{}, 1)
	_, remove := p.Delete(t.Context(), ref, "k")
	for i, err := range []error{inspect, exec, get, remove, p.Put(t.Context(), ref, workDir+"/f", bytes.NewReader(nil), 0)} {
		if f := provider.AsFault(err); f == nil || f.Code != provider.CodeProtected {
			t.Errorf("call %d: %v", i, err)
		}
	}
	if n := len(c.Requests("", "")); n != before || !slices.Equal(c.Alive(), []string{providertest.Template}) {
		t.Errorf("%d requests about the template, alive %v", n-before, c.Alive())
	}
}
