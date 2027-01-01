package boat

import (
	"bytes"
	"encoding/json"
	"maps"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func agents(c *Config) {
	c.AllowProviderAgents, c.Environment = "login", providertest.AgentEnvironment
}

// loggedIn is an account with an environment for agents, and a template when fork is set.
func loggedIn(t *testing.T, fork bool, change func(*Config)) (*providertest.Cloud, *Adapter) {
	t.Helper()
	c := providertest.NewBoat(t)
	c.Tier = "500"
	c.AddAgentEnvironment()
	return c, adapter(t, c, func(cfg *Config) {
		agents(cfg)
		if fork {
			c.AddAgentTemplate()
			cfg.ForkOf = providertest.Template
		}
		if change != nil {
			change(cfg)
		}
	})
}

func TestLoginBody(t *testing.T) {
	for _, fork := range []bool{false, true} {
		c, a := loggedIn(t, fork, nil)
		s := spec(t, time.Hour)
		if _, err := a.Create(t.Context(), s); err != nil {
			t.Fatal(err)
		}
		labels, _ := json.Marshal(s.Owner.Labels())
		want := `{"name":"` + s.Owner.Name() + `","type":"default","labels":` + string(labels) + `,"noEnv":false,"environment":"burst-agents","snapshots":false,"monitoring":false,"failFast":true,"ttlSeconds":3720}`
		if fork {
			want = `{"type":"default","labels":` + string(labels) + `,"noEnv":false,"environment":"burst-agents","keepFiles":false,"env":{},"monitoring":false,"failFast":true,"ttlSeconds":3720}`
		}
		if sent := c.Requests("POST", ""); len(sent) != 1 || string(bytes.TrimSpace(sent[0].Body)) != want {
			t.Errorf("fork %v: %d requests, %s\nwant %s", fork, len(sent), sent[0].Body, want)
		}
	}
}

func TestTheLoginPostureIsDeclared(t *testing.T) {
	for _, github := range []bool{false, true} {
		_, a := loggedIn(t, false, func(c *Config) { c.AllowGithub = github })
		if got := a.Traits(); got.Posture != provider.PostureAgentLogin || (len(got.Secrets) == 1 && got.Secrets[0] == provider.SecretGitHub) != github {
			t.Errorf("github %v: %+v", github, got)
		}
	}
	if got := adapter(t, providertest.NewBoat(t), nil).Traits(); got.Posture != provider.PostureStrict || got.Secrets != nil {
		t.Errorf("strict: %+v", got)
	}
}

// TestOnlyACheckedEnvironmentGetsASandbox changes one field at a time, before the preflight and again
// between that and a create.
func TestOnlyACheckedEnvironmentGetsASandbox(t *testing.T) {
	const secret = "STRIPE_KEY=synthetic-value"
	set := func(k string, v any) func(map[string]any) { return func(e map[string]any) { e[k] = v } }
	drop := func(k string) func(map[string]any) { return func(e map[string]any) { delete(e, k) } }
	both := func(k string, v bool) func(map[string]any) {
		return func(e map[string]any) { e[k], e["effective"] = v, with(effective(e), k, v) }
	}
	real := func(k string, v any) func(map[string]any) {
		return func(e map[string]any) { e["effective"] = with(effective(e), k, v) }
	}
	github := func(c *Config) { c.AllowGithub = true }
	for name, tt := range map[string]struct {
		config func(*Config)
		change func(map[string]any)
		code   string
	}{
		"good":                       {nil, func(map[string]any) {}, ""},
		"good, with GitHub":          {github, both("passGithub", true), ""},
		"rules of its own, and ours": {func(c *Config) { c.DenyEgress = true }, set("network", map[string]any{"mode": "open"}), ""},
		"another name":               {nil, set("name", "other"), "environment_not_found"},
		"the name in another case":   {nil, set("name", "Burst-Agents"), "environment_not_found"},
		"no agents":                  {nil, both("passAgentsCredentials", false), "agent_credentials_off"},
		"agents only on paper":       {nil, real("passAgentsCredentials", false), "agent_credentials_off"},
		"secrets":                    {nil, both("passSecrets", true), "secrets_pass_enabled"},
		"secrets in effect":          {nil, real("passSecrets", true), "secrets_pass_enabled"},
		"no word on secrets":         {nil, drop("passSecrets"), "secrets_pass_enabled"},
		"a Boat key":                 {nil, both("passSandboxCredentials", true), "sandbox_creds_enabled"},
		"GitHub":                     {nil, both("passGithub", true), "github_pass_differs"},
		"GitHub in effect":           {nil, real("passGithub", true), "github_pass_differs"},
		"allowed GitHub is off":      {github, func(map[string]any) {}, "github_pass_differs"},
		"for third parties":          {nil, set("safeForThirdParties", true), "environment_gives_no_login"},
		"no word on third parties":   {nil, drop("safeForThirdParties"), "environment_gives_no_login"},
		"the proxy":                  {nil, set("proxyAiCredentials", true), "proxy_enabled_on_login"},
		"nothing in effect":          {nil, drop("effective"), "agent_credentials_off"},
		"a variable":                 {nil, set("envContents", secret), "environment_not_empty"},
		"no word on variables":       {nil, drop("envContents"), "environment_not_empty"},
		"no word on files":           {nil, drop("secretFiles"), "environment_not_empty"},
		"no word on repositories":    {nil, drop("selectedRepositories"), "environment_not_empty"},
		"no word on rules":           {nil, drop("network"), "environment_network"},
		"a secret file":              {nil, set("secretFiles", []map[string]any{{"path": ".env", "contents": secret}}), "environment_not_empty"},
		"sealed files":               {nil, set("secretFiles", map[string]any{"$sealedJson": "bk1.x"}), "environment_not_empty"},
		"a repository":               {nil, set("selectedRepositories", []map[string]any{{"fullName": "a/b"}}), "environment_not_empty"},
		"rules of its own":           {nil, set("network", map[string]any{"mode": "deny"}), "environment_network"},
		"no version":                 {nil, set("latestVersionNumber", 0), "environment_unproven"},
		"a null version ID":          {nil, set("latestVersionId", nil), "environment_unproven"},
		"no version ID":              {nil, drop("latestVersionId"), "environment_unproven"},
		"an empty version ID":        {nil, set("latestVersionId", ""), "environment_unproven"},
	} {
		for _, fork := range []bool{false, true} {
			c, a := loggedIn(t, fork, tt.config)
			if name == "good, with GitHub" || name == "allowed GitHub is off" {
				_, err := a.Preflight(t.Context())
				if f := provider.AsFault(err); f == nil || f.Code != "github_pass_differs" {
					t.Errorf("%s: %v", name, err)
				}
			} else if info, err := a.Preflight(t.Context()); err != nil || !strings.Contains(strings.Join(info.Warnings, "\n"), "that you trust") {
				t.Fatalf("%s: %+v %v", name, info, err)
			}
			edited := maps.Clone(c.Environments[1])
			tt.change(edited)
			c.Environments[1] = edited
			_, preflight := a.Preflight(t.Context())
			_, create := a.Create(t.Context(), spec(t, time.Hour))
			for op, err := range map[string]error{"preflight": preflight, "create": create} {
				f := provider.AsFault(err)
				if (f == nil) != (tt.code == "") || f != nil && (f.Code != tt.code || f.Kind != provider.FaultConfig || f.Effect != provider.EffectRejected || f.Op != op || strings.Contains(f.Error(), "synthetic")) {
					t.Errorf("%s, fork %v, %s: %v, want %q", name, fork, op, err, tt.code)
				}
			}
			if made := len(c.Requests("POST", "")); (made == 1) != (tt.code == "") || made > 1 {
				t.Errorf("%s, fork %v: %d creates", name, fork, made)
			}
			if asked := c.Requests("", "/environments"); len(asked) != 3 || asked[0].Method != "GET" || asked[2].Method != "GET" {
				t.Errorf("%s: %d requests about environments", name, len(asked))
			}
		}
	}
}

func effective(e map[string]any) map[string]any {
	flags, _ := e["effective"].(map[string]any)
	return flags
}

func with(old map[string]any, k string, x any) map[string]any {
	out := maps.Clone(old)
	out[k] = x
	return out
}

func TestAnUnclearListOfEnvironmentsMakesNoSandbox(t *testing.T) {
	for name, tt := range map[string]struct {
		status int
		body   string
		kind   provider.FaultKind
	}{
		"refused":      {403, `{"ok":false,"code":"api_key_action_forbidden"}`, provider.FaultAuth},
		"down":         {503, `{"ok":false,"code":"x"}`, provider.FaultRetryable},
		"no list":      {200, `{"ok":true,"type":"environments.list"}`, provider.FaultConfig},
		"empty":        {200, `{"ok":true,"type":"environments.list","environments":[]}`, provider.FaultConfig},
		"twice":        {200, `{"ok":true,"type":"environments.list","environments":[{"name":"burst-agents"},{"name":"burst-agents"}]}`, provider.FaultConfig},
		"a flag twice": {200, `{"ok":true,"type":"environments.list","environments":[{"name":"burst-agents","passSecrets":true,"passSecrets":false}]}`, provider.FaultTerminal},
		"another type": {200, `{"ok":true,"type":"sandbox.list","environments":[]}`, provider.FaultTerminal},
	} {
		c, a := loggedIn(t, false, func(c *Config) { c.Transport = &providertest.FaultyTransport{Base: c.Transport} })
		c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
			if !strings.HasSuffix(r.URL.Path, "/environments") {
				return false
			}
			w.WriteHeader(tt.status)
			w.Write([]byte(tt.body))
			return true
		}
		_, err := a.Create(t.Context(), spec(t, time.Hour))
		if f := provider.AsFault(err); f == nil || f.Kind != tt.kind || f.Effect != provider.EffectRejected || f.Op != "create" || len(c.Requests("POST", "")) != 0 {
			t.Errorf("%s: %+v, %d creates", name, f, len(c.Requests("POST", "")))
		}
	}
}

// TestOnlyTheCheckedEnvironmentRunsAJob changes one field at a time of a sandbox that is fine.
func TestOnlyTheCheckedEnvironmentRunsAJob(t *testing.T) {
	set := func(k string, v any) func(map[string]any) { return func(view map[string]any) { view[k] = v } }
	drop := func(k string) func(map[string]any) { return func(view map[string]any) { delete(view, k) } }
	deny := func(c *Config) { c.DenyEgress = true }
	rules := func(k string, v any) func(map[string]any) {
		return func(view map[string]any) {
			if n, ok := view["network"].(map[string]any); ok {
				n[k] = v
			}
		}
	}
	for name, tt := range map[string]struct {
		config func(*Config)
		drift  func(map[string]any)
		phase  provider.Phase
		code   string
	}{
		"good":                      {nil, func(map[string]any) {}, provider.PhaseReady, ""},
		"good, with rules":          {deny, func(map[string]any) {}, provider.PhaseReady, ""},
		"no logins yet":             {nil, set("holdsCreatorLogins", false), provider.PhaseReady, ""}, // the scan in the guest decides
		"no word on logins":         {nil, drop("holdsCreatorLogins"), provider.PhaseUnknown, "isolation_unproven"},
		"another environment":       {nil, set("environment", "base"), provider.PhaseUnknown, "environment_drift"},
		"one of the same name":      {nil, set("environmentId", "8f1c2d3e-0000-4000-8000-000000000009"), provider.PhaseUnknown, "environment_drift"},
		"a version nobody checked":  {nil, set("environmentVersion", 4), provider.PhaseUnknown, "environment_drift"},
		"no environment":            {nil, set("environment", nil), provider.PhaseUnknown, "isolation_unproven"},
		"no word on the ID":         {nil, drop("environmentId"), provider.PhaseUnknown, "isolation_unproven"},
		"no word on the version":    {nil, drop("environmentVersion"), provider.PhaseUnknown, "isolation_unproven"},
		"a variable":                {nil, set("variables", []string{"X"}), provider.PhaseUnknown, "inherited_variables"},
		"no word on variables":      {nil, drop("variables"), provider.PhaseUnknown, "isolation_unproven"},
		"no auto-stop":              {nil, set("archiveAfter", nil), provider.PhaseUnknown, "no_cutoff"},
		"rules of its environment":  {nil, rules("mode", "deny"), provider.PhaseUnknown, "network_inherited"},
		"a list of its environment": {nil, rules("httpsAllow", []string{"192.0.43.8"}), provider.PhaseUnknown, "network_mismatch"},
		"rules not applied":         {deny, rules("mode", "open"), provider.PhaseUnknown, "network_mismatch"},
	} {
		for _, fork := range []bool{false, true} {
			c, a := loggedIn(t, fork, tt.config)
			s := spec(t, time.Hour)
			made, err := a.Create(t.Context(), s)
			if err != nil {
				t.Fatal(err)
			}
			c.Drift = tt.drift
			if name == "a list of its environment" {
				c.Drift = func(view map[string]any) {
					if n, ok := view["network"].(map[string]any); ok && n["httpsAllow"] != nil { // only the route of the rules has it
						tt.drift(view)
					}
				}
			}
			obs, err := a.Inspect(t.Context(), made.Ref)
			f := provider.AsFault(err)
			if (f == nil) != (tt.code == "") || f != nil && (f.Kind != provider.FaultIsolation || f.Code != tt.code) || obs.Phase != tt.phase || obs.Owner != s.Owner {
				t.Errorf("%s, fork %v: %+v %v, want %q", name, fork, obs, err, tt.code)
			}
		}
	}
}

// TestAnEditDoesNotStopCheckedSandboxes: Boat never changes a version, so an older good one stays good.
func TestAnEditDoesNotStopCheckedSandboxes(t *testing.T) {
	c, a := loggedIn(t, false, nil)
	first, err := a.Create(t.Context(), spec(t, time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	c.Environments[1] = with(c.Environments[1], "latestVersionNumber", 4)
	second, err := a.Create(t.Context(), spec(t, time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Inspect(t.Context(), first.Ref); err != nil {
		t.Errorf("the first version: %v", err)
	}
	cold := adapter(t, c, agents) // such as a later collect, which can't see what an older version passes
	if _, err := cold.Inspect(t.Context(), first.Ref); provider.AsFault(err) == nil || provider.AsFault(err).Code != "environment_drift" {
		t.Errorf("an older version in a later process: %v", err)
	}
	other := adapter(t, c, func(c *Config) { agents(c); c.Environment = "other" })
	for _, ref := range []provider.Ref{first.Ref, second.Ref} {
		for what, x := range map[string]*Adapter{"the same": a, "a later": cold} {
			if x == cold && ref.ID == first.Ref.ID {
				continue
			}
			if obs, err := x.Inspect(t.Context(), ref); err != nil || obs.Phase != provider.PhaseReady {
				t.Errorf("%s process: %+v %v", what, obs, err)
			}
		}
		if _, err := other.Inspect(t.Context(), ref); provider.AsFault(err) == nil || provider.AsFault(err).Code != "environment_drift" {
			t.Errorf("another profile: %v", err)
		}
		if _, err := adapter(t, c, nil).Inspect(t.Context(), ref); provider.AsFault(err) == nil || provider.AsFault(err).Code != "holds_creator_logins" {
			t.Errorf("a strict profile: %v", err)
		}
	}
	if n := len(c.Requests("", "/environments")); n != 3 {
		t.Errorf("%d looks at the environments", n)
	}
}

func TestPreflightLooksAtTheTemplateOfAgents(t *testing.T) {
	for name, tt := range map[string]struct {
		drift         func(map[string]any)
		code, warning string
	}{
		"good":              {func(map[string]any) {}, "", ""},
		"made with no-env":  {func(v map[string]any) { v["holdsCreatorLogins"] = false }, "", "no fork ever gets one"},
		"a variable":        {func(v map[string]any) { v["variables"] = []string{"X"} }, "template_variables", ""},
		"no word on those":  {func(v map[string]any) { delete(v, "variables") }, "template_variables", ""},
		"still has a label": {func(v map[string]any) { v["labels"] = map[string]any{provider.LabelPool: "p0123456789abcdef"} }, "template_labeled", ""},
	} {
		c, a := loggedIn(t, true, nil)
		c.Drift, c.Retention = tt.drift, map[string]any{"snapshotsOff": true}
		info, err := a.Preflight(t.Context())
		f, said := provider.AsFault(err), strings.Join(info.Warnings, "\n")
		if (f == nil) != (tt.code == "") || f != nil && f.Code != tt.code || f == nil && (strings.Contains(said, "template") != (tt.warning != "") || !strings.Contains(said, tt.warning)) || strings.Contains(said, "boat new --no-env") {
			t.Errorf("%s: %v, warnings %q", name, err, said)
		}
	}
}

// guestCalls are all ways into a sandbox.
func guestCalls(a *Adapter, t *testing.T, ref provider.Ref) map[string]error {
	ref.WorkDir = workDir
	_, run := a.Exec(t.Context(), ref, provider.Command{CallID: "c", Script: "true", Timeout: time.Second})
	put := a.Put(t.Context(), ref, workDir+"/x", strings.NewReader("x"), 1)
	_, get := a.Get(t.Context(), ref, workDir+"/x", &bytes.Buffer{}, 10)
	return map[string]error{"exec": run, "put": put, "get": get}
}

func entered(c *providertest.Cloud) int {
	return len(c.Requests("POST", "/commands")) + len(c.Requests("", "/files"))
}

// TestAColdProcessChecksTheEnvironment: a later collect has approved nothing, and the environment can be
// another one by then.
func TestAColdProcessChecksTheEnvironment(t *testing.T) {
	flag := func(k string) func(map[string]any) {
		return func(e map[string]any) { e[k], e["effective"] = true, with(effective(e), k, true) }
	}
	for name, tt := range map[string]struct {
		change func(map[string]any)
		code   string
	}{
		"good":            {func(map[string]any) {}, ""},
		"secrets":         {flag("passSecrets"), "secrets_pass_enabled"},
		"a Boat key":      {flag("passSandboxCredentials"), "sandbox_creds_enabled"},
		"GitHub":          {flag("passGithub"), "github_pass_differs"},
		"a newer version": {func(e map[string]any) { e["latestVersionNumber"] = 4 }, "environment_drift"},
		"another name":    {func(e map[string]any) { e["name"] = "other" }, "environment_not_found"},
	} {
		c, warm := loggedIn(t, false, nil)
		made, err := warm.Create(t.Context(), spec(t, time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		edited := maps.Clone(c.Environments[1])
		tt.change(edited)
		c.Environments[1] = edited
		asked := len(c.Requests("", "/environments"))
		obs, err := adapter(t, c, agents).Inspect(t.Context(), made.Ref)
		if f := provider.AsFault(err); (f == nil) != (tt.code == "") || f != nil && (f.Code != tt.code || f.Kind != provider.FaultIsolation || f.Effect != provider.EffectAccepted) || (obs.Phase == provider.PhaseReady) != (tt.code == "") || obs.Owner == (provider.Owner{}) {
			t.Errorf("%s: %+v %v, want %q", name, obs, err, tt.code)
		}
		if n := len(c.Requests("", "/environments")) - asked; n != 1 {
			t.Errorf("%s: %d looks at the environments", name, n)
		}
		for op, err := range guestCalls(adapter(t, c, agents), t, made.Ref) {
			if f := provider.AsFault(err); (f == nil) != (tt.code == "") || f != nil && (f.Code != tt.code || f.Op != op || f.Effect != provider.EffectRejected) {
				t.Errorf("%s, %s: %v, want %q", name, op, err, tt.code)
			}
		}
		if n := entered(c); (n == 0) != (tt.code != "") {
			t.Errorf("%s: %d calls into the sandbox", name, n)
		}
	}
}

// TestAFailedCheckTakesBackTheApproval: a good look at the environment must not outlive a later fault.
func TestAFailedCheckTakesBackTheApproval(t *testing.T) {
	for name, tt := range map[string]struct {
		path   string // where the next preflight fails
		create bool
		unsafe bool
		code   string
	}{
		"the plan":                   {path: "/limits"},
		"the environment":            {path: "/environments"},
		"the plan, and it changed":   {path: "/limits", unsafe: true, code: "secrets_pass_enabled"},
		"the environment changed":    {unsafe: true, code: "secrets_pass_enabled"},
		"a create, and it changed":   {create: true, unsafe: true, code: "secrets_pass_enabled"},
		"a create without an answer": {create: true, path: "/environments"},
	} {
		c, a := loggedIn(t, false, func(c *Config) { c.Transport = &providertest.FaultyTransport{Base: c.Transport} })
		made, err := a.Create(t.Context(), spec(t, time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		if obs, err := a.Inspect(t.Context(), made.Ref); err != nil || obs.Phase != provider.PhaseReady {
			t.Fatalf("%+v %v", obs, err)
		}
		asked := len(c.Requests("", "/environments"))
		for op, err := range guestCalls(a, t, made.Ref) {
			if err != nil || len(c.Requests("", "/environments")) != asked {
				t.Errorf("%s, %s before: %v", name, op, err)
			}
		}
		before := c.Environments[1]
		if tt.unsafe {
			c.Environments[1] = with(with(before, "passSecrets", true), "effective", with(effective(before), "passSecrets", true))
		}
		if tt.path != "" {
			c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
				if !strings.HasSuffix(r.URL.Path, tt.path) {
					return false
				}
				w.WriteHeader(http.StatusForbidden)
				w.Write([]byte(`{"ok":false,"code":"api_key_action_forbidden"}`))
				return true
			}
		}
		if tt.create {
			_, err = a.Create(t.Context(), spec(t, time.Hour))
		} else {
			_, err = a.Preflight(t.Context())
		}
		if err == nil {
			t.Fatalf("%s: no fault", name)
		}
		c.Hook = nil
		calls := entered(c)
		asked = len(c.Requests("", "/environments"))
		for op, err := range guestCalls(a, t, made.Ref) {
			if f := provider.AsFault(err); (f == nil) != (tt.code == "") || f != nil && f.Code != tt.code {
				t.Errorf("%s, %s: %v, want %q", name, op, err, tt.code)
			}
		}
		if len(c.Requests("", "/environments")) == asked || (entered(c) == calls) != tt.unsafe {
			t.Errorf("%s: nobody looked at the environment again, or %d calls", name, entered(c)-calls)
		}
	}
}

// TestALateApprovalCountsForNothing: a check that began before another one failed can't approve.
func TestALateApprovalCountsForNothing(t *testing.T) {
	var p approvals
	pin := environmentPin{"e", 1}
	round := p.now()
	p.clear()
	if p.add(round, pin) || p.fits(pin) || p.admit(pin, "bx_1") || p.admitted("bx_1") {
		t.Error("an old check approves")
	}
	if !p.add(p.now(), pin) || !p.admit(pin, "bx_1") || !p.admitted("bx_1") {
		t.Error("a new check doesn't")
	}
	if p.clear(); p.fits(pin) || p.admitted("bx_1") {
		t.Error("an approval outlives a fault")
	}

	c, a := loggedIn(t, false, nil)
	c.Hook = func(_ http.ResponseWriter, r *http.Request, _ []byte) bool {
		if strings.HasSuffix(r.URL.Path, "/environments") { // another check fails, and a newer one is good
			a.approved.clear()
			a.approved.add(a.approved.now(), pin)
		}
		return false
	}
	_, err := a.Create(t.Context(), spec(t, time.Hour))
	if f := provider.AsFault(err); f == nil || f.Code != "approval_revoked" || f.Kind != provider.FaultRetryable || len(c.Requests("POST", "")) != 0 {
		t.Errorf("a late check: %v", err)
	}
	if !a.approved.fits(pin) {
		t.Error("a late check takes back a newer one")
	}
}

// TestALostApprovalIsNoDrift: another check can fail right after this one has approved the environment.
func TestALostApprovalIsNoDrift(t *testing.T) {
	_, a := loggedIn(t, false, nil)
	latest, err := a.vetEnvironment(t.Context(), "inspect")
	if err != nil || !a.approved.fits(latest) {
		t.Fatalf("%+v %v", latest, err)
	}
	ready := provider.Observation{Phase: provider.PhaseReady}
	if obs, err := a.matches(ready, latest, latest); err != nil || obs.Phase != provider.PhaseReady {
		t.Errorf("an approved version: %+v %v", obs, err)
	}
	cleared := make(chan struct{})
	go func() {
		defer close(cleared)
		a.approved.clear()
	}()
	<-cleared
	older := environmentPin{latest.id, latest.version - 1}
	for pin, want := range map[environmentPin]provider.Fault{
		latest: {Kind: provider.FaultRetryable, Code: "approval_revoked"},
		older:  {Kind: provider.FaultIsolation, Code: "environment_drift"},
	} {
		obs, err := a.matches(ready, pin, latest)
		if f := provider.AsFault(err); f == nil || f.Kind != want.Kind || f.Code != want.Code || obs.Phase != provider.PhaseUnknown {
			t.Errorf("version %d: %+v %v, want %s", pin.version, obs, err, want.Code)
		}
	}
}
