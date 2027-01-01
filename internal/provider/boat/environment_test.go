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
	cold := adapter(t, c, agents) // such as a later collect
	other := adapter(t, c, func(c *Config) { agents(c); c.Environment = "other" })
	for _, ref := range []provider.Ref{first.Ref, second.Ref} {
		for what, x := range map[string]*Adapter{"the same": a, "a later": cold} {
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
	if n := len(c.Requests("", "/environments")); n != 2 {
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
