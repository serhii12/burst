package boat

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
)

const (
	agentLogin = "login"
	drift      = "environment_drift"
	driftWhy   = "the sandbox has another environment than the one that burst checked"
)

func checkAgents(c Config) error {
	switch c.AllowProviderAgents {
	case "":
		if c.Environment != "" || c.AllowGithub {
			return errors.New(`boat: environment and allow_github need "allow_provider_agents": "login"`)
		}
		return nil
	case agentLogin:
	case "proxy":
		return errors.New(`boat: allow_provider_agents can't be "proxy" yet, because nobody has checked the placeholders of the Boat proxy, use "login"`)
	default:
		return errors.New(`boat: allow_provider_agents must be "login", or be left out`)
	}
	if n := c.Environment; n == "" || len(n) > 120 || strings.ContainsFunc(n, func(r rune) bool { return r <= ' ' || r > '~' }) {
		return errors.New(`boat: allow_provider_agents needs "environment", the name of a Boat environment without spaces`)
	}
	return nil
}

func (a *Adapter) login() bool { return a.c.AllowProviderAgents == agentLogin }

type environmentPin struct {
	id      string
	version int
}

// approvals keeps each good version, because Boat never changes one, and the sandboxes that were seen
// with it. A check that fails takes all of them back, also one that is still on its way.
type approvals struct {
	mu        sync.Mutex
	round     int
	pins      map[environmentPin]bool
	sandboxes map[string]bool
}

func (p *approvals) now() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.round
}

func (p *approvals) add(round int, pin environmentPin) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if round != p.round {
		return false
	}
	if p.pins == nil {
		p.pins, p.sandboxes = map[environmentPin]bool{}, map[string]bool{}
	}
	p.pins[pin] = true
	return true
}

func (p *approvals) fits(pin environmentPin) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.pins[pin]
}

func (p *approvals) admit(pin environmentPin, id string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pins[pin] {
		p.sandboxes[id] = true
	}
	return p.pins[pin]
}

func (p *approvals) admitted(id string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.sandboxes[id]
}

func (p *approvals) drop(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.sandboxes, id)
}

func (p *approvals) clear() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.round++
	clear(p.pins)
	clear(p.sandboxes)
}

func revoked(op string) error {
	f := provider.Reject(provider.FaultRetryable, name, op, "another check of the environment failed while this one ran")
	f.Code = "approval_revoked"
	return f
}

func pinOf(id, version json.RawMessage) (environmentPin, bool) {
	var pin environmentPin
	var ok bool
	pin.id, ok = text(id)
	return pin, ok && pin.id != "" && json.Unmarshal(version, &pin.version) == nil && pin.version > 0
}

func hasNone(raw json.RawMessage) bool {
	var items []json.RawMessage
	return json.Unmarshal(raw, &items) == nil && items != nil && len(items) == 0
}

// The reply can hold secrets of the environment, so no fault quotes anything of it.
func (a *Adapter) vetEnvironment(ctx context.Context, op string) (pin environmentPin, err error) {
	round, late := a.approved.now(), false
	defer func() {
		if err != nil && !late { // a late check says nothing against a newer one
			a.approved.clear()
		}
	}()
	q := url.Values{}
	if a.c.Org != "" {
		q.Set("org", a.c.Org) // this route ignores the header that names the organization
	}
	out, err := call[struct {
		Environments []map[string]json.RawMessage `json:"environments"`
	}](ctx, a, op, httpx.Req{Method: http.MethodGet, Path: "/environments", Query: q, Replay: true, Strict: true}, "environments.list")
	if err != nil {
		return pin, err
	}
	refuse := func(code, why string) (environmentPin, error) {
		f := provider.Reject(provider.FaultConfig, name, op, "the Boat environment %q %s", a.c.Environment, why)
		f.Code = code
		return environmentPin{}, f
	}
	var env map[string]json.RawMessage
	for _, e := range out.Environments {
		if n, ok := text(e["name"]); !ok || n != a.c.Environment {
			continue
		}
		if env != nil {
			return refuse("environment_ambiguous", "exists twice")
		}
		env = e
	}
	if env == nil {
		return refuse("environment_not_found", "doesn't exist, see: boat env list")
	}
	var effective map[string]json.RawMessage
	if json.Unmarshal(env["effective"], &effective) != nil {
		effective = nil
	}
	for _, want := range []struct {
		field, flag string
		on          bool
		code        string
		derived     bool // whether Boat also says what a sandbox really gets
	}{
		{"safeForThirdParties", "safe-for-third-parties", false, "environment_gives_no_login", false},
		{"proxyAiCredentials", "proxy-ai-credentials", false, "proxy_enabled_on_login", false},
		{"passAgentsCredentials", "agents-credentials", true, "agent_credentials_off", true},
		{"passSecrets", "secrets", false, "secrets_pass_enabled", true},
		{"passSandboxCredentials", "boat-credentials", false, "sandbox_creds_enabled", true},
		{"passGithub", "github", a.c.AllowGithub, "github_pass_differs", true},
	} {
		if is := fmt.Sprint(want.on); string(env[want.field]) != is || want.derived && string(effective[want.field]) != is {
			return refuse(want.code, fmt.Sprintf("needs %s %s, set it with: boat env set NAME --%s %s", want.field, is, want.flag, is))
		}
	}
	if vars, ok := text(env["envContents"]); !ok || vars != "" || !hasNone(env["secretFiles"]) || !hasNone(env["selectedRepositories"]) {
		return refuse("environment_not_empty", "has variables, secret files or repositories, use one that burst has for itself")
	}
	if a.network() == nil && string(env["network"]) != "null" {
		return refuse("environment_network", "has network rules, so set rules in the profile or remove them there")
	}
	pin, ok := pinOf(env["id"], env["latestVersionNumber"])
	if id, okID := text(env["latestVersionId"]); !ok || !okID || id == "" {
		return refuse("environment_unproven", "has no version")
	}
	if late = !a.approved.add(round, pin); late {
		return environmentPin{}, revoked(op)
	}
	return pin, nil
}

func (a *Adapter) loginWarnings() []string {
	risk := "each sandbox holds the AI logins of your Boat account, and every job in it can read them"
	if a.network() == nil {
		risk += " and send them anywhere, because its network is open"
	}
	out := []string{risk + ". Use this profile only for repos and tickets that you trust"}
	if a.c.AllowGithub {
		out = append(out, "allow_github puts a GitHub token of yours into each sandbox too")
	}
	return out
}

func (a *Adapter) pinned(fields map[string]json.RawMessage) (pin environmentPin, code, why string) {
	is, okName := text(fields["environment"])
	pin, okPin := pinOf(fields["environmentId"], fields["environmentVersion"])
	switch {
	case !okName || !okPin:
		return pin, "isolation_unproven", "the cloud doesn't say which environment the sandbox has"
	case is != a.c.Environment:
		return pin, drift, driftWhy
	}
	return pin, "", ""
}

// prove checks the environment again when nobody here has approved the version of the sandbox, as in a
// later collect. Only the newest version can pass, because Boat shows the settings of no other one.
func (a *Adapter) prove(ctx context.Context, obs provider.Observation, pin environmentPin) (provider.Observation, error) {
	if a.approved.fits(pin) {
		return obs, nil
	}
	latest, err := a.vetEnvironment(ctx, "inspect")
	if err != nil {
		f := *provider.AsFault(err)
		if f.Effect = provider.EffectAccepted; f.Kind == provider.FaultConfig {
			f.Kind = provider.FaultIsolation
		}
		obs.Phase = provider.PhaseUnknown
		return obs, &f
	}
	return a.matches(obs, pin, latest)
}

// matches asks for the approval again, because another check can fail and take it back at any time.
func (a *Adapter) matches(obs provider.Observation, pin, latest environmentPin) (provider.Observation, error) {
	switch {
	case a.approved.fits(pin):
		return obs, nil
	case latest != pin:
		return refuse(obs, drift, driftWhy)
	}
	obs.Phase = provider.PhaseUnknown
	return obs, revoked("inspect")
}

// cleared lets a call into a sandbox only after an Inspect has proven it.
func (a *Adapter) cleared(ctx context.Context, op string, ref provider.Ref) error {
	if !a.login() || a.approved.admitted(ref.ID) {
		return nil
	}
	obs, err := a.Inspect(ctx, provider.Ref{ID: ref.ID})
	if err != nil {
		f := *provider.AsFault(err)
		f.Op, f.Effect = op, provider.EffectRejected
		return &f
	}
	kind := provider.FaultRetryable
	switch obs.Phase {
	case provider.PhaseReady:
		return nil
	case provider.PhaseGone:
		kind = provider.FaultGone
	case provider.PhaseInactive:
		kind = provider.FaultInactive
	}
	f := provider.Reject(kind, name, op, "the sandbox is not ready")
	f.Code = "sandbox_not_ready"
	return f
}
