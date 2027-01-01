package app

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/serhii12/burst/internal/engine"
	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/agent37"
	"github.com/serhii12/burst/internal/provider/boat"
	"github.com/serhii12/burst/internal/provider/heaven"
	"github.com/serhii12/burst/internal/provider/instabox"
)

type part struct {
	account    provider.AccountKey
	key        fsx.Secret
	pacer      *httpx.Pacer
	agent      string
	size       provider.Size
	maxSource  int64
	baseURL    string
	protected  []string
	options    json.RawMessage
	reaperOnly bool

	endpoint, endpoint2 string
	transport           http.RoundTripper
}

type guestOptions struct {
	GuestUser  string `json:"guest_user"`
	WaitDocker bool   `json:"wait_docker"`
}

type heavenOptions struct {
	guestOptions
	Snapshot       string  `json:"snapshot"`
	Template       string  `json:"template"`
	TemplateDigest string  `json:"template_digest"`
	Outbound       string  `json:"outbound"`
	MaxBudgetUSD   float64 `json:"max_budget_usd"`
}

type boatOptions struct {
	guestOptions
	Org              string     `json:"org"`
	From             string     `json:"from"`
	ForkOf           templateID `json:"fork_of"`
	Egress           []string   `json:"egress"`
	DenyEgress       bool       `json:"deny_egress"`
	Inbound          string     `json:"inbound"`
	DisablePresigned bool       `json:"disable_presigned"`

	AllowProviderAgents choice `json:"allow_provider_agents"`
	Environment         choice `json:"environment"`
	AllowGithub         bool   `json:"allow_github"`
}

type instaboxOptions struct {
	guestOptions
	TemplateID   string   `json:"template_id"`
	SnapshotID   string   `json:"snapshot_id"`
	Restricted   bool     `json:"restricted"`
	AllowDomains []string `json:"allow_domains"`
	AllowCIDRs   []string `json:"allow_cidrs"`
}

type agent37Options struct {
	guestOptions
	Type           string   `json:"type"`
	Region         string   `json:"region"`
	Template       string   `json:"template"`
	DiskGB         int      `json:"disk_gb"`
	Network        string   `json:"network"`
	Allow          []string `json:"allow"`
	AllowAutoTopUp bool     `json:"allow_auto_top_up"`
	UploadParallel int      `json:"upload_parallel"`
}

func buildProvider(p part) (provider.Provider, guestOptions, error) {
	key := p.key.Reveal
	raw := p.options
	if len(raw) == 0 {
		raw = json.RawMessage("{}")
	}
	if p.baseURL != "" && p.account.Provider != "boxd" {
		return nil, guestOptions{}, errors.New("base_url is only for a self-hosted boxd cluster")
	}
	switch p.account.Provider {
	case "heaven":
		var o heavenOptions
		if err := strict(raw, &o); err != nil {
			return nil, o.guestOptions, err
		}
		a, err := heaven.New(heaven.Config{Endpoint: p.endpoint, Transport: p.transport, Account: p.account, Key: key, Pacer: p.pacer, UserAgent: p.agent, MaxSourceBytes: p.maxSource,
			Snapshot: o.Snapshot, Template: o.Template, TemplateDigest: o.TemplateDigest, Outbound: o.Outbound, MaxBudgetUSD: o.MaxBudgetUSD})
		return a, o.guestOptions, err
	case "boat":
		var o boatOptions
		if err := errors.Join(strict(raw, &o), httpx.Unambiguous(raw)); err != nil {
			return nil, o.guestOptions, err
		}
		if o.Inbound != "" && o.Inbound != "boat-only" && o.Inbound != "open" {
			return nil, o.guestOptions, errors.New(`inbound must be "open" or "boat-only"`)
		}
		a, err := boat.New(boat.Config{Endpoint: p.endpoint, Transport: p.transport, Account: p.account, Key: key, Pacer: p.pacer, UserAgent: p.agent, MaxSourceBytes: p.maxSource, Size: p.size,
			Org: o.Org, From: o.From, ForkOf: string(o.ForkOf), ProtectedIDs: p.protected, Egress: o.Egress, DenyEgress: o.DenyEgress, InboundClosed: o.Inbound == "boat-only", DisablePresigned: o.DisablePresigned,
			AllowProviderAgents: string(o.AllowProviderAgents), Environment: string(o.Environment), AllowGithub: o.AllowGithub})
		return a, o.guestOptions, err
	case "instabox":
		var o instaboxOptions
		if err := strict(raw, &o); err != nil {
			return nil, o.guestOptions, err
		}
		a, err := instabox.New(instabox.Config{Endpoint: p.endpoint, Transport: p.transport, Account: p.account, Key: key, Pacer: p.pacer, UserAgent: p.agent, MaxSourceBytes: p.maxSource, Size: p.size,
			TemplateID: o.TemplateID, SnapshotID: o.SnapshotID, Restricted: o.Restricted, AllowDomains: o.AllowDomains, AllowCIDRs: o.AllowCIDRs})
		return a, o.guestOptions, err
	case "agent37":
		var o agent37Options
		if err := strict(raw, &o); err != nil {
			return nil, o.guestOptions, err
		}
		if o.Network != "" && o.Network != "deny-all" && o.Network != "allow-all" {
			return nil, o.guestOptions, errors.New(`network must be "deny-all" or "allow-all", or use "allow"`)
		}
		a, err := agent37.New(agent37.Config{ControlURL: p.endpoint, SandboxURL: p.endpoint2, Transport: p.transport, Account: p.account, Key: key, Pacer: p.pacer, UserAgent: p.agent, MaxSourceBytes: p.maxSource, Size: p.size,
			Type: o.Type, Region: o.Region, Template: o.Template, DiskGB: o.DiskGB, Allow: o.Allow, OpenNetwork: o.Network == "allow-all",
			AllowAutoTopUp: o.AllowAutoTopUp, Parallel: o.UploadParallel})
		return a, o.guestOptions, err
	}
	return experimental(p, raw)
}

type secrets struct {
	accounts map[string]fsx.Secret
	reap     map[string]fsx.Secret
}

func (s secrets) all() []fsx.Secret {
	var out []fsx.Secret
	for _, m := range []map[string]fsx.Secret{s.accounts, s.reap} {
		for _, v := range m {
			out = append(out, v)
		}
	}
	return out
}

const minKey = 16 // shorter values would match half of any source tree

func (c config) secret(rel string) (fsx.Secret, error) {
	root, name := c.dir, rel
	if filepath.IsAbs(rel) {
		root, name = filepath.Dir(rel), filepath.Base(rel)
	}
	s, err := fsx.ReadSecret(root, name)
	if err == nil && len(s.Reveal()) < minKey {
		err = fmt.Errorf("secret %s is shorter than %d characters", rel, minKey)
	}
	return s, err
}

// An account whose key fails is left out and reported, so that reap can still clean the others.
func (c config) loadSecrets() (secrets, *provider.Keyring, error, error) {
	s := secrets{accounts: map[string]fsx.Secret{}, reap: map[string]fsx.Secret{}}
	keys := map[string][]byte{}
	for id, file := range c.ReapKeys.Files {
		k, err := c.secret(file)
		if err != nil {
			return s, nil, nil, err
		}
		s.reap[id], keys[id] = k, []byte(k.Reveal())
	}
	ring, err := provider.NewKeyring(c.ReapKeys.Active, keys)
	if err != nil {
		return s, nil, nil, err
	}
	var partial []error
	for name, a := range c.Accounts {
		k, err := c.secret(a.KeyFile)
		if err != nil {
			partial = append(partial, fmt.Errorf("account %s: %w", name, err))
			continue
		}
		s.accounts[name] = k
	}
	return s, ring, errors.Join(partial...), nil
}

func (c config) readable() []fsx.Secret {
	files := slices.Collect(maps.Values(c.ReapKeys.Files))
	for _, a := range c.Accounts {
		files = append(files, a.KeyFile)
	}
	var out []fsx.Secret
	for _, file := range files {
		if k, err := c.secret(file); err == nil {
			out = append(out, k)
		}
	}
	return out
}

type builder func(part) (provider.Provider, guestOptions, error)

func (c config) profiles(s secrets, size provider.Size, agent string, build builder) ([]engine.Profile, error) {
	pacers := map[string]*httpx.Pacer{}
	for name, a := range c.Accounts {
		pacers[name] = a.pacer()
	}
	var out []engine.Profile
	var errs []error
	for _, name := range c.Order {
		pc := c.Profiles[name]
		ac := c.Accounts[pc.Account]
		key, ok := s.accounts[pc.Account]
		if !ok {
			continue
		}
		p, guest, err := build(part{
			account: provider.AccountKey{Provider: ac.Provider, AccountID: ac.AccountID}, key: key, pacer: pacers[pc.Account],
			agent: agent, size: size, maxSource: pc.MaxSourceBytes, options: pc.Options, baseURL: ac.BaseURL, protected: ac.ProtectedIDs,
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("profile %s: %w", name, err))
			continue
		}
		out = append(out, engine.Profile{
			Name: name, Provider: provider.Protect(p, ac.ProtectedIDs), MaxLive: pc.MaxLive, GuestUser: guest.GuestUser, WaitDocker: guest.WaitDocker, Tools: pc.RequireTools,
			BootTimeout: time.Duration(pc.BootTimeout), NativeDelete: c.Policy.RequireNativeDelete,
			Account: engine.Account{MaxLive: ac.MaxLive, PerMinute: ac.StartsPerMin, PerHour: ac.StartsPerHour, PerDay: ac.StartsPerDay},
		})
	}
	return out, errors.Join(errs...)
}

func (a accountConfig) pacer() *httpx.Pacer {
	n := a.MaxHTTPInFlight
	if n == 0 {
		n = 32
	}
	return httpx.NewPacer(n, max(n/8, 2), a.HTTPPerMin)
}

func (c config) reapers(s secrets, agent string, build builder) ([]engine.Profile, error) {
	covered := map[string]bool{}
	for _, p := range c.Profiles {
		covered[p.Account] = true
	}
	var out []engine.Profile
	var errs []error
	for _, name := range slices.Sorted(maps.Keys(c.Accounts)) {
		if _, ok := s.accounts[name]; !ok || covered[name] {
			continue
		}
		p, err := c.cleaner(s, name, agent, build)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		out = append(out, p)
	}
	return out, errors.Join(errs...)
}

func (c config) cleaner(s secrets, name, agent string, build builder) (engine.Profile, error) {
	key, ok := s.accounts[name]
	if !ok {
		return engine.Profile{}, fmt.Errorf("account %s: its key can't be read", name)
	}
	ac := c.Accounts[name]
	options := map[string]string{"instabox": `{"template_id":"agent-browser"}`, "agent37": `{"type":"vm","region":"us"}`}[ac.Provider]
	if ac.Provider == "boat" && strings.HasPrefix(ac.AccountID, "team_") {
		options = fmt.Sprintf(`{"org":%q}`, ac.AccountID)
	}
	p, _, err := build(part{account: provider.AccountKey{Provider: ac.Provider, AccountID: ac.AccountID}, key: key, pacer: ac.pacer(), agent: agent, options: json.RawMessage(options), baseURL: ac.BaseURL, protected: ac.ProtectedIDs, reaperOnly: true})
	if err != nil {
		return engine.Profile{}, fmt.Errorf("account %s: %w", name, err)
	}
	return engine.Profile{Name: "reap-" + name, Provider: provider.Protect(p, ac.ProtectedIDs)}, nil
}
