//go:build experimental_adapters

package app

import (
	"cmp"
	"encoding/json"
	"fmt"
	"net"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/boxd"
	"github.com/serhii12/burst/internal/provider/daytona"
	"github.com/serhii12/burst/internal/provider/e2b"
)

const experimentalBuilt = true

type boxdOptions struct {
	guestOptions
	Region                string   `json:"region"`
	Egress                []string `json:"egress"`
	DenyEgress            bool     `json:"deny_egress"`
	AllowHostBoundSecrets []string `json:"allow_host_bound_secrets"`
}

type e2bOptions struct {
	guestOptions
	Template   string   `json:"template"`
	Egress     []string `json:"egress"`
	DenyEgress bool     `json:"deny_egress"`
	DNS        []string `json:"dns"`
}

type daytonaOptions struct {
	guestOptions
	Image                string   `json:"image"`
	Region               string   `json:"region"`
	Network              string   `json:"network"`
	AllowDomains         []string `json:"allow_domains"`
	PassthroughDomains   []string `json:"passthrough_domains"`
	AllowCIDRs           []string `json:"allow_cidrs"`
	AllowUncappedBilling bool     `json:"allow_uncapped_billing"`
}

// Options reject duplicate keys, so a second value can't quietly reopen a closed network.
func experimental(p part, raw json.RawMessage) (provider.Provider, guestOptions, error) {
	switch p.account.Provider {
	case "boxd":
		var o boxdOptions
		if err := httpx.Unambiguous(raw); err != nil {
			return nil, o.guestOptions, fmt.Errorf("options: %w", err)
		}
		if err := strict(raw, &o); err != nil {
			return nil, o.guestOptions, err
		}
		a, err := boxd.New(boxd.Config{BaseURL: cmp.Or(p.endpoint, p.baseURL), Transport: p.transport, Account: p.account, Key: p.key.Reveal, Pacer: p.pacer, UserAgent: p.agent, MaxSourceBytes: p.maxSource, Size: p.size,
			Region: o.Region, Egress: o.Egress, DenyEgress: o.DenyEgress, AllowHostBoundSecrets: o.AllowHostBoundSecrets})
		if err != nil {
			return nil, o.guestOptions, err
		}
		return a, o.guestOptions, nil
	case "e2b":
		var o e2bOptions
		if err := httpx.Unambiguous(raw); err != nil {
			return nil, o.guestOptions, fmt.Errorf("options: %w", err)
		}
		if err := strict(raw, &o); err != nil {
			return nil, o.guestOptions, err
		}
		a, err := e2b.New(e2b.Config{ControlURL: p.endpoint, SandboxURL: p.endpoint2, Transport: p.transport, Account: p.account, Key: p.key.Reveal, Pacer: p.pacer, UserAgent: p.agent, MaxSourceBytes: p.maxSource, Size: p.size,
			ReaperOnly: p.reaperOnly, Template: o.Template, Egress: o.Egress, DenyEgress: o.DenyEgress, DNS: o.DNS})
		if err != nil {
			return nil, o.guestOptions, err
		}
		return a, o.guestOptions, nil
	case "daytona":
		var o daytonaOptions
		if err := httpx.Unambiguous(raw); err != nil {
			return nil, o.guestOptions, fmt.Errorf("options: %w", err)
		}
		if err := strict(raw, &o); err != nil {
			return nil, o.guestOptions, err
		}
		a, err := daytona.New(daytona.Config{ControlURL: p.endpoint, ToolboxURL: p.endpoint2, Transport: p.transport, Account: p.account, Key: p.key.Reveal, Pacer: p.pacer, UserAgent: p.agent, MaxSourceBytes: p.maxSource, Size: p.size,
			ReaperOnly: p.reaperOnly, Image: o.Image, Region: o.Region, Network: o.Network, Domains: o.AllowDomains, Passthrough: o.PassthroughDomains, CIDRs: o.AllowCIDRs, AllowUncapped: o.AllowUncappedBilling})
		if err != nil {
			return nil, o.guestOptions, err
		}
		return a, o.guestOptions, nil
	}
	return nil, guestOptions{}, fmt.Errorf("provider %q is unknown, want heaven, boat, instabox, agent37, boxd, e2b or daytona", p.account.Provider)
}

func experimentalFix(cloud string, kind provider.FaultKind) (text, page string) {
	switch cloud {
	case "boxd":
		switch kind {
		case provider.FaultAuth:
			return "Make a new key: ", "https://app.boxd.sh"
		case provider.FaultFunds:
			return "Look at the bill: ", "https://app.boxd.sh"
		}
	case "e2b":
		switch kind {
		case provider.FaultAuth:
			return "Make a new key: ", "https://console.e2b.dev/?tab=keys"
		case provider.FaultFunds:
			return "Look at the bill: ", "https://console.e2b.dev/?tab=billing"
		}
	case "daytona":
		switch kind {
		case provider.FaultAuth:
			return "Make a new key: ", "https://app.daytona.com/dashboard/keys"
		case provider.FaultFunds:
			return "Look at the bill: ", "https://app.daytona.com/dashboard/billing/wallet"
		}
	}
	return "", ""
}

// experimentalClockHost never names the public site for a cluster that somebody runs
// themselves, because its owner may not want anybody outside to hear of it.
func experimentalClockHost(cloud, baseURL string) string {
	switch cloud {
	case "boxd":
		if baseURL == "" {
			return "https://boxd.sh"
		}
		host, port, err := httpx.Origin(baseURL)
		if err != nil {
			return ""
		}
		return "https://" + net.JoinHostPort(host, cmp.Or(port, "9443"))
	case "e2b":
		return "https://api.e2b.app"
	case "daytona":
		return "https://api.daytona.com"
	}
	return ""
}
