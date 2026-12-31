//go:build experimental_adapters

package app

import (
	"encoding/json"
	"fmt"

	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/e2b"
)

type e2bOptions struct {
	guestOptions
	Template   string   `json:"template"`
	Egress     []string `json:"egress"`
	DenyEgress bool     `json:"deny_egress"`
	DNS        []string `json:"dns"`
}

// buildExperimentalProvider knows the clouds that no live run has proven yet. A release is
// built without them.
func buildExperimentalProvider(p part, raw json.RawMessage) (provider.Provider, guestOptions, error) {
	switch p.account.Provider {
	case "e2b":
		var o e2bOptions
		if err := strict(raw, &o); err != nil {
			return nil, o.guestOptions, err
		}
		a, err := e2b.New(e2b.Config{ControlURL: p.endpoint, SandboxURL: p.endpoint2, Transport: p.transport, Account: p.account, Key: p.key.Reveal, Pacer: p.pacer, UserAgent: p.agent, MaxSourceBytes: p.maxSource, Size: p.size,
			ReaperOnly: p.reaperOnly, Template: o.Template, Egress: o.Egress, DenyEgress: o.DenyEgress, DNS: o.DNS})
		return a, o.guestOptions, err
	}
	return nil, guestOptions{}, fmt.Errorf("provider %q is unknown, want heaven, boat, instabox, agent37 or e2b", p.account.Provider)
}

// experimentalClockHost names a site whose Date header the doctor can read without a key.
func experimentalClockHost(cloud string) string {
	return map[string]string{"e2b": "https://api.e2b.app"}[cloud]
}

// experimentalFixURL names the page where a person repairs an account.
func experimentalFixURL(cloud string, kind provider.FaultKind) string {
	switch kind {
	case provider.FaultAuth:
		return map[string]string{"e2b": "https://console.e2b.dev/?tab=keys"}[cloud]
	case provider.FaultFunds:
		return map[string]string{"e2b": "https://console.e2b.dev/?tab=billing"}[cloud]
	}
	return ""
}
