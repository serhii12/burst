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
)

const experimentalBuilt = true

type boxdOptions struct {
	guestOptions
	Region     string   `json:"region"`
	Egress     []string `json:"egress"`
	DenyEgress bool     `json:"deny_egress"`
}

// experimental builds an Adapter that nobody has run live yet. Its options are checked for a
// name that comes twice, because the last of two values could open the network again.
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
			Region: o.Region, Egress: o.Egress, DenyEgress: o.DenyEgress})
		if err != nil {
			return nil, o.guestOptions, err
		}
		return a, o.guestOptions, nil
	}
	return nil, guestOptions{}, fmt.Errorf("provider %q is unknown, want heaven, boat, instabox, agent37 or boxd", p.account.Provider)
}

// experimentalFix names the page on which a person repairs an account.
func experimentalFix(cloud string, kind provider.FaultKind) (text, page string) {
	if cloud != "boxd" {
		return "", ""
	}
	switch kind {
	case provider.FaultAuth:
		return "Make a new key: ", "https://app.boxd.sh"
	case provider.FaultFunds:
		return "Look at the bill: ", "https://app.boxd.sh"
	}
	return "", ""
}

// experimentalClockHost never names the public site for a cluster that somebody runs
// themselves, because its owner may not want anybody outside to hear of it.
func experimentalClockHost(cloud, baseURL string) string {
	if cloud != "boxd" {
		return ""
	}
	if baseURL == "" {
		return "https://boxd.sh"
	}
	host, port, err := httpx.Origin(baseURL)
	if err != nil {
		return ""
	}
	return "https://" + net.JoinHostPort(host, cmp.Or(port, "9443")) // where its calls live too
}
