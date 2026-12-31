package app

import (
	"encoding/json"
	"net/netip"
	"slices"
	"strings"
	"testing"
)

// sealedTargets returns the places that a guest of this profile must not reach: the metadata
// address of a host and a public one. Nil means that the profile doesn't promise that.
func sealedTargets(cloud string, raw json.RawMessage) []string {
	if len(raw) == 0 {
		raw = json.RawMessage("{}")
	}
	sealed, allowed := false, []string(nil)
	switch cloud {
	case "boat": // "inbound" says nothing about the way out
		var o boatOptions
		sealed = strict(raw, &o) == nil && (o.DenyEgress || len(o.Egress) > 0)
		allowed = o.Egress
	case "instabox":
		var o instaboxOptions
		sealed = strict(raw, &o) == nil && (o.Restricted || len(o.AllowDomains)+len(o.AllowCIDRs) > 0)
		allowed = o.AllowCIDRs
	case "heaven": // a snapshot brings a rule that nobody here knows
		var o heavenOptions
		sealed = strict(raw, &o) == nil && o.Snapshot == "" && (o.Outbound == "off" || strings.HasPrefix(o.Outbound, "domains:"))
	case "agent37":
		var o agent37Options
		sealed = strict(raw, &o) == nil && o.Network != "allow-all"
		allowed = o.Allow
	}
	if !sealed {
		return nil
	}
	return slices.DeleteFunc([]string{"169.254.169.254:80", "1.1.1.1:443"}, func(place string) bool {
		at := netip.MustParseAddrPort(place).Addr()
		return slices.ContainsFunc(allowed, func(entry string) bool { return covers(entry, at) })
	})
}

// covers reports whether an entry of an allow list names the address at, as a range, alone, with
// a port or in a URL.
func covers(entry string, at netip.Addr) bool {
	if r, err := netip.ParsePrefix(entry); err == nil {
		return r.Contains(at)
	}
	if _, rest, ok := strings.Cut(entry, "://"); ok {
		entry = rest
	}
	host, _, _ := strings.Cut(entry, "/")
	if p, err := netip.ParseAddrPort(host); err == nil {
		return p.Addr() == at
	}
	a, err := netip.ParseAddr(host)
	return err == nil && a == at
}

func TestSealedTargets(t *testing.T) {
	const meta, public = "169.254.169.254:80", "1.1.1.1:443"
	both := []string{meta, public}
	for _, tt := range []struct {
		cloud, options string
		want           []string
	}{
		{"boat", ``, nil},
		{"boat", `{"org":"x"}`, nil},
		{"boat", `{"inbound":"boat-only"}`, nil},
		{"boat", `{"deny_egress":true}`, both},
		{"boat", `{"deny_egress":true,"inbound":"boat-only"}`, both},
		{"boat", `{"egress":["github.com"]}`, both},
		{"boat", `{"egress":["github.com","1.1.1.1"]}`, []string{meta}},
		{"boat", `{"egress":["1.1.1.1:443"]}`, []string{meta}},
		{"boat", `{"egress":["https://1.1.1.1/dns-query"]}`, []string{meta}},
		{"boat", `{"egress":["1.0.0.0/8","169.254.0.0/16"]}`, []string{}},
		{"boat", `{"colour":1,"deny_egress":true}`, nil},
		{"instabox", `{"template_id":"x"}`, nil},
		{"instabox", `{"restricted":true}`, both},
		{"instabox", `{"allow_domains":["a.com"]}`, both},
		{"instabox", `{"allow_cidrs":["10.0.0.0/8"]}`, both},
		{"instabox", `{"allow_cidrs":["1.1.1.0/24"]}`, []string{meta}},
		{"instabox", `{"allow_cidrs":["0.0.0.0/0"]}`, []string{}},
		{"heaven", `{}`, nil},
		{"heaven", `{"outbound":"off"}`, both},
		{"heaven", `{"outbound":"domains:github.com"}`, both},
		{"heaven", `{"snapshot":"s"}`, nil},
		{"heaven", `{"snapshot":"s","outbound":"off"}`, nil},
		{"agent37", ``, both},
		{"agent37", `{"network":"deny-all"}`, both},
		{"agent37", `{"network":"allow-all"}`, nil},
		{"agent37", `{"allow":["registry.npmjs.org"]}`, both},
		{"agent37", `{"allow":["1.1.1.1"]}`, []string{meta}},
		{"fake", `{}`, nil},
	} {
		if got := sealedTargets(tt.cloud, json.RawMessage(tt.options)); !slices.Equal(got, tt.want) || (got == nil) != (tt.want == nil) {
			t.Errorf("%s %s: %v, want %v", tt.cloud, tt.options, got, tt.want)
		}
	}
}
