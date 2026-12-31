// Package boxd is the Adapter for boxd.sh and for clusters that run boxd themselves.
//
// boxd speaks gRPC, and this package speaks just enough of it: wire.go holds the messages,
// frame.go one reply, rpc.go one call and its faults, zone.go the regions of a cluster, and
// stream.go commands and files.
//
// A cluster can have several regions. Each keeps machines of its own, so an ID here names its
// region too, and only a scan of every region is a complete one.
//
// A machine proves its owner only when boxd still has the labels that it was born with. Labels
// can be edited and copied later, and a fork inherits them.
//
// Nobody has run this package against a live cluster yet, so an ordinary build leaves it out.
package boxd

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
)

const (
	name       = "boxd"
	endpoint   = "https://boxd.sh:9443"
	workDir    = "/home/boxd/burst"
	mediaType  = "application/grpc-web+proto"
	denyAll    = "none" // the whole egress list of a machine without a network
	defaultMax = 512 << 20
)

// Config is one boxd profile.
type Config struct {
	Account        provider.AccountKey // the account ID is the ID of the org
	Key            func() string
	Pacer          *httpx.Pacer
	UserAgent      string
	BaseURL        string            // empty means boxd.sh
	Transport      http.RoundTripper // tests only
	Region         string            // empty means the home region of the org
	Egress         []string          // hosts and addresses that a machine may reach, empty means all
	DenyEgress     bool
	MaxSourceBytes int64
	Size           provider.Size // checked against the org by Preflight
}

// Adapter implements provider.Provider.
type Adapter struct {
	c    Config
	host string // of BaseURL. Every region has to live below it
}

// New checks the config. It makes no request.
func New(c Config) (*Adapter, error) {
	if id := c.Account.AccountID; c.Account.Provider != name || !plain(id) || len(id) > maxID || c.Key == nil {
		return nil, errors.New("boxd: account or key is missing, account_id is the ID of the org")
	}
	if c.BaseURL == "" {
		c.BaseURL = endpoint
	}
	host, _, err := httpx.Origin(c.BaseURL)
	if err != nil {
		return nil, fmt.Errorf("boxd: base_url: %w", err)
	}
	if c.DenyEgress && len(c.Egress) > 0 {
		return nil, errors.New("boxd: set either egress or deny_egress")
	}
	c.Egress = slices.Clone(c.Egress)
	if len(c.Egress) > maxEgress || slices.ContainsFunc(c.Egress, func(e string) bool { return !plain(e) || len(e) > maxLabel || strings.EqualFold(e, denyAll) }) {
		return nil, fmt.Errorf("boxd: egress takes at most %d hosts or addresses, use deny_egress for none", maxEgress)
	}
	if c.DenyEgress {
		c.Egress = []string{denyAll}
	}
	if c.Region != "" && !regionID(c.Region) {
		return nil, errors.New("boxd: region is a short code such as fra")
	}
	if c.MaxSourceBytes <= 0 {
		c.MaxSourceBytes = defaultMax
	}
	if c.Transport == nil {
		c.Transport = httpx.NewTransport() // shared by all regions
	}
	return &Adapter{c: c, host: host}, nil
}

// Traits implements provider.Provider.
func (a *Adapter) Traits() provider.Traits {
	return provider.Traits{
		Provider: name, Account: a.c.Account, MaxTTL: 23*time.Hour + 50*time.Minute,
		Backstop: provider.BackstopHardDelete, MaxSourceBytes: a.c.MaxSourceBytes, AwakeMiB: 0,
	}
}

// plain accepts printable ASCII without a space.
func plain(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(c rune) bool { return c <= ' ' || c > '~' })
}
