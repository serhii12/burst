//go:build live

package app

import (
	"os"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

// TestLiveConformance runs the shared suite on the real clouds of a config. It
// costs money, so start it on purpose with: make live BURST_LIVE_CONFIG=FILE
func TestLiveConformance(t *testing.T) {
	path := os.Getenv("BURST_LIVE_CONFIG")
	if path == "" {
		t.Skip("BURST_LIVE_CONFIG is not set")
	}
	c, err := loadConfig(path, runsJobs)
	if err != nil {
		t.Fatal(err)
	}
	keys, ring, partial, err := c.loadSecrets()
	if err != nil || partial != nil {
		t.Fatal(err, partial)
	}
	profiles, err := c.profiles(keys, provider.SizeSmall, "burst/"+Version, buildProvider)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range profiles {
		t.Run(p.Name, func(t *testing.T) {
			t.Parallel()
			options := c.Profiles[p.Name]
			providertest.Conformance(t, providertest.Harness{
				Provider: p.Provider, Keys: ring, Pool: c.Pool, TTL: 15 * time.Minute, Poll: 2 * time.Second,
				Sealed: sealedTargets(c.Accounts[options.Account].Provider, options.Options),
			})
		})
	}
}
