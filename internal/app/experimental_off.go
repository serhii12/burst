//go:build !experimental_adapters

package app

import (
	"encoding/json"
	"fmt"

	"github.com/serhii12/burst/internal/provider"
)

// buildExperimentalProvider knows no further cloud in a release.
func buildExperimentalProvider(p part, _ json.RawMessage) (provider.Provider, guestOptions, error) {
	return nil, guestOptions{}, fmt.Errorf("provider %q is unknown, want heaven, boat, instabox or agent37", p.account.Provider)
}

func experimentalClockHost(string) string { return "" }

func experimentalFixURL(string, provider.FaultKind) string { return "" }
