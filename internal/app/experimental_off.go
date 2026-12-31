//go:build !experimental_adapters

package app

import (
	"encoding/json"
	"fmt"

	"github.com/serhii12/burst/internal/provider"
)

const experimentalBuilt = false

// unproven reports whether there is an Adapter for cloud that nobody has run live yet.
func unproven(cloud string) bool { return cloud == "boxd" }

func experimental(p part, _ json.RawMessage) (provider.Provider, guestOptions, error) {
	if unproven(p.account.Provider) {
		return nil, guestOptions{}, fmt.Errorf("provider %q is experimental and not in this build: nobody has checked it against a live cloud yet. Build it in with: go install -tags experimental_adapters ./cmd/burst", p.account.Provider)
	}
	return nil, guestOptions{}, fmt.Errorf("provider %q is unknown, want heaven, boat, instabox or agent37", p.account.Provider)
}

func experimentalFix(string, provider.FaultKind) (text, page string) { return "", "" }

func experimentalClockHost(_, _ string) string { return "" }
