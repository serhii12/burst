//go:build !experimental_adapters

package app

import (
	"os/exec"
	"strings"
	"testing"

	"github.com/serhii12/burst/internal/engine"
	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

// TestAReleaseKnowsNoExperimentalCloud: the plain build has neither the code nor the name.
func TestAReleaseKnowsNoExperimentalCloud(t *testing.T) {
	_, _, err := buildProvider(part{account: provider.AccountKey{Provider: "e2b", AccountID: "a"}, options: []byte(`{"template":"t"}`)})
	if err == nil || err.Error() != `provider "e2b" is unknown, want heaven, boat, instabox or agent37` {
		t.Errorf("%v", err)
	}
	out, err := exec.Command("go", "list", "-deps", "../../cmd/burst").Output()
	if err != nil {
		t.Fatal(err)
	}
	if deps := string(out); strings.Contains(deps, "provider/e2b") || !strings.Contains(deps, "provider/agent37") {
		t.Errorf("the plain build is made of\n%s", deps)
	}
	if hint := fix("e2b", &provider.Fault{Kind: provider.FaultAuth}); hint != "" {
		t.Errorf("a hint for an unknown cloud: %q", hint)
	}
	if _, err := cloudDate(t.Context(), "e2b"); err == nil || !strings.Contains(err.Error(), "no clock") {
		t.Errorf("the clock of an unknown cloud: %v", err)
	}
}

func TestAConfigOfVersionOneStillBuilds(t *testing.T) {
	c := defaults()
	if err := strict([]byte(exampleConfig), &c); err != nil {
		t.Fatal(err)
	}
	keys := secrets{accounts: map[string]fsx.Secret{}}
	for name := range c.Accounts {
		keys.accounts[name] = fsx.NewSecret(providertest.Key)
	}
	if got, err := c.profiles(keys, provider.SizeMedium, "burst/test", buildProvider); err != nil || len(got) != 4 {
		t.Errorf("%d profiles (%v)", len(got), err)
	}

	h := newHost(t, "fake", "e2b")
	if _, err := loadConfig(h.path("config.json"), runsJobs); err != nil {
		t.Errorf("the file itself is fine: %v", err)
	}
	h.clouds["e2b"] = &providertest.Cloud{}
	if code, _, errs := h.run("run", "--repo", h.repo, "--", "true"); code != engine.ExitUsage || !strings.Contains(errs, `provider "e2b" is unknown`) {
		t.Errorf("exit %d\n%s", code, errs)
	}
}
