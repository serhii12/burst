package boxd

import (
	"net/http"
	"strings"
	"testing"

	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func TestMain(m *testing.M) { providertest.Main(m) }

const (
	testKey = "bxd_0123456789abcdefghij"
	testOrg = providertest.ProjectID
)

func testConfig() Config {
	return Config{Account: provider.AccountKey{Provider: name, AccountID: testOrg}, Key: func() string { return testKey }, UserAgent: "burst/test"}
}

func TestConfigIsChecked(t *testing.T) {
	for name, tt := range map[string]struct {
		change func(*Config)
		ok     bool
	}{
		"plain":                   {func(*Config) {}, true},
		"a cluster of one's own":  {func(c *Config) { c.BaseURL = "https://boxd.example.com:8443" }, true},
		"a private address":       {func(c *Config) { c.BaseURL = "https://10.1.2.3" }, true},
		"a region":                {func(c *Config) { c.Region = "fra-2" }, true},
		"some hosts":              {func(c *Config) { c.Egress = []string{"*.npmjs.org", "192.0.2.0/24"} }, true},
		"no network":              {func(c *Config) { c.DenyEgress = true }, true},
		"another cloud":           {func(c *Config) { c.Account.Provider = "boat" }, false},
		"no org":                  {func(c *Config) { c.Account.AccountID = "" }, false},
		"an org with a line":      {func(c *Config) { c.Account.AccountID = "a\nb" }, false},
		"an org that is too long": {func(c *Config) { c.Account.AccountID = strings.Repeat("a", 129) }, false},
		"no key":                  {func(c *Config) { c.Key = nil }, false},
		"plain HTTP":              {func(c *Config) { c.BaseURL = "http://boxd.sh:9443" }, false},
		"a path":                  {func(c *Config) { c.BaseURL = "https://boxd.sh:9443/x" }, false},
		"a user":                  {func(c *Config) { c.BaseURL = "https://a@boxd.sh" }, false},
		"a region in capitals":    {func(c *Config) { c.Region = "FRA" }, false},
		"a region with a slash":   {func(c *Config) { c.Region = "fra/x" }, false},
		"hosts and no network":    {func(c *Config) { c.DenyEgress, c.Egress = true, []string{"a.example"} }, false},
		"the word for no network": {func(c *Config) { c.Egress = []string{"none"} }, false},
		"an empty host":           {func(c *Config) { c.Egress = []string{""} }, false},
		"a host with a line":      {func(c *Config) { c.Egress = []string{"a\r\nb"} }, false},
		"too many hosts":          {func(c *Config) { c.Egress = strings.Split(strings.Repeat("a,", 256)+"a", ",") }, false},
	} {
		c := testConfig()
		c.Transport = http.RoundTripper(nil)
		tt.change(&c)
		if a, err := New(c); (err == nil) != tt.ok || (a != nil) != tt.ok {
			t.Errorf("%s: %v", name, err)
		}
	}
	a, err := New(testConfig())
	if err != nil {
		t.Fatal(err)
	}
	if tr := a.Traits(); tr.Backstop != provider.BackstopHardDelete || tr.MaxTTL.String() != "23h50m0s" || tr.MaxSourceBytes != 512<<20 || tr.RunsAsRoot || tr.AwakeMiB != 0 || tr.Account.AccountID != testOrg {
		t.Errorf("%+v", tr)
	}
}
