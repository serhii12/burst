package boxd

import (
	"errors"
	"fmt"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func TestMain(m *testing.M) { providertest.Main(m) }

const (
	testKey  = "bxd_0123456789abcdefghij"
	testOrg  = providertest.ProjectID
	testPool = "p0123456789abcdef"
	hidden   = "words-of-the-cloud" // may never show up in an error
)

func testConfig() Config {
	return Config{Account: provider.AccountKey{Provider: name, AccountID: testOrg}, Key: func() string { return testKey }, UserAgent: "burst/test"}
}

func sign(t testing.TB, ttl time.Duration) provider.Owner {
	t.Helper()
	o, err := providertest.TestKeyring(t).Sign(provider.Owner{Provider: name, AccountID: testOrg, Pool: testPool, Lease: provider.NewLeaseID(), Expires: time.Now().Add(ttl)})
	if err != nil {
		t.Fatal(err)
	}
	return o
}

func specOf(o provider.Owner) provider.Spec {
	return provider.Spec{Owner: o, Attempt: 1, Size: provider.SizeSmall, TTL: time.Hour}
}

// booted makes a machine that is up, in the home region.
func booted(t testing.TB, a *Adapter) (provider.Owner, provider.Ref) {
	t.Helper()
	o := sign(t, time.Hour)
	obs, err := a.Create(t.Context(), specOf(o))
	if err != nil {
		t.Fatal(err)
	}
	return o, obs.Ref
}

func TestConfigIsChecked(t *testing.T) {
	for name, tt := range map[string]struct {
		change func(*Config)
		ok     bool
	}{
		"plain":                   {func(*Config) {}, true},
		"a cluster of one's own":  {func(c *Config) { c.BaseURL = "https://boxd.example.com:8443" }, true},
		"a region":                {func(c *Config) { c.Region = "fra-2" }, true},
		"some hosts":              {func(c *Config) { c.Egress = []string{"*.npmjs.org", "192.0.2.0/24"} }, true},
		"no network":              {func(c *Config) { c.DenyEgress = true }, true},
		"another cloud":           {func(c *Config) { c.Account.Provider = "boat" }, false},
		"no org":                  {func(c *Config) { c.Account.AccountID = "" }, false},
		"an org with a line":      {func(c *Config) { c.Account.AccountID = "a\nb" }, false},
		"an org that is too long": {func(c *Config) { c.Account.AccountID = strings.Repeat("a", 129) }, false},
		"no key":                  {func(c *Config) { c.Key = nil }, false},
		"plain HTTP":              {func(c *Config) { c.BaseURL = "http://boxd.sh:9443" }, false},
		"a region in capitals":    {func(c *Config) { c.Region = "FRA" }, false},
		"hosts and no network":    {func(c *Config) { c.DenyEgress, c.Egress = true, []string{"a.example"} }, false},
		"the word for no network": {func(c *Config) { c.Egress = []string{"none"} }, false},
		"an empty host":           {func(c *Config) { c.Egress = []string{""} }, false},
		"a host with a line":      {func(c *Config) { c.Egress = []string{"a\r\nb"} }, false},
		"too many hosts":          {func(c *Config) { c.Egress = strings.Split(strings.Repeat("a,", 256)+"a", ",") }, false},
	} {
		c := testConfig()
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

func TestConformance(t *testing.T) {
	for _, h2 := range []bool{false, true} {
		for _, regions := range [][]string{nil, {"fra", "nyc"}} {
			t.Run(fmt.Sprintf("h2=%v/%d regions", h2, len(regions)), func(t *testing.T) {
				t.Parallel()
				c := newCluster(t, regions...)
				c.guests, c.bootPolls, c.headRefusal = true, 1, h2
				wire := c.serve(h2)
				a := c.adapter(func(cfg *Config) {
					cfg.Transport = wire
					if len(regions) > 1 {
						cfg.Region = regions[1]
					}
				})
				providertest.Conformance(t, providertest.Harness{Provider: a, Keys: providertest.TestKeyring(t), Pool: provider.NewPoolID()})
				if len(c.vms) != 0 {
					t.Errorf("%d machines are left", len(c.vms))
				}
			})
		}
	}
}

// TestHTTPErrorsProveNothing: a proxy in front of boxd can say 404 about its own route. That is
// no word of boxd about a machine.
func TestHTTPErrorsProveNothing(t *testing.T) {
	for _, h2 := range []bool{false, true} {
		t.Run(fmt.Sprintf("h2=%v", h2), func(t *testing.T) {
			c := newCluster(t, "fra", "nyc")
			wire := c.serve(h2)
			a := c.adapter(func(cfg *Config) { cfg.Transport = wire })
			if _, err := a.Preflight(t.Context()); err != nil { // the directory is known from here on
				t.Fatal(err)
			}
			providertest.ProvesNothing(t, a, provider.Ref{ID: "fra/vm_1"}, "running", "not_found", func(status int, body string) {
				for _, m := range []method{getVM, destroyVM, createVM} {
					c.over[string(m)] = func(request) *answer { return &answer{status: status, body: body} }
				}
			})
		})
	}
	c := newCluster(t)
	a := c.adapter(nil)
	for status, want := range map[int]struct {
		kind   provider.FaultKind
		effect provider.FaultEffect
	}{
		301: {provider.FaultConfig, provider.EffectRejected}, 404: {provider.FaultConfig, provider.EffectRejected}, 401: {provider.FaultAuth, provider.EffectRejected},
		403: {provider.FaultAuth, provider.EffectRejected}, 429: {provider.FaultRateLimited, provider.EffectRejected}, 408: {provider.FaultRetryable, provider.EffectUncertain}, 500: {provider.FaultRetryable, provider.EffectUncertain},
	} {
		c.over["ListOrgs"] = func(request) *answer {
			return &answer{status: status, body: hidden, header: http.Header{"Retry-After": {"60"}, "Grpc-Status": {"5"}}}
		}
		_, err := a.Preflight(t.Context())
		if f := provider.AsFault(err); f == nil || f.Kind != want.kind || f.Effect != want.effect || f.Status != status || f.RetryAfter != time.Minute || strings.Contains(err.Error(), hidden) {
			t.Errorf("preflight, HTTP %d: %+v", status, f)
		}
	}
}

// badReplies are bodies next to HTTP 200 that no request may take for an answer.
func badReplies(c *cluster) map[string]*answer {
	gone, done := c.refuse(5, hidden, "").body, c.good("DestroyVmResponse", node{}).body
	out := map[string]*answer{
		"nothing": {}, "HTML": {body: "<html>not found</html>", header: http.Header{"Content-Type": {"text/html"}}}, "a good status in the headers": {header: http.Header{"Grpc-Status": {"0"}}},
		"gone in the headers, then bytes": {header: http.Header{"Grpc-Status": {"5"}}, body: done}, "gone after a message": {body: framed(0, "") + gone}, "gone twice": {body: gone + gone},
		"done, then gone": {body: done + gone}, "done without a message": {body: framed(0x80, goodEnd)}, "two statuses": {body: framed(0x80, "grpc-status:5\r\ngrpc-status:0\r\n")},
		"status 05": {body: framed(0x80, "grpc-status:05\r\n")}, "status 17": {body: framed(0x80, "grpc-status:17\r\n")}, "compressed": {body: framed(1, "") + framed(0x80, goodEnd)},
		"compressed trailer": {body: framed(0x81, "grpc-status:5\r\n")}, "4 GiB": {body: "\x00\xff\xff\xff\xff"}, "a broken message": {body: framed(0, "\x0a\x05x") + framed(0x80, goodEnd)},
		"a cut after gone": {body: gone, cut: true}, "a torn end after gone": {body: gone, torn: true}, "a cut after done": {body: done, cut: true}, "HTTP 201": {status: 201, body: done}, "HTTP 204 and gone": {status: 204, header: http.Header{"Grpc-Status": {"5"}}},
	}
	for i := range len(gone) {
		out[fmt.Sprintf("gone, cut at %d", i)] = &answer{body: gone[:i]}
	}
	for i := range len(done) {
		out[fmt.Sprintf("done, cut at %d", i)] = &answer{body: done[:i], cut: i%2 == 0}
	}
	return out
}

func TestBrokenRepliesProveNothing(t *testing.T) {
	c := newCluster(t, "fra", "nyc")
	a := c.adapter(nil)
	o, ref := booted(t, a)
	for name, bad := range badReplies(c) {
		synctest.Test(t, func(t *testing.T) {
			for _, m := range []method{getVM, destroyVM, createVM} {
				c.over[string(m)] = func(request) *answer { return bad }
			}
			check := func(what string, obs provider.Observation, err error) {
				f := provider.AsFault(err)
				providertest.ProvesDeletion(t, what+", "+name, false, 0, obs, err)
				if f == nil || f.Kind != provider.FaultRetryable || f.Status < 200 || f.Status > 204 || f.Code != "bad_reply" || strings.Contains(f.Error(), hidden) {
					t.Errorf("%s, %s: %+v", what, name, f)
				}
			}
			obs, err := a.Inspect(t.Context(), ref)
			check("inspect", obs, err)
			obs, err = a.Inspect(t.Context(), provider.Ref{ID: ref.ID, DeleteOp: destroyed})
			check("inspect of a deletion", obs, err)
			obs, err = a.Delete(t.Context(), ref, "k")
			check("delete", obs, err)
			obs, err = a.Create(t.Context(), specOf(o))
			check("create", obs, err)
			if obs.Ref.ID != "" {
				t.Errorf("create, %s: names %q", name, obs.Ref.ID)
			}
		})
	}
	// A deletion that says more than nothing isn't one that burst understands.
	c.over = map[string]func(request) *answer{"DestroyVm": func(request) *answer { return &answer{body: framed(0, "\x08\x01") + framed(0x80, goodEnd)} }}
	synctest.Test(t, func(t *testing.T) {
		obs, err := a.Delete(t.Context(), ref, "k")
		providertest.ProvesDeletion(t, "a new field", false, 0, obs, err)
	})
}

func TestFaultTable(t *testing.T) {
	const (
		config, gone, auth, terminal, inactive, capacity, limited, retry = provider.FaultConfig, provider.FaultGone, provider.FaultAuth, provider.FaultTerminal, provider.FaultInactive, provider.FaultCapacity, provider.FaultRateLimited, provider.FaultRetryable

		no, maybe = provider.EffectRejected, provider.EffectUncertain
	)
	type want struct {
		kind   provider.FaultKind
		effect provider.FaultEffect
		status int
	}
	account, machines := []method{listOrgs, listVars, listRegions, getSizes, getLimit, getProxyAuth, listVMs}, []method{getVM, destroyVM, execute, readFile, writeFile}
	all := slices.Concat(account, []method{createVM}, machines)
	for _, tt := range []struct {
		code    int
		reason  string
		message string
		methods []method
		want
	}{
		{1, "", "", all, want{retry, maybe, 500}},
		{3, "", "", all, want{config, no, 400}},
		{3, "invalid_path", "", []method{readFile, writeFile}, want{terminal, no, 400}},
		{3, "invalid_path", "", []method{createVM, execute}, want{config, no, 400}},
		{4, "", "", all, want{retry, maybe, 504}},
		{5, "", "", machines, want{gone, no, 404}},
		{5, "", "", append(account, createVM), want{config, no, 404}},
		{5, "not_found", "", []method{readFile, writeFile}, want{terminal, no, 404}},
		{5, "not_found", "", []method{getVM, execute}, want{gone, no, 404}},
		{6, "", "", all, want{terminal, no, 409}},
		{7, "", "", []method{listOrgs, listRegions, getSizes, getLimit, getProxyAuth, listVMs, createVM}, want{auth, no, 403}},
		{7, "", "", []method{listVars}, want{config, no, 403}},
		{7, "", "", machines, want{terminal, maybe, 403}},
		{7, "permission_denied", "", []method{readFile, writeFile}, want{terminal, no, 403}},
		{8, "", "", []method{createVM}, want{capacity, no, 429}},
		{8, "", "", append(account, machines...), want{limited, no, 429}},
		{8, "no_space", "", []method{writeFile}, want{terminal, no, 429}},
		{9, "", "", []method{execute, readFile, writeFile}, want{inactive, no, 400}},
		{9, "", "", []method{createVM, listVMs, getVM}, want{config, no, 400}},
		{9, "", "", []method{destroyVM}, want{terminal, maybe, 400}},
		{9, "is_a_directory", "", []method{readFile, writeFile}, want{terminal, no, 400}},
		{9, "agent_outdated", "", []method{execute, readFile, writeFile}, want{config, no, 400}},
		{11, "", "", all, want{terminal, no, 400}},
		{12, "", "", all, want{config, no, 501}},
		{13, "io_error", "", []method{writeFile}, want{retry, maybe, 500}},
		{14, "", "", all, want{retry, maybe, 503}},
		{16, "", "", all, want{auth, no, 401}},
		{16, "", "invalid token: InvalidToken", all, want{config, no, 401}},
		{16, "", "API keys are accepted over TLS only: use https://", all, want{config, no, 401}},
		{16, "", "no invalid token here", all, want{auth, no, 401}},
	} {
		for _, m := range tt.methods {
			f := m.fault(trailer{code: tt.code, reason: tt.reason, message: tt.message, wait: "7"}, time.Now())
			if got := (want{f.Kind, f.Effect, f.Status}); got != tt.want || f.RetryAfter != 7*time.Second || f.Code == "" {
				t.Errorf("status %d %q about %s: %+v", tt.code, tt.reason, m, f)
			}
			if outage := f.Kind == retry || f.Kind == limited; f.Outage() != outage {
				t.Errorf("status %d about %s: outage %v", tt.code, m, f.Outage())
			}
			if tt.message != "" && strings.Contains(f.Error(), tt.message) {
				t.Errorf("shows the words of the cloud: %v", f)
			}
		}
	}
	if f := createVM.fault(trailer{code: 3, reason: "\x1b[2J evil/\u202ereason"}, time.Now()); f.Code != "2Jevilreason" {
		t.Errorf("a hostile reason: %q", f.Code)
	}
}

func TestKeyIsCheckedAtHome(t *testing.T) {
	c := newCluster(t)
	for _, key := range []string{"", "bxd_", "bxd_short", "bxdm_0123456789abcdefghij", "bxds_0123456789abcdefghij", "eyJhbGciOiJIUzI1NiJ9.e30.x", testKey + "\n", testKey + "\r\nX-Evil: 1", "bxd_0123456789 abcdefghij", testKey + "\x00", " " + testKey, testKey + "é"} {
		a := c.adapter(func(cfg *Config) { cfg.Key = func() string { return key } })
		_, err := a.Preflight(t.Context())
		if f := provider.AsFault(err); f == nil || f.Kind != provider.FaultConfig || f.Effect != provider.EffectRejected || len(key) > len(keyPrefix) && strings.Contains(f.Error(), key) {
			t.Errorf("key %q: %v", key, err)
		}
	}
	if got := c.calls(); len(got) != 0 {
		t.Errorf("%d requests left with a bad key", len(got))
	}
}

func TestPreflightGate(t *testing.T) {
	const org, both = testOrg, "ListOrgs ListVars ListVars ListVars ListVars GetOrgProxyAuthDefault ListRegions GetOrgMachineDefaults GetOrgMachineLimit"
	secret := []node{{"name": "TOKEN", "value": hidden}}
	limits := func(now, most int) func(*cluster) {
		return func(c *cluster) {
			c.over["GetOrgMachineLimit"] = func(request) *answer {
				return c.good("GetOrgMachineLimitResponse", node{"org_id": org, "max_vms": most, "vm_count": now})
			}
		}
	}
	refuses := func(m string, code int) func(*cluster) {
		return func(c *cluster) { c.over[m] = func(request) *answer { return c.refuse(code, hidden, "") } }
	}
	sizes := func(granted ...node) func(*cluster) {
		return func(c *cluster) {
			c.over["GetOrgMachineDefaults"] = func(request) *answer {
				return c.good("GetOrgMachineDefaultsResponse", node{"ceiling_vcpu": 4, "ceiling_memory_bytes": 16 << 30, "granted_sizes": granted})
			}
		}
	}
	none := func(*cluster) {}
	for name, tt := range map[string]struct {
		cloud  func(*cluster)
		config func(*Config)
		code   string // of the fault
		kind   provider.FaultKind
		ok     bool
		paid   bool
		warns  int
		last   string // the last call
	}{
		"good":                        {cloud: none, ok: true, paid: true, warns: 1, last: "GetOrgMachineLimit"},
		"full":                        {cloud: limits(3, 3), ok: true, paid: true, warns: 2, last: "GetOrgMachineLimit"},
		"a small plan":                {cloud: limits(0, 2), ok: true, warns: 1, last: "GetOrgMachineLimit"},
		"another org":                 {cloud: none, config: func(c *Config) { c.Account.AccountID = "nobody" }, kind: provider.FaultConfig, last: "ListOrgs"},
		"the name of an org":          {cloud: none, config: func(c *Config) { c.Account.AccountID = "burst-ci" }, kind: provider.FaultConfig, last: "ListOrgs"},
		"a variable of the org":       {cloud: func(c *cluster) { c.vars["burst-ci/env"] = secret }, kind: provider.FaultConfig, code: "ambient_vars", last: "ListVars"},
		"a secret of the org":         {cloud: func(c *cluster) { c.vars["burst-ci/secret"] = secret }, kind: provider.FaultConfig, code: "ambient_vars", last: "ListVars"},
		"a variable of the person":    {cloud: func(c *cluster) { c.vars["/env"] = secret }, kind: provider.FaultConfig, code: "ambient_vars", last: "ListVars"},
		"a secret of the person":      {cloud: func(c *cluster) { c.vars["/secret"] = []node{{}} }, kind: provider.FaultConfig, code: "ambient_vars", last: "ListVars"},
		"variables that nobody shows": {cloud: refuses("ListVars", 7), kind: provider.FaultConfig, code: "permission_denied", last: "ListVars"},
		"variables after an outage":   {cloud: refuses("ListVars", 14), kind: provider.FaultRetryable, code: "unavailable", last: "ListVars"},
		"a new kind of variables": {cloud: func(c *cluster) {
			c.over["ListVars"] = func(request) *answer { return &answer{body: framed(0, "\x12\x00") + framed(0x80, goodEnd)} }
		}, kind: provider.FaultRetryable, code: "bad_reply", last: "ListVars"},
		"a revoked key":            {cloud: refuses("ListOrgs", 16), kind: provider.FaultAuth, code: "unauthenticated", last: "ListOrgs"},
		"the other region":         {cloud: none, config: func(c *Config) { c.Region = "nyc" }, ok: true, paid: true, warns: 1, last: "GetOrgMachineLimit"},
		"an unknown region":        {cloud: none, config: func(c *Config) { c.Region = "sfo" }, kind: provider.FaultConfig, last: "ListRegions"},
		"a size that fits":         {cloud: sizes(), config: func(c *Config) { c.Size = provider.SizeMedium }, ok: true, paid: true, warns: 1, last: "GetOrgMachineLimit"},
		"a size above the ceiling": {cloud: sizes(), config: func(c *Config) { c.Size = provider.SizeLarge }, kind: provider.FaultConfig, last: "GetOrgMachineDefaults"},
		"a size that was granted":  {cloud: sizes(node{"vcpu": 8, "memory_bytes": 32 << 30}), config: func(c *Config) { c.Size = provider.SizeLarge }, ok: true, paid: true, warns: 1, last: "GetOrgMachineLimit"},
		"another size that was":    {cloud: sizes(node{"vcpu": 8, "memory_bytes": 64 << 30}), config: func(c *Config) { c.Size = provider.SizeLarge }, kind: provider.FaultConfig, last: "GetOrgMachineDefaults"},
		"the limit of another org": {cloud: func(c *cluster) {
			c.over["GetOrgMachineLimit"] = func(request) *answer { return c.good("GetOrgMachineLimitResponse", node{"org_id": "x", "max_vms": 9}) }
		}, kind: provider.FaultConfig, code: "wrong_org", last: "GetOrgMachineLimit"},
		"a directory of another org": {cloud: func(c *cluster) {
			c.over["ListRegions"] = func(request) *answer { return c.good("ListRegionsResponse", node{"org_id": "x"}) }
		}, kind: provider.FaultConfig, code: "wrong_org", last: "ListRegions"},
		"a cluster older than regions": {cloud: refuses("ListRegions", 12), ok: true, paid: true, warns: 1, last: "GetOrgMachineLimit"},
	} {
		c := newCluster(t, "fra", "nyc")
		tt.cloud(c)
		a := c.adapter(tt.config)
		synctest.Test(t, func(t *testing.T) {
			info, err := a.Preflight(t.Context())
			calls := c.calls()
			if (err == nil) != tt.ok || len(calls) == 0 || calls[len(calls)-1].method != tt.last || info.Account != a.c.Account {
				t.Fatalf("%s: %+v %v after %d calls", name, info, err, len(calls))
			}
			if a.noVars.Load() != tt.ok {
				t.Errorf("%s: remembers no variables: %v", name, a.noVars.Load())
			}
			if err != nil {
				if f := provider.AsFault(err); f.Kind != tt.kind || f.Code != tt.code || f.Provider != "boxd" || f.Op != "preflight" || strings.Contains(f.Error(), hidden) || strings.Contains(f.Error(), "TOKEN") {
					t.Errorf("%s: %+v", name, f)
				}
				return
			}
			var order, vars []string
			for _, r := range calls {
				order = append(order, r.method)
				if r.method == "ListVars" {
					vars = append(vars, fmt.Sprint(r.in["org"], "/", r.in["kind"]))
				}
			}
			if strings.Join(order, " ") != both || !slices.Equal(vars, []string{"burst-ci/env", "burst-ci/secret", "<nil>/env", "<nil>/secret"}) {
				t.Errorf("%s: asked %v, vars %v", name, order, vars)
			}
			if info.PaidPlan != tt.paid || len(info.Warnings) != tt.warns || len(info.Balance) != 1 || info.VerifiedID != org || !strings.Contains(info.Warnings[tt.warns-1], "experimental") {
				t.Errorf("%s: %+v", name, info)
			}
			if at := calls[len(calls)-1].host; tt.config != nil && a.c.Region == "nyc" && at != "nyc."+simHost {
				t.Errorf("%s: the limit came from %s", name, at)
			}
		})
	}
}

// TestAnOpenWebAddressGetsNoMachine: each machine has a public address, whatever its egress and isolation
// say. Only a clear yes about the sign-in there lets a create out.
func TestAnOpenWebAddressGetsNoMachine(t *testing.T) {
	raw := func(hex string) func(*cluster) *answer {
		return func(c *cluster) *answer {
			return &answer{body: framed(0, string(unhex(c.t, hex))) + framed(0x80, goodEnd)}
		}
	}
	refuse := func(code int) func(*cluster) *answer {
		return func(c *cluster) *answer { return c.refuse(code, hidden, "") }
	}
	for name, tt := range map[string]struct {
		reply func(*cluster) *answer
		code  string
		kind  provider.FaultKind
	}{
		"on":                 {nil, "", 0},
		"off":                {func(c *cluster) *answer { return c.good("GetOrgProxyAuthDefaultResponse", node{}) }, "proxy_auth_off", provider.FaultConfig},
		"off, and said so":   {raw("0800"), "proxy_auth_off", provider.FaultConfig},
		"on and off":         {raw("08010800"), "bad_reply", provider.FaultRetryable},
		"neither":            {raw("0802"), "bad_reply", provider.FaultRetryable},
		"on, as a text":      {raw("0a0131"), "bad_reply", provider.FaultRetryable},
		"on, and a new rule": {raw("08011001"), "bad_reply", provider.FaultRetryable},
		"no message":         {func(*cluster) *answer { return &answer{body: framed(0x80, goodEnd)} }, "bad_reply", provider.FaultRetryable},
		"an older cluster":   {refuse(12), "unimplemented", provider.FaultConfig},
		"another org":        {refuse(7), "permission_denied", provider.FaultAuth},
		"no such org":        {refuse(5), "not_found", provider.FaultConfig},
		"an outage":          {refuse(14), "unavailable", provider.FaultRetryable},
	} {
		for profile, config := range map[string]func(*Config){"strict": nil, "agent": agentConfig} {
			t.Run(name+"/"+profile, func(t *testing.T) {
				t.Parallel()
				c := newCluster(t)
				if config != nil {
					c = agentCluster(t)
				}
				a := c.adapter(config)
				if _, err := a.Preflight(t.Context()); err != nil {
					t.Fatal(err)
				}
				if tt.reply != nil { // an admin can turn it off in the middle of a wave
					c.over["GetOrgProxyAuthDefault"] = func(request) *answer { return tt.reply(c) }
				}
				_, create := a.Create(t.Context(), provider.Spec{Owner: sign(t, time.Hour), Attempt: 1, Size: provider.SizeSmall, TTL: time.Hour})
				_, preflight := a.Preflight(t.Context())
				made := len(c.calls("CreateVm"))
				if tt.code == "" {
					if create != nil || preflight != nil || made != 1 {
						t.Errorf("%v, %v, %d creates", create, preflight, made)
					}
					return
				}
				for op, err := range map[string]error{"create": create, "preflight": preflight} {
					f := provider.AsFault(err)
					if f == nil || f.Kind != tt.kind || f.Code != tt.code || f.Op != op || strings.Contains(f.Error(), hidden) || op == "create" && f.Effect != provider.EffectRejected {
						t.Errorf("%s: %+v", op, f)
					}
					if tt.code == "proxy_auth_off" && !strings.Contains(f.Error(), "boxd manage defaults set proxy-auth on") {
						t.Errorf("%s names no way out: %v", op, f)
					}
				}
				if made != 0 {
					t.Errorf("%d creates left", made)
				}
			})
		}
	}
}

func TestCreateRequest(t *testing.T) {
	for name, tt := range map[string]struct {
		change func(*Config)
		size   provider.Size
		ttl    time.Duration
		egress []string
		text   string
		after  uint64
		host   string
	}{
		"open network":   {nil, provider.SizeSmall, time.Hour, nil, "2x8", 3900, "fra." + simHost},
		"no network":     {func(c *Config) { c.DenyEgress = true }, provider.SizeMedium, 45 * time.Minute, []string{"none"}, "4x16", 3000, "fra." + simHost},
		"some hosts":     {func(c *Config) { c.Egress, c.Region = []string{"b.example", "a.example"}, "nyc" }, provider.SizeLarge, 23*time.Hour + 50*time.Minute, []string{"b.example", "a.example"}, "8x32", 86100, "nyc." + simHost},
		"half a second":  {nil, provider.SizeSmall, time.Hour + 500*time.Millisecond, nil, "2x8", 3901, "fra." + simHost},
		"a region apart": {func(c *Config) { c.Region = "fra" }, provider.SizeSmall, time.Hour, nil, "2x8", 3900, "fra." + simHost},
	} {
		c := newCluster(t, "fra", "nyc")
		a := c.adapter(tt.change)
		o := sign(t, tt.ttl)
		obs, err := a.Create(t.Context(), provider.Spec{Owner: o, Attempt: 1, Size: tt.size, TTL: tt.ttl})
		region := strings.TrimSuffix(tt.host, "."+simHost)
		if err != nil || obs.Phase != provider.PhasePending || obs.Ref != (provider.Ref{ID: region + "/vm_" + region + "-1"}) || obs.Owner != (provider.Owner{}) {
			t.Errorf("%s: %+v %v", name, obs, err)
		}
		sent := c.calls("CreateVm")
		spec := node{"version": uint64(1), "size": tt.text, "labels": o.Labels(), "isolated": true}
		if tt.egress != nil {
			spec["egress"] = tt.egress
		}
		want := node{
			"name": o.Name(), "org": testOrg, "shared": true, "os": "linux", "delete_after_secs": tt.after, "spec": spec,
			"config": node{"srf": node{"auto_suspend_timeout_secs": uint64(0)}, "network": node{"ssh": false}, "idle_ignore_outbound": false},
		}
		if len(sent) != 1 || sent[0].host != tt.host || !reflect.DeepEqual(sent[0].in, want) {
			t.Errorf("%s: sent %+v\nwant %+v", name, sent, want)
		}
	}
	c := newCluster(t)
	a, o := c.adapter(nil), sign(t, time.Hour)
	other := o
	other.AccountID = "x"
	for name, s := range map[string]provider.Spec{
		"no size": {Owner: o, TTL: time.Hour}, "no TTL": {Owner: o, Size: provider.SizeSmall}, "a long TTL": {Owner: o, Size: provider.SizeSmall, TTL: 24 * time.Hour},
		"no owner": {Size: provider.SizeSmall, TTL: time.Hour}, "the owner of another org": {Owner: other, Size: provider.SizeSmall, TTL: time.Hour},
	} {
		if _, err := a.Create(t.Context(), s); provider.AsFault(err) == nil || provider.AsFault(err).Effect != provider.EffectRejected || len(c.calls()) != 0 {
			t.Errorf("%s: %v after %d calls", name, err, len(c.calls()))
		}
	}
}

// TestCreateIsNeverResent breaks the create in every way that would tempt a client to retry.
func TestCreateIsNeverResent(t *testing.T) {
	for _, h2 := range []bool{false, true} {
		for name, tt := range map[string]struct {
			reply  func(c *cluster) *answer
			effect provider.FaultEffect
		}{
			"the connection breaks":      {func(*cluster) *answer { return &answer{lost: true} }, provider.EffectUncertain},
			"the reply breaks off":       {func(c *cluster) *answer { return &answer{body: framed(0, ""), cut: true} }, provider.EffectUncertain},
			"unavailable":                {func(c *cluster) *answer { return c.refuse(14, "", "") }, provider.EffectUncertain},
			"HTTP 503":                   {func(*cluster) *answer { return &answer{status: 503} }, provider.EffectUncertain},
			"HTTP 409 from a proxy":      {func(*cluster) *answer { return &answer{status: 409} }, provider.EffectUncertain},
			"HTTP 429 with a short wait": {func(*cluster) *answer { return &answer{status: 429, header: http.Header{"Retry-After": {"1"}}} }, provider.EffectRejected},
			"no room":                    {func(c *cluster) *answer { return c.refuse(8, "", "") }, provider.EffectRejected},
			"another name":               {func(c *cluster) *answer { return c.good("CreateVmResponse", node{"vm_id": "v", "name": "x"}) }, provider.EffectUncertain},
			"no ID":                      {func(c *cluster) *answer { return c.good("CreateVmResponse", node{}) }, provider.EffectUncertain},
		} {
			c := newCluster(t)
			wire := c.serve(h2)
			a := c.adapter(func(cfg *Config) { cfg.Transport = wire })
			if _, err := a.Preflight(t.Context()); err != nil { // so there is a connection to reuse
				t.Fatal(err)
			}
			c.over["CreateVm"] = func(request) *answer { return tt.reply(c) }
			obs, err := a.Create(t.Context(), specOf(sign(t, time.Hour)))
			if f := provider.AsFault(err); f == nil || f.Effect != tt.effect || obs.Ref.ID != "" || len(c.calls("CreateVm")) != 1 || len(c.calls("GetVm")) != 0 {
				t.Errorf("h2=%v, %s: %d creates, %+v %v", h2, name, len(c.calls("CreateVm")), obs, err)
			}
		}
	}
	// A reply that names a machine must be right about it in both places.
	for name, change := range map[string]func(node){
		"the ID": func(m node) { m["vm_id"] = "vm_other" }, "the region": func(m node) { m["region"] = "nyc" },
	} {
		c := newCluster(t, "fra", "nyc")
		c.change = change
		if obs, err := c.adapter(nil).Create(t.Context(), specOf(sign(t, time.Hour))); provider.AsFault(err) == nil || provider.AsFault(err).Effect != provider.EffectUncertain || obs.Ref.ID != "" {
			t.Errorf("%s of the machine differs: %+v %v", name, obs, err)
		}
	}
	// Nothing was created when even the question about the regions failed.
	c := newCluster(t)
	c.over["ListRegions"] = func(request) *answer { return c.refuse(13, "", "") }
	synctest.Test(t, func(t *testing.T) {
		_, err := c.adapter(nil).Create(t.Context(), specOf(sign(t, time.Hour)))
		if f := provider.AsFault(err); f == nil || f.Effect != provider.EffectRejected || f.Kind != provider.FaultRetryable || len(c.calls("CreateVm")) != 0 {
			t.Errorf("%+v", f)
		}
	})
}

func edit(key string, value any) func(node) { return func(m node) { m[key] = value } }

// bornWith edits the spec that a machine was created with.
func bornWith(key string, value any) func(node) {
	return func(m node) {
		born, _ := m["created_spec"].(node)
		born = maps.Clone(born)
		born[key] = value
		m["created_spec"] = born
	}
}

// foreign are the edits that make a machine lose its owner, although it keeps all its labels.
func foreign() map[string]func(node) {
	relabel := func(m node, key, value string) map[string]string {
		labels, _ := m["labels"].(map[string]string)
		labels = maps.Clone(labels)
		labels[key] = value
		return labels
	}
	return map[string]func(node){
		"another org": edit("org_id", "x"), "a private machine": edit("org_id", ""), "another payer": edit("billing_org_id", "x"), "a fork": edit("source_info", node{"kind": "fork", "id": "vm_0"}),
		"an empty source": edit("source_info", node{}), "no birth": func(m node) { delete(m, "created_spec") }, "born without labels": bornWith("labels", map[string]string{}),
		"labels that were edited": func(m node) { m["labels"] = relabel(m, provider.LabelLease, provider.NewLeaseID()) },
		"a new expiry":            func(m node) { m["labels"] = relabel(m, provider.LabelExpires, "4102444800") },
		"no labels any more":      func(m node) { delete(m, "labels") },
		"born with others":        func(m node) { bornWith("labels", relabel(m, provider.LabelSig, strings.Repeat("A", 43)))(m) },
	}
}

// TestNameIsTheIdempotencyKey: a create whose name is taken may be our own from before. Only a
// machine that was born as ours is taken over.
func TestNameIsTheIdempotencyKey(t *testing.T) {
	type result struct {
		change func(node)
		look   func(c *cluster) *answer
		ok     bool
		effect provider.FaultEffect
		code   string
	}
	cases := map[string]result{
		"ours": {ok: true},
		"ours with one more label": {change: func(m node) {
			l, _ := m["labels"].(map[string]string)
			l = maps.Clone(l)
			l["team"] = "x"
			m["labels"] = l
		}, ok: true},
		"ours, born with one more": {change: func(m node) {
			l, _ := m["labels"].(map[string]string)
			l = maps.Clone(l)
			l["team"] = "x"
			bornWith("labels", l)(m)
		}, code: "name_taken"},
		"ours in another size":      {change: bornWith("size", "4x16"), code: "name_taken"},
		"the look fails":            {look: func(c *cluster) *answer { return c.refuse(13, hidden, "") }, code: "name_taken"},
		"the look finds nothing":    {look: func(c *cluster) *answer { return c.refuse(5, hidden, "") }, code: "name_taken"},
		"a machine without an ID":   {change: edit("vm_id", ""), code: "bad_reply"},
		"a machine of another name": {change: edit("name", "b-x"), code: "bad_reply"},
		"in another region":         {change: edit("region", "nyc"), code: "bad_reply"},
	}
	for name, change := range foreign() {
		cases[name] = result{change: change, effect: provider.EffectRejected, code: "name_taken"}
	}
	for name, tt := range cases {
		c := newCluster(t, "fra", "nyc")
		a := c.adapter(nil)
		o, ref := booted(t, a)
		c.change = tt.change
		if tt.look != nil {
			c.over["GetVm"] = func(request) *answer { return tt.look(c) }
		}
		c.forget()
		synctest.Test(t, func(t *testing.T) {
			obs, err := a.Create(t.Context(), specOf(o))
			asked := c.calls("GetVm")
			if len(c.calls("CreateVm")) != 1 || len(asked) == 0 || asked[0].in["vm_id"] != o.Name() || asked[0].host != "fra."+simHost {
				t.Errorf("%s: %+v", name, c.calls())
			}
			if tt.ok {
				if err != nil || obs.Ref.ID != ref.ID || obs.Phase != provider.PhasePending {
					t.Errorf("%s: %+v %v", name, obs, err)
				}
				return
			}
			if f := provider.AsFault(err); f == nil || f.Kind != provider.FaultRetryable || f.Effect != tt.effect || f.Code != tt.code || f.Status == 0 || obs.Ref.ID != "" || strings.Contains(f.Error(), hidden) {
				t.Errorf("%s: %+v %+v", name, obs, f)
			}
		})
	}
	// A cancel between the two requests leaves the first one open.
	c := newCluster(t)
	a := c.adapter(nil)
	o, _ := booted(t, a)
	stop := false
	c.over["CreateVm"] = func(request) *answer { stop = true; return nil }
	_, err := a.Create(provider.WithHalt(t.Context(), func() error {
		if stop {
			return errors.New("canceled")
		}
		return nil
	}), specOf(o))
	if f := provider.AsFault(err); f == nil || f.Kind != provider.FaultCanceled || f.Effect != provider.EffectUncertain || f.Status != http.StatusConflict || f.Outage() {
		t.Errorf("a cancel in between: %+v", f)
	}
	// Live boxd returns FAILED_PRECONDITION on duplicate names; adopt ours and preserve real errors when absent.
	c2 := newCluster(t, "fra", "nyc")
	a2 := c2.adapter(nil)
	o2, ref2 := booted(t, a2)
	c2.over["CreateVm"] = func(request) *answer { return c2.refuse(9, "name already in use", "") }
	if obs, err := a2.Create(t.Context(), specOf(o2)); err != nil || obs.Ref.ID != ref2.ID || obs.Phase != provider.PhasePending {
		t.Errorf("failed_precondition replay: %+v %v", obs, err)
	}
	c2.over["GetVm"] = func(request) *answer { return c2.refuse(5, "not found", "") }
	if _, err := a2.Create(t.Context(), specOf(o2)); provider.AsFault(err) == nil || provider.AsFault(err).Kind != provider.FaultConfig || provider.AsFault(err).Code != "failed_precondition" {
		t.Errorf("failed_precondition absent: %v", err)
	}
}

func TestInspect(t *testing.T) {
	c := newCluster(t, "fra", "nyc")
	c.bootPolls = 1
	a := c.adapter(nil)
	o, ref := booted(t, a)
	if obs, err := a.Inspect(t.Context(), ref); err != nil || obs.Phase != provider.PhasePending || obs.Owner != o {
		t.Errorf("a new machine: %+v %v", obs, err)
	}
	obs, err := a.Inspect(t.Context(), ref)
	if err != nil || obs.Phase != provider.PhaseReady || obs.Owner != o || obs.Ref.ID != ref.ID || obs.Ref.WorkDir != "/home/boxd/burst" || time.Since(obs.Created).Abs() > time.Minute || obs.Cutoff.Sub(o.Expires).Abs() > 6*time.Minute {
		t.Errorf("a machine that is up: %+v %v", obs, err)
	}
	for status, want := range map[string]provider.Phase{
		"pending": provider.PhasePending, "starting": provider.PhasePending, "migrating": provider.PhasePending, "suspended": provider.PhaseInactive, "hibernated": provider.PhaseInactive, "stopped": provider.PhaseInactive,
		"failed": provider.PhaseFailed, "destroyed": provider.PhaseUnknown, "": provider.PhaseUnknown, "RUNNING": provider.PhaseUnknown,
	} {
		c.change = func(m node) { m["status"], m["failure_reason"] = status, "the create failed: no \x1b[2J node" }
		obs, err := a.Inspect(t.Context(), ref)
		if err != nil || obs.Phase != want || obs.Owner != o || strings.ContainsAny(obs.Reason, "\x1b [") || (status == "failed") != strings.HasPrefix(obs.Reason, "thecreatefailed") {
			t.Errorf("status %q: %+v %v", status, obs, err)
		}
	}
	for name, change := range foreign() {
		c.change = change
		if obs, _ := a.Inspect(t.Context(), ref); obs.Owner != (provider.Owner{}) || obs.Ref.ID != ref.ID {
			t.Errorf("%s: %+v", name, obs)
		}
	}
	// The document of the vendor says that no reply has this status, so it proves no deletion.
	for org, trusted := range map[string]bool{testOrg: true, "other": false, "": false} {
		for _, status := range []string{"destroyed", "running"} {
			c.change = func(m node) { m["org_id"], m["status"] = org, status }
			for _, r := range []provider.Ref{ref, {ID: ref.ID, DeleteOp: destroyed}} {
				obs, err := a.Inspect(t.Context(), r)
				if f := provider.AsFault(err); (f == nil) != trusted || obs.Phase == provider.PhaseGone || !trusted && (f.Code != "wrong_org" || f.Status != 200 || f.Effect != provider.EffectUncertain || obs.Phase != provider.PhaseUnknown || obs.Owner != (provider.Owner{})) {
					t.Errorf("%s in the org %q: %+v %+v", status, org, obs, f)
				}
			}
			if rows, err := rowsOf(t, a); err != nil || len(rows) != 1 || rows[0].Phase == provider.PhaseGone {
				t.Errorf("%s in the org %q: listed as %+v %v", status, org, rows, err)
			}
		}
	}
	if got := c.calls("Exec", "ListVars"); len(got) != 0 {
		t.Errorf("inspect asked for %+v", got)
	}
}

func TestReadyChecks(t *testing.T) {
	const isolation, config = provider.FaultIsolation, provider.FaultConfig
	spec := func(key string, value any) func(node) {
		return func(m node) {
			s, _ := m["spec"].(node)
			s = maps.Clone(s)
			s[key] = value
			m["spec"] = s
		}
	}
	at := func(d time.Duration) func(node) {
		return func(m node) { m["delete_at_ms"] = time.Now().Add(d).UnixMilli() }
	}
	hosts := func(c *Config) { c.Egress = []string{"a.example", "b.example"} }
	closed := func(c *Config) { c.DenyEgress = true }
	small := func(c *Config) { c.Size = provider.SizeSmall }
	for name, tt := range map[string]struct {
		config func(*Config)
		change func(node)
		code   string // empty for a machine that is fit
		kind   provider.FaultKind
	}{
		"fit":                           {},
		"fit and closed":                {config: closed},
		"fit with some hosts":           {config: hosts, change: edit("egress_allow", []string{"b.example", "a.example"})},
		"fit in the right size":         {config: small},
		"an older cluster without OS":   {change: edit("os", "")},
		"a late hibernation":            {change: edit("auto_hibernate_timeout_secs", 2*3600)},
		"deleted a bit later":           {change: at(79 * time.Minute)},
		"not isolated":                  {change: edit("isolated", false), code: "not_isolated", kind: isolation},
		"SSH is on":                     {change: edit("ssh_disabled", false), code: "ssh_open", kind: isolation},
		"in a network":                  {change: edit("networks", []string{"default"}), code: "unexpected_network", kind: isolation},
		"closed by itself":              {change: edit("egress_allow", []string{"none"}), code: "egress_differs", kind: isolation},
		"open against the profile":      {config: closed, change: edit("egress_allow", []string{}), code: "egress_differs", kind: isolation},
		"one host more":                 {config: hosts, change: edit("egress_allow", []string{"a.example", "b.example", "c.example"}), code: "egress_differs", kind: isolation},
		"one host less":                 {config: hosts, change: edit("egress_allow", []string{"a.example"}), code: "egress_differs", kind: isolation},
		"no spec":                       {change: func(m node) { delete(m, "spec") }, code: "spec_drift", kind: isolation},
		"no spec of its birth":          {change: func(m node) { delete(m, "created_spec") }, code: "spec_drift", kind: isolation},
		"a variable":                    {change: spec("env", map[string]string{"A": hidden}), code: "has_secrets", kind: isolation},
		"a secret":                      {change: spec("secrets", []string{hidden}), code: "has_secrets", kind: isolation},
		"a secret at its birth":         {change: bornWith("secrets", []string{hidden}), code: "has_secrets", kind: isolation},
		"a network in the spec":         {change: spec("networks", []string{"n"}), code: "spec_drift", kind: isolation},
		"a connection":                  {change: spec("connections", map[string]string{"slack": "personal"}), code: "spec_drift", kind: isolation},
		"a login of an agent":           {change: spec("agents", []string{"claude"}), code: "spec_drift", kind: isolation},
		"a command after the boot":      {change: spec("packages", []string{"true"}), code: "spec_drift", kind: isolation},
		"a snapshot":                    {change: spec("base", node{"snapshot": "s"}), code: "spec_drift", kind: isolation},
		"for somebody else":             {change: spec("assign_to", "u"), code: "spec_drift", kind: isolation},
		"Windows":                       {change: edit("os", "windows"), code: "wrong_os", kind: config},
		"no deletion":                   {change: edit("delete_at_ms", 0), code: "no_delete_at", kind: config},
		"a deletion before the expiry":  {change: at(50 * time.Minute), code: "no_delete_at", kind: config},
		"a deletion much later":         {change: at(82 * time.Minute), code: "no_delete_at", kind: config},
		"it suspends":                   {change: edit("auto_suspend_timeout_secs", 30), code: "suspends_when_idle", kind: config},
		"it hibernates early":           {change: edit("auto_hibernate_timeout_secs", 1800), code: "hibernates_early", kind: config},
		"it hibernates, birth unknown":  {change: func(m node) { m["auto_hibernate_timeout_secs"], m["created_at"] = 7200, 0 }, code: "hibernates_early", kind: config},
		"fewer CPUs":                    {config: small, change: edit("vcpu", 1), code: "wrong_size", kind: config},
		"less memory":                   {config: small, change: edit("memory_bytes", 4<<30), code: "wrong_size", kind: config},
		"isolated beats every other":    {change: func(m node) { m["isolated"], m["os"], m["ssh_disabled"] = false, "windows", false }, code: "not_isolated", kind: isolation},
		"another size, if none is told": {change: edit("vcpu", 1)},
	} {
		c := newCluster(t)
		a := c.adapter(tt.config)
		o, ref := booted(t, a)
		c.change = tt.change
		obs, err := a.Inspect(t.Context(), ref)
		if tt.code == "" {
			if err != nil || obs.Phase != provider.PhaseReady || obs.Owner != o {
				t.Errorf("%s: %+v %v", name, obs, err)
			}
			continue
		}
		f := provider.AsFault(err)
		if f == nil || f.Kind != tt.kind || f.Code != tt.code || f.Effect != provider.EffectAccepted || obs.Phase == provider.PhaseReady || obs.Ref.ID != ref.ID || strings.Contains(f.Error(), hidden) {
			t.Errorf("%s: %+v %+v", name, obs, f)
		}
		if name != "no spec of its birth" && obs.Owner != o {
			t.Errorf("%s: nobody owns it, so nobody would delete it: %+v", name, obs)
		}
		// On its way out it runs no job, so its fitness doesn't matter.
		if _, err := a.Inspect(t.Context(), provider.Ref{ID: ref.ID, DeleteOp: destroyed}); err != nil {
			t.Errorf("%s, while it is deleted: %v", name, err)
		}
	}
}

func TestInspectNamesTheReply(t *testing.T) {
	for _, regions := range [][]string{nil, {"fra", "nyc"}} {
		c := newCluster(t, regions...)
		a := c.adapter(nil)
		o, ref := booted(t, a)
		full := func(id string) string {
			if len(regions) == 0 {
				return id
			}
			return "fra/" + id
		}
		for named, change := range map[string]func(node){
			full("vm_other"): edit("vm_id", "vm_other"), "": edit("vm_id", ""), full(ref.ID[strings.LastIndex(ref.ID, "/")+1:]) + "x": func(m node) { m["vm_id"] = fmt.Sprint(m["vm_id"], "x") },
			"sfo/vm_x": func(m node) { m["vm_id"], m["region"] = "vm_x", "sfo" },
		} {
			c.change = change
			for about, asked := range map[string]provider.Ref{"a machine": ref, "a deletion": {ID: ref.ID, DeleteOp: destroyed}} {
				obs, err := a.Inspect(t.Context(), asked)
				providertest.RefusesReply(t, about, named, obs, err)
				if f := provider.AsFault(err); f == nil || f.Status != 200 || f.Outage() {
					t.Errorf("%s, %q: looks like no reply at all: %+v", about, named, f)
				}
				if obs.Phase != provider.PhaseUnknown || obs.Owner != (provider.Owner{}) {
					t.Errorf("%s, %q: hands on the state of another machine: %+v", about, named, obs)
				}
			}
		}
		for _, id := range []string{"a/b", "..", "a b", "a\n"} {
			c.change = edit("vm_id", id)
			obs, err := a.Inspect(t.Context(), ref)
			providertest.RefusesReply(t, "an ID that is none", "", obs, err)
		}
		c.change = nil
		if obs, err := a.Inspect(t.Context(), provider.Ref{ID: ref.ID, DeleteOp: destroyed}); err != nil || obs.Phase != provider.PhaseReady || obs.Owner != o {
			t.Errorf("a machine that is still up after its deletion: %+v %v", obs, err)
		}
	}
}

// rowsOf reads a whole list.
func rowsOf(t *testing.T, a *Adapter) ([]provider.Sandbox, error) {
	var out []provider.Sandbox
	for sb, err := range a.List(t.Context(), testPool) {
		if err != nil {
			return out, err
		}
		out = append(out, sb)
	}
	return out, nil
}

func TestListSweepsEveryRegion(t *testing.T) {
	regions := func(change func(rows []node)) func(*cluster) {
		return func(c *cluster) {
			c.over["ListRegions"] = func(r request) *answer {
				n := c.directory(r.host)
				rows, _ := n["regions"].([]node)
				change(rows)
				return c.good("ListRegionsResponse", n)
			}
		}
	}
	// nyc answers with something else than its machines.
	second := func(reply func(c *cluster) *answer) func(*cluster) {
		return func(c *cluster) {
			c.over["ListVms"] = func(r request) *answer {
				if r.host != "nyc."+simHost {
					return nil
				}
				return reply(c)
			}
		}
	}
	for name, tt := range map[string]struct {
		cloud func(*cluster)
		rows  int
		code  string // empty for a complete list
		hosts string // that were asked for machines
	}{
		"both":                                 {nil, 2, "", "fra nyc sfo"},
		"home comes first":                     {regions(func(r []node) { r[0]["home"], r[1]["home"] = false, true }), 2, "", "nyc fra sfo"},
		"one without machines is not asked":    {regions(func(r []node) { r[2]["org_state"] = "available" }), 2, "", "fra nyc"},
		"one with machines is asked":           {regions(func(r []node) { r[1]["org_state"] = "available" }), 2, "", "fra sfo nyc"},
		"one that nobody can reach":            {regions(func(r []node) { r[1]["org_state"], r[1]["api_endpoint"] = "requested", "https://nyc.evil.example" }), 1, "unswept_region", "fra sfo"},
		"an enabled one that nobody can reach": {regions(func(r []node) { r[1]["api_endpoint"] = "https://nyc.evil.example" }), 1, "region_outside_zone", "fra"},
		"no region is enabled":                 {regions(func(r []node) { r[0]["org_state"], r[1]["org_state"], r[2]["org_state"] = "", "", "" }), 2, "", "fra nyc"},
		"two homes":                            {regions(func(r []node) { r[1]["home"] = true }), 0, "bad_reply", ""},
		"one region twice":                     {regions(func(r []node) { r[1]["id"] = "fra" }), 0, "bad_reply", ""},
		"a region without an ID":               {regions(func(r []node) { r[2]["id"] = "" }), 0, "bad_reply", ""},
		"a region with a slash":                {regions(func(r []node) { r[2]["id"] = "a/b" }), 0, "bad_reply", ""},
		"a key of another org": {func(c *cluster) {
			c.over["ListRegions"] = func(request) *answer { return c.good("ListRegionsResponse", node{"org_id": "x"}) }
		}, 0, "wrong_org", ""},
		"a region that the directory lacks": {func(c *cluster) {
			c.over["ListVms"] = func(r request) *answer {
				return c.good("ListVmsResponse", node{"elsewhere": []node{{"region": "syd", "count": 1}, {"region": "tyo"}}})
			}
		}, 0, "unswept_region", "fra nyc sfo"},
		"the second region is away": {second(func(c *cluster) *answer { return c.refuse(14, "", "") }), 1, "unavailable", "fra nyc nyc nyc"},
		"the second reply breaks off": {second(func(c *cluster) *answer {
			return &answer{body: framed(0, string(c.v.encode("ListVmsResponse", node{"vms": []node{{"vm_id": "a"}}})))}
		}), 1, "bad_reply", "fra nyc nyc nyc"},
		"it has a cursor": {second(func(c *cluster) *answer { return &answer{body: framed(0, "\x22\x04more") + framed(0x80, goodEnd)} }), 1, "bad_reply", "fra nyc nyc nyc"},
		"it names one machine twice": {second(func(c *cluster) *answer {
			return c.good("ListVmsResponse", node{"vms": []node{{"vm_id": "a"}, {"vm_id": "a"}}})
		}), 1, "bad_reply", "fra nyc"},
		"it names a machine elsewhere": {second(func(c *cluster) *answer {
			return c.good("ListVmsResponse", node{"vms": []node{{"vm_id": "a", "region": "fra"}}})
		}), 1, "wrong_sandbox", "fra nyc"},
		"it names one without an ID":    {second(func(c *cluster) *answer { return c.good("ListVmsResponse", node{"vms": []node{{"name": "a"}}}) }), 1, "wrong_sandbox", "fra nyc"},
		"the same ID in another region": {second(func(c *cluster) *answer { return c.good("ListVmsResponse", node{"vms": []node{{"vm_id": "vm_fra-1"}}}) }), 1, "", "fra nyc sfo"},
	} {
		c := newCluster(t, "fra", "nyc", "sfo")
		a := c.adapter(nil)
		o, ref := booted(t, a)
		booted(t, c.adapter(func(cfg *Config) { cfg.Region = "nyc" }))
		c.vms = append(c.vms, &simVM{region: "sfo", node: node{"vm_id": "vm_stranger", "labels": map[string]string{provider.LabelPool: provider.NewPoolID()}}}) // of another pool
		if strings.HasSuffix(tt.hosts, "nyc") || strings.HasPrefix(name, "no region") {
			c.vms = c.vms[:2]
		}
		if tt.cloud != nil {
			tt.cloud(c)
		}
		c.forget()
		synctest.Test(t, func(t *testing.T) {
			rows, err := rowsOf(t, a)
			var hosts []string
			for _, r := range c.calls("ListVms") {
				hosts = append(hosts, strings.TrimSuffix(r.host, "."+simHost))
				if !reflect.DeepEqual(r.in, node{"org": testOrg, "with_elsewhere": true}) {
					t.Errorf("%s: asked %+v", name, r.in)
				}
			}
			if f := provider.AsFault(err); (f == nil) != (tt.code == "") || f != nil && (f.Code != tt.code || f.Status == 0 || f.Provider != "boxd" || f.Op != "list" || f.Kind == provider.FaultGone) {
				t.Errorf("%s: %+v", name, f)
			}
			if len(rows) != tt.rows || strings.Join(hosts, " ") != tt.hosts {
				t.Errorf("%s: %d rows, asked %q", name, len(rows), hosts)
			}
			if i := slices.IndexFunc(rows, func(sb provider.Sandbox) bool { return sb.ID == ref.ID }); len(rows) > 0 && (i < 0 || rows[i].Owner != o || rows[i].RawLabels[provider.LabelLease] != o.Lease) {
				t.Errorf("%s: %+v", name, rows)
			}
			if len(c.calls("ListRegions")) == 0 {
				t.Errorf("%s: an old directory was good enough", name)
			}
		})
	}
	c := newCluster(t)
	a := c.adapter(nil)
	booted(t, a)
	for name, change := range foreign() {
		c.change = change
		rows, err := rowsOf(t, a)
		if err != nil || name != "no labels any more" && (len(rows) != 1 || rows[0].Owner != (provider.Owner{}) || rows[0].RawLabels[provider.LabelPool] != testPool) {
			t.Errorf("%s: %+v %v", name, rows, err)
		}
	}
	c.forget()
	for _, err := range a.List(t.Context(), "p1") {
		if f := provider.AsFault(err); f == nil || f.Effect != provider.EffectRejected || len(c.calls()) != 0 {
			t.Errorf("a pool that is none: %v", err)
		}
	}
}

func TestRegionOutsideZone(t *testing.T) {
	for endpoint, want := range map[string]string{ // the host that gets the key
		"https://nyc.boxd.test:9443": "nyc.boxd.test:9443", "https://api.nyc.boxd.test": "api.nyc.boxd.test:9443", "nyc.boxd.test:8443": "nyc.boxd.test:8443", "nyc.boxd.test": "nyc.boxd.test:9443",
		"https://NYC.boxd.test": "nyc.boxd.test:9443", "https://boxd.test:8443": "boxd.test:8443",
		"https://evil.example": "", "https://boxd.test.evil.example": "", "https://notboxd.test": "", "https://test": "", "https://boxd.test@evil.example": "", "https://evil.example/.boxd.test": "",
		"https://evil.example#.boxd.test": "", "https://evil.example?.boxd.test": "", "http://nyc.boxd.test": "", "ftp://nyc.boxd.test": "", "https://nyc.boxd.test/x": "", "": "", "https://10.0.0.1": "", "//nyc.boxd.test": "",
	} {
		c := newCluster(t, "fra", "nyc")
		c.over["ListRegions"] = func(r request) *answer {
			n := c.directory(r.host)
			rows, _ := n["regions"].([]node)
			rows[1]["api_endpoint"] = endpoint
			return c.good("ListRegionsResponse", n)
		}
		c.over["GetVm"] = func(r request) *answer { return c.refuse(5, "", "") }
		a := c.adapter(nil)
		obs, err := a.Inspect(t.Context(), provider.Ref{ID: "nyc/vm_1"})
		if got := c.calls("GetVm"); want != "" && (err != nil || obs.Phase != provider.PhaseGone || len(got) != 1 || got[0].host != want) {
			t.Errorf("%q: %+v %v, sent to %+v", endpoint, obs, err, got)
		}
		if f := provider.AsFault(err); want == "" && (f == nil || f.Kind != provider.FaultConfig || f.Code != "region_outside_zone" || obs.Phase == provider.PhaseGone) {
			t.Errorf("%q: %+v %+v", endpoint, obs, f)
		}
		for _, r := range c.calls() {
			if r.host != want && r.host != simHost {
				t.Errorf("%q: the key went to %s", endpoint, r.host)
			}
		}
	}
	// An address has no names below it, but another port of it is the same machine.
	for endpoint, ok := range map[string]bool{"https://10.0.0.7:7000": true, "https://x.10.0.0.7": false, "https://10.0.0.8": false} {
		c := newCluster(t)
		c.over["ListRegions"] = func(r request) *answer {
			return c.good("ListRegionsResponse", node{"regions": []node{{"id": "one", "api_endpoint": endpoint, "home": true, "org_state": "enabled"}}, "this_region": "one"})
		}
		a := c.adapter(func(cfg *Config) { cfg.BaseURL = "https://10.0.0.7" })
		if _, err := rowsOf(t, a); (err == nil) != ok {
			t.Errorf("%q: %v", endpoint, err)
		}
	}
}

func TestRefs(t *testing.T) {
	for _, regions := range [][]string{nil, {"fra", "nyc"}} {
		c := newCluster(t, regions...)
		a := c.adapter(nil)
		for ref, single := range map[string]bool{"vm_1": true, "fra/vm_1": false} {
			obs, err := a.Inspect(t.Context(), provider.Ref{ID: ref})
			f := provider.AsFault(err)
			if single == (len(regions) == 0) {
				if err != nil || obs.Phase != provider.PhaseGone {
					t.Errorf("%d regions, %q: %+v %v", len(regions), ref, obs, err)
				}
			} else if f == nil || f.Effect != provider.EffectRejected || f.Kind == provider.FaultGone || obs.Phase == provider.PhaseGone || obs.Ref.ID != ref {
				t.Errorf("%d regions, %q: %+v %v", len(regions), ref, obs, err)
			}
		}
		c.forget()
		for _, ref := range []string{"", "/", "/vm_1", "fra/", "fra/a/b", "FRA/vm_1", "fra/..", ".", "a b", "a\n", "a?b", "a%2fb", "é", strings.Repeat("a", 129), strings.Repeat("a", 33) + "/vm"} {
			for what, call := range map[string]func() error{
				"inspect": func() error { _, err := a.Inspect(t.Context(), provider.Ref{ID: ref}); return err },
				"delete":  func() error { _, err := a.Delete(t.Context(), provider.Ref{ID: ref}, "k"); return err },
			} {
				if f := provider.AsFault(call()); f == nil || f.Effect != provider.EffectRejected || f.Kind != provider.FaultTerminal {
					t.Errorf("%s %q: %+v", what, ref, f)
				}
			}
		}
		if got := c.calls(); len(got) != 0 {
			t.Errorf("a broken ID was sent: %+v", got)
		}
	}
	// A region that is new since the last look is worth one more question, and no second one.
	c := newCluster(t, "fra", "nyc")
	a := c.adapter(nil)
	if _, err := a.Preflight(t.Context()); err != nil {
		t.Fatal(err)
	}
	c.forget()
	obs, err := a.Inspect(t.Context(), provider.Ref{ID: "syd/vm_1"})
	if f := provider.AsFault(err); f == nil || f.Code != "unknown_region" || obs.Phase == provider.PhaseGone || len(c.calls("ListRegions")) != 1 || len(c.calls()) != 1 {
		t.Errorf("%+v after %d calls", f, len(c.calls()))
	}
	c.regions = append(c.regions, "syd")
	if obs, err := a.Inspect(t.Context(), provider.Ref{ID: "syd/vm_1"}); err != nil || obs.Phase != provider.PhaseGone {
		t.Errorf("a new region: %+v %v", obs, err)
	}
	if got := provider.SafeCode("fra/vm_1"); got != "fravm_1" {
		t.Errorf("the comment of joinRef is wrong: %q", got)
	}
}

func TestDeleteNeedsProof(t *testing.T) {
	for _, h2 := range []bool{false, true} {
		c := newCluster(t, "fra", "nyc")
		wire := c.serve(h2)
		a := c.adapter(func(cfg *Config) { cfg.Transport = wire })
		_, ref := booted(t, a)
		cold := c.adapter(func(cfg *Config) { cfg.Transport = wire })
		c.vars["/env"] = []node{{}} // may stop a job, but never a cleanup
		obs, err := cold.Delete(t.Context(), ref, "k")
		if err != nil || obs.Phase != provider.PhaseRemoving || obs.Ref.ID != ref.ID || obs.Ref.DeleteOp != "destroyed" {
			t.Errorf("a good reply says only that it began: %+v %v", obs, err)
		}
		obs, err = cold.Inspect(t.Context(), obs.Ref)
		providertest.ProvesDeletion(t, "not found", true, provider.PhaseGone, obs, err)
		obs, err = cold.Delete(t.Context(), ref, "k")
		providertest.ProvesDeletion(t, "a second deletion", true, provider.PhaseGone, obs, err)
		if got := c.calls("ListVars"); len(got) != 0 {
			t.Error("a cleanup asked for variables")
		}
	}
	c := newCluster(t, "fra", "nyc")
	a := c.adapter(nil)
	_, ref := booted(t, a)
	for _, code := range []int{1, 2, 3, 4, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16} {
		synctest.Test(t, func(t *testing.T) {
			for _, m := range []string{"GetVm", "DestroyVm"} {
				c.over[m] = func(request) *answer { return c.refuse(code, hidden, "") }
			}
			obs, err := a.Delete(t.Context(), ref, "k")
			if f := provider.AsFault(err); f == nil || obs.Phase != provider.PhaseUnknown || f.Kind == provider.FaultGone || obs.Ref != ref || strings.Contains(f.Error(), hidden) {
				t.Errorf("delete, status %d: %+v %+v", code, obs, f)
			}
			obs, err = a.Inspect(t.Context(), provider.Ref{ID: ref.ID, DeleteOp: destroyed})
			if f := provider.AsFault(err); f == nil || obs.Phase == provider.PhaseGone || f.Kind == provider.FaultGone || strings.Contains(f.Error(), hidden) {
				t.Errorf("inspect, status %d: %+v %+v", code, obs, f)
			}
		})
	}
}

// TestARefusalAfterAnOutageProvesNothing: the first try may have reached the cloud.
func TestARefusalAfterAnOutageProvesNothing(t *testing.T) {
	c := newCluster(t)
	a := c.adapter(nil)
	_, ref := booted(t, a)
	for name, second := range map[string]*answer{"HTTP": {status: 401}, "boxd": c.refuse(16, "", "")} {
		synctest.Test(t, func(t *testing.T) {
			first := true
			c.over["DestroyVm"] = func(request) *answer {
				if first {
					first = false
					return &answer{status: 503}
				}
				return second
			}
			_, err := a.Delete(t.Context(), ref, "k")
			if f := provider.AsFault(err); f == nil || f.Kind != provider.FaultAuth || f.Effect != provider.EffectUncertain {
				t.Errorf("%s: %+v", name, f)
			}
		})
	}
}

// TestAKeyOfAnotherOrgSeesNothingDeleted: such a key could get "not found" for a machine that
// is alive. So a cold cleanup asks first whose key it is.
func TestAKeyOfAnotherOrgSeesNothingDeleted(t *testing.T) {
	for name, reply := range map[string]func(c *cluster) *answer{
		"it names its org": func(c *cluster) *answer { return c.good("ListRegionsResponse", node{"org_id": "other"}) },
		"it is refused":    func(c *cluster) *answer { return c.refuse(7, "", "") },
		"nothing is found": func(c *cluster) *answer { return c.refuse(5, "", "") },
	} {
		c := newCluster(t)
		c.over["ListRegions"] = func(request) *answer { return reply(c) }
		a := c.adapter(nil)
		look, err := a.Inspect(t.Context(), provider.Ref{ID: "vm_1"})
		done, err2 := a.Delete(t.Context(), provider.Ref{ID: "vm_1"}, "k")
		_, err3 := rowsOf(t, a)
		for what, err := range map[string]error{"inspect": err, "delete": err2, "list": err3} {
			if f := provider.AsFault(err); f == nil || f.Kind == provider.FaultGone || f.Op != what {
				t.Errorf("%s, %s: %+v", name, what, f)
			}
		}
		if look.Phase == provider.PhaseGone || done.Phase != provider.PhaseUnknown || len(c.calls("GetVm", "DestroyVm", "ListVms")) != 0 {
			t.Errorf("%s: %+v %+v after %d calls", name, look, done, len(c.calls()))
		}
	}
}

// TestOnlyAMemberSeesADeletion: a cluster that names no org in its directory leaves open whose
// key it is, so the list of orgs has to show it.
func TestOnlyAMemberSeesADeletion(t *testing.T) {
	for name, silent := range map[string]func(c *cluster) *answer{
		"no org in the directory": func(c *cluster) *answer { return c.good("ListRegionsResponse", node{}) },
		"older than regions":      func(c *cluster) *answer { return c.refuse(12, "", "") },
	} {
		for orgs, tt := range map[string]struct {
			reply  func(c *cluster) *answer
			member bool
		}{
			"ours":    {func(*cluster) *answer { return nil }, true},
			"another": {func(c *cluster) *answer { return c.good("ListOrgsResponse", node{"orgs": []node{{"id": "other"}}}) }, false},
			"ours by name": {func(c *cluster) *answer {
				return c.good("ListOrgsResponse", node{"orgs": []node{{"id": "x", "name": testOrg, "slug": testOrg}}})
			}, false},
			"only the usual one": {func(c *cluster) *answer { return c.good("ListOrgsResponse", node{"default_org_id": testOrg}) }, false},
			"none":               {func(c *cluster) *answer { return c.good("ListOrgsResponse", node{}) }, false},
			"refused":            {func(c *cluster) *answer { return c.refuse(7, hidden, "") }, false},
			"too old":            {func(c *cluster) *answer { return c.refuse(12, hidden, "") }, false},
			"away":               {func(c *cluster) *answer { return c.refuse(14, hidden, "") }, false},
		} {
			c := newCluster(t)
			c.over["ListRegions"] = func(request) *answer { return silent(c) }
			c.over["ListOrgs"] = func(request) *answer { return tt.reply(c) }
			synctest.Test(t, func(t *testing.T) {
				a := c.adapter(nil)
				for range 2 { // a refusal must not leave a directory behind
					look, err := a.Inspect(t.Context(), provider.Ref{ID: "vm_1", DeleteOp: destroyed})
					done, err2 := a.Delete(t.Context(), provider.Ref{ID: "vm_1"}, "k")
					if tt.member {
						providertest.ProvesDeletion(t, name+", "+orgs, true, provider.PhaseGone, look, err)
						providertest.ProvesDeletion(t, name+", "+orgs, true, provider.PhaseGone, done, err2)
						continue
					}
					_, err3 := rowsOf(t, a)
					for what, err := range map[string]error{"inspect": err, "delete": err2, "list": err3} {
						if f := provider.AsFault(err); f == nil || f.Kind == provider.FaultGone || f.Op != what || f.Status == 0 || strings.Contains(f.Error(), hidden) {
							t.Errorf("%s, %s, %s: %+v", name, orgs, what, f)
						}
					}
					if look.Phase != provider.PhaseUnknown || done.Phase != provider.PhaseUnknown || len(c.calls("GetVm", "DestroyVm", "ListVms")) != 0 {
						t.Errorf("%s, %s: %+v %+v after %d calls", name, orgs, look, done, len(c.calls()))
					}
				}
				if asked := len(c.calls("ListOrgs")); tt.member && asked != 1 {
					t.Errorf("%s: asked %d times for the orgs", name, asked)
				}
			})
		}
	}
}
