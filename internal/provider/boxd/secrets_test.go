package boxd

import (
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

const (
	placeholder = "bxds_aB3xaB3xaB3xaB3xaB3xaB3xaB3xaB3x"
	modelHost   = "api.anthropic.com"
	gitHost     = "api.github.com"
	ofOrg       = "burst-ci/secret"
)

func modelSecret() node {
	return node{"name": "ANTHROPIC_API_KEY", "kind": "secret", "scope": "unattached", "domains": []string{modelHost}, "replace_in": []string{"headers"}}
}

func gitSecret() node {
	return node{"name": "GH_TOKEN", "kind": "secret", "scope": "unattached", "domains": []string{gitHost, "github.com"}, "replace_in": []string{"headers"}}
}

func with(n node, key string, value any) node {
	n = maps.Clone(n)
	n[key] = value
	return n
}

func agentConfig(c *Config) {
	c.Egress = []string{"registry.npmjs.org", modelHost, gitHost, "github.com", "*.wild.example", "192.0.2.7", "a.example:443"}
	c.AllowHostBoundSecrets = []string{"GH_TOKEN", "ANTHROPIC_API_KEY"}
}

// agentCluster has both secrets of agentConfig the way the docs ask for them.
func agentCluster(t testing.TB, regions ...string) *cluster {
	c := newCluster(t, regions...)
	c.vars[ofOrg] = []node{modelSecret(), gitSecret()}
	return c
}

func TestSecretConfig(t *testing.T) {
	long := func(n int) []string {
		var out []string
		for i := range n {
			out = append(out, fmt.Sprintf("S%d_KEY", i))
		}
		return out
	}
	hosts := []string{modelHost}
	for name, tt := range map[string]struct {
		names, egress []string
		deny, ok      bool
	}{
		"one": {names: []string{"ANTHROPIC_API_KEY"}, egress: hosts, ok: true}, "all kinds": {names: []string{"A_KEY", "_B1_TOKEN", "C_SECRET"}, egress: hosts, ok: true}, "eight": {names: long(8), egress: hosts, ok: true},
		"a pattern for the packages": {names: []string{"A_KEY"}, egress: []string{modelHost, "*.npmjs.org"}, ok: true},
		"nine":                       {names: long(9), egress: hosts}, "no egress": {names: []string{"A_KEY"}}, "an empty egress": {names: []string{"A_KEY"}, egress: []string{}}, "deny_egress": {names: []string{"A_KEY"}, deny: true},
		"deny_egress and hosts": {names: []string{"A_KEY"}, egress: hosts, deny: true}, "the word none": {names: []string{"A_KEY"}, egress: []string{"none"}}, "every host": {names: []string{"A_KEY"}, egress: []string{modelHost, "*"}},
		"every address": {names: []string{"A_KEY"}, egress: []string{modelHost, "0.0.0.0/0"}}, "every address of IPv6": {names: []string{"A_KEY"}, egress: []string{modelHost, "::/0"}},
		"twice": {names: []string{"A_KEY", "B_KEY", "A_KEY"}, egress: hosts}, "an empty name": {names: []string{""}, egress: hosts}, "a pasted key": {names: []string{"sk-ant-" + "api03-" + hidden}, egress: hosts},
		"lowercase letters": {names: []string{"model_KEY"}, egress: hosts}, "64 characters": {names: []string{strings.Repeat("A", 60) + "_KEY"}, egress: hosts, ok: true}, "65 characters": {names: []string{strings.Repeat("A", 61) + "_KEY"}, egress: hosts},
		"no list means strict": {ok: true}, "an empty list does too": {names: []string{}, deny: true, ok: true},
	} {
		c := testConfig()
		c.AllowHostBoundSecrets, c.Egress, c.DenyEgress = tt.names, tt.egress, tt.deny
		a, err := New(c)
		if (err == nil) != tt.ok || err != nil && strings.Contains(err.Error(), hidden) {
			t.Errorf("%s: %v", name, err)
		}
		if err != nil {
			continue
		}
		want := provider.PostureStrict
		if len(tt.names) > 0 {
			want = provider.PostureAgentProxy
		}
		if got := a.Traits().Posture; got != want {
			t.Errorf("%s: posture %q", name, got)
		}
		names := slices.Sorted(slices.Values(tt.names))
		if got := a.Traits().Secrets; !slices.Equal(got, names) {
			t.Errorf("%s: secrets %q", name, got)
		} else if len(got) > 0 {
			got[0] = "CHANGED"
			if !slices.Equal(a.Traits().Secrets, names) {
				t.Errorf("%s: a caller can change the secrets", name)
			}
		}
	}
}

// TestASecretNameIsALoginForTheGuest reads the pattern of the scan, so that the two can't drift.
func TestASecretNameIsALoginForTheGuest(t *testing.T) {
	raw, err := os.ReadFile("../../guest/scripts.go")
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`grep -Eq '(\^[^']+)=bxds_`).FindStringSubmatch(string(raw))
	if m == nil {
		t.Fatal("the scan of the guest has no pattern for a placeholder")
	}
	scan := regexp.MustCompile(m[1] + "$")
	for s, ok := range map[string]bool{
		"ANTHROPIC_API_KEY": true, "OPENAI_API_KEY": true, "GH_TOKEN": true, "X_SECRET": true, "_A_KEY": true, "__KEY": true, "A1_KEY": true, "A_KEY_KEY": true,
		"_KEY": false, "KEY": false, "MONKEY": false, "1A_KEY": false, "A-B_KEY": false, "A B_KEY": false, "A_key": false, "A_KEYS": false, "A_KEY ": false, "A_KEY\n": false, "A_KEY=x": false, "É_KEY": false, "PATH": false, "": false,
	} {
		if secretName(s) != ok || scan.MatchString(s) != ok {
			t.Errorf("%q: the config says %v, the guest %v, want %v", s, secretName(s), scan.MatchString(s), ok)
		}
	}
	for _, s := range []string{"model_KEY", "x_SECRET", "MODEl_KEY", strings.Repeat("A", 61) + "_KEY"} {
		if secretName(s) {
			t.Errorf("%q is a name", s)
		}
	}
	for s, ok := range map[string]bool{
		modelHost: true, "a-b.c1.example": true, "": false, "localhost": false, "*": false, "*.anthropic.com": false, "api.anthropic.com:443": false, "192.0.2.7": false, "2001:db8::1": false, ".anthropic.com": false,
		"api.anthropic.com.": false, "api..com": false, "API.anthropic.com": false, "https://api.anthropic.com": false, "api.anthropic.com/v1": false, "a b.example": false, "é.example": false,
	} {
		if exactHost(s) != ok {
			t.Errorf("host %q: %v", s, !ok)
		}
	}
}

// badSecrets are states of the org and the account that no agent may run in.
func badSecrets() map[string]struct {
	vars map[string][]node
	code string
} {
	type state = struct {
		vars map[string][]node
		code string
	}
	org := func(rows ...node) map[string][]node { return map[string][]node{ofOrg: rows} }
	model, git := modelSecret(), gitSecret()
	out := map[string]state{
		"a variable of the org":        {map[string][]node{ofOrg: {model, git}, "burst-ci/env": {{"name": "A"}}}, "ambient_vars"},
		"a variable of the person":     {map[string][]node{ofOrg: {model, git}, "/env": {{"name": "A"}}}, "ambient_vars"},
		"no secrets":                   {org(), "secret_missing"},
		"one is missing":               {org(model), "secret_missing"},
		"one is only the person's":     {map[string][]node{ofOrg: {model}, "/secret": {git}}, "secret_missing"},
		"one more for every machine":   {org(model, git, with(node{"name": hidden, "kind": "secret"}, "scope", "all")), "undeclared_secret"},
		"one more that is unattached":  {org(model, git, with(model, "name", "OTHER_KEY")), "undeclared_secret"},
		"one more of the person":       {map[string][]node{ofOrg: {model, git}, "/secret": {with(model, "name", "OTHER_KEY")}}, "undeclared_secret"},
		"the person's own by the name": {map[string][]node{ofOrg: {model, git}, "/secret": {model}}, "secret_ambiguous"},
		"one twice":                    {org(model, git, model), "secret_ambiguous"},
		"a row without a name":         {org(model, git, node{}), "ambient_vars"},
		"a value that shows":           {org(with(model, "value", hidden), git), "ambient_vars"},
		"a variable among the secrets": {org(with(model, "kind", "env"), git), "ambient_vars"},
	}
	for _, scope := range []string{"", "shared", "all", "global", "private", "private-unattached", "UNATTACHED"} {
		out["the scope "+scope] = state{org(with(model, "scope", scope), git), "secret_reaches_all"}
	}
	for name, places := range map[string][]string{"nowhere": {}, "the body too": {"headers", "body"}, "the body": {"body"}, "the URL": {"url"}, "the URL too": {"url", "headers"}, "headers twice": {"headers", "headers"}, "HEADERS": {"HEADERS"}} {
		out["replaced in "+name] = state{org(with(model, "replace_in", places), git), "secret_replace_in"}
	}
	for name, hosts := range map[string][]string{
		"outside": {"evil.example"}, "one outside": {modelHost, "evil.example"}, "a pattern in egress": {"*.wild.example"}, "below a pattern": {"a.wild.example"}, "everything": {"*"},
		"an address in egress": {"192.0.2.7"}, "a port in egress": {"a.example:443"}, "another case": {"API.anthropic.com"}, "an empty one": {""},
	} {
		out["the host is "+name] = state{org(with(model, "domains", hosts), git), "secret_host_mismatch"}
	}
	out["no host at all"] = state{org(with(model, "domains", []string{}), git), "raw_secret"}
	return out
}

func TestNoAgentRunsNextToABadSecret(t *testing.T) {
	for name, tt := range badSecrets() {
		t.Run(name, func(t *testing.T) {
			c := agentCluster(t)
			good := c.vars
			a := c.adapter(agentConfig)
			if _, err := a.Preflight(t.Context()); err != nil {
				t.Fatal(err)
			}
			_, ref := booted(t, a)
			check := func(op string, err error) {
				t.Helper()
				if f := provider.AsFault(err); f == nil || f.Kind != provider.FaultConfig || f.Effect != provider.EffectRejected || f.Code != tt.code || f.Op != op || f.Status != 200 || strings.Contains(f.Error(), hidden) || strings.Contains(f.Error(), "OTHER_KEY") {
					t.Errorf("%s: %+v, want %s", op, f, tt.code)
				}
			}
			// Each step has to see what changed since the one before.
			c.vars = tt.vars
			c.forget()
			_, err := a.Create(t.Context(), specOf(sign(t, time.Hour)))
			check("create", err)
			_, err = a.Exec(t.Context(), ref, command(time.Minute))
			check("exec", err)
			_, err = c.adapter(agentConfig).Exec(t.Context(), ref, command(time.Minute))
			check("exec", err)
			_, err = a.Preflight(t.Context())
			check("preflight", err)
			if sent := c.calls("CreateVm", "Exec"); len(sent) != 0 {
				t.Errorf("sent %+v", sent)
			}
			c.vars = good
			if _, err := a.Create(t.Context(), specOf(sign(t, time.Hour))); err != nil {
				t.Errorf("after the repair: %v", err)
			}
			c.vars = tt.vars
			if obs, err := a.Delete(t.Context(), ref, "k"); err != nil || obs.Phase != provider.PhaseRemoving {
				t.Errorf("a cleanup: %+v %v", obs, err)
			}
		})
	}
}

// TestTheListOfThePersonAddsNothing: a row there is the one of the org or a stranger.
func TestTheListOfThePersonAddsNothing(t *testing.T) {
	for name, tt := range map[string]struct {
		rows []node
		code string
	}{
		"the same":               {[]node{gitSecret(), modelSecret()}, ""},
		"the same, bound by now": {[]node{with(modelSecret(), "bound_machines", 3), gitSecret()}, ""},
		"hosts in another order": {[]node{with(gitSecret(), "domains", []string{"github.com", gitHost})}, ""},
		"none":                   {nil, ""},
		"fewer hosts":            {[]node{modelSecret(), with(gitSecret(), "domains", []string{gitHost})}, "secret_ambiguous"},
		"another good host":      {[]node{with(modelSecret(), "domains", []string{"registry.npmjs.org"})}, "secret_ambiguous"},
	} {
		c := agentCluster(t)
		c.over["ListVars"] = func(r request) *answer {
			if r.in["org"] != nil || r.in["kind"] != "secret" {
				return nil
			}
			return c.good("VarListReply", node{"vars": tt.rows})
		}
		_, err := c.adapter(agentConfig).Preflight(t.Context())
		if f := provider.AsFault(err); (f == nil) != (tt.code == "") || f != nil && f.Code != tt.code {
			t.Errorf("%s: %+v", name, f)
		}
	}
}

func TestOnlyAnAdminSeesEverySecret(t *testing.T) {
	c := agentCluster(t)
	c.member = true
	a := c.adapter(agentConfig)
	_, err := a.Preflight(t.Context())
	if f := provider.AsFault(err); f == nil || f.Kind != provider.FaultConfig || f.Code != "not_admin" || len(c.calls("ListVars")) != 0 {
		t.Errorf("%+v", f)
	}
	c.vars = map[string][]node{}
	if _, err := c.adapter(nil).Preflight(t.Context()); err != nil {
		t.Errorf("a strict profile: %v", err)
	}
}

// TestALostAdminStopsTheNextCheck: without that role the lists of boxd hide secrets, so no answer from
// before counts.
func TestALostAdminStopsTheNextCheck(t *testing.T) {
	for name, fail := range map[string]func(t *testing.T, c *cluster, a *Adapter){
		"after a failed look at the orgs": func(t *testing.T, c *cluster, a *Adapter) {
			c.over["ListOrgs"] = func(request) *answer { return c.refuse(7, "", "") }
			if _, err := a.Preflight(t.Context()); err == nil {
				t.Error("no answer was good enough")
			}
			delete(c.over, "ListOrgs")
		},
		"after the org went away": func(t *testing.T, c *cluster, a *Adapter) {
			c.over["ListOrgs"] = func(request) *answer { return c.good("ListOrgsResponse", node{}) }
			if _, err := a.Preflight(t.Context()); err == nil {
				t.Error("no org was good enough")
			}
			delete(c.over, "ListOrgs")
		},
		"after a failed check of the secrets": func(t *testing.T, c *cluster, a *Adapter) {
			good := c.vars
			c.vars = map[string][]node{}
			if _, err := a.Create(t.Context(), specOf(sign(t, time.Hour))); err == nil {
				t.Error("no secret was good enough")
			}
			c.vars = good
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := agentCluster(t)
			c.guests = true
			a := c.adapter(agentConfig)
			if _, err := a.Preflight(t.Context()); err != nil {
				t.Fatal(err)
			}
			_, ref := booted(t, a)
			a.Inspect(t.Context(), ref)
			if _, err := a.Exec(t.Context(), ref, command(time.Minute)); err != nil {
				t.Fatal(err)
			}
			fail(t, c, a)
			c.member = true
			c.forget()
			_, err := a.Exec(t.Context(), ref, command(time.Minute))
			if f := provider.AsFault(err); f == nil || f.Code != "not_admin" || len(c.calls("ListOrgs")) != 1 || len(c.calls("ListVars", "Exec")) != 0 {
				t.Errorf("%v after %d looks at the orgs, %d at the variables and %d commands", err, len(c.calls("ListOrgs")), len(c.calls("ListVars")), len(c.calls("Exec")))
			}
		})
	}
	c := agentCluster(t)
	a := c.adapter(agentConfig)
	if _, err := a.Preflight(t.Context()); err != nil {
		t.Fatal(err)
	}
	c.member = true
	if _, err := a.Create(t.Context(), specOf(sign(t, time.Hour))); provider.AsFault(err) == nil || provider.AsFault(err).Code != "not_admin" || len(c.calls("CreateVm")) != 0 {
		t.Errorf("a create after the change: %v", err)
	}
}

// TestEachMachineIsCheckedOnce: a check has four requests, so the polls of fifty jobs can't have one
// each. A new machine still gets its own.
func TestEachMachineIsCheckedOnce(t *testing.T) {
	c := agentCluster(t)
	c.guests = true
	a := c.adapter(agentConfig)
	asks := func(what string, want int, call func()) {
		t.Helper()
		c.forget()
		call()
		if got := len(c.calls("ListVars")); got != want {
			t.Errorf("%s: %d questions, want %d", what, got, want)
		}
	}
	run := func(a *Adapter, ref provider.Ref, n int) {
		t.Helper()
		for range n {
			if _, err := a.Exec(t.Context(), ref, command(time.Minute)); err != nil {
				t.Error(err)
			}
		}
	}
	var refs [2]provider.Ref
	asks("a preflight", 4, func() { a.Preflight(t.Context()) })
	for i := range refs {
		asks("a create", 4, func() { _, refs[i] = booted(t, a) })
	}
	for _, ref := range refs {
		asks("the boot", 0, func() { a.Inspect(t.Context(), ref) })
		asks("the first command", 4, func() { run(a, ref, 1) })
		asks("its polls", 0, func() { run(a, ref, 10) })
	}
	asks("a cold collect", 4, func() { run(c.adapter(agentConfig), refs[0], 5) })
	asks("one more create", 4, func() { booted(t, a) })
	asks("the polls after it", 0, func() { run(a, refs[0], 3) })

	good := c.vars[ofOrg]
	c.vars[ofOrg] = []node{with(modelSecret(), "replace_in", []string{"headers", "body"}), gitSecret()}
	if _, err := a.Create(t.Context(), specOf(sign(t, time.Hour))); provider.AsFault(err) == nil {
		t.Error("a create after the change went through")
	}
	for _, ref := range refs {
		if _, err := a.Exec(t.Context(), ref, command(time.Minute)); provider.AsFault(err) == nil || provider.AsFault(err).Code != "secret_replace_in" {
			t.Errorf("an approval outlived the failed check: %v", err)
		}
	}
	c.vars[ofOrg] = good
	asks("the first command after the repair", 4, func() { run(a, refs[0], 2) })
	asks("a check that gets no answer", 4, func() {
		synctest.Test(t, func(t *testing.T) {
			c.over["ListOrgs"] = func(request) *answer { return c.refuse(7, "", "") }
			if _, err := a.Preflight(t.Context()); err == nil {
				t.Error("no answer was good enough")
			}
			delete(c.over, "ListOrgs")
		})
		run(a, refs[0], 2)
	})
	if _, err := a.Delete(t.Context(), refs[0], "k"); err != nil || a.approved(refs[0].ID) {
		t.Errorf("a deleted machine is still approved: %v", err)
	}
}

// TestALateApprovalIsNone: a check that began before another one failed saw an older org. Each late one
// gets its last good answer only after that failure, next to more checks that fail.
func TestALateApprovalIsNone(t *testing.T) {
	const many = 8
	c := agentCluster(t)
	a := c.adapter(agentConfig)
	if _, err := a.Preflight(t.Context()); err != nil {
		t.Fatal(err)
	}
	var refs [many]provider.Ref
	for i := range refs {
		_, refs[i] = booted(t, a)
	}
	c.forget()
	arrived, release := make(chan struct{}), make(chan struct{})
	last := c.good("VarListReply", node{"vars": c.vars[ofOrg]})
	c.over["ListVars"] = func(r request) *answer {
		if r.in["org"] != nil || r.in["kind"] != "secret" {
			return nil
		}
		arrived <- struct{}{}
		<-release
		return last
	}
	late, failed := make(chan error, 2*many), make(chan error, many)
	create := func(s provider.Spec, out chan<- error) {
		_, err := a.Create(t.Context(), s)
		out <- err
	}
	for _, ref := range refs {
		go create(specOf(sign(t, time.Hour)), late)
		go func() {
			_, err := a.Exec(t.Context(), ref, command(time.Minute))
			late <- err
		}()
	}
	for range 2 * many {
		<-arrived
	}
	good := c.vars
	c.vars = map[string][]node{ofOrg: {with(modelSecret(), "replace_in", []string{"headers", "body"}), gitSecret()}}
	refused := func(what string, err error, code string) {
		t.Helper()
		if f := provider.AsFault(err); f == nil || f.Code != code || f.Effect != provider.EffectRejected || f.Outage() {
			t.Errorf("%s: %+v, want %s", what, f, code)
		}
	}
	create(specOf(sign(t, time.Hour)), failed)
	refused("the check that fails", <-failed, "secret_replace_in")
	for range many {
		go create(specOf(sign(t, time.Hour)), failed)
	}
	close(release)
	for range 2 * many {
		refused("a late one", <-late, "approval_revoked")
	}
	for range many {
		refused("one more that fails", <-failed, "secret_replace_in")
	}
	if sent := c.calls("CreateVm", "Exec"); len(sent) != 0 {
		t.Errorf("sent %d calls", len(sent))
	}
	for _, ref := range refs {
		if a.approved(ref.ID) {
			t.Errorf("%s is approved", ref.ID)
		}
	}
	c.vars = good
	delete(c.over, "ListVars")
	if _, err := a.Create(t.Context(), specOf(sign(t, time.Hour))); err != nil {
		t.Errorf("after the repair: %v", err)
	}
}

// TestALateFaultOfAPreflightStopsTheNextCommand: its own look at the secrets was good, but they can go
// away after it.
func TestALateFaultOfAPreflightStopsTheNextCommand(t *testing.T) {
	for name, tt := range map[string]struct {
		method, code string
		reply        func(c *cluster) *answer
	}{
		"a directory of another org": {"ListRegions", "wrong_org", func(c *cluster) *answer { return c.good("ListRegionsResponse", node{"org_id": "x"}) }},
		"the limit of another org": {"GetOrgMachineLimit", "wrong_org", func(c *cluster) *answer {
			return c.good("GetOrgMachineLimitResponse", node{"org_id": "x", "max_vms": 9})
		}},
		"sizes that nobody shows": {"GetOrgMachineDefaults", "permission_denied", func(c *cluster) *answer { return c.refuse(7, "", "") }},
	} {
		t.Run(name, func(t *testing.T) {
			c := agentCluster(t)
			c.guests = true
			a := c.adapter(agentConfig)
			if _, err := a.Preflight(t.Context()); err != nil {
				t.Fatal(err)
			}
			_, ref := booted(t, a)
			a.Inspect(t.Context(), ref)
			if _, err := a.Exec(t.Context(), ref, command(time.Minute)); err != nil || !a.approved(ref.ID) {
				t.Fatalf("the machine is not approved: %v", err)
			}
			c.over[tt.method] = func(request) *answer { return tt.reply(c) }
			c.forget()
			if _, err := a.Preflight(t.Context()); provider.AsFault(err) == nil || provider.AsFault(err).Code != tt.code || len(c.calls("ListVars")) != 4 {
				t.Fatalf("the preflight: %v, want %s after a good look at the secrets", err, tt.code)
			}
			delete(c.over, tt.method)
			c.vars = map[string][]node{}
			c.forget()
			_, err := a.Exec(t.Context(), ref, command(time.Minute))
			if f := provider.AsFault(err); f == nil || f.Code != "secret_missing" || f.Effect != provider.EffectRejected || len(c.calls("ListVars")) == 0 || len(c.calls("Exec")) != 0 {
				t.Errorf("%v after %d looks at the variables and %d commands", err, len(c.calls("ListVars")), len(c.calls("Exec")))
			}
		})
	}
}

// TestAGoodPreflightStopsNoCheck: the gate asks again while jobs run.
func TestAGoodPreflightStopsNoCheck(t *testing.T) {
	c := agentCluster(t)
	a := c.adapter(agentConfig)
	arrived, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var asked atomic.Bool
	c.over["ListVars"] = func(request) *answer {
		if !asked.Swap(true) {
			close(arrived)
			<-release
		}
		return nil
	}
	go func() {
		_, err := a.Create(t.Context(), specOf(sign(t, time.Hour)))
		done <- err
	}()
	<-arrived
	if _, err := a.Preflight(t.Context()); err != nil {
		t.Error(err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Error(err)
	}
}

func TestAgentCreate(t *testing.T) {
	c := agentCluster(t, "fra", "nyc")
	a := c.adapter(agentConfig)
	o, ref := booted(t, a)
	sent := c.calls("CreateVm")
	spec, _ := sent[0].in["spec"].(node)
	if got, _ := spec["secrets"].([]string); len(sent) != 1 || !slices.Equal(got, []string{"ANTHROPIC_API_KEY", "GH_TOKEN"}) || spec["env"] != nil || spec["isolated"] != true || sent[0].in["shared"] != true {
		t.Errorf("sent %+v", sent)
	}
	edited := func(where string, names []string) func(node) {
		return func(m node) {
			s, _ := m[where].(node)
			m[where] = with(s, "secrets", names)
		}
	}
	both := []string{"ANTHROPIC_API_KEY", "GH_TOKEN"}
	for name, tt := range map[string]struct {
		change func(node)
		code   string
	}{
		"as it was made":             {nil, ""},
		"in another order":           {edited("spec", []string{"GH_TOKEN", "ANTHROPIC_API_KEY"}), ""},
		"one more":                   {edited("spec", append(slices.Clone(both), hidden)), "secrets_differ"},
		"one less":                   {edited("spec", both[:1]), "secrets_differ"},
		"one twice":                  {edited("spec", append(slices.Clone(both), both[0])), "secrets_differ"},
		"none":                       {edited("spec", []string{}), "secrets_differ"},
		"one more at its birth":      {edited("created_spec", append(slices.Clone(both), hidden)), "secrets_differ"},
		"none at its birth":          {edited("created_spec", []string{}), "secrets_differ"},
		"a variable":                 {func(m node) { s, _ := m["spec"].(node); m["spec"] = with(s, "env", map[string]string{"A": hidden}) }, "has_secrets"},
		"another egress":             {edit("egress_allow", []string{modelHost}), "egress_differs"},
		"a machine that is private":  {edit("org_id", ""), "wrong_org"},
		"no isolation":               {edit("isolated", false), "not_isolated"},
		"no deletion at its timeout": {edit("delete_at_ms", 0), "no_delete_at"},
	} {
		c.change = tt.change
		obs, err := a.Inspect(t.Context(), ref)
		f := provider.AsFault(err)
		if tt.code == "" && (f != nil || obs.Phase != provider.PhaseReady || obs.Owner != o) || tt.code != "" && (f == nil || f.Code != tt.code || obs.Phase == provider.PhaseReady || strings.Contains(f.Error(), hidden)) {
			t.Errorf("%s: %+v %+v", name, obs, f)
		}
	}
	// A reaper has no profile. It still has to know whose machine this is.
	c.change = nil
	if obs, err := c.adapter(nil).Inspect(t.Context(), ref); provider.AsFault(err) == nil || obs.Owner != o {
		t.Errorf("a reaper: %+v %v", obs, err)
	}
	if rows, err := rowsOf(t, c.adapter(nil)); err != nil || len(rows) != 1 || rows[0].Owner != o {
		t.Errorf("the list of a reaper: %+v %v", rows, err)
	}
}

func TestStrictProfileTakesNoSecret(t *testing.T) {
	for name, vars := range map[string]map[string][]node{
		"one that is unattached": {ofOrg: {modelSecret()}}, "one for every machine": {ofOrg: {with(modelSecret(), "scope", "all")}}, "one of the person": {"/secret": {modelSecret()}}, "a variable": {"/env": {{"name": "A"}}},
	} {
		c := newCluster(t)
		c.vars = vars
		a := c.adapter(func(cfg *Config) { cfg.DenyEgress = true })
		_, err := a.Preflight(t.Context())
		if f := provider.AsFault(err); f == nil || f.Code != "ambient_vars" || a.Traits().Posture != provider.PostureStrict {
			t.Errorf("%s: %+v, posture %q", name, f, a.Traits().Posture)
		}
	}
}

func TestAgentConformance(t *testing.T) {
	for _, h2 := range []bool{false, true} {
		t.Run(fmt.Sprintf("h2=%v", h2), func(t *testing.T) {
			t.Parallel()
			c := agentCluster(t, "fra", "nyc")
			c.guests, c.bootPolls = true, 1
			wire := c.serve(h2)
			a := c.adapter(func(cfg *Config) { agentConfig(cfg); cfg.Transport = wire })
			providertest.Conformance(t, providertest.Harness{Provider: a, Keys: providertest.TestKeyring(t), Pool: provider.NewPoolID()})
			if len(c.vms) != 0 {
				t.Errorf("%d machines are left", len(c.vms))
			}
			_, ref := booted(t, a)
			for range c.bootPolls + 1 {
				if _, err := a.Inspect(t.Context(), ref); err != nil {
					t.Fatal(err)
				}
			}
			res, err := a.Exec(t.Context(), ref, provider.Command{CallID: "l-1", Script: `case $ANTHROPIC_API_KEY$GH_TOKEN in bxds_*bxds_*) echo both ;; *) echo no ;; esac; ( eval 'x=${HOME:0:6}' ) 2>/dev/null && echo bash`, Timeout: time.Minute})
			if said := string(res.Stdout); err != nil || !strings.HasPrefix(said, "both\n") || strings.HasSuffix(posixShell(), "dash") && said != "both\n" {
				t.Errorf("%q %v", said, err)
			}
			a.Delete(t.Context(), ref, "k")
		})
	}
}
