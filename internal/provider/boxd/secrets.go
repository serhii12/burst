package boxd

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"

	"github.com/serhii12/burst/internal/provider"
)

const maxSecrets = 8

func checkSecrets(c Config) error {
	names := c.AllowHostBoundSecrets
	switch {
	case len(names) == 0:
		return nil
	case len(names) > maxSecrets:
		return fmt.Errorf("boxd: allow_host_bound_secrets takes at most %d names", maxSecrets)
	case c.DenyEgress:
		return errors.New("boxd: allow_host_bound_secrets can't go with deny_egress, because the hosts of a secret stay open")
	case len(c.Egress) == 0:
		return errors.New("boxd: allow_host_bound_secrets needs egress, a list with each host of each secret")
	case slices.ContainsFunc(c.Egress, func(e string) bool { return e == "*" || strings.HasSuffix(e, "/0") }):
		return errors.New("boxd: allow_host_bound_secrets needs an egress that names its hosts, not all of them")
	}
	for i, s := range names {
		if !secretName(s) { // never quoted, because it may be the secret itself
			return fmt.Errorf("boxd: allow_host_bound_secrets: entry %d is no name such as ANTHROPIC_API_KEY, of up to 64 characters, which ends in _KEY, _TOKEN or _SECRET", i+1)
		}
		if slices.Index(names, s) != i {
			return fmt.Errorf("boxd: allow_host_bound_secrets has %s twice", s)
		}
	}
	return nil
}

// The scan in the guest takes only such a name for the login of an agent.
func secretName(s string) bool {
	for _, end := range []string{"_KEY", "_TOKEN", "_SECRET"} {
		if strings.HasSuffix(s, end) {
			return s != end && provider.ValidSecret(s)
		}
	}
	return false
}

// exactHost refuses a pattern, a port and an address.
func exactHost(s string) bool {
	parts := strings.Split(s, ".")
	last := parts[len(parts)-1]
	return len(parts) > 1 && !slices.Contains(parts, "") && last[0] >= 'a' && last[0] <= 'z' &&
		!strings.ContainsFunc(s, func(c rune) bool { return (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' && c != '.' })
}

// approvals remembers the machines whose variables were checked. A check that fails takes all of
// them back, also one that is still on its way.
type approvals struct {
	mu    sync.Mutex
	round int
	refs  map[string]bool
}

func (p *approvals) holds(ref string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.refs[ref]
}

func (p *approvals) now() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.round
}

func (p *approvals) add(round int, ref string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if round != p.round {
		return false
	}
	if p.refs == nil {
		p.refs = map[string]bool{}
	}
	if ref != "" { // a create has no machine yet
		p.refs[ref] = true
	}
	return true
}

func (p *approvals) drop(ref string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.refs, ref)
}

func (p *approvals) clear() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.round++
	clear(p.refs)
}

func (a *Adapter) agent() bool { return len(a.c.AllowHostBoundSecrets) > 0 }

func (a *Adapter) approved(ref string) bool {
	if a.agent() {
		return a.checked.holds(ref)
	}
	return a.noVars.Load()
}

func (a *Adapter) revoke() {
	a.noVars.Store(false)
	a.checked.clear()
}

// boxd puts variables of the org or the person into every machine, and no create can keep them out.
// An admin can change a secret between two leases, so with secrets each machine gets its own check.
func (a *Adapter) checkVars(ctx context.Context, e errand, ref string) error {
	if !a.agent() {
		a.noVars.Store(false)
		err := a.askVars(ctx, e)
		a.noVars.Store(err == nil)
		return err
	}
	round := a.checked.now()
	if err := a.askVars(ctx, e); err != nil {
		a.revoke()
		return err
	}
	if !a.checked.add(round, ref) {
		f := provider.Reject(provider.FaultRetryable, name, e.op, "another check of the secrets failed while this one ran")
		f.Status, f.Code = http.StatusOK, "approval_revoked"
		return f
	}
	return nil
}

func (a *Adapter) askVars(ctx context.Context, e errand) error {
	org := a.org.Load()
	if org == nil || a.agent() { // an admin can lose that role at any time, and then the lists hide secrets
		var err error
		if org, err = a.member(ctx, e); err != nil {
			return err
		}
	}
	if a.agent() && !org.admin {
		return unsafeVars(e.op, "not_admin", "allow_host_bound_secrets needs the key of an admin of the org, because no other key sees every secret")
	}
	var ours map[string][]string
	for _, owner := range []string{org.slug, ""} {
		for _, kind := range []string{"env", "secret"} {
			c := call{errand: e, method: listVars, lane: a.base, message: encodeVarsRequest(owner, kind), replay: true}
			if kind == "secret" && a.agent() {
				rows, err := unary(ctx, a, c, decodeSecrets)
				if err != nil {
					return err
				}
				hosts, err := a.vetSecrets(e.op, rows)
				if err != nil {
					return err
				}
				if owner != "" {
					ours = hosts
				}
				if err := a.compareSecrets(e.op, ours, hosts); err != nil {
					return err
				}
				continue
			}
			n, err := unary(ctx, a, c, decodeVars)
			if err != nil {
				return err
			}
			if n > 0 {
				return unsafeVars(e.op, "ambient_vars", "%d variables of the kind %q would reach every sandbox, use an org and an account without any", n, kind)
			}
		}
	}
	return nil
}

func unsafeVars(op, code, format string, args ...any) error {
	f := provider.Reject(provider.FaultConfig, name, op, format, args...)
	f.Status, f.Code = http.StatusOK, code
	return f
}

// vetSecrets returns the hosts of each secret. No fault names one that the profile doesn't.
func (a *Adapter) vetSecrets(op string, rows []secretRow) (map[string][]string, error) {
	hosts := map[string][]string{}
	for _, s := range rows {
		_, twice := hosts[s.name]
		switch {
		case s.kind != "secret" || s.valued:
			return nil, unsafeVars(op, "ambient_vars", "the list of secrets has an entry that is none or that shows its value")
		case !slices.Contains(a.c.AllowHostBoundSecrets, s.name):
			return nil, unsafeVars(op, "undeclared_secret", "the org or the account has a secret that allow_host_bound_secrets doesn't name, use an org with only the secrets of this profile")
		case twice:
			return nil, unsafeVars(op, "secret_ambiguous", "there are two secrets with the name %s", s.name)
		case s.scope != "unattached":
			return nil, unsafeVars(op, "secret_reaches_all", "%s reaches more than the sandboxes of burst, its scope must be unattached", s.name)
		case len(s.domains) == 0:
			return nil, unsafeVars(op, "raw_secret", "%s has no hosts, so its value would be in the sandbox", s.name)
		case slices.ContainsFunc(s.domains, func(d string) bool { return !exactHost(d) || !slices.Contains(a.c.Egress, d) }):
			return nil, unsafeVars(op, "secret_host_mismatch", "%s has a host that is a pattern or that egress doesn't name", s.name)
		case !slices.Equal(s.replaceIn, []string{"headers"}):
			return nil, unsafeVars(op, "secret_replace_in", "%s must be replaced in headers and nowhere else", s.name)
		}
		hosts[s.name] = unique(s.domains)
	}
	return hosts, nil
}

// boxd shows the secrets of the org in the list of the person too, and no row says whose it is. So
// a row there has to be the one of the org.
func (a *Adapter) compareSecrets(op string, ours, hosts map[string][]string) error {
	for _, s := range a.c.AllowHostBoundSecrets {
		if _, ok := ours[s]; !ok {
			return unsafeVars(op, "secret_missing", "the org has no secret %s", s)
		}
	}
	for _, s := range slices.Sorted(maps.Keys(hosts)) {
		if !slices.Equal(ours[s], hosts[s]) {
			return unsafeVars(op, "secret_ambiguous", "the account has another secret with the name %s", s)
		}
	}
	return nil
}
