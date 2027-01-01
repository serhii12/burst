package boxd

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
)

const (
	name       = "boxd"
	endpoint   = "https://boxd.sh:9443"
	workDir    = "/home/boxd/burst"
	mediaType  = "application/grpc-web+proto"
	denyAll    = "none"
	defaultMax = 512 << 20
	destroyed  = "destroyed"
)

type Config struct {
	Account        provider.AccountKey
	Key            func() string
	Pacer          *httpx.Pacer
	UserAgent      string
	BaseURL        string
	Transport      http.RoundTripper
	Region         string
	Egress         []string
	DenyEgress     bool
	MaxSourceBytes int64
	Size           provider.Size

	AllowHostBoundSecrets []string
}

var _ provider.Provider = (*Adapter)(nil)

type Adapter struct {
	c       Config
	host    string
	base    lane
	dir     atomic.Pointer[directory]
	org     atomic.Pointer[orgRow] // ListVars wants its slug, not its ID
	noVars  atomic.Bool
	checked approvals
}

func New(c Config) (*Adapter, error) {
	if id := c.Account.AccountID; c.Account.Provider != name || !plain(id) || len(id) > maxID || c.Key == nil {
		return nil, errors.New("boxd: account or key is missing, account_id is the ID of the org")
	}
	if c.BaseURL == "" {
		c.BaseURL = endpoint
	}
	host, port, err := httpx.Origin(c.BaseURL)
	if err != nil {
		return nil, fmt.Errorf("boxd: base_url: %w", err)
	}
	if c.DenyEgress && len(c.Egress) > 0 {
		return nil, errors.New("boxd: set either egress or deny_egress")
	}
	if err := checkSecrets(c); err != nil {
		return nil, err
	}
	c.AllowHostBoundSecrets = slices.Sorted(slices.Values(c.AllowHostBoundSecrets))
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
		c.Transport = httpx.NewTransport()
	}
	a := &Adapter{c: c, host: host}
	a.base = lane{http: a.client(host, port)}
	return a, nil
}

func (a *Adapter) Traits() provider.Traits {
	t := provider.Traits{
		Provider: name, Account: a.c.Account, MaxTTL: 23*time.Hour + 50*time.Minute,
		Backstop: provider.BackstopHardDelete, MaxSourceBytes: a.c.MaxSourceBytes, AwakeMiB: 0,
	}
	if a.agent() {
		t.Posture, t.Secrets = provider.PostureAgentProxy, slices.Clone(a.c.AllowHostBoundSecrets)
	}
	return t
}

func plain(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(c rune) bool { return c <= ' ' || c > '~' })
}

func boxSize(s provider.Size) (string, machineSize, bool) {
	switch s {
	case provider.SizeSmall:
		return "2x8", machineSize{2, 8 << 30}, true
	case provider.SizeMedium:
		return "4x16", machineSize{4, 16 << 30}, true
	case provider.SizeLarge:
		return "8x32", machineSize{8, 32 << 30}, true
	}
	return "", machineSize{}, false
}

func (a *Adapter) Preflight(ctx context.Context) (info provider.AccountInfo, err error) {
	defer func() {
		if err != nil {
			a.revoke() // a good look at the secrets must not outlive a later fault
		}
	}()
	info.Account = a.c.Account
	e, id := errand{op: "preflight"}, a.c.Account.AccountID
	if _, err := a.member(ctx, e); err != nil {
		return info, err
	}
	info.VerifiedID = id
	if err := a.checkVars(ctx, e, ""); err != nil {
		return info, err
	}
	if err := a.checkProxies(ctx, e); err != nil {
		return info, err
	}
	d, err := a.load(ctx, e, true)
	if err != nil {
		return info, err
	}
	l, err := d.target(e.op, a.c.Region)
	if err != nil {
		return info, err
	}
	sizes, err := unary(ctx, a, call{errand: e, method: getSizes, lane: a.base, message: encodeName(id), replay: true}, decodeSizes)
	if err != nil {
		return info, err
	}
	if text, want, ok := boxSize(a.c.Size); ok && (want.cpus > sizes.ceiling.cpus || want.memory > sizes.ceiling.memory) && !slices.Contains(sizes.granted, want) {
		return info, provider.Reject(provider.FaultConfig, name, e.op, "the org may not have a machine of %s (vCPU x GiB), choose another --size", text)
	}
	limit, err := unary(ctx, a, call{errand: e, method: getLimit, lane: l, message: encodeName(id), replay: true}, decodeLimit)
	if err != nil {
		return info, err
	}
	if limit.org != "" && limit.org != id {
		return info, wrongOrg(e.op)
	}
	info.PaidPlan = limit.most > 2
	info.Balance = append(info.Balance, fmt.Sprintf("%d of %d machines in use", limit.now, limit.most))
	if limit.now >= limit.most {
		info.Warnings = append(info.Warnings, "the org has no free machine, a create must wait")
	}
	keep := "zero variables"
	if a.agent() {
		keep = "only the secrets of this profile"
	}
	info.Warnings = append(info.Warnings, "boxd is experimental: verify on a live cluster and keep a dedicated org with "+keep)
	return info, nil
}

func (a *Adapter) member(ctx context.Context, e errand) (*orgRow, error) {
	id := a.c.Account.AccountID
	r, err := unary(ctx, a, call{errand: e, method: listOrgs, lane: a.base, replay: true}, decodeOrgs)
	if err != nil {
		a.revoke() // an old answer must not outlive a check that fails
		return nil, err
	}
	if i := slices.IndexFunc(r.orgs, func(o orgRow) bool { return o.id == id }); i >= 0 {
		o := r.orgs[i]
		o.slug = cmp.Or(o.slug, id)
		a.org.Store(&o)
		return &o, nil
	}
	a.revoke()
	f := provider.Reject(provider.FaultConfig, name, e.op, "the key can't see org %q, compare account_id with the IDs of your orgs", id)
	if slices.ContainsFunc(r.orgs, func(o orgRow) bool { return o.slug == id || o.name == id }) {
		f.Err = fmt.Errorf("account_id %q is the name of an org, but burst needs its ID", id)
	}
	f.Status = http.StatusOK
	return nil, f
}

// The public address of a machine finds a dev server by itself, also in one that is isolated.
func (a *Adapter) checkProxies(ctx context.Context, e errand) error {
	closed, err := unary(ctx, a, call{errand: e, method: getProxyAuth, lane: a.base, message: encodeName(a.c.Account.AccountID), replay: true}, decodeProxyAuth)
	if err != nil || closed {
		return err
	}
	f := provider.Reject(provider.FaultConfig, name, e.op, "the org leaves https://NAME.boxd.sh of each sandbox open to the internet, run: boxd manage defaults set proxy-auth on")
	f.Status, f.Code = http.StatusOK, "proxy_auth_off"
	return f
}

// Only the name of the machine keeps two creates of one lease apart, so a name that is taken is
// looked at.
func (a *Adapter) Create(ctx context.Context, s provider.Spec) (provider.Observation, error) {
	var none provider.Observation
	e, labels := errand{op: "create"}, s.Owner.Labels()
	size, _, ok := boxSize(s.Size)
	switch {
	case !ok:
		return none, provider.Reject(provider.FaultConfig, name, e.op, "size is not set")
	case s.TTL <= 0 || s.TTL > a.Traits().MaxTTL:
		return none, provider.Reject(provider.FaultConfig, name, e.op, "a TTL of %s is not possible, the longest is %s", s.TTL, a.Traits().MaxTTL)
	case s.Owner == provider.Owner{} || provider.OwnerFromLabels(a.c.Account, labels) != s.Owner:
		return none, provider.Reject(provider.FaultTerminal, name, e.op, "the owner is incomplete")
	}
	d, _, err := a.directory(ctx, e)
	if err != nil {
		return none, unsent(err)
	}
	l, err := d.target(e.op, a.c.Region)
	if err != nil {
		return none, err
	}
	if a.agent() {
		if err := a.checkVars(ctx, e, ""); err != nil {
			return none, unsent(err)
		}
	}
	if err := a.checkProxies(ctx, e); err != nil {
		return none, unsent(err)
	}
	r, err := unary(ctx, a, call{errand: e, method: createVM, lane: l, message: createRequest{
		name: s.Owner.Name(), org: a.c.Account.AccountID, size: size, labels: labels, egress: a.c.Egress, secrets: a.c.AllowHostBoundSecrets,
		deleteAfter: uint64(provider.CeilSeconds(s.TTL+5*time.Minute, 60, 86400)),
	}.encode()}, decodeCreated)
	if f := provider.AsFault(err); f != nil && (f.Kind == provider.FaultTerminal && f.Status == http.StatusConflict || f.Kind == provider.FaultConfig && f.Code == "failed_precondition") {
		return a.adopt(ctx, e, l, s.Owner, size, err)
	}
	if err != nil {
		return none, err
	}
	if m := r.machine; r.name != s.Owner.Name() || !machineID(r.id) || m != nil && (m.id != r.id || m.region != "" && m.region != l.id) {
		return none, e.broken(ctx, replyError("names another machine"))
	}
	return provider.Observation{Ref: provider.Ref{ID: joinRef(l.id, r.id)}, Phase: provider.PhasePending}, nil
}

func unsent(err error) error {
	f := *provider.AsFault(err)
	f.Effect = provider.EffectRejected
	return &f
}

// A machine is ours only when it was born with exactly our labels.
func (a *Adapter) adopt(ctx context.Context, e errand, l lane, o provider.Owner, size string, cause error) (provider.Observation, error) {
	taken := &provider.Fault{Kind: provider.FaultRetryable, Provider: name, Op: e.op, Status: http.StatusConflict, Code: "name_taken", Err: errors.New("the name of the sandbox is taken")}
	m, err := unary(ctx, a, call{errand: e, method: getVM, lane: l, message: encodeName(o.Name()), replay: true}, decodeOneMachine)
	if err != nil {
		if provider.AsFault(cause).Status != http.StatusConflict && provider.AsFault(err).Kind == provider.FaultGone {
			return provider.Observation{}, cause
		}
		if provider.AsFault(err).Kind == provider.FaultCanceled {
			taken.Kind, taken.Code = provider.FaultCanceled, "" // the conflict stays an answer, so this is no outage
		}
		taken.Err = fmt.Errorf("the name of the sandbox is taken, and nobody knows by whom: %w", err)
		return provider.Observation{}, taken
	}
	id, err := l.name(e.op, o.Name(), m)
	if err != nil || m.name != o.Name() {
		return provider.Observation{}, e.broken(ctx, replyError("names another machine"))
	}
	if a.owner(m) != o {
		taken.Effect = provider.EffectRejected
		return provider.Observation{}, taken
	}
	if m.born.size != size || !maps.Equal(m.born.labels, o.Labels()) {
		return provider.Observation{}, taken
	}
	return provider.Observation{Ref: provider.Ref{ID: id}, Phase: provider.PhasePending}, nil
}

// owner reads whose a machine is. Labels can be edited, and a fork gets a copy of them. So
// they count only for a machine that was born with them and is no copy.
func (a *Adapter) owner(m machine) provider.Owner {
	if id := a.c.Account.AccountID; m.org != id || m.payer != id || m.copied || m.born == nil {
		return provider.Owner{}
	}
	for key := range (provider.Owner{}).Labels() {
		if born, ok := m.born.labels[key]; !ok || born != m.labels[key] {
			return provider.Owner{}
		}
	}
	return provider.OwnerFromLabels(a.c.Account, m.labels)
}

// phase never says gone: boxd has no status for that, only "not found".
func (m machine) phase() provider.Phase {
	switch m.status {
	case "pending", "starting", "migrating":
		return provider.PhasePending
	case "running":
		return provider.PhaseReady
	case "suspended", "hibernated", "stopped":
		return provider.PhaseInactive
	case "failed":
		return provider.PhaseFailed
	}
	return provider.PhaseUnknown
}

func (m machine) reason() string {
	if m.status == "failed" {
		return cmp.Or(provider.SafeCode(m.failure), m.status)
	}
	return provider.SafeCode(m.status)
}

func (m machine) birth() time.Time {
	if m.created <= 0 {
		return time.Time{}
	}
	return time.Unix(m.created, 0).UTC()
}

func (a *Adapter) Inspect(ctx context.Context, ref provider.Ref) (provider.Observation, error) {
	obs, e := provider.Observation{Ref: ref}, errand{op: "inspect", cleanup: ref.DeleteOp != ""}
	l, id, err := a.find(ctx, e, ref.ID)
	if err != nil {
		return obs, err
	}
	m, err := unary(ctx, a, call{errand: e, method: getVM, lane: l, message: encodeName(id), replay: true}, decodeOneMachine)
	if f := provider.AsFault(err); f != nil && f.Kind == provider.FaultGone {
		obs.Phase = provider.PhaseGone
		return obs, nil
	}
	if err != nil {
		return obs, err
	}
	obs.Ref.ID, err = l.name(e.op, ref.ID, m)
	if err == nil {
		err = named(e.op, ref.ID, obs.Ref.ID)
	}
	if err != nil {
		return obs, err
	}
	if m.org != a.c.Account.AccountID {
		return obs, &provider.Fault{Provider: name, Op: e.op, Status: http.StatusOK, Code: "wrong_org", Err: errors.New("the reply is about a sandbox outside of the org")}
	}
	obs.Ref.WorkDir, obs.Phase, obs.Reason, obs.Created, obs.Owner = workDir, m.phase(), m.reason(), m.birth(), a.owner(m)
	if m.deleteAt > 0 {
		obs.Cutoff = time.UnixMilli(m.deleteAt).UTC()
	}
	if obs.Phase == provider.PhaseReady && ref.DeleteOp == "" {
		if f := a.unfit(m, obs); f != nil {
			obs.Phase = provider.PhaseUnknown
			return obs, f
		}
	}
	return obs, nil
}

func (a *Adapter) unfit(m machine, obs provider.Observation) *provider.Fault {
	bad := func(kind provider.FaultKind, code, why string) *provider.Fault {
		return &provider.Fault{Kind: kind, Effect: provider.EffectAccepted, Provider: name, Op: "inspect", Status: http.StatusOK, Code: code, Err: errors.New(why)}
	}
	_, size, sized := boxSize(a.c.Size)
	owned := obs.Owner != provider.Owner{}
	switch {
	case !m.isolated:
		return bad(provider.FaultIsolation, "not_isolated", "the sandbox can reach other machines of the org")
	case !m.noSSH:
		return bad(provider.FaultIsolation, "ssh_open", "the sandbox answers on SSH")
	case m.networks > 0:
		return bad(provider.FaultIsolation, "unexpected_network", "the sandbox is in a network of the org")
	case !slices.Equal(unique(m.egress), unique(a.c.Egress)):
		return bad(provider.FaultIsolation, "egress_differs", "the sandbox has other egress rules than the profile")
	case m.spec == nil || m.born == nil:
		return bad(provider.FaultIsolation, "spec_drift", "the cloud doesn't say what the sandbox was made from")
	case m.spec.env+m.born.env > 0 || !a.agent() && len(m.spec.secrets)+len(m.born.secrets) > 0:
		return bad(provider.FaultIsolation, "has_secrets", "the sandbox got variables or secrets")
	case !slices.Equal(slices.Sorted(slices.Values(m.spec.secrets)), a.c.AllowHostBoundSecrets) || !slices.Equal(slices.Sorted(slices.Values(m.born.secrets)), a.c.AllowHostBoundSecrets):
		return bad(provider.FaultIsolation, "secrets_differ", "the sandbox has other secrets than the profile")
	case !m.spec.bare() || !m.born.bare():
		return bad(provider.FaultIsolation, "spec_drift", "the sandbox got more than burst asked for")
	case m.os != "" && m.os != "linux":
		return bad(provider.FaultConfig, "wrong_os", "the sandbox runs no Linux")
	case m.deleteAt <= 0 || owned && (obs.Cutoff.Before(obs.Owner.Expires) || obs.Cutoff.After(obs.Owner.Expires.Add(20*time.Minute))):
		return bad(provider.FaultConfig, "no_delete_at", "the sandbox has no usable delete time")
	case m.suspendAfter != 0:
		return bad(provider.FaultConfig, "suspends_when_idle", "the cluster would suspend a quiet job")
	case owned && m.hibernateAfter != 0 && m.created+int64(m.hibernateAfter) < obs.Owner.Expires.Unix():
		return bad(provider.FaultConfig, "hibernates_early", "the cluster would hibernate a quiet job before its deadline, use a shorter --ttl or a longer timeout of the cluster")
	case sized && m.size != size:
		return bad(provider.FaultConfig, "wrong_size", "the sandbox has another size than the profile")
	}
	return nil
}

func (s machineSpec) bare() bool {
	return !s.based && !s.assigned && s.networks+s.connections+s.agents+s.afterBoot == 0
}

func unique(list []string) []string { return slices.Compact(slices.Sorted(slices.Values(list))) }

func (a *Adapter) List(ctx context.Context, pool string) iter.Seq2[provider.Sandbox, error] {
	return func(yield func(provider.Sandbox, error) bool) {
		e := errand{op: "list", cleanup: true}
		if !provider.ValidPool(pool) {
			yield(provider.Sandbox{}, provider.Reject(provider.FaultTerminal, name, e.op, "%q is no pool", provider.SafeCode(pool)))
			return
		}
		d, err := a.load(ctx, e, false)
		if err != nil {
			yield(provider.Sandbox{}, err)
			return
		}
		todo, swept, counted, seen := d.enabled(), map[string]bool{}, map[string]bool{}, map[string]bool{}
		for {
			for _, region := range todo {
				rows, err := a.sweep(ctx, e, d, region, seen, counted)
				if err != nil {
					yield(provider.Sandbox{}, err)
					return
				}
				swept[region] = true
				for _, sb := range rows {
					if sb.RawLabels[provider.LabelPool] == pool && !yield(sb, nil) {
						return
					}
				}
			}
			todo = nil
			for _, region := range slices.Sorted(maps.Keys(counted)) {
				if swept[region] {
					continue
				}
				if _, ok := d.lanes[region]; !ok {
					yield(provider.Sandbox{}, unswept(e, region))
					return
				}
				todo = append(todo, region)
			}
			if len(swept) == 0 {
				yield(provider.Sandbox{}, unswept(e, d.home))
				return
			}
			if len(todo) == 0 {
				return
			}
		}
	}
}

func unswept(e errand, region string) *provider.Fault {
	return &provider.Fault{Kind: provider.FaultRetryable, Provider: name, Op: e.op, Status: http.StatusOK, Code: "unswept_region", Err: fmt.Errorf("the org has machines in region %q, which burst can't ask", provider.SafeCode(region))}
}

func (a *Adapter) sweep(ctx context.Context, e errand, d *directory, region string, seen, counted map[string]bool) ([]provider.Sandbox, error) {
	l, err := d.lane(e.op, region)
	if err != nil {
		return nil, err
	}
	r, err := unary(ctx, a, call{errand: e, method: listVMs, lane: l, message: encodeRowsRequest(a.c.Account.AccountID), most: rowsMax, replay: true}, decodeRows)
	if err != nil {
		return nil, err
	}
	var out []provider.Sandbox
	for _, m := range r.machines {
		id, err := l.name(e.op, "", m)
		if err != nil {
			return nil, err
		}
		if seen[id] {
			return nil, e.broken(ctx, replyError("names one machine twice"))
		}
		seen[id] = true
		out = append(out, provider.Sandbox{ID: id, Owner: a.owner(m), RawLabels: m.labels, Created: m.birth(), Phase: m.phase(), Reason: m.reason()})
	}
	for _, p := range r.elsewhere {
		if p.count > 0 {
			counted[p.region] = true
		}
	}
	return out, nil
}

// The reply only says that the cloud has begun. The next Inspect brings the proof.
func (a *Adapter) Delete(ctx context.Context, ref provider.Ref, _ string) (provider.Observation, error) {
	obs, e := provider.Observation{Ref: ref}, errand{op: "delete", cleanup: true}
	a.checked.drop(ref.ID)
	l, id, err := a.find(ctx, e, ref.ID)
	if err != nil {
		return obs, err
	}
	_, err = unary(ctx, a, call{errand: e, method: destroyVM, lane: l, message: encodeName(id), replay: true}, decodeNothing)
	switch f := provider.AsFault(err); {
	case f == nil:
		obs.Phase, obs.Ref.DeleteOp = provider.PhaseRemoving, destroyed
		return obs, nil
	case f.Kind == provider.FaultGone:
		obs.Phase = provider.PhaseGone
		return obs, nil
	}
	return obs, err
}
