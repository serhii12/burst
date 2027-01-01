package daytona

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
)

const (
	name       = "daytona"
	controlURL = "https://api.daytona.com"
	toolboxURL = controlURL + "/toolbox"
	walletURL  = "https://app.daytona.com/dashboard/billing/wallet"
	guestUser  = "burst"

	replyMax  = 1 << 20
	listMax   = 32 << 20
	logMax    = 16 << 20
	sourceMax = 32 << 20

	maxTTL        = 23*time.Hour + 50*time.Minute
	lifeMargin    = 120 // seconds after the TTL
	createTimeout = 120 // seconds
	bindingLife   = 5 * time.Minute
	maxRules      = 128
)

type Config struct {
	Account   provider.AccountKey
	Key       func() string
	Pacer     *httpx.Pacer
	UserAgent string
	Transport http.RoundTripper

	// Only tests set these two. A reply that names another toolbox is refused.
	ControlURL string
	ToolboxURL string

	ReaperOnly     bool
	Image          string
	Region         string
	Network        string
	Domains        []string
	Passthrough    []string
	CIDRs          []string
	AllowUncapped  bool
	MaxSourceBytes int64
	Size           provider.Size
}

type Adapter struct {
	c       Config
	rules   rules
	turn    chan struct{}
	bound   atomic.Pointer[control]
	allowed atomic.Pointer[allowance]

	mu       sync.Mutex
	admitted map[string]admission
	changes  uint64
}

var _ provider.Provider = (*Adapter)(nil)

func New(c Config) (*Adapter, error) {
	if c.ControlURL == "" {
		c.ControlURL = controlURL
	}
	if c.ToolboxURL == "" {
		c.ToolboxURL = toolboxURL
	}
	if c.MaxSourceBytes <= 0 || c.MaxSourceBytes > sourceMax {
		c.MaxSourceBytes = sourceMax
	}
	switch {
	case c.Account.Provider != name || c.Key == nil:
		return nil, errors.New("daytona: account or key is missing")
	case !tenantID(c.Account.AccountID):
		return nil, errors.New("daytona: account_id must be the ID of the project, a UUID in lower case")
	case c.Image == "" && !c.ReaperOnly:
		return nil, errors.New("daytona: image is missing, set the ID of an image that has git")
	case c.Image != "" && !pinnedImage(c.Image):
		return nil, errors.New("daytona: image must be the img_ ID of an image, or a name with its digest such as repo@sha256:..., because a name or a tag can mean another image tomorrow")
	case c.Region != "" && !plainID(c.Region):
		return nil, errors.New("daytona: region must be one ID such as us")
	}
	network, err := egress(c)
	if err != nil {
		return nil, err
	}
	if c.Transport == nil {
		c.Transport = httpx.NewTransport()
	}
	return &Adapter{c: c, rules: network, turn: make(chan struct{}, 1), admitted: map[string]admission{}}, nil
}

// Ranges without a list of domains would let DNS lookups of any name out, and those can carry data.
func egress(c Config) (rules, error) {
	r := rules{BlockAll: true, Domains: []string{}, CIDRs: []string{}, Passthrough: []string{}}
	switch {
	case c.Network != "" && c.Network != "deny-all" && c.Network != "allow-all":
		return r, errors.New(`daytona: network must be "deny-all" or "allow-all"`)
	case c.Network == "allow-all" && len(c.Domains)+len(c.Passthrough)+len(c.CIDRs) > 0:
		return r, errors.New(`daytona: network "allow-all" takes no allow list`)
	case c.Network == "allow-all":
		r.BlockAll, r.Domains = false, nil
		return r, nil
	case len(c.CIDRs) > 0 && c.Domains == nil:
		return r, errors.New("daytona: allow_cidrs needs allow_domains, which may be an empty list, or DNS stays open")
	}
	for _, d := range c.Domains {
		clean, ok := domain(d)
		if !ok {
			return r, fmt.Errorf("daytona: allow_domains: %q is no domain", d)
		}
		if !slices.Contains(r.Domains, clean) {
			r.Domains = append(r.Domains, clean)
		}
	}
	for _, d := range c.Passthrough {
		clean, ok := domain(d)
		if !ok || !slices.Contains(r.Domains, clean) {
			return r, fmt.Errorf("daytona: passthrough_domains: %q is not in allow_domains", d)
		}
		if !slices.Contains(r.Passthrough, clean) {
			r.Passthrough = append(r.Passthrough, clean)
		}
	}
	if n := len(r.Passthrough); n > 0 && n == len(r.Domains) {
		return r, errors.New("daytona: passthrough_domains must leave out at least one of allow_domains")
	}
	for _, s := range c.CIDRs {
		p, err := netip.ParsePrefix(s)
		if err != nil || !p.Addr().Is4() || p.Masked().String() != s || p.Bits() == 0 {
			return r, fmt.Errorf("daytona: allow_cidrs: %q is no IPv4 range such as 10.0.0.0/8", s)
		}
		if !slices.Contains(r.CIDRs, s) {
			r.CIDRs = append(r.CIDRs, s)
		}
	}
	if len(r.Domains)+len(r.CIDRs) > maxRules {
		return r, fmt.Errorf("daytona: allow_domains and allow_cidrs have more than %d entries", maxRules)
	}
	return r, nil
}

// The Kelvin sign becomes a plain k in lower case, so a name with other than ASCII letters stays as it is.
func lower(s string) string {
	if strings.ContainsFunc(s, func(c rune) bool { return c > '~' }) {
		return s
	}
	return strings.ToLower(s)
}

func domain(s string) (string, bool) {
	s = lower(strings.TrimSuffix(s, "."))
	labels := strings.Split(s, ".")
	bad := len(s) > 253 || len(labels) < 2 || strings.Trim(labels[len(labels)-1], "0123456789") == "" || slices.ContainsFunc(labels, func(l string) bool {
		return l == "" || len(l) > 63 || l[0] == '-' || l[len(l)-1] == '-' || strings.ContainsFunc(l, func(c rune) bool { return !small(c) && c != '-' })
	})
	return s, !bad
}

func small(c rune) bool { return c >= 'a' && c <= 'z' || c >= '0' && c <= '9' }

func pinnedImage(s string) bool {
	if id, ok := strings.CutPrefix(s, "img_"); ok && id != "" && len(s) <= 128 && !strings.ContainsFunc(id, func(c rune) bool { return !small(c) && (c < 'A' || c > 'Z') && c != '_' && c != '-' }) {
		return true
	}
	repo, sum, ok := strings.Cut(s, "@sha256:")
	if !ok || len(repo) > 255 || len(sum) != 64 || strings.Trim(sum, "0123456789abcdef") != "" {
		return false
	}
	parts := strings.Split(repo, "/")
	if host, port, found := strings.Cut(parts[0], ":"); found && len(parts) > 1 && port != "" && strings.Trim(port, "0123456789") == "" {
		parts[0] = host
	}
	return !slices.ContainsFunc(parts, func(p string) bool {
		return p == "" || !small(rune(p[0])) || !small(rune(p[len(p)-1])) || strings.ContainsFunc(p, func(c rune) bool { return !small(c) && !strings.ContainsRune("._-", c) })
	})
}

func cores(s provider.Size) (n, memory int, ok bool) {
	switch s {
	case provider.SizeSmall:
		return 1, 4096, true
	case provider.SizeMedium:
		return 2, 8192, true
	case provider.SizeLarge:
		return 4, 16384, true
	}
	return 0, 0, false
}

func (a *Adapter) Traits() provider.Traits {
	return provider.Traits{Provider: name, Account: a.c.Account, MaxTTL: maxTTL, Backstop: provider.BackstopHardDelete, MaxSourceBytes: a.c.MaxSourceBytes}
}

// A control is the control plane as one checked key sees it. An operation keeps the key that was
// checked, also when the key file changes in between.
type control struct {
	http   *httpx.Client
	over   func(wire http.RoundTripper) *httpx.Client
	sum    [sha256.Size]byte
	until  time.Time
	org    string
	grants []string
}

func (b *control) fits(sum [sha256.Size]byte) bool {
	return b != nil && b.sum == sum && time.Now().Before(b.until)
}

// bind runs before each operation. A key of another project would get a 404 for each sandbox of
// this one.
func (a *Adapter) bind(ctx context.Context, op string) (*control, error) {
	key := a.c.Key()
	sum := sha256.Sum256([]byte(key))
	if b := a.bound.Load(); b.fits(sum) {
		return b, nil
	}
	select {
	case a.turn <- struct{}{}:
		defer func() { <-a.turn }()
	case <-ctx.Done():
		return nil, &provider.Fault{Kind: provider.FaultCanceled, Effect: provider.EffectRejected, Provider: name, Op: op, Err: ctx.Err()}
	}
	if b := a.bound.Load(); b.fits(sum) {
		return b, nil
	}
	over := func(wire http.RoundTripper) *httpx.Client {
		return httpx.New(httpx.Options{
			BaseURL: a.c.ControlURL, Transport: wire, Pacer: a.c.Pacer, UserAgent: a.c.UserAgent,
			Auth:  func(h http.Header) { h.Set("Authorization", "Bearer "+key) },
			Fault: func(se *httpx.StatusError) *provider.Fault { return controlFault("", se) },
		})
	}
	b := &control{sum: sum, until: time.Now().Add(bindingLife), over: over, http: over(a.c.Transport)}
	// A cleanup may wait for this request of somebody else, so it never stands in the line of a wave.
	r, err := a.ask(ctx, b, "preflight", httpx.Req{Method: "GET", Path: "/api-keys/current", Replay: true, Cleanup: true}, http.StatusOK, replyMax)
	if err == nil {
		err = b.accept(r, a.c)
	}
	if err != nil {
		f := provider.AsFault(err)
		f.Op, f.Effect = op, provider.EffectRejected
		return nil, f
	}
	a.bound.Store(b)
	return b, nil
}

// accept knows all that this account ever asks for, so no later call finds a cached key too weak.
func (b *control) accept(r record, c Config) error {
	refuse := func(kind provider.FaultKind, code, text string) error {
		return &provider.Fault{Kind: kind, Provider: name, Status: http.StatusOK, Code: code, Err: errors.New(text)}
	}
	synced, revoked, expires := maybe[bool](r, "sync_to_v0"), r.when("revoked_at"), r.when("expires_at")
	owner, _ := r.inner("context")
	b.org, b.grants = need[string](owner, "org_id"), r.texts("project_permissions")
	mine := need[string](r, "project_id") == c.Account.AccountID
	id := need[string](r, "id")
	filled[string](r, "name")
	filled[string](owner, "project_name", "org_name")
	filled[[]json.RawMessage](r, "project_permissions")
	r.whenever("created_at")
	switch {
	case synced == nil || *synced || either[string](r, "imported_from") != "":
		return refuse(provider.FaultConfig, "synced_to_v0", "the key also works on Daytona v0, so make one in a project of its own, without the v0 sync")
	case r.err() != nil || !uuid(id) || !tenantID(b.org):
		return incomplete("", http.StatusOK, errFields)
	case !mine:
		return refuse(provider.FaultConfig, "wrong_project", "the key belongs to another project than account_id says")
	case revoked.set || expires.set && !time.Now().Before(expires.at):
		return refuse(provider.FaultAuth, "api_key_expired", "the key is revoked or has expired")
	}
	if expires.set && expires.at.Before(b.until) {
		b.until = expires.at
	}
	if c.ReaperOnly {
		return b.may("", "read:sandboxes", "delete:sandboxes")
	}
	return b.may("", "read:sandboxes", "delete:sandboxes", "write:sandboxes", "read:limits")
}

func (b *control) may(op string, grants ...string) error {
	for _, g := range grants {
		if !slices.Contains(b.grants, g) {
			return &provider.Fault{Kind: provider.FaultAuth, Effect: provider.EffectRejected, Provider: name, Op: op, Code: "permission_missing", Err: fmt.Errorf("the key has no %s", g)}
		}
	}
	return nil
}

func (a *Adapter) ask(ctx context.Context, b *control, op string, r httpx.Req, want int, limit int64) (record, error) {
	return a.askOver(ctx, b, b.http, op, r, want, limit)
}

func (a *Adapter) askOver(ctx context.Context, b *control, client *httpx.Client, op string, r httpx.Req, want int, limit int64) (record, error) {
	if strings.HasPrefix(r.Path, "/toolbox") {
		return record{}, provider.Reject(provider.FaultTerminal, name, op, "the key may not go to the toolbox")
	}
	r.Strict = true
	rec, err := fetch(ctx, client, op, r, want, limit, controlFault)
	if err != nil && refusedKey(provider.AsFault(err)) {
		a.bound.CompareAndSwap(b, nil)
	}
	return rec, err
}

func fetch(ctx context.Context, c *httpx.Client, op string, r httpx.Req, want int, limit int64, fault func(string, error) *provider.Fault) (record, error) {
	var raw json.RawMessage
	meta, err := c.JSON(ctx, r, &raw, limit)
	if err != nil {
		return record{}, fault(op, err)
	}
	if meta.Status != want {
		return record{}, unexpected(op, meta.Status)
	}
	rec := read(raw)
	if err := rec.err(); err != nil {
		return rec, incomplete(op, meta.Status, err)
	}
	return rec, nil
}

func unexpected(op string, status int) *provider.Fault {
	return &provider.Fault{Kind: provider.FaultRetryable, Provider: name, Op: op, Status: status, Code: "unexpected_status"}
}

type allowance struct {
	timeout int64
	used    int64
	most    *int64
	cores   float64
	memory  int64
	disk    int64
}

func (a *Adapter) limits(ctx context.Context, b *control, op string) (*allowance, error) {
	// Nothing has been created yet, whatever goes wrong here.
	unsent := func(err error) error {
		f := provider.AsFault(err)
		f.Op, f.Effect = op, provider.EffectRejected
		return f
	}
	r, err := a.ask(ctx, b, "preflight", httpx.Req{Method: "GET", Path: "/orgs/" + url.PathEscape(b.org) + "/limits", Replay: true}, http.StatusOK, replyMax)
	if err != nil {
		return nil, unsent(err)
	}
	span, _ := r.inner("sandbox_timeout")
	counts, _ := r.inner("sandboxes")
	l := &allowance{timeout: need[int64](span, "max_seconds")}
	l.used, l.most = counts.quota("concurrent")
	r.otherLimits(span, counts)
	if most, ok := r.inner("sandbox_resources"); ok {
		l.cores, l.memory, l.disk = need[float64](most, "max_cores"), need[int64](most, "max_memory_mib"), either[int64](most, "max_disk_mib")
	}
	if r.err() != nil || l.timeout <= 0 || l.used < 0 {
		return nil, unsent(incomplete(op, http.StatusOK, errFields))
	}
	a.allowed.Store(l)
	return l, nil
}

func (r record) quota(name string) (used int64, most *int64) {
	in, _ := r.inner(name)
	in.present("limit")
	return need[int64](in, "usage"), maybe[int64](in, "limit")
}

func (r record) otherLimits(span, counts record) {
	filled[int64](span, "ceiling_seconds")
	gpus, _ := r.inner("gpus")
	builds, _ := r.inner("image_builds")
	storage, _ := r.inner("storage")
	for _, group := range []struct {
		in    record
		names []string
	}{
		{counts, []string{"total", "windows_concurrent", "persistent", "queued"}}, {gpus, []string{"concurrent"}}, {builds, []string{"concurrent"}},
		{storage, []string{"volumes", "images", "snapshots"}}, {r, []string{"secrets_per_project", "api_keys_per_project", "api_keys_per_organization"}},
	} {
		for _, name := range group.names {
			group.in.quota(name)
		}
	}
}

// No project key can read the wallet, so nobody proves here that a top-up is off.
func (a *Adapter) Preflight(ctx context.Context) (provider.AccountInfo, error) {
	info := provider.AccountInfo{Account: a.c.Account, AutoTopUp: true}
	if !a.c.ReaperOnly && !a.c.AllowUncapped {
		f := provider.Reject(provider.FaultConfig, name, "preflight", "a project key can't show whether the wallet refills itself. Look at %s, then set allow_uncapped_billing in the options", walletURL)
		f.Code = "uncapped_billing"
		return info, f
	}
	b, err := a.bind(ctx, "preflight")
	if err != nil {
		return info, err
	}
	info.VerifiedID = a.c.Account.AccountID
	if a.c.ReaperOnly {
		return info, nil
	}
	info.Warnings = append(info.Warnings, "daytona is experimental, and burst can't see whether the wallet refills itself: "+walletURL)
	l, err := a.limits(ctx, b, "preflight")
	if err != nil {
		return info, err
	}
	if n, memory, sized := cores(a.c.Size); sized && l.cores > 0 && (float64(n) > l.cores || int64(memory) > l.memory || l.disk > 0 && diskMiB > l.disk) {
		return info, provider.Reject(provider.FaultConfig, name, "preflight", "the org may not have a sandbox of %d cores and %d MiB, choose another --size", n, memory)
	}
	if l.timeout < int64(maxTTL/time.Second)+lifeMargin {
		info.Warnings = append(info.Warnings, fmt.Sprintf("the org ends each sandbox after %s, so use --ttl %s or less", time.Duration(l.timeout)*time.Second, time.Duration(max(l.timeout-lifeMargin, 0))*time.Second))
	}
	if l.most != nil {
		info.Balance = append(info.Balance, fmt.Sprintf("%d of %d sandboxes in use", l.used, *l.most))
		if l.used >= *l.most {
			info.Warnings = append(info.Warnings, "the org has no free sandbox, a create must wait")
		}
	}
	err = a.budget(ctx, b, &info)
	return info, err
}

type watch2xx struct {
	wire   http.RoundTripper
	status *atomic.Int32
}

func (w watch2xx) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := w.wire.RoundTrip(r)
	if err == nil && resp.StatusCode/100 == 2 {
		w.status.CompareAndSwap(0, int32(resp.StatusCode))
	}
	return resp, err
}

// A budget is checked late and has a grace period, so it is a hint and no cap.
func (a *Adapter) budget(ctx context.Context, b *control, info *provider.AccountInfo) error {
	if b.may("preflight", "read:spending") != nil {
		return nil
	}
	var seen atomic.Int32
	r, err := a.askOver(ctx, b, b.over(watch2xx{wire: a.c.Transport, status: &seen}), "preflight", httpx.Req{Method: "GET", Path: "/usage/budget", Replay: true}, http.StatusOK, replyMax)
	if err != nil {
		if ctx.Err() != nil || garbled(provider.AsFault(err)) {
			return err
		}
		if s := int(seen.Load()); s != 0 {
			return incomplete("preflight", s, errFields)
		}
		info.Warnings = append(info.Warnings, "the budget of the project can't be read")
		return nil
	}
	r.present("monthly_limit_cents", "period_start_date", "created_at", "updated_at")
	r.date("period_start_date")
	r.when("created_at")
	r.when("updated_at")
	r.when("evaluated_at")
	spent, most, exceeded, stops := maybe[int64](r, "spent_cents"), maybe[int64](r, "monthly_limit_cents"), r.when("exceeded_at"), r.when("stop_at")
	if r.err() != nil {
		return incomplete("preflight", http.StatusOK, r.err())
	}
	switch {
	case spent != nil && most != nil:
		info.Balance = append(info.Balance, dollars(*spent)+" of "+dollars(*most)+" spent this month")
	case spent != nil:
		info.Balance = append(info.Balance, dollars(*spent)+" spent this month")
	case most != nil:
		info.Balance = append(info.Balance, "a limit of "+dollars(*most)+" a month")
	}
	if exceeded.set || stops.set {
		f := provider.Reject(provider.FaultFunds, name, "preflight", "the project has reached its monthly budget")
		f.Code = "project_budget_exceeded"
		return f
	}
	return nil
}

func dollars(cents int64) string {
	sign, whole := "", uint64(cents)
	if cents < 0 {
		sign, whole = "-", -whole
	}
	return fmt.Sprintf("%s$%d.%02d", sign, whole/100, whole%100)
}
