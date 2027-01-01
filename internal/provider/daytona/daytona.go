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
	case strings.ContainsFunc(c.Image, func(r rune) bool { return r <= ' ' || r > '~' }) || len(c.Image) > 256:
		return nil, errors.New("daytona: image must be one ID or name without spaces")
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

func domain(s string) (string, bool) {
	s = strings.ToLower(strings.TrimSuffix(s, "."))
	labels := strings.Split(strings.TrimPrefix(s, "*."), ".")
	bad := len(s) > 253 || len(labels) < 2 || strings.Trim(labels[len(labels)-1], "0123456789") == "" || slices.ContainsFunc(labels, func(l string) bool {
		return l == "" || len(l) > 63 || l[0] == '-' || l[len(l)-1] == '-' ||
			strings.ContainsFunc(l, func(c rune) bool { return (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' })
	})
	return s, !bad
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
	b := &control{sum: sum, until: time.Now().Add(bindingLife), http: httpx.New(httpx.Options{
		BaseURL: a.c.ControlURL, Transport: a.c.Transport, Pacer: a.c.Pacer, UserAgent: a.c.UserAgent,
		Auth:  func(h http.Header) { h.Set("Authorization", "Bearer "+key) },
		Fault: func(se *httpx.StatusError) *provider.Fault { return controlFault("", se) },
	})}
	// A cleanup may wait for this request of somebody else, so it never stands in the line of a wave.
	r, err := a.ask(ctx, b, "preflight", httpx.Req{Method: "GET", Path: "/api-keys/current", Replay: true, Cleanup: true}, http.StatusOK, replyMax)
	if err == nil {
		err = b.accept(r, a.c.Account.AccountID)
	}
	if err != nil {
		f := provider.AsFault(err)
		f.Op, f.Effect = op, provider.EffectRejected
		return nil, f
	}
	a.bound.Store(b)
	return b, nil
}

func (b *control) accept(r record, project string) error {
	refuse := func(kind provider.FaultKind, code, text string) error {
		return &provider.Fault{Kind: kind, Provider: name, Status: http.StatusOK, Code: code, Err: errors.New(text)}
	}
	synced, revoked, expires := maybe[bool](r, "sync_to_v0"), either[time.Time](r, "revoked_at"), either[time.Time](r, "expires_at")
	owner, _ := r.inner("context")
	b.org, b.grants = need[string](owner, "org_id"), r.texts("project_permissions")
	mine := need[string](r, "project_id") == project
	switch {
	case synced == nil || *synced || either[string](r, "imported_from") != "":
		return refuse(provider.FaultConfig, "synced_to_v0", "the key also works on Daytona v0, so make one in a project of its own, without the v0 sync")
	case r.err() != nil || !tenantID(b.org):
		return incomplete("", http.StatusOK, errFields)
	case !mine:
		return refuse(provider.FaultConfig, "wrong_project", "the key belongs to another project than account_id says")
	case !revoked.IsZero() || !expires.IsZero() && !time.Now().Before(expires):
		return refuse(provider.FaultAuth, "api_key_expired", "the key is revoked or has expired")
	}
	if !expires.IsZero() && expires.Before(b.until) {
		b.until = expires
	}
	return b.may("", "read:sandboxes", "delete:sandboxes")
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
	if strings.HasPrefix(r.Path, "/toolbox") {
		return record{}, provider.Reject(provider.FaultTerminal, name, op, "the key may not go to the toolbox")
	}
	r.Strict = true
	rec, err := fetch(ctx, b.http, op, r, want, limit, controlFault)
	if err != nil && provider.AsFault(err).Kind == provider.FaultAuth {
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
	if err := b.may(op, "write:sandboxes", "read:limits"); err != nil {
		return nil, err
	}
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
	live, _ := counts.inner("concurrent")
	l := &allowance{timeout: need[int64](span, "max_seconds"), used: need[int64](live, "usage"), most: maybe[int64](live, "limit")}
	if most, ok := r.inner("sandbox_resources"); ok {
		l.cores, l.memory, l.disk = need[float64](most, "max_cores"), need[int64](most, "max_memory_mib"), either[int64](most, "max_disk_mib")
	}
	if r.err() != nil || l.timeout <= 0 || l.used < 0 {
		return nil, unsent(incomplete(op, http.StatusOK, errFields))
	}
	a.allowed.Store(l)
	return l, nil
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

// A budget is checked late and has a grace period, so it is a hint and no cap.
func (a *Adapter) budget(ctx context.Context, b *control, info *provider.AccountInfo) error {
	if b.may("preflight", "read:spending") != nil {
		return nil
	}
	r, err := a.ask(ctx, b, "preflight", httpx.Req{Method: "GET", Path: "/usage/budget", Replay: true}, http.StatusOK, replyMax)
	if err != nil {
		if ctx.Err() != nil {
			return err
		}
		info.Warnings = append(info.Warnings, "the budget of the project can't be read")
		return nil
	}
	spent, most := either[int64](r, "spent_cents"), maybe[int64](r, "monthly_limit_cents")
	exceeded := !either[time.Time](r, "exceeded_at").IsZero() || !either[time.Time](r, "stop_at").IsZero()
	switch {
	case r.err() != nil:
		return incomplete("preflight", http.StatusOK, r.err())
	case exceeded:
		f := provider.Reject(provider.FaultFunds, name, "preflight", "the project has reached its monthly budget")
		f.Code = "project_budget_exceeded"
		return f
	case most != nil:
		info.Balance = append(info.Balance, fmt.Sprintf("$%d.%02d of $%d.%02d spent this month", spent/100, spent%100, *most/100, *most%100))
	}
	return nil
}
