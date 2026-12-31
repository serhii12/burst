// Package e2b is the Adapter for E2B hosted sandboxes.
//
// E2B separates its control plane (api.e2b.app, the key of the account) from its
// per-sandbox envd data plane (sandbox.e2b.app, X-Access-Token). Each credential
// is bound to one host, deletion requires a control-plane 404 read-back, and guest
// calls re-verify live isolation before dispatching.
package e2b

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
)

const (
	name       = "e2b"
	controlURL = "https://api.e2b.app"
	sandboxURL = "https://sandbox.e2b.app"
	hostedHost = "e2b.app"
	workDir    = "/home/user/burst"
	allIPv4    = "0.0.0.0/0"

	replyMax   = 8 << 20
	listMax    = 32 << 20
	pageSize   = 100
	maxPages   = 1000
	maxCursor  = 4096
	pausedKeep = 3600 // seconds, the least that the cloud accepts

	maxTTL      = 23*time.Hour + 50*time.Minute
	longestLife = 24*time.Hour + time.Minute
	lateStart   = 20 * time.Minute // from the admission of a job to the start of its sandbox

	minEnvdMaj = 0
	minEnvdMin = 12
	minEnvdPat = 0
)

// Config configures one E2B profile or account-only reaper.
type Config struct {
	Account    provider.AccountKey
	Key        func() string
	Pacer      *httpx.Pacer
	UserAgent  string
	ControlURL string            // tests only, must be https://
	SandboxURL string            // tests only, must be https://
	Transport  http.RoundTripper // tests only

	Template       string        // ID or alias, required unless ReaperOnly is set
	ReaperOnly     bool          // account-only cleanup: no Create, Exec, Put or Get
	Egress         []string      // the only places to reach: domains, *.domains, IPv4 addresses and ranges
	DenyEgress     bool          // no network at all
	DNS            []string      // IPv4 resolvers, required when Egress has a domain
	MaxSourceBytes int64         // default 512 MiB
	Size           provider.Size // compared with the template and with each sandbox
}

// Adapter implements provider.Provider.
type Adapter struct {
	c    Config
	ctl  *httpx.Client
	envd *httpx.Client // has no credential of its own, each call brings the one of its sandbox
}

var _ provider.Provider = (*Adapter)(nil)

// New validates c and constructs an Adapter without making any network call.
func New(c Config) (*Adapter, error) {
	if c.ControlURL == "" {
		c.ControlURL = controlURL
	}
	if c.SandboxURL == "" {
		c.SandboxURL = sandboxURL
	}
	if c.MaxSourceBytes <= 0 {
		c.MaxSourceBytes = 512 << 20
	}
	switch {
	case c.Account.Provider != name || c.Account.AccountID == "" || c.Key == nil:
		return nil, errors.New("e2b: account or key is missing")
	case !origin(c.ControlURL) || !origin(c.SandboxURL):
		return nil, errors.New("e2b: a base URL must be plain https")
	case c.Template == "" && !c.ReaperOnly:
		return nil, errors.New("e2b: template is missing, set the ID or the alias of a resizable template")
	case c.Template != "" && !validTemplate(c.Template):
		return nil, errors.New("e2b: template must be one ID or alias of letters, digits, dots, - and _")
	case c.DenyEgress && len(c.Egress) > 0:
		return nil, errors.New("e2b: set either deny_egress or egress")
	}
	if err := checkEgress(c.Egress, c.DNS); err != nil {
		return nil, err
	}
	if c.Transport == nil {
		c.Transport = httpx.NewTransport()
	}
	return &Adapter{
		c: c,
		ctl: httpx.New(httpx.Options{BaseURL: c.ControlURL, Transport: c.Transport, Pacer: c.Pacer, UserAgent: c.UserAgent,
			Auth:  func(h http.Header) { h.Set("X-API-Key", c.Key()) },
			Fault: func(se *httpx.StatusError) *provider.Fault { return ctlFault("", se) }}),
		envd: httpx.New(httpx.Options{BaseURL: c.SandboxURL, Transport: c.Transport, Pacer: c.Pacer, UserAgent: c.UserAgent,
			Fault: func(se *httpx.StatusError) *provider.Fault { return envdFault("", se) }}),
	}, nil
}

func origin(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && u.Scheme == "https" && u.Host != "" && u.User == nil && u.RawQuery == "" && u.Fragment == ""
}

// only reports whether each byte of s is a letter, a digit or in extra.
func only(s, extra string) bool {
	for _, c := range []byte(s) {
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && strings.IndexByte(extra, c) < 0 {
			return false
		}
	}
	return true
}

func validTemplate(s string) bool {
	return len(s) >= 1 && len(s) <= 128 && only(s, "._-") && only(s[:1], "") && !strings.Contains(s, "..")
}

// validSandboxID guards each URL and header that an ID goes into, also one that the cloud sent.
func validSandboxID(id string) bool {
	return len(id) >= 1 && len(id) <= 57 && only(id, "-") && strings.ToLower(id) == id && id[0] != '-' && id[len(id)-1] != '-'
}

// checkEgress wants own resolvers next to a domain. Without them the cloud would open all
// traffic to a public one, which is a way out that nobody has asked for.
func checkEgress(egress, dns []string) error {
	if len(egress) > 100 {
		return errors.New("e2b: at most 100 egress entries")
	}
	if len(dns) > 10 {
		return errors.New("e2b: at most 10 dns resolvers")
	}
	domains, seen := false, map[string]bool{}
	for _, e := range egress {
		addr, addrErr := netip.ParseAddr(e)
		ips, rangeErr := netip.ParsePrefix(e)
		switch {
		case addrErr == nil && addr.Is4(), rangeErr == nil && ips.Addr().Is4():
		case addrErr == nil || rangeErr == nil:
			return fmt.Errorf("e2b: egress %q is IPv6, only IPv4 has a rule that closes the rest", e)
		case validDomain(e):
			domains = true
		default:
			return fmt.Errorf("e2b: egress %q is no domain, IPv4 address or IPv4 range", e)
		}
		if seen[strings.ToLower(e)] {
			return fmt.Errorf("e2b: egress %q appears twice", e)
		}
		seen[strings.ToLower(e)] = true
	}
	switch {
	case domains && len(dns) == 0:
		return errors.New("e2b: egress domains require explicit dns resolvers because E2B opens all traffic to them")
	case !domains && len(dns) > 0:
		return errors.New("e2b: dns is only valid when egress contains a domain")
	}
	for i, d := range dns {
		if addr, err := netip.ParseAddr(d); err != nil || !addr.Is4() {
			return fmt.Errorf("e2b: dns %q is no IPv4 address", d)
		}
		if slices.Index(dns, d) != i {
			return fmt.Errorf("e2b: dns %q appears twice", d)
		}
	}
	return nil
}

// validDomain accepts "example.com" and "*.example.com".
func validDomain(s string) bool {
	s = strings.TrimPrefix(s, "*.")
	labels := strings.Split(s, ".")
	if len(s) > 253 || len(labels) < 2 || strings.Trim(labels[len(labels)-1], "0123456789") == "" {
		return false
	}
	return !slices.ContainsFunc(labels, func(l string) bool {
		return l == "" || len(l) > 63 || !only(l, "-") || l[0] == '-' || l[len(l)-1] == '-'
	})
}

// envdAtLeast compares "major.minor.patch". A prerelease comes before its release, and a
// text that is no version is never new enough.
func envdAtLeast(ver string, maj, min, pat int) bool {
	ver, build, built := strings.Cut(ver, "+")
	ver, pre, early := strings.Cut(ver, "-")
	parts := strings.Split(ver, ".")
	if len(parts) != 3 || built && (build == "" || !only(build, ".-")) || early && (pre == "" || !only(pre, ".-")) {
		return false
	}
	var got [3]int
	for i, p := range parts {
		n, err := strconv.Atoi(p)
		if err != nil || strconv.Itoa(n) != p {
			return false
		}
		got[i] = n
	}
	order := slices.Compare(got[:], []int{maj, min, pat})
	return order > 0 || order == 0 && !early
}

// machineSpec gives vCPUs and MiB.
func machineSpec(s provider.Size) (cpu, mem int, ok bool) {
	switch s {
	case provider.SizeSmall:
		return 2, 4096, true
	case provider.SizeMedium:
		return 4, 8192, true
	case provider.SizeLarge:
		return 8, 16384, true
	}
	return 0, 0, false
}

// Traits implements provider.Provider.
func (a *Adapter) Traits() provider.Traits {
	return provider.Traits{Provider: name, Account: a.c.Account, MaxTTL: maxTTL, Backstop: provider.BackstopHardDelete, MaxSourceBytes: a.c.MaxSourceBytes}
}

// errorReply is the error form of both planes. Its message is only checked for being there,
// because it can quote anything.
type errorReply struct {
	Code      *int    `json:"code"`
	Message   *string `json:"message"`
	ErrorCode *string `json:"error_code"`
}

// readError reports false for a reply that doesn't repeat its own status in the exact form of
// E2B. encoding/json alone would mend broken UTF-8 and take "Code" for "code".
func readError(se *httpx.StatusError) (errorReply, bool) {
	var e errorReply
	var fields map[string]json.RawMessage
	if !utf8.Valid(se.Body) || json.Unmarshal(se.Body, &fields) != nil {
		return e, false
	}
	for field := range fields {
		for _, exact := range []string{"code", "message", "error_code"} {
			if field != exact && strings.EqualFold(field, exact) {
				return e, false
			}
		}
	}
	err := json.Unmarshal(se.Body, &e)
	return e, err == nil && e.Code != nil && *e.Code == se.Status && e.Message != nil
}

// foreign is the fault of a reply that proves nothing, whatever its status says.
func foreign(status int) provider.Fault {
	f := provider.Fault{Kind: provider.FaultRetryable, Effect: provider.EffectUncertain, Code: "foreign_reply", Err: errors.New("the error reply is not in the form of E2B")}
	if status == http.StatusTooManyRequests {
		f.Kind = provider.FaultRateLimited
	}
	return f
}

// planeFault gives classify only the replies that are in the form of E2B, and marks the rest.
func planeFault(op string, err error, classify func(*httpx.StatusError, errorReply, *provider.Fault)) *provider.Fault {
	known := false
	f := httpx.ToFault(name, op, err, func(se *httpx.StatusError, f *provider.Fault) {
		e, ok := readError(se)
		if known = ok; ok {
			classify(se, e, f)
		} else {
			*f = foreign(se.Status)
		}
	})
	if _, replied := errors.AsType[*httpx.StatusError](err); replied && !known {
		f.Code = "foreign_reply" // also for a body that isn't JSON at all
	}
	return f
}

// ctlFault reads an error of the control plane.
func ctlFault(op string, err error) *provider.Fault {
	return planeFault(op, err, func(se *httpx.StatusError, e errorReply, f *provider.Fault) {
		if e.ErrorCode != nil {
			f.Code = *e.ErrorCode
		}
		switch {
		case se.Status == http.StatusGone, se.Status == http.StatusNotFound && !missing(op, e):
			*f = foreign(se.Status)
		case se.Status == http.StatusBadRequest && (op == "create" || op == "preflight"):
			f.Kind = provider.FaultConfig
		case se.Status == http.StatusConflict && op == "delete":
			f.Kind = provider.FaultRetryable
		case (se.Status == http.StatusConflict || se.Status == http.StatusUnprocessableEntity) && op == "create":
			// An earlier request with this key is behind it, and that one may have made a sandbox.
			f.Effect = provider.EffectUncertain
			if f.Code == "idempotency_in_progress" {
				f.Kind = provider.FaultRetryable
			}
		case se.Status >= 500 && op == "create":
			refusal(se, f)
		}
	})
}

// missing reports whether a 404 is about the sandbox. Each other code that E2B documents
// says something else, so one next to a 404 contradicts it.
func missing(op string, e errorReply) bool {
	if op == "create" || op == "preflight" || op == "list" {
		return true // no sandbox was asked about, so it can't prove a deletion
	}
	return *e.Message != "" && (e.ErrorCode == nil || slices.Contains([]string{"", "not_found", "sandbox_not_found"}, *e.ErrorCode))
}

// refusal reads why a node made no sandbox. Only the clear word of the cloud that a fresh
// try is safe says that nothing was made.
func refusal(se *httpx.StatusError, f *provider.Fault) {
	again := se.Header.Values("Should-Retry")
	switch f.Code {
	case "sandbox_capacity_unavailable", "sandbox_placement_timeout", "sandbox_no_compatible_node":
		f.Kind = provider.FaultCapacity
	case "sandbox_create_failed":
	case "sandbox_create_refused":
		f.Kind, f.Effect = provider.FaultConfig, provider.EffectRejected
		return
	default:
		return
	}
	if len(again) == 1 && again[0] == "true" && !se.PriorUncertain {
		f.Effect = provider.EffectRejected
	}
}

func unexpected(op string, status int) *provider.Fault {
	return &provider.Fault{Kind: provider.FaultRetryable, Effect: provider.EffectUncertain, Provider: name, Op: op, Status: status, Code: "unexpected_status"}
}

type templateBuild struct {
	CPU         int    `json:"cpuCount"`
	MaxCPU      int    `json:"maxCpuCount"`
	Memory      int    `json:"memoryMB"`
	MaxMemory   int    `json:"maxMemoryMB"`
	EnvdVersion string `json:"envdVersion"`
}

// takes reports whether a sandbox of this build can have the size. Memory grows in steps.
func (b templateBuild) takes(cpu, mem int) bool {
	return (cpu == b.CPU || cpu > b.CPU && cpu <= b.MaxCPU) && (mem == b.Memory || mem > b.Memory && mem <= b.MaxMemory && (mem-b.Memory)%128 == 0)
}

// Preflight proves that the key can list, and that the template can carry a job.
func (a *Adapter) Preflight(ctx context.Context) (provider.AccountInfo, error) {
	info := provider.AccountInfo{Account: a.c.Account}
	var rows []json.RawMessage
	if _, err := a.ctl.JSON(ctx, httpx.Req{Method: "GET", Path: "/v2/sandboxes", Query: url.Values{"limit": {"1"}, "state": {"running"}}, Replay: true, Strict: true}, &rows, replyMax); err != nil {
		return info, ctlFault("preflight", err)
	}
	if rows == nil {
		return info, &provider.Fault{Provider: name, Op: "preflight", Code: "incomplete_page", Err: errors.New("the list of sandboxes is null")}
	}
	if a.c.ReaperOnly {
		return info, nil
	}
	var t struct {
		Build *templateBuild `json:"defaultBuild"`
	}
	if _, err := a.ctl.JSON(ctx, httpx.Req{Method: "GET", Path: "/v2/templates/" + a.c.Template, Replay: true, Strict: true}, &t, replyMax); err != nil {
		f := ctlFault("preflight", err)
		if f.Kind == provider.FaultConfig && f.Status == http.StatusNotFound {
			f.Err = fmt.Errorf("this key sees no template %q", a.c.Template)
		}
		return info, f
	}
	refuse := func(format string, args ...any) error {
		return provider.Reject(provider.FaultConfig, name, "preflight", format, args...)
	}
	switch cpu, mem, sized := machineSpec(a.c.Size); {
	case t.Build == nil:
		return info, refuse("template %q has no build that is ready", a.c.Template)
	case !envdAtLeast(t.Build.EnvdVersion, minEnvdMaj, minEnvdMin, minEnvdPat):
		return info, refuse("template %q has envd %q, build it again to get %d.%d.%d or newer", a.c.Template, provider.SafeCode(t.Build.EnvdVersion), minEnvdMaj, minEnvdMin, minEnvdPat)
	case sized && !t.Build.takes(cpu, mem):
		return info, refuse("template %q has %d to %d vCPUs and %d to %d MiB, so size %s (%d vCPUs, %d MiB) doesn't fit. Choose another --size or make the template resizable, see docs/providers.md",
			a.c.Template, t.Build.CPU, max(t.Build.CPU, t.Build.MaxCPU), t.Build.Memory, max(t.Build.Memory, t.Build.MaxMemory), a.c.Size, cpu, mem)
	}
	return info, nil
}

// createRequest has no omitempty on what closes the sandbox, because the cloud reads a
// missing field as "open".
type createRequest struct {
	TemplateID string            `json:"templateID"`
	Timeout    int64             `json:"timeout"` // seconds
	CPU        int               `json:"cpuCount"`
	Memory     int               `json:"memoryMB"`
	AutoPause  bool              `json:"autoPause"`
	AutoResume autoResume        `json:"autoResume"`
	PausedKeep int64             `json:"pausedRetentionSeconds"`
	Internet   *bool             `json:"allow_internet_access,omitempty"`
	Metadata   map[string]string `json:"metadata"`
	EnvVars    map[string]string `json:"envVars"`
	Network    networkRequest    `json:"network"`
}

type autoResume struct {
	Enabled bool `json:"enabled"`
}

type networkRequest struct {
	PublicTraffic  bool     `json:"allowPublicTraffic"`
	LocalhostPorts bool     `json:"exposeLocalhostPorts"`
	DenyOut        []string `json:"denyOut,omitempty"`
	AllowOut       []string `json:"allowOut,omitempty"`
	DNS            []string `json:"dnsServers,omitzero"` // an empty list means none, a missing one a public resolver
}

func (a *Adapter) createRequest(s provider.Spec, cpu, mem int) createRequest {
	req := createRequest{
		TemplateID: a.c.Template, Timeout: provider.CeilSeconds(s.TTL+5*time.Minute, 60, 86400), CPU: cpu, Memory: mem,
		PausedKeep: pausedKeep, Metadata: s.Owner.Labels(), EnvVars: map[string]string{},
	}
	if len(a.c.Egress) > 0 {
		req.Network.DenyOut, req.Network.AllowOut, req.Network.DNS = []string{allIPv4}, a.c.Egress, append([]string{}, a.c.DNS...)
		return req
	}
	open := !a.c.DenyEgress
	req.Internet = &open
	return req
}

// Create implements provider.Provider. The reply also holds the credentials of the sandbox.
// Nothing decodes them here, because each guest call reads them anew.
func (a *Adapter) Create(ctx context.Context, s provider.Spec) (provider.Observation, error) {
	refuse := func(kind provider.FaultKind, format string, args ...any) (provider.Observation, error) {
		return provider.Observation{}, provider.Reject(kind, name, "create", format, args...)
	}
	cpu, mem, sized := machineSpec(s.Size)
	switch {
	case a.c.ReaperOnly:
		return refuse(provider.FaultConfig, "this account is only for cleanup")
	case s.Owner == (provider.Owner{}) || provider.OwnerFromLabels(a.c.Account, s.Owner.Labels()) != s.Owner:
		return refuse(provider.FaultTerminal, "the owner is not complete, or of another account")
	case s.Attempt <= 0:
		return refuse(provider.FaultTerminal, "attempt %d", s.Attempt)
	case !sized:
		return refuse(provider.FaultConfig, "size is not set")
	case s.TTL <= 0 || s.TTL > maxTTL:
		return refuse(provider.FaultConfig, "ttl %s: want up to %s", s.TTL, maxTTL)
	}
	var out struct {
		ID     string  `json:"sandboxID"`
		Domain *string `json:"domain"`
	}
	meta, err := a.ctl.JSON(ctx, httpx.Req{
		Method: "POST", Path: "/v2/sandboxes", JSON: a.createRequest(s, cpu, mem), Strict: true,
		Header: http.Header{"Idempotency-Key": {fmt.Sprintf("%s-%d", s.Owner.Lease, s.Attempt)}},
	}, &out, replyMax)
	switch {
	case err != nil:
		return provider.Observation{}, ctlFault("create", err)
	case meta.Status != http.StatusCreated:
		return provider.Observation{}, unexpected("create", meta.Status)
	case !validSandboxID(out.ID):
		return provider.Observation{}, &provider.Fault{Provider: name, Op: "create", Status: meta.Status, Code: "bad_sandbox_id", Err: errors.New("the reply has no valid sandbox ID")}
	}
	obs := provider.Observation{Ref: provider.Ref{ID: out.ID}, Phase: provider.PhasePending}
	if !hosted(out.Domain) {
		return obs, &provider.Fault{Kind: provider.FaultConfig, Effect: provider.EffectAccepted, Provider: name, Op: "create", Code: "foreign_domain", Err: errors.New("the sandbox runs outside of e2b.app")}
	}
	return obs, nil
}

// hosted compares the domain that a reply names. No request ever goes there.
func hosted(domain *string) bool { return domain == nil || *domain == "" || *domain == hostedHost }

type sandboxDetail struct {
	ID          string            `json:"sandboxID"`
	TemplateID  string            `json:"templateID"`
	State       string            `json:"state"`
	StartedAt   time.Time         `json:"startedAt"`
	EndAt       time.Time         `json:"endAt"`
	EnvdVersion string            `json:"envdVersion"`
	Token       accessToken       `json:"envdAccessToken"`
	Internet    *bool             `json:"allowInternetAccess"`
	Domain      *string           `json:"domain"`
	CPU         int               `json:"cpuCount"`
	Memory      int               `json:"memoryMB"`
	Metadata    map[string]string `json:"metadata"`
	Network     *networkDetail    `json:"network"`
	Lifecycle   *lifecycle        `json:"lifecycle"`
	PausedKeep  *int64            `json:"pausedRetentionSeconds"`
}

type lifecycle struct {
	AutoResume *bool  `json:"autoResume"`
	OnTimeout  string `json:"onTimeout"`
}

type networkDetail struct {
	PublicTraffic  *bool                      `json:"allowPublicTraffic"`
	LocalhostPorts *bool                      `json:"exposeLocalhostPorts"`
	AllowOut       []string                   `json:"allowOut"`
	DenyOut        []string                   `json:"denyOut"`
	DNS            []string                   `json:"dnsServers"`
	Rules          map[string]json.RawMessage `json:"rules"`
	Proxy          *json.RawMessage           `json:"egressProxy"`
	MaskHost       string                     `json:"maskRequestHost"`
	HTTPSPorts     []int                      `json:"httpsPorts"`
}

func is(b *bool, want bool) bool { return b != nil && *b == want }

func sameEntries(a, b []string) bool {
	return slices.Equal(slices.Sorted(slices.Values(a)), slices.Sorted(slices.Values(b)))
}

// aliased reports whether labels hold an ownership key in another spelling. A tool that
// ignores case would read another owner out of it.
func aliased(labels map[string]string) bool {
	for reserved := range (provider.Owner{}).Labels() {
		for k := range labels {
			if k != reserved && strings.EqualFold(k, reserved) {
				return true
			}
		}
	}
	return false
}

// flaw names the first reason why a running sandbox may not work, or "". A field that is
// missing counts as open.
func (a *Adapter) flaw(d sandboxDetail, o provider.Owner) (provider.FaultKind, string) {
	n, life := d.Network, d.EndAt.Sub(d.StartedAt)
	cpu, mem, sized := machineSpec(a.c.Size)
	switch {
	case d.Lifecycle == nil || d.Lifecycle.OnTimeout != "kill" || !is(d.Lifecycle.AutoResume, false):
		return provider.FaultConfig, "no_hard_delete"
	case d.StartedAt.IsZero() || d.EndAt.IsZero() || life <= 0 || life > longestLife,
		o.Lease != "" && (d.EndAt.Before(o.Expires) || d.EndAt.After(o.Expires.Add(lateStart))):
		return provider.FaultConfig, "no_delete_at"
	case d.PausedKeep == nil || *d.PausedKeep != pausedKeep:
		return provider.FaultConfig, "no_paused_delete"
	case !hosted(d.Domain):
		return provider.FaultConfig, "foreign_domain"
	case !envdAtLeast(d.EnvdVersion, minEnvdMaj, minEnvdMin, minEnvdPat):
		return provider.FaultConfig, "old_envd"
	case d.TemplateID == "" || d.CPU <= 0 || d.Memory <= 0 || sized && (d.CPU != cpu || d.Memory != mem):
		return provider.FaultConfig, "size_mismatch"
	case n == nil || !is(n.PublicTraffic, false) || !is(n.LocalhostPorts, false):
		return provider.FaultIsolation, "inbound_open"
	case len(n.Rules) != 0 || n.Proxy != nil || n.MaskHost != "" || len(n.HTTPSPorts) != 0 || !a.c.ReaperOnly && !a.keepsEgress(d):
		return provider.FaultIsolation, "egress_mismatch"
	case d.Token.empty():
		return provider.FaultIsolation, "open_envd"
	}
	return 0, ""
}

// keepsEgress compares the network of a sandbox with the one that the config asks for.
func (a *Adapter) keepsEgress(d sandboxDetail) bool {
	n := d.Network
	switch {
	case len(a.c.Egress) > 0:
		return slices.Contains(n.DenyOut, allIPv4) && sameEntries(n.AllowOut, a.c.Egress) && sameEntries(n.DNS, a.c.DNS)
	case len(n.AllowOut) != 0 || len(n.DNS) != 0:
		return false
	case a.c.DenyEgress:
		return is(d.Internet, false) && (len(n.DenyOut) == 0 || slices.Equal(n.DenyOut, []string{allIPv4}))
	}
	return is(d.Internet, true) && len(n.DenyOut) == 0
}

// detail reads one sandbox and judges it. The token is empty unless the sandbox may work, and
// a flaw is no error while a deletion runs, or the engine would miss that the sandbox lives on.
func (a *Adapter) detail(ctx context.Context, ref provider.Ref, notAfter time.Time, replay bool) (provider.Observation, accessToken, error) {
	op, none := "inspect", accessToken{}
	if ref.DeleteOp != "" {
		op = "delete"
	}
	obs := provider.Observation{Ref: ref}
	if !validSandboxID(ref.ID) {
		return obs, none, provider.Reject(provider.FaultTerminal, name, op, "the sandbox ID is not valid")
	}
	var d sandboxDetail
	meta, err := a.ctl.JSON(ctx, httpx.Req{Method: "GET", Path: "/sandboxes/" + ref.ID, Replay: replay, Strict: true, Cleanup: ref.DeleteOp != "", NotAfter: notAfter}, &d, replyMax)
	if err != nil {
		if f := ctlFault(op, err); f.Kind != provider.FaultGone {
			return obs, none, f
		}
		obs.Phase = provider.PhaseGone
		return obs, none, nil
	}
	if meta.Status != http.StatusOK {
		return obs, none, unexpected(op, meta.Status)
	}
	if err := provider.Named(name, op, ref.ID, d.ID); err != nil {
		return provider.Observation{Ref: provider.Ref{ID: d.ID}}, none, err
	}
	obs = provider.Observation{Ref: ref, Created: d.StartedAt, Cutoff: d.EndAt, Reason: provider.SafeCode(d.State)}
	obs.Ref.WorkDir = workDir
	if aliased(d.Metadata) {
		return obs, none, &provider.Fault{Kind: provider.FaultIsolation, Effect: provider.EffectAccepted, Provider: name, Op: op, Code: "aliased_metadata"}
	}
	obs.Owner = provider.OwnerFromLabels(a.c.Account, d.Metadata)
	switch d.State {
	case "running":
	case "paused":
		obs.Phase = provider.PhaseInactive
		return obs, none, nil
	default:
		return obs, none, nil
	}
	obs.Phase = provider.PhaseReady
	if kind, code := a.flaw(d, obs.Owner); code != "" {
		obs.Phase = provider.PhasePending
		if ref.DeleteOp != "" {
			return obs, none, nil
		}
		return obs, none, &provider.Fault{Kind: kind, Effect: provider.EffectAccepted, Provider: name, Op: op, Code: code}
	}
	return obs, d.Token, nil
}

// Inspect implements provider.Provider.
func (a *Adapter) Inspect(ctx context.Context, ref provider.Ref) (provider.Observation, error) {
	obs, _, err := a.detail(ctx, ref, time.Time{}, true)
	return obs, err
}

type listedSandbox struct {
	ID        string     `json:"sandboxID"`
	State     string     `json:"state"`
	StartedAt time.Time  `json:"startedAt"`
	Metadata  textLabels `json:"metadata"`
}

// textLabels refuses each value that is no text. encoding/json would read a null as "", and
// such a row would count as one that is complete.
type textLabels map[string]string

// UnmarshalJSON implements json.Unmarshaler.
func (l *textLabels) UnmarshalJSON(b []byte) error {
	var values map[string]json.RawMessage
	if err := json.Unmarshal(b, &values); err != nil {
		return err
	}
	for _, v := range values {
		if v[0] != '"' {
			return errors.New("a label is no text")
		}
	}
	return json.Unmarshal(b, (*map[string]string)(l))
}

func (r listedSandbox) phase() provider.Phase {
	switch r.State {
	case "running":
		return provider.PhaseReady
	case "paused":
		return provider.PhaseInactive
	}
	return provider.PhaseUnknown
}

// inventory is one list on its way to the last page. It hands out no row of a page before
// the whole page and its headers are clear.
type inventory struct {
	pages   httpx.Pages
	ids     map[string]bool
	cursors map[string]bool
	running int
}

// after judges one page and returns its rows with the next cursor, or "" after the last one.
func (v *inventory) after(h http.Header, raw []json.RawMessage) (rows []listedSandbox, next string, err error) {
	if raw == nil {
		return nil, "", v.pages.Broken("incomplete_page", "a page is null")
	}
	for _, text := range raw {
		var r *listedSandbox
		switch err := json.Unmarshal(text, &r); {
		case err != nil || r == nil || !validSandboxID(r.ID) || r.Metadata == nil:
			return nil, "", v.pages.Broken("bad_row", "a row has no valid sandbox ID or no metadata")
		case v.ids[r.ID]:
			return nil, "", v.pages.Broken("repeated_row", "a sandbox is in the list twice")
		case aliased(r.Metadata):
			return nil, "", v.pages.Broken("aliased_metadata", "a row spells an ownership label in two ways")
		}
		v.ids[r.ID] = true
		if r.State == "running" {
			v.running++
		}
		rows = append(rows, *r)
	}
	switch cursors := h.Values("X-Next-Token"); {
	case len(cursors) == 0:
		return rows, "", v.complete(h.Values("X-Total-Running"))
	case len(cursors) > 1:
		return nil, "", v.pages.Broken("ambiguous_cursor", "a page names several next pages")
	case cursors[0] == "":
		return nil, "", v.pages.Broken("empty_cursor", "the cursor is empty")
	case len(cursors[0]) > maxCursor:
		return nil, "", v.pages.Broken("bad_cursor", "the cursor is too long")
	case v.cursors[cursors[0]]:
		return nil, "", v.pages.Broken("repeated_cursor", "the list runs in a circle")
	default:
		v.cursors[cursors[0]] = true
		return rows, cursors[0], nil
	}
}

// complete compares the rows with the count of the cloud. A lost cursor header shows up
// here, but only for running sandboxes: E2B has no count of the paused ones.
func (v *inventory) complete(totals []string) error {
	if len(totals) != 1 {
		return v.pages.Broken("incomplete_page", "the last page has not one count of running sandboxes")
	}
	total, err := strconv.Atoi(totals[0])
	if err != nil || total < 0 || strconv.Itoa(total) != totals[0] {
		return v.pages.Broken("incomplete_page", "the count of running sandboxes is no number")
	}
	if v.running < total {
		return v.pages.Broken("incomplete_list", "the list has fewer running sandboxes than the cloud counts")
	}
	return nil
}

// List implements provider.Provider.
func (a *Adapter) List(ctx context.Context, pool string) iter.Seq2[provider.Sandbox, error] {
	return func(yield func(provider.Sandbox, error) bool) {
		if !provider.ValidPool(pool) {
			yield(provider.Sandbox{}, provider.Reject(provider.FaultTerminal, name, "list", "the pool ID is not valid"))
			return
		}
		// The filter is a query of its own inside of the query, so it is encoded twice.
		filter := url.Values{provider.LabelPool: {pool}}.Encode()
		q := url.Values{"metadata": {filter}, "state": {"running,paused"}, "order": {"asc"}, "limit": {strconv.Itoa(pageSize)}}
		seen := inventory{pages: httpx.Pages{Provider: name}, ids: map[string]bool{}, cursors: map[string]bool{}}
		for range maxPages {
			var raw []json.RawMessage
			meta, err := a.ctl.JSON(ctx, httpx.Req{Method: "GET", Path: "/v2/sandboxes", Query: q, Replay: true, Cleanup: true, Strict: true}, &raw, listMax)
			if err != nil {
				yield(provider.Sandbox{}, ctlFault("list", err))
				return
			}
			if meta.Status != http.StatusOK {
				yield(provider.Sandbox{}, unexpected("list", meta.Status))
				return
			}
			rows, next, err := seen.after(meta.Header, raw)
			if err != nil {
				yield(provider.Sandbox{}, err)
				return
			}
			for _, r := range rows {
				if r.Metadata[provider.LabelPool] != pool {
					continue
				}
				if !yield(provider.Sandbox{ID: r.ID, Owner: provider.OwnerFromLabels(a.c.Account, r.Metadata), RawLabels: r.Metadata, Created: r.StartedAt, Phase: r.phase(), Reason: provider.SafeCode(r.State)}, nil) {
					return
				}
			}
			if next == "" {
				return
			}
			q.Set("nextToken", next)
		}
		yield(provider.Sandbox{}, seen.pages.Broken("too_many_pages", "the list has no end"))
	}
}

// Delete implements provider.Provider. The reply is empty, so it names no sandbox. Only the
// 404 of a later Inspect proves the end.
func (a *Adapter) Delete(ctx context.Context, ref provider.Ref, _ string) (provider.Observation, error) {
	obs := provider.Observation{Ref: ref}
	if !validSandboxID(ref.ID) {
		return obs, provider.Reject(provider.FaultTerminal, name, "delete", "the sandbox ID is not valid")
	}
	resp, err := a.ctl.Stream(ctx, httpx.Req{Method: "DELETE", Path: "/sandboxes/" + ref.ID, Cleanup: true})
	if err != nil {
		if f := ctlFault("delete", err); f.Kind != provider.FaultGone {
			return obs, f
		}
		obs.Phase = provider.PhaseGone
		return obs, nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return obs, unexpected("delete", resp.StatusCode)
	}
	if n, err := io.ReadFull(resp.Body, make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) {
		return obs, &provider.Fault{Kind: provider.FaultRetryable, Effect: provider.EffectUncertain, Provider: name, Op: "delete", Status: resp.StatusCode, Code: "bad_delete_reply"}
	}
	return provider.Observation{Ref: provider.Ref{ID: ref.ID, DeleteOp: "kill"}, Phase: provider.PhaseRemoving}, nil
}
