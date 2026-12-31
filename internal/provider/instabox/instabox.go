// Package instabox is the Adapter for InstaBox v1.
//
// InstaBox is the only cloud here that deletes a machine at a wall-clock time
// in any state. Everything else about it is asynchronous: each change returns
// an operation, and a failed operation stays bound to its idempotency key.
package instabox

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"net/url"
	"slices"
	"sync/atomic"
	"time"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
)

const (
	name     = "instabox"
	endpoint = "https://api.instabox.sh"
	workDir  = "/data/home/burst" // /tmp is RAM on this cloud
	replyMax = 8 << 20
)

// Config is one InstaBox profile.
type Config struct {
	Account   provider.AccountKey
	Key       func() string
	Pacer     *httpx.Pacer
	UserAgent string
	Endpoint  string            // tests only
	Transport http.RoundTripper // tests only

	TemplateID     string
	SnapshotID     string
	AllowDomains   []string // with AllowCIDRs: restricts the network
	AllowCIDRs     []string
	Restricted     bool // no network at all unless something is allowed
	MaxSourceBytes int64
	Size           provider.Size // checked against the plan by Preflight
}

// Adapter implements provider.Provider.
type Adapter struct {
	c        Config
	http     *httpx.Client
	alwaysOn atomic.Bool // the plan lets a machine run without automatic pause
}

var _ provider.Provider = (*Adapter)(nil)

// New checks the config. It makes no request.
func New(c Config) (*Adapter, error) {
	if c.Account.Provider != name || c.Account.AccountID == "" || c.Key == nil {
		return nil, errors.New("instabox: account or key is missing")
	}
	if (c.TemplateID == "") == (c.SnapshotID == "") {
		return nil, errors.New("instabox: set either template_id or snapshot_id")
	}
	if len(c.AllowDomains) > 100 || len(c.AllowCIDRs) > 50 {
		return nil, errors.New("instabox: at most 100 domains and 50 address ranges")
	}
	if !distinct(c.AllowDomains) || !distinct(c.AllowCIDRs) {
		return nil, errors.New("instabox: allow_domains or allow_cidrs contains an empty or duplicate entry")
	}
	if c.Endpoint == "" {
		c.Endpoint = endpoint
	}
	if c.MaxSourceBytes <= 0 {
		c.MaxSourceBytes = 512 << 20
	}
	return &Adapter{c: c, http: httpx.New(httpx.Options{
		BaseURL: c.Endpoint, Transport: c.Transport, Pacer: c.Pacer, UserAgent: c.UserAgent,
		Fault: func(se *httpx.StatusError) *provider.Fault { return fault("", se) },
		Auth:  func(h http.Header) { h.Set("X-API-Key", c.Key()) },
	})}, nil
}

// Traits implements provider.Provider.
func (a *Adapter) Traits() provider.Traits {
	return provider.Traits{
		Provider: name, Account: a.c.Account, MaxTTL: 23*time.Hour + 50*time.Minute,
		Backstop: provider.BackstopHardDelete, MaxSourceBytes: a.c.MaxSourceBytes, AwakeMiB: 0,
	}
}

func machineSpec(s provider.Size) (vcpus, mem int, ok bool) {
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

// apiError is the error object of every reply.
type apiError struct {
	Code              string    `json:"code"`
	Reason            string    `json:"reason"`
	Retryable         bool      `json:"retryable"`
	RetryAfterSeconds float64   `json:"retryAfterSeconds"`
	RetryAt           time.Time `json:"retryAt"`
}

func (e apiError) apply(f *provider.Fault) {
	f.Code = e.Code
	f.RetryAfter, f.RetryAt = time.Duration(e.RetryAfterSeconds*float64(time.Second)), e.RetryAt
	switch e.Code {
	case "rate_limited", "concurrency_limit", "slow_down", "machine_cooldown":
		f.Kind = provider.FaultRateLimited
	case "quota_exceeded":
		// true: the shared exec and file slots are full. false: a hard cap.
		f.Kind = provider.FaultConfig
		if e.Retryable {
			f.Kind = provider.FaultRetryable
		}
	case "no_capacity", "queue_limit":
		f.Kind, f.Effect = provider.FaultCapacity, provider.EffectRejected
	case "machine_not_running":
		f.Kind = provider.FaultInactive
	case "spec_not_allowed", "template_job_only", "template_not_allowed", "template_unavailable", "template_limit", "unknown_field", "feature_disabled", "bad_request":
		f.Kind = provider.FaultConfig
	case "credit_exhausted", "spend_limit_reached", "subscription_required", "payment_method_required", "card_required", "payment_failed":
		f.Kind = provider.FaultFunds
	case "operation_conflict", "runtime_not_ready", "host_unavailable":
		if e.Retryable {
			f.Kind = provider.FaultRetryable
		}
	}
}

func fault(op string, err error) *provider.Fault {
	return httpx.ToFault(name, op, err, func(se *httpx.StatusError, f *provider.Fault) {
		var body struct {
			Error apiError `json:"error"`
		}
		if json.Unmarshal(se.Body, &body) == nil && body.Error.Code != "" {
			body.Error.apply(f)
		}
	})
}

type org struct {
	ID            string    `json:"id"`
	Tier          string    `json:"tier"`
	CardRequired  bool      `json:"cardRequired"`
	CardMissingAt time.Time `json:"cardMissingAt"`
	DisabledAt    time.Time `json:"disabledAt"`
	Limits        struct {
		AlwaysOn        bool `json:"alwaysOn"`
		StartsPerMinute int  `json:"startsPerMinute"`
	} `json:"limits"`
	Usage struct {
		CreditLeft *float64 `json:"creditRemainingUSD"`
	} `json:"usage"`
	AllowedSpecs []struct {
		VCPUs  int `json:"vcpus"`
		MemMiB int `json:"memMiB"`
	} `json:"allowedSpecs"`
}

// Preflight checks the workspace, its card, its plan and the machine size.
func (a *Adapter) Preflight(ctx context.Context) (provider.AccountInfo, error) {
	info := provider.AccountInfo{Account: a.c.Account}
	var list struct {
		Orgs []org `json:"orgs"`
	}
	if _, err := a.http.JSON(ctx, httpx.Req{Method: "GET", Path: "/v1/orgs", Replay: true}, &list, replyMax); err != nil {
		return info, fault("preflight", err)
	}
	i := slices.IndexFunc(list.Orgs, func(o org) bool { return o.ID == a.c.Account.AccountID })
	if i < 0 {
		return info, provider.Reject(provider.FaultConfig, name, "preflight", "the key can't see workspace %q, compare account_id with GET /v1/orgs", a.c.Account.AccountID)
	}
	o := list.Orgs[i]
	info.VerifiedID, info.Plan, info.PaidPlan = o.ID, provider.SafeCode(o.Tier), o.Tier != "" && o.Tier != "free"
	info.Starts.PerMinute = o.Limits.StartsPerMinute
	a.alwaysOn.Store(o.Limits.AlwaysOn)
	if o.Usage.CreditLeft != nil {
		info.Balance = append(info.Balance, fmt.Sprintf("$%.2f credit left", *o.Usage.CreditLeft))
	}
	if err := a.entitled(o); err != nil {
		return info, err
	}
	var usage struct {
		Machines int `json:"machines"`
		Limits   struct {
			MaxMachines int `json:"maxMachines"`
		} `json:"limits"`
	}
	if _, err := a.http.JSON(ctx, httpx.Req{Method: "GET", Path: "/v1/usage", Query: url.Values{"org": {info.VerifiedID}}, Replay: true}, &usage, replyMax); err != nil {
		return info, fault("preflight", err)
	}
	if most := usage.Limits.MaxMachines; most > 0 {
		info.Balance = append(info.Balance, fmt.Sprintf("%d of %d machines in use", usage.Machines, most))
		if usage.Machines >= most {
			info.Warnings = append(info.Warnings, "the workspace has no free machine, a create must wait")
		}
	}
	return info, nil
}

// entitled finds what would make each create fail.
func (a *Adapter) entitled(o org) error {
	switch {
	case !o.DisabledAt.IsZero():
		return provider.Reject(provider.FaultFunds, name, "preflight", "the workspace is disabled since %s, see https://dashboard.instabox.sh", o.DisabledAt.Format(time.DateOnly))
	case o.CardRequired || !o.CardMissingAt.IsZero():
		return provider.Reject(provider.FaultFunds, name, "preflight", "the workspace needs a card, add one at https://dashboard.instabox.sh/card")
	}
	cpu, mem, ok := machineSpec(a.c.Size)
	if !ok || a.c.SnapshotID != "" || len(o.AllowedSpecs) == 0 { // a snapshot brings its own size
		return nil
	}
	for _, s := range o.AllowedSpecs {
		if s.VCPUs == cpu && s.MemMiB == mem {
			return nil
		}
	}
	return provider.Reject(provider.FaultConfig, name, "preflight", "the %s plan has no %d vCPU and %d MiB machine, choose another --size", provider.SafeCode(o.Tier), cpu, mem)
}

type networkPolicy struct {
	Outbound     string   `json:"outbound"`
	AllowDomains []string `json:"allowDomains,omitempty"`
	AllowCIDRs   []string `json:"allowCidrs,omitempty"`
}

// desiredNetwork is the policy of this profile, or nil when it restricts nothing.
func (a *Adapter) desiredNetwork() *networkPolicy {
	if !a.c.Restricted && len(a.c.AllowDomains)+len(a.c.AllowCIDRs) == 0 {
		return nil
	}
	return &networkPolicy{Outbound: "restricted", AllowDomains: a.c.AllowDomains, AllowCIDRs: a.c.AllowCIDRs}
}

// distinct reports whether each entry of an allow list counts and is there only once.
func distinct(entries []string) bool {
	seen := map[string]bool{"": true}
	for _, e := range entries {
		if seen[e] {
			return false
		}
		seen[e] = true
	}
	return true
}

// sameEntries compares two allow lists in any order. The cloud publishes no rule about
// equal spellings, so none is guessed.
func sameEntries(a, b []string) bool {
	return slices.Equal(slices.Sorted(slices.Values(a)), slices.Sorted(slices.Values(b)))
}

// text reads a JSON string. encoding/json would take a null for an empty one.
func text(raw json.RawMessage) (string, bool) {
	var s *string
	if json.Unmarshal(raw, &s) != nil || s == nil {
		return "", false
	}
	return *s, true
}

// entries reads an allow list that the cloud may leave out. A null, as the list or in it,
// says nothing clear.
func entries(policy map[string]json.RawMessage, field string) ([]string, bool) {
	raw, sent := policy[field]
	if !sent {
		return nil, true
	}
	var items []json.RawMessage
	if json.Unmarshal(raw, &items) != nil || items == nil {
		return nil, false
	}
	out := make([]string, len(items))
	for i, item := range items {
		s, ok := text(item)
		if !ok {
			return nil, false
		}
		out[i] = s
	}
	return out, distinct(out)
}

// checkIsolation returns why a ready machine may not run a job, or "". It reads the exact names,
// because encoding/json ignores their case and a proof must not.
func (a *Adapter) checkIsolation(raw json.RawMessage) string {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return "isolation_unproven"
	}
	switch string(fields["vault"]) {
	case "false":
	case "true":
		return "vault_attached"
	default:
		return "isolation_unproven"
	}
	want := a.desiredNetwork()
	if want == nil {
		return ""
	}
	const unproven, mismatch = "network_unproven", "network_mismatch"
	var policy map[string]json.RawMessage
	if json.Unmarshal(fields["networkPolicy"], &policy) != nil || policy == nil {
		return unproven
	}
	for field := range policy { // the document closes this object, so another field can change its meaning
		if field != "outbound" && field != "allowDomains" && field != "allowCidrs" {
			return unproven
		}
	}
	outbound, ok := text(policy["outbound"])
	domains, okDomains := entries(policy, "allowDomains")
	ranges, okRanges := entries(policy, "allowCidrs")
	switch {
	case !ok || !okDomains || !okRanges:
		return unproven
	case outbound != want.Outbound || !sameEntries(domains, want.AllowDomains) || !sameEntries(ranges, want.AllowCIDRs):
		return mismatch
	}
	return ""
}

// createRequest is the closed list of fields that burst may send. The isolation
// fields have no omitempty, so they are always on the wire.
type createRequest struct {
	Name                    string            `json:"name"`
	OrgID                   string            `json:"orgId"`
	TemplateID              string            `json:"templateId,omitempty"`
	SnapshotID              string            `json:"snapshotId,omitempty"`
	VCPUs                   int               `json:"vcpus,omitempty"`  // both unset with a snapshot,
	MemMiB                  int               `json:"memMiB,omitempty"` // which has a fixed size
	Metadata                map[string]string `json:"metadata"`
	DeleteAfterSeconds      int64             `json:"deleteAfterSeconds"`
	FailFast                bool              `json:"failFast"`
	Secrets                 []string          `json:"secrets"`
	EnvSecrets              []string          `json:"envSecrets"`
	Vault                   bool              `json:"vault"`
	AutoSuspendAfterSeconds *int              `json:"autoSuspendAfterSeconds,omitempty"`
	NetworkPolicy           *networkPolicy    `json:"networkPolicy,omitempty"`
}

type operation struct {
	ID        string    `json:"id"`
	Type      string    `json:"type"`
	MachineID string    `json:"machineId"`
	State     string    `json:"state"`
	Error     *apiError `json:"error"`
}

// about puts the machine that o names into ref. It refuses any other one than ref had.
func (o operation) about(op string, ref provider.Ref) (provider.Ref, error) {
	asked := ref.ID
	ref.ID = o.MachineID
	return ref, provider.Named(name, op, asked, o.MachineID)
}

// deletes puts the machine that o names into ref. It refuses o unless it is the deletion
// asked of that very machine.
func (o operation) deletes(asked string, ref provider.Ref) (provider.Ref, error) {
	ref, err := o.about("delete", ref)
	if err == nil {
		err = provider.Deletion(name, asked, o.ID, o.Type, "delete")
	}
	return ref, err
}

// Create implements provider.Provider.
func (a *Adapter) Create(ctx context.Context, s provider.Spec) (provider.Observation, error) {
	cpu, mem, ok := machineSpec(s.Size)
	if !ok {
		return provider.Observation{}, provider.Reject(provider.FaultConfig, name, "create", "size is not set")
	}
	req := createRequest{
		Name: s.Owner.Name(), OrgID: a.c.Account.AccountID, TemplateID: a.c.TemplateID, SnapshotID: a.c.SnapshotID,
		Metadata: s.Owner.Labels(), DeleteAfterSeconds: provider.CeilSeconds(s.TTL+5*time.Minute, 60, 86400),
		FailFast: true, Secrets: []string{}, EnvSecrets: []string{}, Vault: false, NetworkPolicy: a.desiredNetwork(),
	}
	if a.c.SnapshotID == "" {
		req.VCPUs, req.MemMiB = cpu, mem
	}
	if a.alwaysOn.Load() && s.TTL > 25*time.Minute {
		off := 0 // the default would pause a quiet job after 30 minutes
		req.AutoSuspendAfterSeconds = &off
	}
	var op operation
	_, err := a.http.JSON(ctx, httpx.Req{
		Method: "POST", Path: "/v1/machines", JSON: req,
		Header: http.Header{"Idempotency-Key": {fmt.Sprintf("%s-%d", s.Owner.Lease, s.Attempt)}},
	}, &op, replyMax)
	obs := provider.Observation{Ref: provider.Ref{ID: op.MachineID, CreateOp: op.ID}, Phase: provider.PhasePending}
	if err != nil {
		return obs, fault("create", err)
	}
	if op.MachineID == "" {
		return obs, &provider.Fault{Provider: name, Op: "create", Err: errors.New("the reply has no machine ID")}
	}
	if op.State == "failed" {
		obs.Phase = provider.PhaseFailed
		return obs, a.failed("create", op)
	}
	return obs, nil
}

// failed maps an operation that ended badly. Its key replays the failure for
// ever, so the caller must come back with a new one.
func (a *Adapter) failed(op string, o operation) *provider.Fault {
	f := &provider.Fault{Kind: provider.FaultRetryable, Effect: provider.EffectRejected, Provider: name, Op: op, Code: "operation_failed"}
	if o.Error != nil && o.Error.Code != "" {
		o.Error.apply(f)
		if f.Kind == provider.FaultTerminal || f.Kind == provider.FaultGone {
			f.Kind = provider.FaultRetryable
		}
		f.Code, f.Effect = provider.SafeCode(f.Code), provider.EffectRejected
	}
	return f
}

// operation reads one operation. Its error is about the reading, never about the
// operation, so it doesn't carry the name of the change.
func (a *Adapter) operation(ctx context.Context, id string, cleanup bool) (operation, error) {
	var o operation
	_, err := a.http.JSON(ctx, httpx.Req{Method: "GET", Path: "/v1/operations/" + url.PathEscape(id), Query: url.Values{"wait": {"5s"}}, Replay: true, Cleanup: cleanup, Strict: true}, &o, replyMax)
	if err != nil {
		return o, fault("inspect", err)
	}
	return o, nil
}

type machine struct {
	ID       string            `json:"id"`
	State    string            `json:"state"`
	Metadata map[string]string `json:"metadata"`
	Created  time.Time         `json:"createdAt"`
	DeleteAt time.Time         `json:"deleteAt"`
	Runtime  struct {
		Ready bool `json:"ready"`
	} `json:"runtime"`
}

func (m machine) phase() provider.Phase {
	switch m.State {
	case "creating", "starting", "resuming":
		return provider.PhasePending
	case "running":
		if m.Runtime.Ready {
			return provider.PhaseReady
		}
		return provider.PhasePending
	case "stopping", "stopped", "suspending", "suspended":
		return provider.PhaseInactive
	case "deleting":
		return provider.PhaseRemoving
	case "deleted":
		return provider.PhaseGone
	case "error":
		return provider.PhaseFailed
	}
	return provider.PhaseUnknown
}

// Inspect implements provider.Provider.
func (a *Adapter) Inspect(ctx context.Context, ref provider.Ref) (provider.Observation, error) {
	obs := provider.Observation{Ref: ref}
	if ref.DeleteOp != "" {
		o, err := a.operation(ctx, ref.DeleteOp, true)
		if err == nil {
			obs.Ref, err = o.deletes(ref.DeleteOp, ref)
		}
		switch {
		case err != nil && provider.AsFault(err).Kind == provider.FaultGone:
			// The operation is forgotten. The machine itself can still answer.
		case err != nil:
			return obs, err
		case o.State == "succeeded":
			obs.Phase = provider.PhaseGone
			return obs, nil
		case o.State == "failed":
			f := a.failed("delete", o)
			f.Kind, obs.Phase = provider.FaultTerminal, provider.PhaseFailed
			return obs, f
		default:
			obs.Phase = provider.PhaseRemoving
			return obs, nil
		}
	} else if ref.CreateOp != "" {
		o, err := a.operation(ctx, ref.CreateOp, false)
		if err == nil {
			obs.Ref, err = o.about("inspect", ref)
		}
		switch {
		case err != nil:
			return obs, err
		case o.State == "failed":
			obs.Phase = provider.PhaseFailed
			return obs, a.failed("create", o)
		case o.State != "succeeded":
			obs.Phase = provider.PhasePending
			return obs, nil
		}
	}
	var m machine
	var raw json.RawMessage
	obs.Ref.ID = ref.ID
	if _, err := a.http.JSON(ctx, httpx.Req{Method: "GET", Path: "/v1/machines/" + url.PathEscape(ref.ID), Replay: true, Strict: true}, &raw, replyMax); err != nil {
		if f := fault("inspect", err); f.Kind != provider.FaultGone {
			return obs, f
		}
		obs.Phase = provider.PhaseGone
		return obs, nil
	}
	if json.Unmarshal(raw, &m) != nil {
		return obs, &provider.Fault{Provider: name, Op: "inspect", Code: "bad_reply", Err: errors.New("the reply is not the expected JSON")}
	}
	obs.Phase, obs.Owner = m.phase(), provider.OwnerFromLabels(a.c.Account, m.Metadata)
	obs.Created, obs.Cutoff, obs.Ref.ID, obs.Ref.WorkDir, obs.Reason = m.Created, m.DeleteAt, m.ID, workDir, provider.SafeCode(m.State)
	if ref.DeleteOp != "" {
		if err := provider.Named(name, "delete", ref.ID, m.ID); err != nil {
			return provider.Observation{Ref: obs.Ref}, err
		}
		if obs.Phase == provider.PhaseRemoving || obs.Phase == provider.PhaseGone {
			return obs, nil
		}
		obs.Phase = provider.PhaseFailed
		return obs, &provider.Fault{Effect: provider.EffectAccepted, Provider: name, Op: "delete", Code: "operation_forgotten", Err: errors.New("the delete operation is gone, but the machine isn't")}
	}
	if obs.Phase == provider.PhaseReady {
		if code := a.checkIsolation(raw); code != "" {
			obs.Phase = provider.PhaseUnknown // the owner stays, so that the caller can delete it
			return obs, &provider.Fault{Kind: provider.FaultIsolation, Effect: provider.EffectAccepted, Provider: name, Op: "inspect", Code: code, Err: errors.New("the cloud doesn't confirm that the machine has no vault and only the network of this profile")}
		}
		// An older server ignores deleteAfterSeconds. Without that date the hard
		// delete doesn't exist, so the machine must not run a job.
		if late := obs.Owner.Expires.Add(20 * time.Minute); m.DeleteAt.IsZero() || obs.Owner.Lease != "" && m.DeleteAt.After(late) {
			return obs, &provider.Fault{Kind: provider.FaultConfig, Effect: provider.EffectAccepted, Provider: name, Op: "inspect", Code: "no_delete_at", Err: errors.New("the machine has no usable delete time")}
		}
	}
	return obs, nil
}

// List implements provider.Provider.
func (a *Adapter) List(ctx context.Context, pool string) iter.Seq2[provider.Sandbox, error] {
	return func(yield func(provider.Sandbox, error) bool) {
		q := url.Values{"metadata": {provider.LabelPool + ":" + pool}, "limit": {"100"}}
		pages := httpx.Pages{Provider: name}
		for {
			var page struct {
				Machines   []machine    `json:"machines"`
				NextCursor httpx.Cursor `json:"nextCursor"`
			}
			if _, err := a.http.JSON(ctx, httpx.Req{Method: "GET", Path: "/v1/machines", Query: q, Replay: true, Cleanup: true, Strict: true}, &page, 32<<20); err != nil {
				yield(provider.Sandbox{}, fault("list", err))
				return
			}
			for _, m := range page.Machines {
				if m.Metadata[provider.LabelPool] != pool {
					continue
				}
				if !yield(provider.Sandbox{ID: m.ID, Owner: provider.OwnerFromLabels(a.c.Account, m.Metadata), RawLabels: m.Metadata, Created: m.Created, Phase: m.phase(), Reason: provider.SafeCode(m.State)}, nil) {
					return
				}
			}
			next, err := pages.After(page.NextCursor, page.Machines != nil)
			if err != nil {
				yield(provider.Sandbox{}, err)
			}
			if next == "" {
				return
			}
			q.Set("cursor", next)
		}
	}
}

type execRequest struct {
	Argv           []string `json:"argv"`
	Cwd            string   `json:"cwd"`
	TimeoutSeconds int64    `json:"timeoutSeconds"`
	NoHistory      bool     `json:"noHistory"`
}

// Exec implements provider.Provider. The cloud takes no idempotency key here.
func (a *Adapter) Exec(ctx context.Context, ref provider.Ref, cmd provider.Command) (provider.ExecResult, error) {
	var none provider.ExecResult
	if err := provider.CheckCommand(cmd, provider.MaxCommandBytes); err != nil {
		return none, provider.Reject(provider.FaultTerminal, name, "exec", "%w", err)
	}
	var out struct {
		Stdout      string `json:"stdout"`
		Stderr      string `json:"stderr"`
		ExitCode    *int   `json:"exitCode"`
		TimedOut    bool   `json:"timedOut"`
		Truncated   bool   `json:"truncated"`
		InvalidUTF8 bool   `json:"invalidUtf8"`
		OOMKilled   bool   `json:"oomKilled"`
	}
	_, err := a.http.JSON(ctx, httpx.Req{Method: "POST", Path: "/v1/machines/" + url.PathEscape(ref.ID) + "/exec", NotAfter: ref.NotAfter, JSON: execRequest{
		Argv: []string{"bash", "--noprofile", "--norc", "-c", cmd.Script}, Cwd: "/data/home",
		TimeoutSeconds: provider.CeilSeconds(cmd.Timeout, 1, 600), NoHistory: true,
	}}, &out, replyMax)
	if err != nil {
		return none, fault("exec", err)
	}
	bad := func(kind provider.FaultKind, code string) (provider.ExecResult, error) {
		return none, &provider.Fault{Kind: kind, Provider: name, Op: "exec", Code: code}
	}
	switch {
	case out.OOMKilled:
		return bad(provider.FaultTerminal, "oom_killed")
	case out.TimedOut:
		return bad(provider.FaultRetryable, "timed_out")
	case out.Truncated || len(out.Stdout) > provider.MaxExecOutput:
		return bad(provider.FaultTerminal, "truncated")
	case out.InvalidUTF8:
		return bad(provider.FaultTerminal, "invalid_utf8")
	case out.ExitCode == nil:
		return bad(provider.FaultRetryable, "no_exit_code")
	}
	return provider.ExecResult{Completed: true, Exit: *out.ExitCode, Stdout: []byte(out.Stdout), Stderr: provider.Tail([]byte(out.Stderr))}, nil
}

// Put streams the file in one request and compares the digest that the cloud
// computed.
func (a *Adapter) Put(ctx context.Context, ref provider.Ref, path string, r io.ReaderAt, size int64) error {
	if err := provider.JailPath(ref.WorkDir, path); err != nil {
		return provider.Reject(provider.FaultTerminal, name, "put", "%w", err)
	}
	sum := sha256.New()
	if n, err := io.Copy(sum, io.NewSectionReader(r, 0, size)); err != nil || n != size {
		return provider.Reject(provider.FaultTerminal, name, "put", "read upload: %d of %d bytes: %v", n, size, err)
	}
	var out struct {
		Size   int64  `json:"size"`
		SHA256 string `json:"sha256"`
	}
	_, err := a.http.JSON(ctx, httpx.Req{
		Method: "PUT", Path: "/v1/machines/" + url.PathEscape(ref.ID) + "/files",
		Query: url.Values{"path": {path}, "mode": {"0600"}, "parents": {"true"}},
		Body:  io.NewSectionReader(r, 0, size), Size: size, NotAfter: ref.NotAfter,
	}, &out, 1<<20)
	if err != nil {
		return fault("put", err)
	}
	if out.Size != size || out.SHA256 != hex.EncodeToString(sum.Sum(nil)) {
		return &provider.Fault{Kind: provider.FaultRetryable, Provider: name, Op: "put", Code: "digest_mismatch"}
	}
	return nil
}

// Get streams the raw file. The size is known before the first byte.
func (a *Adapter) Get(ctx context.Context, ref provider.Ref, path string, w io.Writer, limit int64) (int64, error) {
	if err := provider.JailPath(ref.WorkDir, path); err != nil {
		return 0, provider.Reject(provider.FaultTerminal, name, "get", "%w", err)
	}
	resp, err := a.http.Stream(ctx, httpx.Req{Method: "GET", Path: "/v1/machines/" + url.PathEscape(ref.ID) + "/files/content", Query: url.Values{"path": {path}}, Replay: true, NotAfter: ref.NotAfter})
	if err != nil {
		f := fault("get", err)
		if f.Kind == provider.FaultGone && slices.Contains([]string{"not_found", "not_a_file"}, f.Code) {
			f.Kind = provider.FaultTerminal // the file is missing, not the machine
		}
		return 0, f
	}
	defer resp.Body.Close()
	return httpx.CopyBody(w, resp, limit, name)
}

// Delete implements provider.Provider.
func (a *Adapter) Delete(ctx context.Context, ref provider.Ref, key string) (provider.Observation, error) {
	obs := provider.Observation{Ref: ref, Phase: provider.PhaseGone}
	var op operation
	_, err := a.http.JSON(ctx, httpx.Req{
		Method: "DELETE", Path: "/v1/machines/" + url.PathEscape(ref.ID), Replay: true, Cleanup: true, Strict: true,
		Header: http.Header{"X-Confirm-Delete": {ref.ID}, "Idempotency-Key": {key}},
	}, &op, replyMax)
	if err != nil {
		f := fault("delete", err)
		if f.Kind == provider.FaultGone {
			return obs, nil
		}
		return provider.Observation{Ref: ref}, f
	}
	if obs.Ref, err = op.deletes(op.ID, ref); err != nil { // its ID is news, but it needs one
		return provider.Observation{Ref: obs.Ref}, err
	}
	switch op.State {
	case "succeeded":
		return obs, nil
	case "failed":
		return provider.Observation{Ref: ref}, a.failed("delete", op)
	}
	obs.Phase, obs.Ref.DeleteOp = provider.PhaseRemoving, op.ID
	return obs, nil
}
