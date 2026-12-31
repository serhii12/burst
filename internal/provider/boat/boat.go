// Package boat is the Adapter for Boat v1.
//
// A Boat sandbox gets the owner's secrets unless the create request says no,
// so the isolation flags are constants here and the reply is checked too. The
// timer stops a sandbox and erases its disk, but never removes its record.
package boat

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
)

const (
	name      = "boat"
	endpoint  = "https://boat.dev/api/v1"
	workDir   = "/home/user/burst" // files may only live below /home/user and /tmp
	directMax = 4 << 20            // of one JSON file call, below the 5 MiB limit
	replyMax  = 8 << 20
	signedTTL = 60 // seconds, short because an open upload link delays a delete
)

// Config is one Boat profile.
type Config struct {
	Account   provider.AccountKey
	Key       func() string
	Pacer     *httpx.Pacer
	UserAgent string
	Endpoint  string            // tests only
	Transport http.RoundTripper // tests only

	Org              string // sent as X-Boat-Org
	From             string // saved snapshot
	Egress           []string
	DenyEgress       bool
	InboundClosed    bool // only Boat itself may connect
	DisablePresigned bool
	MaxSourceBytes   int64
	Size             provider.Size // checked against the plan by Preflight
}

// Adapter implements provider.Provider.
type Adapter struct {
	c    Config
	http *httpx.Client
	seq  atomic.Int64
}

var _ provider.Provider = (*Adapter)(nil)

// New checks the config. It makes no request.
func New(c Config) (*Adapter, error) {
	if c.Account.Provider != name || c.Account.AccountID == "" || c.Key == nil {
		return nil, errors.New("boat: account or key is missing")
	}
	if len(c.Egress) > 100 {
		return nil, errors.New("boat: at most 100 egress entries")
	}
	if !distinct(c.Egress) {
		return nil, errors.New("boat: egress contains an empty or duplicate entry")
	}
	if c.DenyEgress && len(c.Egress) > 0 {
		return nil, errors.New("boat: set either deny_egress or egress")
	}
	if strings.HasPrefix(c.From, "bsh_") {
		return nil, errors.New("boat: a share code of another account is not a trusted image")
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
		Auth: func(h http.Header) {
			h.Set("Authorization", "Bearer "+c.Key())
			if c.Org != "" {
				h.Set("X-Boat-Org", c.Org)
			}
		},
	})}, nil
}

func machineType(s provider.Size) (string, bool) {
	switch s {
	case provider.SizeSmall:
		return "small", true
	case provider.SizeMedium:
		return "default", true
	case provider.SizeLarge:
		return "large", true
	}
	return "", false
}

// Traits implements provider.Provider.
func (a *Adapter) Traits() provider.Traits {
	return provider.Traits{
		Provider: name, Account: a.c.Account, MaxTTL: 24 * time.Hour,
		Backstop: provider.BackstopHardStop, MaxSourceBytes: a.c.MaxSourceBytes,
	}
}

// errorField reads both forms of "error": an object with a code and details, and
// a plain string such as "plan_required".
type errorField struct {
	nested  bool // the object, whose code is never a sentence
	Code    string
	Details struct {
		wait
		Retryable *bool `json:"retryable"`
	}
}

// UnmarshalJSON implements json.Unmarshaler.
func (e *errorField) UnmarshalJSON(b []byte) error {
	if json.Unmarshal(b, &e.Code) == nil {
		return nil
	}
	type object errorField // without this method
	e.nested = true
	return json.Unmarshal(b, (*object)(e))
}

type wait struct {
	Seconds float64 `json:"retryAfterSeconds"`
	Plain   float64 `json:"retryAfter"` // the IP limit uses this name
}

func fault(op string, err error) *provider.Fault {
	return httpx.ToFault(name, op, err, func(se *httpx.StatusError, f *provider.Fault) {
		var body struct {
			wait
			Code  string     `json:"code"`
			Error errorField `json:"error"`
		}
		// A field of a surprising type must not hide the code next to it.
		_ = json.Unmarshal(se.Body, &body)
		f.Code = body.Code
		if f.Code == "" {
			f.Code = body.Error.Code
		}
		secs := max(body.Seconds, body.Plain, body.Error.Details.Seconds, body.Error.Details.Plain)
		f.RetryAfter = time.Duration(secs * float64(time.Second))
		byCode(f)
		if f.Kind == provider.FaultGone && body.Error.nested && body.Code != "" && body.Error.Code != "" && body.Error.Code != body.Code {
			f.Kind, f.Effect = provider.FaultRetryable, provider.EffectUncertain // two codes, and only one says gone
		}
		// The cloud can say itself whether this one is worth another try.
		switch again := body.Error.Details.Retryable; {
		case again == nil:
		case *again && (f.Kind == provider.FaultTerminal || f.Kind == provider.FaultInactive):
			f.Kind = provider.FaultRetryable
		case !*again && f.Kind == provider.FaultRetryable:
			f.Kind = provider.FaultTerminal
		}
	})
}

func byCode(f *provider.Fault) {
	switch f.Code {
	case "no_ready_machine":
		f.Kind, f.Effect = provider.FaultCapacity, provider.EffectRejected
		f.RetryAfter = max(f.RetryAfter, 5*time.Second)
	case "service_unavailable":
		f.Kind, f.Effect = provider.FaultCapacity, provider.EffectUncertain
		f.RetryAfter = max(f.RetryAfter, 120*time.Second)
	case "machine_class_plan_required", "plan_required", "trial_auto_stop_required", "trial_machine_class_not_allowed", "environment_forbidden", "snapshot_data_expired":
		f.Kind = provider.FaultConfig
	case "org_suspended", "trial_compute_limit_reached":
		f.Kind = provider.FaultFunds
	case "inbound_closed", "file_too_large", "invalid_path", "file_not_found", "path_not_found":
		f.Kind = provider.FaultTerminal
	case "idempotency_in_progress":
		f.Kind, f.Effect = provider.FaultRetryable, provider.EffectUncertain
	case "sandbox_starting", "sandbox_restoring": // the command didn't run
		f.Kind, f.Effect = provider.FaultRetryable, provider.EffectRejected
	case "sandbox_deleted":
		f.Kind = provider.FaultGone
	case "machine_not_running", "sandbox_not_ready", "sandbox_not_running", "sandbox_stopped", "sandbox_archived", "sandbox_deleting":
		f.Kind = provider.FaultInactive
	}
}

// call sends r and checks the envelope. A 2xx reply with "ok": false or of
// another type than want is a failure.
func call[T any](ctx context.Context, a *Adapter, op string, r httpx.Req, want string) (T, error) {
	var out T
	var raw json.RawMessage
	if _, err := a.http.JSON(ctx, r, &raw, replyMax); err != nil {
		return out, fault(op, err)
	}
	var env struct {
		OK   bool   `json:"ok"`
		Type string `json:"type"`
	}
	if json.Unmarshal(raw, &env) != nil || !env.OK || env.Type != want {
		return out, &provider.Fault{Provider: name, Op: op, Code: "bad_envelope", Err: fmt.Errorf("ok=%v type=%q", env.OK, provider.SafeCode(env.Type))}
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return out, &provider.Fault{Provider: name, Op: op, Code: "bad_reply"}
	}
	return out, nil
}

func box(id string) string { return "/sandboxes/" + url.PathEscape(id) }

// window is one rolling start window. The cloud leaves it out without a limit.
type window struct {
	Limit     int  `json:"limit"`
	Used      int  `json:"used"`
	Remaining *int `json:"remaining"`
}

func (w *window) limit() int {
	if w == nil {
		return 0
	}
	return w.Limit
}

// used returns the starts that count against the limit, from every host. When
// the two numbers of the cloud don't agree, it takes the careful one.
func (w *window) used() int {
	if w == nil || w.Limit <= 0 {
		return 0
	}
	if w.Remaining != nil {
		return max(w.Used, w.Limit-max(*w.Remaining, 0))
	}
	return max(w.Used, 0)
}

func (w *window) empty() bool { return w.limit() > 0 && w.used() >= w.Limit }

type limits struct {
	TeamID       string `json:"teamId"`
	PlanKey      string `json:"sandboxPlanKey"`
	AccountPlan  string `json:"accountPlan"`
	PlanName     string `json:"planName"`
	CanStart     bool   `json:"canStart"`
	Blocked      string `json:"startBlockedReason"`
	Subscription bool   `json:"hasSubscription"`
	Active       int    `json:"activeSandboxes"`
	MaxActive    int    `json:"maxActiveSandboxes"`
	Starts       struct {
		Unlimited bool    `json:"unlimited"`
		Minute    *window `json:"minute"`
		Hour      *window `json:"hour"`
		Day       *window `json:"day"`
	} `json:"starts"`
	Included *struct {
		HoursLeft float64 `json:"vmHoursRemaining"`
	} `json:"planIncluded"`
	Wallet *struct {
		Dollars float64 `json:"balanceDollars"`
	} `json:"wallet"`
	Machines []struct {
		Type      string `json:"type"`
		Available bool   `json:"available"`
	} `json:"machineTypes"`
	Features []struct {
		Key       string `json:"key"`
		Available bool   `json:"available"`
	} `json:"features"`
}

// Preflight checks the owner, the plan, the machine class, the network feature
// and whether a start is possible now.
func (a *Adapter) Preflight(ctx context.Context) (provider.AccountInfo, error) {
	info := provider.AccountInfo{Account: a.c.Account}
	l, err := call[limits](ctx, a, "preflight", httpx.Req{Method: "GET", Path: "/limits", Query: url.Values{"include": {"features"}}, Replay: true}, "limits.info")
	if err != nil {
		return info, err
	}
	info.VerifiedID, info.PaidPlan, info.Plan = provider.SafeCode(l.TeamID), l.Subscription, provider.SafeCode(l.PlanKey)
	if info.Plan == "" {
		info.Plan = provider.SafeCode(cmp.Or(l.AccountPlan, l.PlanName))
	}
	for _, f := range l.Features {
		if f.Available {
			info.Features = append(info.Features, provider.SafeCode(f.Key))
		}
	}
	if l.Included != nil {
		info.Balance = append(info.Balance, fmt.Sprintf("%.1f included VM hours left", l.Included.HoursLeft))
	}
	if l.Wallet != nil {
		info.Balance = append(info.Balance, fmt.Sprintf("$%.2f in the wallet", l.Wallet.Dollars))
	}
	if !l.Starts.Unlimited {
		info.Starts = provider.StartLimits{
			PerMinute: l.Starts.Minute.limit(), PerHour: l.Starts.Hour.limit(), PerDay: l.Starts.Day.limit(),
			UsedMinute: l.Starts.Minute.used(), UsedHour: l.Starts.Hour.used(), UsedDay: l.Starts.Day.used(),
		}
	}
	if err := a.entitled(l, info.Features); err != nil {
		return info, err
	}
	return info, startable(l)
}

// entitled finds a demand of this profile that the plan doesn't cover.
func (a *Adapter) entitled(l limits, features []string) error {
	refuse := func(format string, args ...any) error {
		return provider.Reject(provider.FaultConfig, name, "preflight", format, args...)
	}
	if org := a.c.Org; org != "" && (l.TeamID == "" || strings.HasPrefix(org, "team_") && l.TeamID != org) {
		return refuse("the key answers for the organization %q, not for %q, see: boat org list", provider.SafeCode(l.TeamID), org)
	}
	if want, ok := machineType(a.c.Size); ok {
		found := false
		for _, m := range l.Machines {
			found = found || m.Type == want && m.Available
		}
		if !found {
			return refuse("the plan has no %q machine, choose another --size or see: boat billing", want)
		}
	}
	if a.network() != nil && !slices.Contains(features, "networkControls") {
		return refuse("network rules need networkControls, run: boat billing plan 500")
	}
	return nil
}

// startable turns "no start now" into a wait when time or a finished sandbox
// helps, and into a money problem when only the owner can.
func startable(l limits) error {
	for _, w := range []struct {
		name  string
		w     *window
		again time.Duration
	}{{"day", l.Starts.Day, 15 * time.Minute}, {"hour", l.Starts.Hour, 5 * time.Minute}, {"minute", l.Starts.Minute, time.Minute}} {
		if !l.Starts.Unlimited && w.w.empty() {
			f := provider.Reject(provider.FaultRateLimited, name, "preflight", "all %d starts of this %s are used", w.w.Limit, w.name)
			f.RetryAfter = w.again
			return f
		}
	}
	switch reason := provider.SafeCode(l.Blocked); {
	case l.CanStart:
		return nil
	case l.MaxActive > 0 && l.Active >= l.MaxActive:
		f := provider.Reject(provider.FaultCapacity, name, "preflight", "%d of %d sandboxes run already", l.Active, l.MaxActive)
		f.RetryAfter = time.Minute
		return f
	default:
		return provider.Reject(provider.FaultFunds, name, "preflight", "the account can't start a sandbox (%s), see https://boat.dev/dashboard", reason)
	}
}

type network struct {
	Mode    string   `json:"mode,omitempty"`
	Allow   []string `json:"allow,omitempty"`
	Inbound string   `json:"inbound,omitempty"`
}

func (a *Adapter) network() *network {
	n := network{}
	switch {
	case a.c.DenyEgress:
		n.Mode = "deny"
	case len(a.c.Egress) > 0:
		n.Mode, n.Allow = "allow", a.c.Egress
	}
	if a.c.InboundClosed {
		n.Inbound = "boat-only"
	}
	if n.Mode == "" && n.Inbound == "" {
		return nil
	}
	return &n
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

// entries reads an allow list of a reply. A null in it would pass for an empty text.
func entries(raw json.RawMessage) ([]string, bool) {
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

// checkNetwork compares the rules in a reply with the ones of this profile. pending means that
// the cloud still works on them. Any code but "" keeps the sandbox from running a job.
func (a *Adapter) checkNetwork(raw json.RawMessage) (pending bool, code string) {
	const unproven, mismatch = "network_unproven", "network_mismatch"
	var got map[string]json.RawMessage
	if json.Unmarshal(raw, &got) != nil || got == nil {
		return false, unproven
	}
	for name := range got {
		for _, known := range []string{"mode", "allow", "httpsAllow", "inbound", "inboundAllow", "status", "updatedAt"} {
			if name != known && strings.EqualFold(name, known) {
				return false, unproven // a rule in another spelling would pass for a missing one
			}
		}
	}
	switch status, ok := text(got["status"]); {
	case !ok:
		return false, unproven
	case status == "pending":
		return true, ""
	case status != "enforced":
		return false, "network_not_enforced"
	}
	if _, ok := text(got["updatedAt"]); !ok && string(got["updatedAt"]) != "null" {
		return false, unproven
	}
	mode, okMode := text(got["mode"])
	allow, okAllow := entries(got["allow"])
	if !okMode || !okAllow {
		return false, unproven
	}
	for _, name := range []string{"httpsAllow", "inboundAllow"} { // burst asks for neither
		var extra []json.RawMessage
		if raw, sent := got[name]; !sent {
			continue
		} else if json.Unmarshal(raw, &extra) != nil || extra == nil {
			return false, unproven
		}
		if len(extra) > 0 {
			return false, mismatch
		}
	}
	inbound := ""
	if raw, sent := got["inbound"]; sent {
		if inbound, _ = text(raw); inbound != "open" && inbound != "boat-only" {
			return false, unproven
		}
	}
	want := a.network()
	fits := want.Inbound == "" || inbound == want.Inbound
	switch want.Mode {
	case "allow":
		fits = fits && mode == "allow" && sameEntries(allow, want.Allow)
	case "deny":
		fits = fits && mode == "deny" && len(allow) == 0
	default: // only the way in is closed, so the way out is as the cloud likes it
		fits = fits && (mode == "open" || mode == "deny") && len(allow) == 0
	}
	if !fits {
		return false, mismatch
	}
	return false, ""
}

// createRequest has no field for an environment, a variable, a count, a script
// or a prompt. The isolation flags have no omitempty, so they are always sent.
type createRequest struct {
	Name       string            `json:"name"`
	Type       string            `json:"type"`
	Labels     map[string]string `json:"labels"`
	NoEnv      bool              `json:"noEnv"`
	Snapshots  bool              `json:"snapshots"`
	Monitoring bool              `json:"monitoring"`
	FailFast   bool              `json:"failFast"`
	TTLSeconds int64             `json:"ttlSeconds"`
	From       string            `json:"from,omitempty"`
	KeepFiles  *bool             `json:"keepFiles,omitempty"` // valid only with from
	Network    *network          `json:"network,omitempty"`
}

type sandbox struct {
	ID           string            `json:"id"`
	State        string            `json:"state"`
	Labels       map[string]string `json:"labels"`
	Created      time.Time         `json:"createdAt"`
	ArchiveAfter time.Time         `json:"archiveAfter"`
	Health       string            `json:"health"`
}

type single struct {
	Sandbox json.RawMessage `json:"sandbox"`
}

// decode also returns the fields by their exact names. encoding/json ignores the case of a
// name, and a proof of the isolation must not.
func (r single) decode(op string) (sandbox, map[string]json.RawMessage, error) {
	var s sandbox
	var fields map[string]json.RawMessage
	if len(r.Sandbox) == 0 {
		return s, nil, nil
	}
	if errors.Join(json.Unmarshal(r.Sandbox, &s), json.Unmarshal(r.Sandbox, &fields)) != nil {
		return s, fields, &provider.Fault{Provider: name, Op: op, Code: "bad_reply"}
	}
	return s, fields, nil
}

func (s sandbox) phase() provider.Phase {
	switch s.State {
	case "init", "provisioning", "provisioned", "cloning":
		return provider.PhasePending
	case "ready", "idle", "running": // usable at once, never wait for "hydrated"
		return provider.PhaseReady
	case "archiving", "archived": // the name of Boat for stopped
		return provider.PhaseInactive
	case "error", "cancelled":
		return provider.PhaseFailed
	}
	return provider.PhaseUnknown
}

func (a *Adapter) observe(s sandbox, ref provider.Ref) provider.Observation {
	ref.ID, ref.WorkDir = s.ID, workDir
	obs := provider.Observation{Ref: ref, Phase: s.phase(), Owner: provider.OwnerFromLabels(a.c.Account, s.Labels), Created: s.Created, Cutoff: s.ArchiveAfter, Reason: provider.SafeCode(s.State)}
	if obs.Unhealthy = s.degraded(); obs.Unhealthy {
		obs.Reason = "degraded"
	}
	return obs
}

// refuse keeps a sandbox without its isolation from running a job. It still tells whose it is,
// so that the caller can delete it.
func refuse(obs provider.Observation, code, why string) (provider.Observation, error) {
	obs.Phase = provider.PhaseUnknown
	return obs, &provider.Fault{Kind: provider.FaultIsolation, Effect: provider.EffectAccepted, Provider: name, Op: "inspect", Code: code, Err: errors.New(why)}
}

// withoutLogins wants the word of the cloud that a ready sandbox holds no personal logins.
func withoutLogins(obs provider.Observation, fields map[string]json.RawMessage) (provider.Observation, error) {
	switch raw := string(fields["holdsCreatorLogins"]); {
	case obs.Phase != provider.PhaseReady || raw == "false":
		return obs, nil
	case raw == "true":
		return refuse(obs, "holds_creator_logins", "the sandbox holds your personal logins")
	}
	return refuse(obs, "isolation_unproven", "the cloud doesn't say whether the sandbox holds your personal logins")
}

// awaitsNetwork is what a caller does while nothing proves the network rules: ask again.
func awaitsNetwork(obs provider.Observation) provider.Observation {
	obs.Phase, obs.Reason = provider.PhasePending, "network_pending"
	return obs
}

// degraded means that the agent of the cloud inside the sandbox is dead. No
// command works any more, but the sandbox still costs money.
func (s sandbox) degraded() bool { return s.Health == "degraded" }

// Create implements provider.Provider.
func (a *Adapter) Create(ctx context.Context, s provider.Spec) (provider.Observation, error) {
	kind, ok := machineType(s.Size)
	if !ok {
		return provider.Observation{}, provider.Reject(provider.FaultConfig, name, "create", "size is not set")
	}
	req := createRequest{
		Name: s.Owner.Name(), Type: kind, Labels: s.Owner.Labels(), NoEnv: true, Snapshots: false, Monitoring: false, FailFast: true,
		TTLSeconds: provider.CeilSeconds(s.TTL+2*time.Minute, 1, 2592000), From: a.c.From, Network: a.network(),
	}
	if a.c.From != "" {
		req.KeepFiles = new(bool) // false: remove credential files of the snapshot
	}
	out, err := call[single](ctx, a, "create", httpx.Req{
		Method: "POST", Path: "/sandboxes", JSON: req, Strict: true,
		Header: http.Header{"Idempotency-Key": {fmt.Sprintf("%s-%d", s.Owner.Lease, s.Attempt)}},
	}, "sandbox.created")
	if err != nil {
		return provider.Observation{}, err
	}
	made, fields, err := out.decode("create")
	if err != nil {
		return provider.Observation{Ref: provider.Ref{ID: made.ID}}, err
	}
	if made.ID == "" {
		return provider.Observation{}, &provider.Fault{Provider: name, Op: "create", Err: errors.New("the reply has no sandbox ID")}
	}
	obs, err := withoutLogins(a.observe(made, provider.Ref{}), fields)
	if err == nil && obs.Phase == provider.PhaseReady && a.network() != nil {
		return awaitsNetwork(obs), nil // this reply may leave the rules out, so only an Inspect proves them
	}
	return obs, err
}

type deletion struct {
	Operation struct {
		ID     string `json:"id"`
		Kind   string `json:"kind"` // of what it deletes, a sandbox or a snapshot
		Status string `json:"status"`
		Target string `json:"targetId"`
	} `json:"operation"`
}

// Inspect implements provider.Provider.
func (a *Adapter) Inspect(ctx context.Context, ref provider.Ref) (provider.Observation, error) {
	if ref.DeleteOp != "" {
		d, err := call[deletion](ctx, a, "delete", httpx.Req{Method: "GET", Path: "/deletion-operations/" + url.PathEscape(ref.DeleteOp), Replay: true, Cleanup: true, Strict: true}, "deletion.operation")
		if err == nil {
			return d.observe(ref)
		}
		if provider.AsFault(err).Kind != provider.FaultGone {
			return provider.Observation{Ref: ref}, err
		}
		// The operation is unknown. The sandbox itself can still answer.
	}
	out, err := call[single](ctx, a, "inspect", httpx.Req{Method: "GET", Path: box(ref.ID), Replay: true, Strict: true}, "sandbox.info")
	if err != nil {
		if provider.AsFault(err).Kind != provider.FaultGone {
			return provider.Observation{Ref: ref}, err
		}
		return provider.Observation{Ref: ref, Phase: provider.PhaseGone}, nil
	}
	seen, fields, err := out.decode("inspect")
	if err != nil {
		return provider.Observation{Ref: ref}, err
	}
	if ref.DeleteOp != "" {
		ref.ID = seen.ID
		return provider.Observation{Ref: ref, Phase: provider.PhaseFailed}, &provider.Fault{Effect: provider.EffectAccepted, Provider: name, Op: "delete", Code: "operation_forgotten", Err: errors.New("the delete operation is gone, but the sandbox isn't")}
	}
	obs, err := withoutLogins(a.observe(seen, ref), fields)
	if err != nil || obs.Phase != provider.PhaseReady || a.network() == nil {
		return obs, err
	}
	switch pending, code := a.checkNetwork(fields["network"]); {
	case pending:
		return awaitsNetwork(obs), nil
	case code != "":
		return refuse(obs, code, "the cloud doesn't confirm the network rules of this profile")
	}
	return obs, nil
}

// observe reads the state of the deletion ref.DeleteOp, and refuses any other operation. A
// blocked one makes no progress by itself, so it is an error and never "still removing".
func (d deletion) observe(ref provider.Ref) (provider.Observation, error) {
	asked := ref.ID
	ref.ID = d.Operation.Target
	if err := provider.Named(name, "delete", asked, ref.ID); err != nil {
		return provider.Observation{Ref: ref}, err
	}
	if err := provider.Deletion(name, ref.DeleteOp, d.Operation.ID, d.Operation.Kind, "sandbox"); err != nil {
		return provider.Observation{Ref: ref}, err
	}
	obs := provider.Observation{Ref: ref, Phase: provider.PhaseRemoving, Reason: provider.SafeCode(d.Operation.Status)}
	switch d.Operation.Status {
	case "completed":
		obs.Phase = provider.PhaseGone
	case "pending", "processing":
	default:
		obs.Phase = provider.PhaseUnknown
		return obs, &provider.Fault{Effect: provider.EffectAccepted, Provider: name, Op: "delete", Code: "deletion_" + obs.Reason, Err: errors.New("the cloud doesn't go on with the deletion, see https://boat.dev/dashboard")}
	}
	return obs, nil
}

type listing struct {
	Sandboxes []sandbox `json:"sandboxes"`
	PageInfo  struct {
		NextCursor httpx.Cursor `json:"nextCursor"`
		HasMore    *bool        `json:"hasMore"` // nil: the reply didn't say
	} `json:"pageInfo"`
}

// List implements provider.Provider. An unknown query parameter is an error on
// this cloud, so only documented ones are sent.
func (a *Adapter) List(ctx context.Context, pool string) iter.Seq2[provider.Sandbox, error] {
	return func(yield func(provider.Sandbox, error) bool) {
		q := url.Values{"label": {provider.LabelPool + "=" + pool}, "limit": {"100"}}
		pages := httpx.Pages{Provider: name}
		for {
			page, err := call[listing](ctx, a, "list", httpx.Req{Method: "GET", Path: "/sandboxes", Query: q, Replay: true, Cleanup: true, Strict: true}, "sandbox.list")
			if err != nil {
				yield(provider.Sandbox{}, err)
				return
			}
			for _, s := range page.Sandboxes {
				if s.Labels[provider.LabelPool] != pool {
					continue
				}
				if !yield(provider.Sandbox{ID: s.ID, Owner: provider.OwnerFromLabels(a.c.Account, s.Labels), RawLabels: s.Labels, Created: s.Created, Phase: s.phase(), Unhealthy: s.degraded(), Reason: provider.SafeCode(s.State)}, nil) {
					return
				}
			}
			next, err := pages.After(page.PageInfo.NextCursor, page.Sandboxes != nil)
			if more := page.PageInfo.HasMore; err == nil && (more == nil || *more != (next != "")) {
				err = pages.Broken("incomplete_page", "hasMore is missing or doesn't fit the cursor")
			}
			if err != nil {
				yield(provider.Sandbox{}, err)
				return
			}
			if next == "" {
				return
			}
			q.Set("cursor", next)
		}
	}
}

type commandRequest struct {
	Command        string `json:"command"`
	Cwd            string `json:"cwd"`
	TimeoutSeconds int64  `json:"timeoutSeconds"`
}

type commandReply struct {
	Stdout          string `json:"stdout"`
	Stderr          string `json:"stderr"`
	ExitCode        *int   `json:"exitCode"`
	StdoutTruncated bool   `json:"stdoutTruncated"`
	StderrTruncated bool   `json:"stderrTruncated"`
	TimedOut        bool   `json:"timedOut"`
	OOMKilled       bool   `json:"oomKilled"`
}

// Exec implements provider.Provider. The cloud has no idempotency key for a
// command, so a lost reply is reported as uncertain and never resent here.
func (a *Adapter) Exec(ctx context.Context, ref provider.Ref, cmd provider.Command) (provider.ExecResult, error) {
	var none provider.ExecResult
	if err := provider.CheckCommand(cmd, provider.MaxCommandBytes); err != nil {
		return none, provider.Reject(provider.FaultTerminal, name, "exec", "%w", err)
	}
	out, err := call[commandReply](ctx, a, "exec", httpx.Req{Method: "POST", Path: box(ref.ID) + "/commands", NotAfter: ref.NotAfter, JSON: commandRequest{
		Command: cmd.Script, Cwd: ".", TimeoutSeconds: provider.CeilSeconds(cmd.Timeout, 1, 600),
	}}, "command.finished")
	if err != nil {
		return none, err
	}
	bad := func(kind provider.FaultKind, code string) (provider.ExecResult, error) {
		return none, &provider.Fault{Kind: kind, Provider: name, Op: "exec", Code: code}
	}
	switch {
	case out.OOMKilled:
		return bad(provider.FaultTerminal, "oom_killed")
	case out.TimedOut:
		return bad(provider.FaultRetryable, "timed_out")
	case out.StdoutTruncated || out.StderrTruncated || len(out.Stdout) > provider.MaxExecOutput:
		return bad(provider.FaultTerminal, "truncated")
	case out.ExitCode == nil:
		return bad(provider.FaultRetryable, "no_exit_code")
	}
	return provider.ExecResult{Completed: true, Exit: *out.ExitCode, Stdout: []byte(out.Stdout), Stderr: provider.Tail([]byte(out.Stderr))}, nil
}

// script runs a file step of this Adapter in the sandbox.
func (a *Adapter) script(ctx context.Context, op string, ref provider.Ref, text string) (string, error) {
	res, err := a.Exec(ctx, ref, provider.Command{CallID: "f-" + strconv.FormatInt(a.seq.Add(1), 10), Script: "set -eu\nLC_ALL=C; export LC_ALL\n" + text, Timeout: provider.MaxExecTimeout})
	if err != nil {
		f := *provider.AsFault(err)
		f.Op = op
		return "", &f
	}
	if res.Exit != 0 {
		return "", &provider.Fault{Provider: name, Op: op, Code: fmt.Sprintf("step_exit_%d", res.Exit), Err: errors.New("file step failed in the sandbox")}
	}
	return string(res.Stdout), nil
}

func quote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

const sumFunc = "sum() { if command -v sha256sum >/dev/null 2>&1; then sha256sum; else shasum -a 256; fi; }\n"

// Put implements provider.Provider. Up to 4 MiB go in one JSON call. A larger
// file uses a signed link, or pieces of 4 MiB when the sandbox accepts no link.
func (a *Adapter) Put(ctx context.Context, ref provider.Ref, path string, r io.ReaderAt, size int64) error {
	if err := provider.JailPath(ref.WorkDir, path); err != nil {
		return provider.Reject(provider.FaultTerminal, name, "put", "%w", err)
	}
	if size <= directMax {
		return a.putDirect(ctx, ref, path, r, 0, size)
	}
	if !a.c.DisablePresigned {
		err := a.putSigned(ctx, ref, path, r, size)
		if err == nil || !inboundClosed(err) {
			return err
		}
	}
	return a.putPieces(ctx, ref, path, r, size)
}

func inboundClosed(err error) bool { return provider.AsFault(err).Code == "inbound_closed" }

type fileReply struct {
	Content  string `json:"content"`
	Encoding string `json:"encoding"`
	Size     int64  `json:"size"`
	URL      string `json:"url"`
}

func (a *Adapter) putDirect(ctx context.Context, ref provider.Ref, path string, r io.ReaderAt, off, size int64) error {
	raw := make([]byte, size)
	if n, err := r.ReadAt(raw, off); int64(n) != size {
		return provider.Reject(provider.FaultTerminal, name, "put", "read upload: %v", err)
	}
	req := struct {
		Path     string `json:"path"`
		Content  string `json:"content"`
		Encoding string `json:"encoding"`
	}{path, base64.StdEncoding.EncodeToString(raw), "base64"}
	// The same content at the same path: safe to send twice.
	out, err := call[fileReply](ctx, a, "put", httpx.Req{Method: "PUT", Path: box(ref.ID) + "/files", JSON: req, Replay: true, NotAfter: ref.NotAfter}, "file.written")
	if err != nil {
		return err
	}
	if out.Size != size {
		return &provider.Fault{Kind: provider.FaultRetryable, Provider: name, Op: "put", Code: "short_write"}
	}
	return nil
}

func (a *Adapter) signed(ctx context.Context, op, kind string, ref provider.Ref, path string) (string, error) {
	req := struct {
		Path string `json:"path"`
		TTL  int    `json:"ttlSeconds"`
	}{path, signedTTL}
	out, err := call[fileReply](ctx, a, op, httpx.Req{Method: "POST", Path: box(ref.ID) + "/files/" + kind + "-url", JSON: req, Replay: true, NotAfter: ref.NotAfter}, "file."+kind+"_url")
	return out.URL, err
}

func (a *Adapter) putSigned(ctx context.Context, ref provider.Ref, path string, r io.ReaderAt, size int64) error {
	link, err := a.signed(ctx, "put", "upload", ref, path)
	if err != nil {
		return err
	}
	resp, err := a.http.Stream(ctx, httpx.Req{Method: "PUT", Path: link, NoAuth: true, Body: io.NewSectionReader(r, 0, size), Size: size, NotAfter: ref.NotAfter})
	if err != nil {
		return fault("put", err)
	}
	return resp.Body.Close()
}

func (a *Adapter) putPieces(ctx context.Context, ref provider.Ref, path string, r io.ReaderAt, size int64) error {
	sum := sha256.New()
	if n, err := io.Copy(sum, io.NewSectionReader(r, 0, size)); err != nil || n != size {
		return provider.Reject(provider.FaultTerminal, name, "put", "read upload: %d of %d bytes: %v", n, size, err)
	}
	count := 0
	for off := int64(0); off < size; off += directMax {
		if err := a.putDirect(ctx, ref, fmt.Sprintf("%s.p%08d", path, count), r, off, min(directMax, size-off)); err != nil {
			return err
		}
		count++
	}
	_, err := a.script(ctx, "put", ref, sumFunc+"P="+quote(path)+"\nN="+strconv.Itoa(count)+"\nSHA="+hex.EncodeToString(sum.Sum(nil))+`
: > "$P.tmp"; chmod 600 "$P.tmp"; i=0
while [ "$i" -lt "$N" ]; do f=$P.p$(printf %08d "$i"); cat "$f" >> "$P.tmp"; i=$((i+1)); done
s=$(sum < "$P.tmp")
[ "${s%% *}" = "$SHA" ] || { rm -f "$P.tmp"; exit 92; }
mv -f "$P.tmp" "$P"; i=0
while [ "$i" -lt "$N" ]; do rm -f "$P.p$(printf %08d "$i")"; i=$((i+1)); done
`)
	return err
}

// Get implements provider.Provider.
func (a *Adapter) Get(ctx context.Context, ref provider.Ref, path string, w io.Writer, limit int64) (int64, error) {
	if err := provider.JailPath(ref.WorkDir, path); err != nil {
		return 0, provider.Reject(provider.FaultTerminal, name, "get", "%w", err)
	}
	if limit <= directMax {
		return a.getDirect(ctx, ref, path, w, limit)
	}
	out, err := a.script(ctx, "get", ref, "P="+quote(path)+"\n[ -f \"$P\" ] && [ ! -L \"$P\" ] && wc -c < \"$P\"\n")
	if err != nil {
		return 0, err
	}
	size, err := strconv.ParseInt(strings.TrimSpace(out), 10, 64)
	switch {
	case err != nil || size < 0:
		return 0, &provider.Fault{Provider: name, Op: "get", Code: "bad_size"}
	case size > limit:
		return 0, &provider.Fault{Provider: name, Op: "get", Code: "too_large"}
	case size <= directMax:
		return a.getDirect(ctx, ref, path, w, limit)
	}
	if !a.c.DisablePresigned {
		n, err := a.getSigned(ctx, ref, path, w, limit)
		if err == nil || n > 0 || !inboundClosed(err) {
			return n, err
		}
	}
	return a.getPieces(ctx, ref, path, w, size)
}

func (a *Adapter) getDirect(ctx context.Context, ref provider.Ref, path string, w io.Writer, limit int64) (int64, error) {
	out, err := call[fileReply](ctx, a, "get", httpx.Req{Method: "GET", Path: box(ref.ID) + "/files", Query: url.Values{"path": {path}, "encoding": {"base64"}}, Replay: true, NotAfter: ref.NotAfter}, "file.read")
	if err != nil {
		if f := provider.AsFault(err); f.Kind == provider.FaultGone {
			f.Kind = provider.FaultTerminal // the file is missing, not the sandbox
		}
		return 0, err
	}
	raw, err := base64.StdEncoding.DecodeString(out.Content)
	if err != nil || out.Encoding != "base64" || int64(len(raw)) != out.Size {
		return 0, &provider.Fault{Provider: name, Op: "get", Code: "bad_content"}
	}
	if out.Size > limit {
		return 0, &provider.Fault{Provider: name, Op: "get", Code: "too_large"}
	}
	return io.Copy(w, bytes.NewReader(raw))
}

func (a *Adapter) getSigned(ctx context.Context, ref provider.Ref, path string, w io.Writer, limit int64) (int64, error) {
	link, err := a.signed(ctx, "get", "download", ref, path)
	if err != nil {
		return 0, err
	}
	resp, err := a.http.Stream(ctx, httpx.Req{Method: "GET", Path: link, Replay: true, NoAuth: true, NotAfter: ref.NotAfter})
	if err != nil {
		return 0, fault("get", err)
	}
	defer resp.Body.Close()
	return httpx.CopyBody(w, resp, limit, name)
}

func (a *Adapter) getPieces(ctx context.Context, ref provider.Ref, path string, w io.Writer, size int64) (int64, error) {
	dir := fmt.Sprintf("%s/tmp/get-%d", ref.WorkDir, a.seq.Add(1))
	count := (size + directMax - 1) / directMax
	_, err := a.script(ctx, "get", ref, "P="+quote(path)+"\nD="+quote(dir)+"\nN="+strconv.FormatInt(count, 10)+"\nC="+strconv.Itoa(directMax)+`
[ -f "$P" ] && [ ! -L "$P" ] || exit 94
mkdir -p "$D"; i=0
while [ "$i" -lt "$N" ]; do tail -c "+$((i*C+1))" "$P" | head -c "$C" > "$D/$(printf %08d "$i")"; i=$((i+1)); done
`)
	if err != nil {
		return 0, err
	}
	total := int64(0)
	for i := range count {
		n, err := a.getDirect(ctx, ref, fmt.Sprintf("%s/%08d", dir, i), w, directMax)
		if total += n; err != nil {
			return total, err
		}
	}
	if total != size {
		return total, &provider.Fault{Kind: provider.FaultRetryable, Provider: name, Op: "get", Code: "short_read"}
	}
	// Every byte is here. What stays behind dies with the sandbox.
	_, _ = a.script(ctx, "get", ref, "rm -rf "+quote(dir)+"\n")
	return total, nil
}

// Delete implements provider.Provider. The confirmation header must repeat the
// exact ID.
func (a *Adapter) Delete(ctx context.Context, ref provider.Ref, _ string) (provider.Observation, error) {
	d, err := call[deletion](ctx, a, "delete", httpx.Req{Method: "DELETE", Path: box(ref.ID), Replay: true, Cleanup: true, Strict: true, Header: http.Header{"X-Ascii-Confirm-Delete": {ref.ID}}}, "sandbox.deleting")
	if err != nil {
		if provider.AsFault(err).Kind != provider.FaultGone {
			return provider.Observation{Ref: ref}, err
		}
		return provider.Observation{Ref: ref, Phase: provider.PhaseGone}, nil
	}
	ref.DeleteOp = d.Operation.ID // news, but observe wants one
	return d.observe(ref)
}
