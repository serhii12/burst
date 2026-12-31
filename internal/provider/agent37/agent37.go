// Package agent37 is the Adapter for Agent37 VM instances.
//
// Agent37 has two planes with two hosts, two auth headers and two error forms.
// It has no file endpoint for plain VMs, no filter on its list, and no timer
// for a running machine: only a sleeping one is deleted later. A command wakes
// a sleeper, so the engine never sends one near the expiry.
package agent37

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
	"path"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/execfs"
)

const (
	name        = "agent37"
	controlURL  = "https://api.agent37.com"
	sandboxURL  = "https://sandbox.agent37.app"
	replyMax    = 8 << 20
	listMax     = 256 << 20
	rowMax      = 256 << 10 // of one instance in the list
	maxBody     = 1 << 20   // of one exec request
	defaultDisk = 12
	smallDisk   = 60 // GB, the most that a small machine takes
	lowBalance  = 1.0

	billingPage = "https://www.agent37.com/dashboard/cloud/billing"
)

// Config is one Agent37 profile.
type Config struct {
	Account    provider.AccountKey
	Key        func() string
	Pacer      *httpx.Pacer
	UserAgent  string
	ControlURL string            // tests only
	SandboxURL string            // tests only
	Transport  http.RoundTripper // tests only

	Type           string // vm or performance
	Region         string
	Template       string
	DiskGB         int
	Allow          []string // domains and IPv4 ranges, empty means no network
	OpenNetwork    bool     // the public internet
	AllowAutoTopUp bool
	MaxSourceBytes int64
	Parallel       int           // uploads at once, 4 to 8
	Size           provider.Size // for the RAM estimate
}

// Adapter implements provider.Provider.
type Adapter struct {
	c   Config
	ctl *httpx.Client
	box *httpx.Client
	seq atomic.Int64
}

var _ provider.Provider = (*Adapter)(nil)

// New checks the config. It makes no request.
func New(c Config) (*Adapter, error) {
	if c.Template == "" && c.Type == "vm" {
		c.Template = "agent37-ubuntu"
	}
	if c.DiskGB == 0 {
		c.DiskGB = defaultDisk
	}
	if c.Parallel == 0 {
		c.Parallel = 6
	}
	if c.MaxSourceBytes <= 0 {
		c.MaxSourceBytes = 16 << 20
	}
	if c.ControlURL == "" {
		c.ControlURL = controlURL
	}
	if c.SandboxURL == "" {
		c.SandboxURL = sandboxURL
	}
	switch {
	case c.Account.Provider != name || c.Account.AccountID == "" || c.Key == nil:
		return nil, errors.New("agent37: account or key is missing")
	case c.Type != "vm" && c.Type != "performance":
		return nil, errors.New(`agent37: type must be "vm" or "performance"`)
	case c.Type == "performance" && slices.Contains([]string{"", "agent37-ubuntu", "agent37-android"}, c.Template):
		return nil, errors.New(`agent37: type "performance" needs its own template, agent37-ubuntu and agent37-android only run as "vm"`)
	case !slices.Contains([]string{"us", "us-east", "us-west", "eu", "ap-south"}, c.Region):
		return nil, errors.New("agent37: region must be us, us-east, us-west, eu or ap-south")
	case c.DiskGB < 2 || c.DiskGB > 100:
		return nil, errors.New("agent37: disk_gb must be 2 to 100")
	case c.Size == provider.SizeSmall && c.DiskGB > smallDisk:
		return nil, fmt.Errorf("agent37: a small machine takes at most %d GB, lower disk_gb or choose another size", smallDisk)
	case c.Parallel < 4 || c.Parallel > 8:
		return nil, errors.New("agent37: upload_parallel must be 4 to 8")
	case c.OpenNetwork && len(c.Allow) > 0:
		return nil, errors.New("agent37: set either an open network or an allowlist")
	case len(c.Allow) > 100:
		return nil, errors.New("agent37: at most 100 network entries")
	}
	for _, e := range c.Allow {
		host, _, _ := strings.Cut(e, "/")
		if addr, err := netip.ParseAddr(host); err == nil && !addr.Is4() || strings.Contains(e, ":") {
			return nil, fmt.Errorf("agent37: %q is IPv6, which the cloud refuses", e)
		}
	}
	a := &Adapter{c: c}
	read := func(se *httpx.StatusError) *provider.Fault { return fault("", se) }
	a.ctl = httpx.New(httpx.Options{BaseURL: c.ControlURL, Transport: c.Transport, Pacer: c.Pacer, UserAgent: c.UserAgent, Fault: read,
		Auth: func(h http.Header) { h.Set("Authorization", "Bearer "+c.Key()) }})
	a.box = httpx.New(httpx.Options{BaseURL: c.SandboxURL, Transport: c.Transport, Pacer: c.Pacer, UserAgent: c.UserAgent, Fault: read,
		Auth: func(h http.Header) { h.Set("X-Agent37-Key", c.Key()) }})
	return a, nil
}

// resources are vCPUs and GB.
type resources struct {
	CPU    int `json:"cpu"`
	Memory int `json:"memory"`
	Disk   int `json:"disk"`
}

func resourcesForSize(s provider.Size, disk int) (resources, error) {
	switch s {
	case provider.SizeSmall:
		if disk > smallDisk {
			return resources{}, provider.Reject(provider.FaultConfig, name, "create", "a small machine takes at most %d GB of disk, not %d", smallDisk, disk)
		}
		return resources{2, 4, disk}, nil
	case provider.SizeMedium:
		return resources{4, 8, disk}, nil
	case provider.SizeLarge:
		return resources{8, 32, disk}, nil
	}
	return resources{}, provider.Reject(provider.FaultConfig, name, "create", "size is not set")
}

// Traits implements provider.Provider.
func (a *Adapter) Traits() provider.Traits {
	size := a.c.Size
	if size == provider.SizeUnset {
		size = provider.SizeLarge // the careful guess for the RAM gate
	}
	r, _ := resourcesForSize(size, 0) // the disk doesn't change the RAM
	return provider.Traits{
		Provider: name, Account: a.c.Account, MaxTTL: 24 * time.Hour, Backstop: provider.BackstopIdleOnly,
		MaxSourceBytes: a.c.MaxSourceBytes, RunsAsRoot: true, AwakeMiB: int64(r.Memory) << 10,
	}
}

// apiError reads {"error":{"code":"x"}} from the control plane and {"error":"x"}
// from the sandbox plane.
type apiError struct{ Code string }

// UnmarshalJSON implements json.Unmarshaler.
func (e *apiError) UnmarshalJSON(b []byte) error {
	if json.Unmarshal(b, &e.Code) == nil {
		return nil
	}
	var nested struct {
		Code string `json:"code"`
	}
	err := json.Unmarshal(b, &nested)
	e.Code = nested.Code
	return err
}

func fault(op string, err error) *provider.Fault {
	return httpx.ToFault(name, op, err, func(se *httpx.StatusError, f *provider.Fault) {
		var body struct {
			Error apiError `json:"error"`
		}
		if json.Unmarshal(se.Body, &body) != nil {
			return
		}
		f.Code = body.Error.Code
		switch f.Code {
		case "instance_limit_reached":
			f.Kind, f.RetryAfter = provider.FaultCapacity, 30*time.Second
		case "no_capacity", "capacity_unavailable":
			f.Kind, f.Effect = provider.FaultCapacity, provider.EffectRejected
		case "try_again", "instance_saturated", "provisioning_failed", "container_unreachable", "upstream_unreachable", "host_mesh_not_ready", "wake_timeout", "wake_failed", "upstream_timeout":
			f.Kind = provider.FaultRetryable
			f.Effect = provider.EffectUncertain
		case "insufficient_balance", "instance_suspended":
			f.Kind = provider.FaultFunds
		case "container_unavailable", "auto_wake_disabled":
			f.Kind = provider.FaultInactive
		case "invalid_request":
			f.Kind = provider.FaultConfig
			if op == "exec" {
				f.Kind = provider.FaultTerminal
			}
		}
	})
}

// Preflight reads the wallet. It needs a clear answer about the RAM limit and
// about the card that refills by itself, which makes a runaway an open bill.
func (a *Adapter) Preflight(ctx context.Context) (provider.AccountInfo, error) {
	info := provider.AccountInfo{Account: a.c.Account}
	var b struct {
		Balance   *float64        `json:"balance_usd"`
		Tier      int             `json:"tier"`
		MemoryGB  *int64          `json:"memory_limit_gb"`
		AutoTopUp json.RawMessage `json:"auto_top_up"`
		PastDue   bool            `json:"past_due"`
	}
	if _, err := a.ctl.JSON(ctx, httpx.Req{Method: "GET", Path: "/v1/billing", Replay: true}, &b, replyMax); err != nil {
		return info, fault("preflight", err)
	}
	info.Plan, info.PaidPlan, info.PastDue, info.AutoTopUp = "tier "+strconv.Itoa(b.Tier), b.Tier > 0, b.PastDue, topUpOn(b.AutoTopUp)
	if b.Balance != nil {
		info.Balance = append(info.Balance, fmt.Sprintf("$%.2f left", *b.Balance))
		if *b.Balance < lowBalance {
			info.Warnings = append(info.Warnings, "the wallet is almost empty, top it up at "+billingPage)
		}
	}
	switch {
	case info.PastDue:
		return info, provider.Reject(provider.FaultFunds, name, "preflight", "the workspace is past due, see %s", billingPage)
	case b.MemoryGB == nil || *b.MemoryGB <= 0:
		return info, provider.Reject(provider.FaultConfig, name, "preflight", "the billing reply has no memory_limit_gb, so no safe number of machines is known")
	case info.AutoTopUp && !a.c.AllowAutoTopUp:
		return info, provider.Reject(provider.FaultConfig, name, "preflight", "auto_top_up is on, or the reply doesn't say that it's off. Turn it off at %s or set allow_auto_top_up", billingPage)
	case info.AutoTopUp:
		info.Warnings = append(info.Warnings, "auto_top_up may be on, so the card can be charged again and again: "+billingPage)
	}
	info.MemoryLimitMiB = *b.MemoryGB << 10
	return info, nil
}

// topUpOn accepts {"enabled":false,...} and a plain false as "off". Everything
// else counts as on, also a field that is missing or null.
func topUpOn(raw json.RawMessage) bool {
	var flag *bool
	if json.Unmarshal(raw, &flag) == nil {
		return flag == nil || *flag
	}
	var obj struct {
		Enabled *bool `json:"enabled"`
	}
	return json.Unmarshal(raw, &obj) != nil || obj.Enabled == nil || *obj.Enabled
}

type budget struct {
	MonthlyCap int64 `json:"monthly_cap_micros"`
	Credit     int64 `json:"credit_micros"`
}

type createRequest struct {
	Type       string            `json:"type"`
	Template   string            `json:"template"`
	Region     string            `json:"region"`
	Resources  resources         `json:"resources"`
	Name       string            `json:"name"`
	Metadata   map[string]string `json:"metadata"`
	AutoSleep  bool              `json:"auto_sleep"`
	Idle       int               `json:"idle_timeout_seconds"`
	AutoDelete int               `json:"auto_delete_seconds"`
	AutoWake   bool              `json:"auto_wake"`
	Budget     budget            `json:"budget"`
	Network    network           `json:"network"`
}

// network is a word such as "deny-all", or an object with an allowlist.
type network struct {
	mode  string
	allow []string // wins over mode
}

// MarshalJSON implements json.Marshaler.
func (n network) MarshalJSON() ([]byte, error) {
	if len(n.allow) == 0 {
		return json.Marshal(n.mode)
	}
	return json.Marshal(struct {
		Allow []string `json:"allow"`
	}{n.allow})
}

// metadata keeps the text values. Other tools may store numbers and objects.
type metadata map[string]string

// UnmarshalJSON implements json.Unmarshaler.
func (m *metadata) UnmarshalJSON(b []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	*m = metadata{}
	for k, v := range raw {
		var s *string
		if json.Unmarshal(v, &s) == nil && s != nil {
			(*m)[k] = *s
		}
	}
	return nil
}

type instance struct {
	ID        string   `json:"id"`
	Status    string   `json:"status"`
	Metadata  metadata `json:"metadata"`
	MountPath string   `json:"mount_path"`
	Created   int64    `json:"created"` // epoch seconds
	PastDue   bool     `json:"past_due"`
}

func (i instance) phase() provider.Phase {
	switch i.Status {
	case "provisioning", "starting", "restarting", "updating", "waking":
		return provider.PhasePending
	case "running":
		return provider.PhaseReady
	case "stopping", "stopped", "sleeping":
		return provider.PhaseInactive
	case "failed":
		return provider.PhaseFailed
	case "deleting":
		return provider.PhaseRemoving
	case "deleted":
		return provider.PhaseGone
	}
	return provider.PhaseUnknown
}

func (a *Adapter) observe(i instance, ref provider.Ref) provider.Observation {
	ref.ID = i.ID
	if m := i.MountPath; ref.WorkDir == "" && path.IsAbs(m) && m != "/" {
		ref.WorkDir = path.Join(m, "burst")
	}
	return provider.Observation{Ref: ref, Phase: i.phase(), Owner: provider.OwnerFromLabels(a.c.Account, i.Metadata), Created: time.Unix(i.Created, 0).UTC(), Reason: provider.SafeCode(i.Status)}
}

// Create implements provider.Provider. The cloud frees the idempotency key when
// a machine is deleted, so a late resend could even build a second one.
func (a *Adapter) Create(ctx context.Context, s provider.Spec) (provider.Observation, error) {
	res, err := resourcesForSize(s.Size, a.c.DiskGB)
	if err != nil {
		return provider.Observation{}, err
	}
	req := createRequest{
		Type: a.c.Type, Template: a.c.Template, Region: a.c.Region, Resources: res, Name: s.Owner.Name(), Metadata: s.Owner.Labels(),
		AutoSleep: true, Idle: 300, AutoDelete: 3600, AutoWake: false, Network: network{mode: "deny-all", allow: a.c.Allow},
	}
	if a.c.OpenNetwork {
		req.Network.mode = "allow-all"
	}
	var out instance
	_, err = a.ctl.JSON(ctx, httpx.Req{
		Method: "POST", Path: "/v1/instances", JSON: req,
		Header: http.Header{"Idempotency-Key": {fmt.Sprintf("%s-%d", s.Owner.Lease, s.Attempt)}},
	}, &out, replyMax)
	obs := a.observe(out, provider.Ref{})
	if err != nil {
		return provider.Observation{Ref: obs.Ref}, fault("create", err)
	}
	if out.ID == "" {
		return obs, &provider.Fault{Provider: name, Op: "create", Err: errors.New("the reply has no instance ID")}
	}
	return obs, nil
}

// Inspect implements provider.Provider.
func (a *Adapter) Inspect(ctx context.Context, ref provider.Ref) (provider.Observation, error) {
	var i instance
	if _, err := a.ctl.JSON(ctx, httpx.Req{Method: "GET", Path: "/v1/instances/" + url.PathEscape(ref.ID), Replay: true, Cleanup: ref.DeleteOp != "", Strict: true}, &i, replyMax); err != nil {
		if f := fault("inspect", err); f.Kind != provider.FaultGone {
			return provider.Observation{Ref: ref}, f
		}
		return provider.Observation{Ref: ref, Phase: provider.PhaseGone}, nil
	}
	obs := a.observe(i, ref)
	if ref.DeleteOp != "" {
		if err := provider.Named(name, "delete", ref.ID, i.ID); err != nil {
			return provider.Observation{Ref: obs.Ref}, err
		}
	}
	return obs, nil
}

// List implements provider.Provider. The cloud returns every instance of the
// workspace in one reply, so the rows are decoded one at a time.
func (a *Adapter) List(ctx context.Context, pool string) iter.Seq2[provider.Sandbox, error] {
	return func(yield func(provider.Sandbox, error) bool) {
		resp, err := a.ctl.Stream(ctx, httpx.Req{Method: "GET", Path: "/v1/instances", Replay: true, Cleanup: true})
		if err != nil {
			yield(provider.Sandbox{}, fault("list", err))
			return
		}
		defer resp.Body.Close()
		stopped := false
		err = readList(resp.Body, func(i instance) bool {
			if i.Metadata[provider.LabelPool] != pool {
				return true
			}
			sb := provider.Sandbox{ID: i.ID, Owner: provider.OwnerFromLabels(a.c.Account, i.Metadata), RawLabels: i.Metadata, Created: time.Unix(i.Created, 0).UTC(), Phase: i.phase(), Reason: provider.SafeCode(i.Status)}
			stopped = !yield(sb, nil)
			return !stopped
		})
		if err != nil && !stopped {
			yield(provider.Sandbox{}, fault("list", err))
		}
	}
}

// meter stops a reader after left bytes. The list sets it anew for each row, so
// one huge row can't fill the memory.
type meter struct {
	r    io.Reader
	left int
}

// Read implements io.Reader.
func (m *meter) Read(p []byte) (int, error) {
	if m.left <= 0 {
		return 0, errors.New("one row is too large")
	}
	n, err := m.r.Read(p[:min(len(p), m.left)])
	m.left -= n
	return n, err
}

// readList calls row for each element of "data" until it returns false. Only a
// complete reply that says at most once that nothing follows is a success.
func readList(r io.Reader, row func(instance) bool) error {
	in := &meter{r: io.LimitReader(r, listMax), left: rowMax}
	dec := json.NewDecoder(in)
	if err := want(dec, '{'); err != nil {
		return err
	}
	names, seen, paged := httpx.Keys{}, false, false
	for dec.More() {
		in.left = rowMax
		key, err := dec.Token()
		if err != nil {
			return cut(err)
		}
		field, _ := key.(string) // the decoder gives nothing else here
		if err := names.Add(field); err != nil {
			return cut(err)
		}
		if key != "data" {
			var value json.RawMessage
			if err := errors.Join(dec.Decode(&value), httpx.Unambiguous(value)); err != nil {
				return cut(err)
			}
			plain := strings.NewReplacer("_", "", "-", "").Replace(field)
			means := func(names ...string) bool { // by the rule of encoding/json, which knows more than two cases
				return slices.ContainsFunc(names, func(n string) bool { return strings.EqualFold(plain, n) })
			}
			switch {
			case means("more", "hasmore"):
				if paged || field != "more" && field != "has_more" {
					return cut(errors.New("the reply says in two ways, or in an unknown one, whether there are more rows"))
				}
				paged = true
				if string(value) != "false" && string(value) != "null" {
					return cut(errors.New("there are more rows than this reply holds"))
				}
			case means("cursor", "next", "nextcursor", "nextpage"):
				if string(value) != "null" {
					return cut(errors.New("the reply names a next page"))
				}
			}
			continue
		}
		seen = true
		if err := want(dec, '['); err != nil {
			return err
		}
		for dec.More() {
			in.left = rowMax
			var raw json.RawMessage
			var i instance
			if err := errors.Join(dec.Decode(&raw), httpx.Unambiguous(raw)); err != nil {
				return cut(err)
			}
			if err := json.Unmarshal(raw, &i); err != nil {
				return cut(err)
			}
			if !row(i) {
				return nil
			}
		}
		if err := want(dec, ']'); err != nil {
			return err
		}
	}
	if err := want(dec, '}'); err != nil {
		return err
	}
	if _, err := dec.Token(); !seen || !errors.Is(err, io.EOF) {
		return cut(errors.New("the reply is not one object with data"))
	}
	return nil
}

func want(dec *json.Decoder, d json.Delim) error {
	if tok, err := dec.Token(); err != nil || tok != d {
		return cut(err)
	}
	return nil
}

func cut(err error) error {
	return &provider.Fault{Kind: provider.FaultRetryable, Code: "list_cut", Err: fmt.Errorf("the list is not complete: %v", err)}
}

func quote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

// wrap adds the time limit that the cloud doesn't have. Without GNU timeout, a watchdog that has
// fired ignores the TERM at the end, so it lives until the whole process group is dead.
func wrap(script string, seconds int64) string {
	limit := strconv.FormatInt(seconds, 10)
	return "B=" + quote(script) + "; if timeout -k 1 5 true >/dev/null 2>&1; then exec timeout -k 5 " + limit + ` bash --noprofile --norc -c "$B"; fi
exec bash --noprofile --norc -c 'set -m
bash --noprofile --norc -c "$1" </dev/null & p=$!
( sleep "$2"; trap "" TERM; kill -TERM -- "-$p"
for i in 1 2 3 4 5; do kill -0 -- "-$p" || exit 124; sleep 1; done
kill -KILL -- "-$p"; exit 124 ) >/dev/null 2>&1 & w=$!
wait "$p" 2>/dev/null; r=$?; kill -- "-$w" 2>/dev/null; wait "$w" 2>/dev/null; [ "$?" != 124 ] || r=124; exit "$r"' _ "$B" ` + limit
}

type execRequest struct {
	Command string `json:"command"`
	Name    string `json:"name"`
}

// Exec implements provider.Provider. The call ID is the run label of the cloud:
// a resend joins the run, a new call must have a new one.
func (a *Adapter) Exec(ctx context.Context, ref provider.Ref, cmd provider.Command) (provider.ExecResult, error) {
	var none provider.ExecResult
	if err := provider.CheckCommand(cmd, provider.MaxCommandBytes); err != nil {
		return none, provider.Reject(provider.FaultTerminal, name, "exec", "%w", err)
	}
	limit := provider.CeilSeconds(cmd.Timeout, 1, 600)
	req := execRequest{Command: wrap(cmd.Script, limit), Name: cmd.CallID}
	if len(req.Command) >= provider.MaxCommandBytes { // the shell gets it as one argument
		return none, provider.Reject(provider.FaultTerminal, name, "exec", "the quoted script has %d bytes", len(req.Command))
	}
	if raw, err := json.Marshal(req); err != nil || len(raw) >= maxBody {
		return none, provider.Reject(provider.FaultTerminal, name, "exec", "the request has %d bytes, limit is %d", len(raw), maxBody)
	}
	var out struct {
		ExitCode  *int   `json:"exit_code"`
		Stdout    string `json:"stdout"`
		Stderr    string `json:"stderr"`
		Truncated bool   `json:"truncated"`
	}
	if _, err := a.box.JSON(ctx, httpx.Req{Method: "POST", Path: "/v1/instances/" + url.PathEscape(ref.ID) + "/exec", JSON: req, Replay: true, NotAfter: ref.NotAfter}, &out, replyMax); err != nil {
		return none, fault("exec", err)
	}
	bad := func(kind provider.FaultKind, code string) (provider.ExecResult, error) {
		return none, &provider.Fault{Kind: kind, Provider: name, Op: "exec", Code: code}
	}
	switch {
	case out.Truncated || len(out.Stdout) > provider.MaxExecOutput:
		return bad(provider.FaultTerminal, "truncated")
	case out.ExitCode == nil:
		return bad(provider.FaultRetryable, "no_exit_code")
	}
	return provider.ExecResult{Completed: true, Exit: *out.ExitCode, Stdout: []byte(out.Stdout), Stderr: provider.Tail([]byte(out.Stderr))}, nil
}

func (a *Adapter) fs(ref provider.Ref) execfs.FS {
	session := strconv.FormatInt(time.Now().UnixNano(), 36)
	return execfs.FS{
		Parallel: a.c.Parallel,
		NewID:    func() string { return "f" + session + "-" + strconv.FormatInt(a.seq.Add(1), 10) },
		Exec: func(ctx context.Context, cmd provider.Command) (provider.ExecResult, error) {
			return a.Exec(ctx, ref, cmd)
		},
	}
}

// Put implements provider.Provider over the command channel.
func (a *Adapter) Put(ctx context.Context, ref provider.Ref, path string, r io.ReaderAt, size int64) error {
	if err := provider.JailPath(ref.WorkDir, path); err != nil {
		return provider.Reject(provider.FaultTerminal, name, "put", "%w", err)
	}
	return a.fs(ref).Put(ctx, path, r, size)
}

// Get implements provider.Provider over the command channel.
func (a *Adapter) Get(ctx context.Context, ref provider.Ref, path string, w io.Writer, limit int64) (int64, error) {
	if err := provider.JailPath(ref.WorkDir, path); err != nil {
		return 0, provider.Reject(provider.FaultTerminal, name, "get", "%w", err)
	}
	return a.fs(ref).Get(ctx, path, w, limit)
}

// Delete implements provider.Provider. It never calls stop, which fails on a
// machine in cold storage. A repeated delete answers 404, which is a success.
func (a *Adapter) Delete(ctx context.Context, ref provider.Ref, _ string) (provider.Observation, error) {
	var out struct {
		ID      string `json:"id"`
		Deleted bool   `json:"deleted"`
	}
	_, err := a.ctl.JSON(ctx, httpx.Req{Method: "DELETE", Path: "/v1/instances/" + url.PathEscape(ref.ID), Replay: true, Cleanup: true, Strict: true}, &out, replyMax)
	if err != nil {
		if f := fault("delete", err); f.Kind != provider.FaultGone {
			return provider.Observation{Ref: ref}, f
		}
		return provider.Observation{Ref: ref, Phase: provider.PhaseGone}, nil
	}
	asked := ref.ID
	ref.ID = out.ID
	if err := provider.Named(name, "delete", asked, out.ID); err != nil {
		return provider.Observation{Ref: ref}, err
	}
	if !out.Deleted {
		ref.DeleteOp = "deleted"
		return provider.Observation{Ref: ref, Phase: provider.PhaseRemoving}, nil
	}
	return provider.Observation{Ref: ref, Phase: provider.PhaseGone}, nil
}
