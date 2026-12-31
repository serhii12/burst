// Package heaven is the Adapter for Heaven v2.
//
// Heaven runs each command as a durable job and answers a wait for at most 20
// seconds. It stops a sandbox at a wall-clock time but never deletes it, and it
// bills an unresponsive one until somebody does.
package heaven

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
)

const (
	name       = "heaven"
	endpoint   = "https://heaven.dev"
	workDir    = "/work/burst"
	maxScript  = 64 << 10 // of one command, by the OpenAPI document
	directMax  = 1 << 20  // of one raw upload or download
	chunkSize  = 512 << 10
	replyMax   = 8 << 20
	deleteMark = "deleted" // Heaven has no delete operation, so this marks the receipt
	allStates  = "queued,starting,running,pausing,stopping,deleting,paused,stopped,failed"
)

// Config is one Heaven profile.
type Config struct {
	Account   provider.AccountKey // AccountID is the project UUID
	Key       func() string
	Pacer     *httpx.Pacer
	UserAgent string
	Endpoint  string            // tests only
	Transport http.RoundTripper // tests only

	Snapshot       string // excludes the next three
	Template       string
	TemplateDigest string
	Outbound       string // "", "off" or "domains:..."
	MaxBudgetUSD   float64
	MaxSourceBytes int64
}

// Adapter implements provider.Provider.
type Adapter struct {
	c        Config
	http     *httpx.Client
	snapSize atomic.Uint32 // provider.Size of the snapshot, from Preflight
}

var _ provider.Provider = (*Adapter)(nil)

// New checks the config. It makes no request.
func New(c Config) (*Adapter, error) {
	switch {
	case c.Account.Provider != name || c.Key == nil:
		return nil, errors.New("heaven: account or key is missing")
	case !match(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`, c.Account.AccountID):
		return nil, errors.New("heaven: account_id must be the project UUID")
	case c.Snapshot != "" && (c.Template != "" || c.TemplateDigest != "" || c.Outbound != ""):
		return nil, errors.New("heaven: a snapshot brings its own template and outbound rule, remove them")
	case c.Snapshot != "" && !match(`^[a-z][a-z0-9-]{0,62}$`, c.Snapshot):
		return nil, errors.New("heaven: snapshot name is not valid")
	case (c.Template == "") != (c.TemplateDigest == ""):
		return nil, errors.New("heaven: set template and template_digest together")
	case c.Outbound != "" && c.Outbound != "off" && !strings.HasPrefix(c.Outbound, "domains:"):
		return nil, errors.New(`heaven: outbound must be "off" or "domains:..."`)
	case c.MaxBudgetUSD < 0:
		return nil, errors.New("heaven: max_budget_usd is negative")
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
		Auth:  func(h http.Header) { h.Set("Authorization", "Bearer "+c.Key()) },
	})}, nil
}

func match(pattern, s string) bool {
	ok, err := regexp.MatchString(pattern, s)
	return ok && err == nil
}

// Traits implements provider.Provider.
func (a *Adapter) Traits() provider.Traits {
	return provider.Traits{
		Provider: name, Account: a.c.Account, MaxTTL: 24 * time.Hour,
		Backstop: provider.BackstopHardStop, MaxSourceBytes: a.c.MaxSourceBytes, RunsAsRoot: true,
	}
}

func fault(op string, err error) *provider.Fault {
	return httpx.ToFault(name, op, err, func(se *httpx.StatusError, f *provider.Fault) {
		var body struct {
			Error struct {
				Code           string  `json:"code"`
				RetryAfter     float64 `json:"retry_after_seconds"`
				OutcomeUnknown bool    `json:"outcome_unknown"`
			} `json:"error"`
		}
		if json.Unmarshal(se.Body, &body) != nil {
			return
		}
		e := body.Error
		f.Code, f.RetryAfter = e.Code, time.Duration(e.RetryAfter*float64(time.Second))
		switch e.Code {
		case "too_many_requests", "too_many_starts":
			f.Kind = provider.FaultRateLimited
		case "too_many_sandboxes", // time alone frees no slot
			"sandbox_busy", "cannot_be_placed", "size_unavailable":
			f.Kind = provider.FaultCapacity
		case "insufficient_credit", "spending_cap_reached", "budget_reached":
			f.Kind = provider.FaultFunds
		case "domain_filter_unavailable", "snapshot_unavailable", "snapshot_lost":
			f.Kind = provider.FaultConfig
		case "wrong_state", "disk_lost":
			f.Kind = provider.FaultInactive // the sandbox still has a record
		case "request_incomplete":
			f.Kind, f.Effect = provider.FaultRetryable, provider.EffectRejected
		case "path_not_found":
			f.Kind = provider.FaultTerminal
		}
		if e.OutcomeUnknown || e.Code == "outcome_unknown" {
			f.Effect = provider.EffectUncertain
		}
	})
}

// query adds the project guard, so that a wrong key fails instead of working on
// another project.
func (a *Adapter) query(pairs ...string) url.Values {
	q := url.Values{"project": {a.c.Account.AccountID}}
	for i := 0; i < len(pairs); i += 2 {
		q.Set(pairs[i], pairs[i+1])
	}
	return q
}

func box(id string) string { return "/v2/sandboxes/" + url.PathEscape(id) }

// Preflight checks the project, the permissions and the snapshot.
func (a *Adapter) Preflight(ctx context.Context) (provider.AccountInfo, error) {
	info := provider.AccountInfo{Account: a.c.Account, PaidPlan: true}
	var p struct {
		Project struct {
			ID string `json:"id"`
		} `json:"project"`
		Actions []string `json:"actions"`
	}
	if _, err := a.http.JSON(ctx, httpx.Req{Method: "GET", Path: "/v2/project", Query: a.query(), Replay: true}, &p, replyMax); err != nil {
		return info, fault("preflight", err)
	}
	if p.Project.ID != a.c.Account.AccountID {
		return info, provider.Reject(provider.FaultConfig, name, "preflight", "the key belongs to another project")
	}
	info.VerifiedID, info.Features = p.Project.ID, p.Actions
	need := []string{"create", "idle", "pause", "status", "exec", "result", "files", "delete"}
	if a.c.Snapshot != "" {
		need = append(need, "fork")
	}
	need = slices.DeleteFunc(need, func(n string) bool { return slices.Contains(p.Actions, n) })
	if len(need) > 0 {
		return info, provider.Reject(provider.FaultConfig, name, "preflight", "the key lacks the permissions %q, make a new one: https://heaven.dev/docs/keys", need)
	}
	if err := a.wallet(ctx, &info); err != nil {
		return info, err
	}
	if a.c.Snapshot == "" {
		return info, nil
	}
	var list struct {
		Snapshots []struct {
			Snapshot string `json:"snapshot"`
			Size     string `json:"size"`
			State    string `json:"state"`
		} `json:"snapshots"`
	}
	if _, err := a.http.JSON(ctx, httpx.Req{Method: "GET", Path: "/v2/snapshots", Query: a.query(), Replay: true}, &list, 32<<20); err != nil {
		return info, fault("preflight", err)
	}
	for _, s := range list.Snapshots {
		if s.Snapshot == a.c.Snapshot && s.State == "ready" {
			size, _ := provider.ParseSize(s.Size)
			a.snapSize.Store(uint32(size))
			info.SnapshotSize = size
			return info, nil
		}
	}
	return info, provider.Reject(provider.FaultConfig, name, "preflight", "snapshot %q is not ready in this project", a.c.Snapshot)
}

// wallet adds the money that is left, when the key may see it. An empty wallet
// stops the account before a wave starts.
func (a *Adapter) wallet(ctx context.Context, info *provider.AccountInfo) error {
	if !slices.Contains(info.Features, "wallet") {
		return nil
	}
	var w struct {
		Available *int64 `json:"available_micros"`
	}
	if _, err := a.http.JSON(ctx, httpx.Req{Method: "GET", Path: "/v2/project/wallet", Query: a.query(), Replay: true}, &w, replyMax); err != nil || w.Available == nil {
		info.Warnings = append(info.Warnings, "the wallet can't be read, see https://heaven.dev/docs/spending")
		return nil // nice to know, but no reason to stop
	}
	usd := float64(*w.Available) / 1e6
	info.Balance = append(info.Balance, fmt.Sprintf("$%.2f left", usd))
	if usd <= 0 {
		return provider.Reject(provider.FaultFunds, name, "preflight", "the project has no money left, see https://heaven.dev/docs/spending")
	}
	return nil
}

// budget is the lifetime spending cap: the hourly rate for the whole TTL with
// half on top. An unknown size counts as large.
func (a *Adapter) budget(size provider.Size, ttl time.Duration) int64 {
	if a.c.MaxBudgetUSD > 0 {
		return max(int64(a.c.MaxBudgetUSD*1e6), 1)
	}
	hourly := 64800.0 // micros
	switch size {
	case provider.SizeSmall:
		hourly = 16200
	case provider.SizeMedium:
		hourly = 32400
	}
	return max(int64(math.Ceil(hourly*ttl.Hours()*1.5)), 1)
}

type createRequest struct {
	Name           string            `json:"name"`
	Labels         map[string]string `json:"labels"`
	Size           string            `json:"size,omitempty"`
	Snapshot       string            `json:"snapshot,omitempty"`
	Template       string            `json:"template,omitempty"`
	TemplateDigest string            `json:"template_digest,omitempty"`
	Outbound       string            `json:"outbound,omitempty"`
	StopAfter      int64             `json:"stop_after_seconds"`
	IdleTimeout    int64             `json:"idle_timeout_seconds"`
	QueueTimeout   int64             `json:"queue_timeout_seconds"`
	Budget         int64             `json:"budget_micros"`
	Wait           int               `json:"wait_seconds"`
}

type sandbox struct {
	ID      string            `json:"sandbox"`
	Run     string            `json:"run"`
	State   string            `json:"state"`
	Labels  map[string]string `json:"labels"`
	Created time.Time         `json:"created_at"`
	Started *time.Time        `json:"started_at"`
	StopAt  time.Time         `json:"stop_at"`
	Reason  *struct {
		Code string `json:"code"`
	} `json:"reason"`
}

func (s sandbox) phase() provider.Phase {
	switch s.State {
	case "queued", "starting":
		return provider.PhasePending
	case "running":
		return provider.PhaseReady
	case "pausing", "stopping", "paused", "stopped":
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

func (s sandbox) reason() string {
	if s.Reason == nil {
		return ""
	}
	return provider.SafeCode(s.Reason.Code)
}

func (a *Adapter) observe(s sandbox, ref provider.Ref) provider.Observation {
	ref.ID, ref.WorkDir = s.ID, workDir
	return provider.Observation{
		Ref: ref, Phase: s.phase(), Owner: provider.OwnerFromLabels(a.c.Account, s.Labels), Created: s.Created, Cutoff: s.StopAt,
		Unhealthy: s.reason() == "not_responding", Reason: s.reason(),
	}
}

// Create implements provider.Provider.
func (a *Adapter) Create(ctx context.Context, s provider.Spec) (provider.Observation, error) {
	if s.Size == provider.SizeUnset {
		return provider.Observation{}, provider.Reject(provider.FaultConfig, name, "create", "size is not set")
	}
	req := createRequest{
		Name: s.Owner.Name(), Labels: s.Owner.Labels(), StopAfter: provider.CeilSeconds(s.TTL+2*time.Minute, 60, 31535999),
		IdleTimeout: 600, QueueTimeout: 120, Wait: 0,
	}
	if a.c.Snapshot != "" {
		req.Snapshot = a.c.Snapshot // it brings size, template and outbound rule
		req.Budget = a.budget(provider.Size(a.snapSize.Load()), s.TTL)
	} else {
		req.Size, req.Template, req.TemplateDigest, req.Outbound = s.Size.String(), a.c.Template, a.c.TemplateDigest, a.c.Outbound
		req.Budget = a.budget(s.Size, s.TTL)
	}
	var out sandbox
	_, err := a.http.JSON(ctx, httpx.Req{
		Method: "POST", Path: "/v2/sandboxes", Query: a.query(), JSON: req,
		Header: http.Header{"Idempotency-Key": {fmt.Sprintf("%s-%d", s.Owner.Lease, s.Attempt)}},
	}, &out, replyMax)
	obs := a.observe(out, provider.Ref{CreateOp: out.Run})
	if err != nil {
		return provider.Observation{Ref: obs.Ref}, fault("create", err)
	}
	if out.ID == "" {
		return obs, &provider.Fault{Provider: name, Op: "create", Err: errors.New("the reply has no sandbox ID")}
	}
	return obs, nil
}

// Inspect implements provider.Provider.
func (a *Adapter) Inspect(ctx context.Context, ref provider.Ref) (provider.Observation, error) {
	var s sandbox
	wait := 10
	if ref.DeleteOp != "" {
		wait = 5
	}
	if end, ok := ctx.Deadline(); ok { // the cloud must not hold its answer for longer than that
		wait = max(min(wait, int(time.Until(end).Seconds())-1), 0)
	}
	if _, err := a.http.JSON(ctx, httpx.Req{Method: "GET", Path: box(ref.ID), Query: a.query("wait_seconds", strconv.Itoa(wait)), Replay: true, Cleanup: ref.DeleteOp != "", Strict: true}, &s, replyMax); err != nil {
		if f := fault("inspect", err); f.Kind != provider.FaultGone {
			return provider.Observation{Ref: ref}, f
		}
		return provider.Observation{Ref: ref, Phase: provider.PhaseGone}, nil
	}
	obs := a.observe(s, ref)
	if ref.DeleteOp != "" {
		if err := provider.Named(name, "delete", ref.ID, s.ID); err != nil {
			return provider.Observation{Ref: obs.Ref}, err
		}
		if s.State == "failed" && s.Started == nil {
			// A sandbox that never started stays "failed" after its deletion.
			obs.Phase = provider.PhaseGone
		}
	}
	return obs, nil
}

// List implements provider.Provider. It names every state, because the default
// leaves failed sandboxes out.
func (a *Adapter) List(ctx context.Context, pool string) iter.Seq2[provider.Sandbox, error] {
	return func(yield func(provider.Sandbox, error) bool) {
		q := a.query("label", provider.LabelPool+":"+pool, "state", allStates, "limit", "200")
		pages := httpx.Pages{Provider: name}
		for {
			var page struct {
				Sandboxes []sandbox    `json:"sandboxes"`
				Next      httpx.Cursor `json:"next_cursor"`
			}
			if _, err := a.http.JSON(ctx, httpx.Req{Method: "GET", Path: "/v2/sandboxes", Query: q, Replay: true, Cleanup: true, Strict: true}, &page, 32<<20); err != nil {
				yield(provider.Sandbox{}, fault("list", err))
				return
			}
			for _, s := range page.Sandboxes {
				if s.Labels[provider.LabelPool] != pool {
					continue
				}
				o := a.observe(s, provider.Ref{})
				if !yield(provider.Sandbox{ID: s.ID, Owner: o.Owner, RawLabels: s.Labels, Created: s.Created, Phase: o.Phase, Unhealthy: o.Unhealthy, Reason: o.Reason}, nil) {
					return
				}
			}
			next, err := pages.After(page.Next, page.Sandboxes != nil)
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
	Command string `json:"command"`
	Cwd     string `json:"cwd"`
	Job     string `json:"job"`
	Timeout int64  `json:"execution_timeout_seconds"`
	Wait    int    `json:"wait_seconds"`
}

type job struct {
	State       string `json:"state"`
	ExitCode    *int   `json:"exit_code"`
	Stdout      string `json:"stdout"`
	Stderr      string `json:"stderr"`
	StdoutBytes int64  `json:"stdout_bytes"`
	Encoding    string `json:"encoding"`
	Truncated   bool   `json:"truncated"`
}

// Exec implements provider.Provider. The call ID names the job. A resend joins
// it, and a new call needs a new ID, because Heaven remembers it for 90 days.
func (a *Adapter) Exec(ctx context.Context, ref provider.Ref, cmd provider.Command) (provider.ExecResult, error) {
	var none provider.ExecResult
	if err := provider.CheckCommand(cmd, maxScript); err != nil {
		return none, provider.Reject(provider.FaultTerminal, name, "exec", "%w", err)
	}
	var j job
	_, err := a.http.JSON(ctx, httpx.Req{
		Method: "POST", Path: box(ref.ID) + "/exec", Query: a.query(), Replay: true, NotAfter: ref.NotAfter, Header: http.Header{"Idempotency-Key": {cmd.CallID}},
		JSON: execRequest{Command: cmd.Script, Cwd: "/work", Job: cmd.CallID, Timeout: provider.CeilSeconds(cmd.Timeout, 1, 86400), Wait: 20},
	}, &j, replyMax)
	if err != nil {
		return none, fault("exec", err)
	}
	for j.State == "running" {
		j = job{}
		if _, err := a.http.JSON(ctx, httpx.Req{Method: "GET", Path: box(ref.ID) + "/jobs/" + url.PathEscape(cmd.CallID), Query: a.query("wait_seconds", "20"), Replay: true}, &j, replyMax); err != nil {
			f := fault("exec", err)
			f.Effect = provider.EffectUncertain // the job itself was accepted
			return none, f
		}
	}
	bad := func(kind provider.FaultKind, code string) (provider.ExecResult, error) {
		return none, &provider.Fault{Kind: kind, Provider: name, Op: "exec", Code: code}
	}
	if j.State != "finished" || j.ExitCode == nil {
		return bad(provider.FaultRetryable, "job_"+provider.SafeCode(j.State)) // canceled can come with exit code 0
	}
	stdout, stderr := []byte(j.Stdout), []byte(j.Stderr)
	if j.Encoding == "base64" { // one binary stream switches both
		var err1, err2 error
		stdout, err1 = base64.StdEncoding.DecodeString(j.Stdout)
		stderr, err2 = base64.StdEncoding.DecodeString(j.Stderr)
		if err1 != nil || err2 != nil {
			return bad(provider.FaultTerminal, "bad_base64")
		}
	}
	if j.Truncated || len(stdout) > provider.MaxExecOutput || int64(len(stdout)) < j.StdoutBytes {
		return bad(provider.FaultTerminal, "truncated")
	}
	return provider.ExecResult{Completed: true, Exit: *j.ExitCode, Stdout: stdout, Stderr: provider.Tail(stderr)}, nil
}

type transferStep struct {
	ID        string `json:"id"`
	Direction string `json:"direction"`
	Step      string `json:"step"`
	Path      string `json:"path"`
	Offset    int64  `json:"offset"`
	Size      int64  `json:"size,omitempty"`
	Digest    string `json:"digest,omitempty"`
}

type transferRequest struct {
	Transfer transferStep `json:"transfer"`
	Run      string       `json:"run,omitempty"`
	Data     string       `json:"data,omitempty"`
}

type transferResult struct {
	Run       string `json:"run"`
	Offset    int64  `json:"offset"`
	Size      int64  `json:"size"`
	Data      string `json:"data"`
	Digest    string `json:"digest"`
	Committed bool   `json:"committed"`
	Growing   bool   `json:"growing"`
}

// transfer is one chunked upload or download.
type transfer struct {
	a        *Adapter
	op       string
	box      string
	base     transferStep
	run      string // from the first reply, sent with every later step
	notAfter time.Time
}

func (a *Adapter) transfer(op string, ref provider.Ref, direction, path string) *transfer {
	id := make([]byte, 16)
	rand.Read(id) // never fails since Go 1.24
	return &transfer{a: a, op: op, box: ref.ID, notAfter: ref.NotAfter, base: transferStep{ID: fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:]), Direction: direction, Path: path}}
}

// step sends one step. While the cloud says "growing" and sends no data, the
// same step goes out again.
func (t *transfer) step(ctx context.Context, step string, change func(*transferRequest)) (transferResult, error) {
	req := transferRequest{Transfer: t.base}
	req.Transfer.Step = step
	if change != nil {
		change(&req)
	}
	for try := 1; ; try++ {
		req.Run = t.run // the first "growing" reply already names it
		var out transferResult
		if _, err := t.a.http.JSON(ctx, httpx.Req{Method: "POST", Path: box(t.box) + "/transfer", Query: t.a.query(), JSON: req, Replay: true, NotAfter: t.notAfter}, &out, 2<<20); err != nil {
			return out, fault(t.op, err)
		}
		if out.Run == "" || t.run != "" && out.Run != t.run {
			return out, t.problem("wrong_run")
		}
		t.run = out.Run
		if !out.Growing || step == "chunk" && out.Data != "" {
			return out, nil
		}
		if try >= 20 {
			return out, &provider.Fault{Kind: provider.FaultRetryable, Provider: name, Op: t.op, Code: "still_growing"}
		}
		timer := time.NewTimer(time.Duration(min(try, 8)) * 250 * time.Millisecond)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return out, fault(t.op, ctx.Err())
		}
	}
}

// abort drops the temporary data after an error. It is best effort.
func (t *transfer) abort(ctx context.Context) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_, _ = t.step(ctx, "abort", nil)
}

func (t *transfer) problem(code string) *provider.Fault {
	return &provider.Fault{Kind: provider.FaultRetryable, Provider: name, Op: t.op, Code: code}
}

// Put implements provider.Provider.
func (a *Adapter) Put(ctx context.Context, ref provider.Ref, path string, r io.ReaderAt, size int64) error {
	if err := provider.JailPath(ref.WorkDir, path); err != nil {
		return provider.Reject(provider.FaultTerminal, name, "put", "%w", err)
	}
	if size > directMax {
		return a.upload(ctx, ref, path, r, size)
	}
	var out struct {
		Bytes int64 `json:"bytes"`
	}
	if _, err := a.http.JSON(ctx, httpx.Req{Method: "POST", Path: box(ref.ID) + "/files", Query: a.query("path", path), Body: io.NewSectionReader(r, 0, size), Size: size, NotAfter: ref.NotAfter}, &out, 1<<20); err != nil {
		return fault("put", err)
	}
	if out.Bytes != size {
		return &provider.Fault{Kind: provider.FaultRetryable, Provider: name, Op: "put", Code: "short_write"}
	}
	return nil
}

func (a *Adapter) upload(ctx context.Context, ref provider.Ref, path string, r io.ReaderAt, size int64) (err error) {
	t := a.transfer("put", ref, "upload", path)
	if _, err := t.step(ctx, "start", func(q *transferRequest) { q.Transfer.Size = size }); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			t.abort(ctx)
		}
	}()
	sum := sha256.New()
	buf := make([]byte, chunkSize)
	for off := int64(0); off < size; {
		part := buf[:min(chunkSize, size-off)]
		if n, err := r.ReadAt(part, off); n != len(part) {
			return provider.Reject(provider.FaultTerminal, name, "put", "read upload: %v", err)
		}
		sum.Write(part)
		res, err := t.step(ctx, "chunk", func(q *transferRequest) {
			q.Transfer.Offset, q.Data = off, base64.StdEncoding.EncodeToString(part)
		})
		if err != nil {
			return err
		}
		if off += int64(len(part)); res.Offset != off {
			return t.problem("offset_mismatch")
		}
	}
	digest := hex.EncodeToString(sum.Sum(nil))
	res, err := t.step(ctx, "commit", func(q *transferRequest) {
		q.Transfer.Offset, q.Transfer.Size, q.Transfer.Digest = size, size, digest
	})
	if err != nil {
		return err
	}
	if !res.Committed || res.Digest != digest {
		return t.problem("not_committed")
	}
	return nil
}

// Get implements provider.Provider.
func (a *Adapter) Get(ctx context.Context, ref provider.Ref, path string, w io.Writer, limit int64) (int64, error) {
	if err := provider.JailPath(ref.WorkDir, path); err != nil {
		return 0, provider.Reject(provider.FaultTerminal, name, "get", "%w", err)
	}
	if limit > directMax {
		return a.download(ctx, ref, path, w, limit)
	}
	resp, err := a.http.Stream(ctx, httpx.Req{Method: "GET", Path: box(ref.ID) + "/files", Query: a.query("path", path), Replay: true, NotAfter: ref.NotAfter})
	if err != nil {
		return 0, fault("get", err)
	}
	defer resp.Body.Close()
	return httpx.CopyBody(w, resp, limit, name)
}

func (a *Adapter) download(ctx context.Context, ref provider.Ref, path string, w io.Writer, limit int64) (n int64, err error) {
	t := a.transfer("get", ref, "download", path)
	start, err := t.step(ctx, "start", nil)
	if err != nil {
		return 0, err
	}
	defer t.abort(ctx) // nothing to keep on the far side, with or without an error
	switch {
	case start.Size < 0:
		return 0, t.problem("bad_size")
	case start.Size > limit:
		return 0, &provider.Fault{Kind: provider.FaultTerminal, Provider: name, Op: "get", Code: "too_large"}
	}
	sum := sha256.New()
	digest := start.Digest
	for n < start.Size {
		res, err := t.step(ctx, "chunk", func(q *transferRequest) { q.Transfer.Offset = n })
		if err != nil {
			return n, err
		}
		raw, err := base64.StdEncoding.DecodeString(res.Data)
		if err != nil || len(raw) == 0 || n+int64(len(raw)) > start.Size {
			return n, t.problem("bad_chunk")
		}
		sum.Write(raw)
		if _, err := w.Write(raw); err != nil {
			return n, fmt.Errorf("write download: %w", err)
		}
		n += int64(len(raw))
		if res.Digest != "" {
			digest = res.Digest
		}
	}
	if digest != "" && digest != hex.EncodeToString(sum.Sum(nil)) {
		return n, &provider.Fault{Kind: provider.FaultTerminal, Provider: name, Op: "get", Code: "digest_mismatch"}
	}
	return n, nil
}

// Delete implements provider.Provider. A sandbox that still waits in the queue
// is taken out of it first, so it is never billed.
func (a *Adapter) Delete(ctx context.Context, ref provider.Ref, key string) (provider.Observation, error) {
	if ref.CreateOp != "" {
		// Best effort: the delete below works in every state.
		_, _ = a.http.JSON(ctx, httpx.Req{Method: "POST", Path: "/v2/runs/" + url.PathEscape(ref.CreateOp) + "/cancel", Query: a.query(), JSON: struct{}{}, Replay: true, Cleanup: true, Header: http.Header{"Idempotency-Key": {key + "-c"}}}, nil, replyMax)
	}
	var s sandbox
	_, err := a.http.JSON(ctx, httpx.Req{
		Method: "DELETE", Path: box(ref.ID), Query: a.query("wait_seconds", strconv.Itoa(0)), Replay: true, Cleanup: true, Strict: true,
		Header: http.Header{"Idempotency-Key": {key}},
	}, &s, replyMax)
	obs := provider.Observation{Ref: ref, Phase: provider.PhaseGone}
	if err != nil {
		f := fault("delete", err)
		if f.Kind == provider.FaultGone {
			return obs, nil
		}
		return provider.Observation{Ref: ref}, f
	}
	obs.Ref.ID = s.ID
	if err := provider.Named(name, "delete", ref.ID, s.ID); err != nil {
		return provider.Observation{Ref: obs.Ref}, err
	}
	if s.State == "deleted" || s.State == "failed" && s.Started == nil {
		return obs, nil
	}
	obs.Phase, obs.Ref.DeleteOp = provider.PhaseRemoving, deleteMark
	return obs, nil
}
