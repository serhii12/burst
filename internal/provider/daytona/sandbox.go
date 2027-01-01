package daytona

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"maps"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
)

const (
	diskMiB   = 10240
	pageSize  = 200
	maxPages  = 1024
	clockSkew = time.Minute
	lateEnd   = 10 * time.Minute

	reasonChanged = "changed_while_read"
)

func (a *Adapter) createRequest(s provider.Spec, n, memory int) createRequest {
	return createRequest{
		Name: s.Owner.Name(), IdempotencyKey: fmt.Sprintf("%s-%d", s.Owner.Lease, s.Attempt), Labels: s.Owner.Labels(), Image: a.c.Image, Region: a.c.Region, User: guestUser,
		CPU: n, MaxCPU: n, Memory: memory, MaxMemory: memory, Disk: diskMiB, MaxDisk: diskMiB, CreateTimeout: createTimeout,
		Lifecycle: lifecycleRequest{Timeout: provider.CeilSeconds(s.TTL, 60, int64(maxTTL/time.Second)) + lifeMargin, Action: "delete", Idle: -1}, Network: a.rules,
	}
}

// The reply also holds a token that may do everything in the sandbox. Nothing here reads it.
func (a *Adapter) Create(ctx context.Context, s provider.Spec) (provider.Observation, error) {
	refuse := func(kind provider.FaultKind, format string, args ...any) (provider.Observation, error) {
		return provider.Observation{}, provider.Reject(kind, name, "create", format, args...)
	}
	n, memory, sized := cores(s.Size)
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
	b, err := a.bind(ctx, "create")
	if err != nil {
		return provider.Observation{}, err
	}
	l := a.allowed.Load()
	if l == nil {
		if l, err = a.limits(ctx, b, "create"); err != nil {
			return provider.Observation{}, err
		}
	}
	body := a.createRequest(s, n, memory)
	if body.Lifecycle.Timeout > l.timeout { // the cloud would shorten it without a word
		return refuse(provider.FaultConfig, "the org ends each sandbox after %s, so use --ttl %s or less", time.Duration(l.timeout)*time.Second, time.Duration(max(l.timeout-lifeMargin, 0))*time.Second)
	}
	r, err := a.ask(ctx, b, "create", httpx.Req{Method: "POST", Path: "/sandboxes", JSON: body, Header: http.Header{"Idempotency-Key": {body.IdempotencyKey}}, NotAfter: s.Owner.Expires}, http.StatusAccepted, replyMax)
	if err != nil {
		return provider.Observation{}, err
	}
	id := need[string](r, "id")
	if r.err() != nil || !sandboxID(id) {
		return provider.Observation{}, &provider.Fault{Provider: name, Op: "create", Status: http.StatusAccepted, Code: "bad_sandbox_id", Err: errors.New("the reply has no valid sandbox ID")}
	}
	ref := provider.Ref{ID: id}
	if r.operation(); r.err() != nil { // there is a sandbox, and its ID is what deletes it
		f := incomplete("create", http.StatusAccepted, r.err())
		f.Effect = provider.EffectAccepted
		return provider.Observation{Ref: ref}, f
	}
	return provider.Observation{Ref: ref, Phase: provider.PhasePending}, nil
}

func (r record) operation() {
	filled[string](r, "name", "region_id", "status", "toolbox_proxy_url")
	r.when("create_timeout_at")
	r.lifecycle("lifecycle_policy")
	if need[int64](r, "wait_cap_seconds") < 0 {
		r.refuse()
	}
}

// A read with version 0 can be older than the last change, so it neither allows work nor proves an end.
func (m machine) phase() provider.Phase {
	if m.queued() {
		return provider.PhasePending
	}
	switch m.status {
	case "running":
		if m.version == 0 {
			return provider.PhasePending
		}
		return provider.PhaseReady
	case "pausing", "paused", "stopping", "stopped":
		return provider.PhaseInactive
	case "failed", "lost":
		return provider.PhaseFailed
	case "deleting":
		return provider.PhaseRemoving
	case "deleted":
		if m.version <= 0 || m.deleted.at.IsZero() {
			return provider.PhaseRemoving
		}
		return provider.PhaseGone
	}
	return provider.PhaseUnknown
}

func (m machine) reason() string {
	known := []string{
		"queued", "pending", "assigned", "booting", "running", "pausing", "paused", "stopping", "stopped", "failed", "lost", "deleting", "deleted",
		"queue_timed_out", "boot_timed_out", "image_build_timed_out",
	}
	for _, said := range []string{m.cause, m.status} {
		if i := slices.Index(known, said); i >= 0 {
			return known[i]
		}
	}
	return "unknown_status"
}

func (m machine) same(o machine) bool {
	return m.id == o.id && m.status == o.status && m.version == o.version && maps.Equal(m.labels, o.labels) && m.ephemeral == o.ephemeral && m.origin == o.origin &&
		m.ports == o.ports && m.toolbox == o.toolbox && m.life.action == o.life.action && m.life.idle == o.life.idle && m.life.end.set == o.life.end.set && m.life.end.at.Equal(o.life.end.at)
}

// bounded: without a deadline the cloud may start the sandbox long after its lease.
func (m machine) bounded() bool {
	return m.created.set && m.startBy.set && m.startBy.at.After(m.created.at) && !m.startBy.at.After(m.created.at.Add(createTimeout*time.Second+clockSkew))
}

// A copy has the labels of somebody else. A tool that ignores case would read another owner out of a
// label in another spelling.
func (m machine) owner(k provider.AccountKey) provider.Owner {
	for reserved := range (provider.Owner{}).Labels() {
		for label := range m.labels {
			if label != reserved && strings.EqualFold(label, reserved) {
				return provider.Owner{}
			}
		}
	}
	if m.origin != "" {
		return provider.Owner{}
	}
	return provider.OwnerFromLabels(k, m.labels)
}

func (a *Adapter) machine(ctx context.Context, b *control, op, id string, cleanup bool) (machine, error) {
	r, err := a.ask(ctx, b, op, httpx.Req{Method: "GET", Path: "/sandboxes/" + url.PathEscape(id), Replay: true, Cleanup: cleanup}, http.StatusOK, replyMax)
	if err != nil {
		return machine{id: id}, err
	}
	m := r.machine()
	if r.err() != nil || m.version < 0 {
		return machine{id: id}, incomplete(op, http.StatusOK, errFields)
	}
	if !sandboxID(m.id) {
		m.id = ""
	}
	if err := provider.Named(name, op, id, m.id); err != nil {
		return machine{id: m.id}, err
	}
	return m, nil
}

type policy struct {
	status           string
	failed, proxied  bool
	desired, applied *rules
	want, have       *int64
	start            string
}

// Silence about a rule is no open network and no closed one.
func (r record) rules(name string) (*rules, bool) {
	r.present(name)
	in, ok := r.inner(name)
	if !ok {
		return nil, false
	}
	_, proxied := in.inner("outbound_proxy")
	in.present("allow_domains")
	filled[[]json.RawMessage](in, "allow_cidrs", "passthrough_domains")
	out := rules{BlockAll: need[bool](in, "block_all"), CIDRs: in.texts("allow_cidrs"), Passthrough: in.texts("passthrough_domains")}
	if maybe[[]json.RawMessage](in, "allow_domains") != nil {
		out.Domains = in.texts("allow_domains")
	}
	// An unknown format could open something that nobody here looks at.
	if format := need[int64](in, "version"); format != 2 && format != 5 {
		proxied = true
	}
	return &out, proxied
}

func (a *Adapter) policy(ctx context.Context, b *control, op, id string, notAfter time.Time) (policy, error) {
	r, err := a.ask(ctx, b, op, httpx.Req{Method: "GET", Path: "/sandboxes/" + url.PathEscape(id) + "/network-policy", Replay: true, NotAfter: notAfter}, http.StatusOK, replyMax)
	if err != nil {
		return policy{}, err
	}
	p := policy{status: either[string](r, "status"), failed: either[string](r, "error") != "", want: maybe[int64](r, "desired_revision"), have: maybe[int64](r, "applied_revision"), start: either[string](r, "applied_start_id")}
	r.present("error")
	var desiredProxy, appliedProxy bool
	p.desired, desiredProxy = r.rules("desired")
	p.applied, appliedProxy = r.rules("applied")
	p.proxied = desiredProxy || appliedProxy
	if r.err() != nil || p.want == nil {
		return policy{}, incomplete(op, http.StatusOK, errFields)
	}
	return p, nil
}

// An open network reads as a null or as rules that allow all.
func (r rules) match(got *rules) bool {
	if got == nil {
		return !r.BlockAll
	}
	same := func(a, b []string, clean func(string) string) bool {
		norm := func(list []string) []string {
			out := []string{}
			for _, s := range list {
				out = append(out, clean(s))
			}
			slices.Sort(out)
			return slices.Compact(out)
		}
		return slices.Equal(norm(a), norm(b))
	}
	address := func(s string) string {
		if ip, err := netip.ParseAddr(s); err == nil {
			return netip.PrefixFrom(ip, ip.BitLen()).String()
		}
		return s
	}
	return got.BlockAll == r.BlockAll && (got.Domains == nil) == (r.Domains == nil) && same(got.Domains, r.Domains, lower) &&
		same(got.Passthrough, r.Passthrough, lower) && same(got.CIDRs, r.CIDRs, address)
}

type verdict struct {
	phase provider.Phase
	kind  provider.FaultKind
	code  string
}

func ready() verdict               { return verdict{phase: provider.PhaseReady} }
func wait(code string) verdict     { return verdict{phase: provider.PhasePending, code: code} }
func unsafe(code string) verdict   { return verdict{kind: provider.FaultIsolation, code: code} }
func misbuilt(code string) verdict { return verdict{kind: provider.FaultConfig, code: code} }

func (v verdict) fatal() bool { return v.phase == provider.PhaseUnknown }

func (a *Adapter) sealed(p policy) verdict {
	switch {
	case p.proxied:
		return unsafe("egress_proxy")
	case p.failed || p.status == "failed":
		return unsafe("policy_failed")
	case !a.rules.match(p.desired):
		return unsafe("egress_mismatch")
	case p.status != "applied":
		return wait("policy_pending")
	case p.have == nil || *p.have != *p.want || p.start == "" || !a.rules.match(p.applied):
		return unsafe("egress_mismatch")
	}
	return ready()
}

// exposed is what one read alone proves, whatever the other one says.
func (a *Adapter) exposed(m machine) verdict {
	switch {
	case m.origin != "":
		return unsafe(m.origin)
	case m.ports != 0 || m.oddPorts:
		return unsafe("ports_exposed")
	case m.queued() && !m.bounded():
		return misbuilt("bad_create_deadline")
	case m.toolbox != "" && m.toolbox != a.c.ToolboxURL:
		return unsafe("bad_toolbox_url")
	}
	return ready()
}

// gate is the only way to PhaseReady. The two reads of the machine stand around the one of its policy,
// so that no restart or edit hides between them. A change in between never hides an open sandbox.
func (a *Adapter) gate(before machine, p policy, after machine) verdict {
	network := a.sealed(p)
	for _, v := range []verdict{a.exposed(before), a.exposed(after), network} {
		if v.fatal() {
			return v
		}
	}
	o, end := after.owner(a.c.Account), after.life.end
	switch {
	case !before.same(after) || after.version <= 0:
		return wait(reasonChanged)
	case !after.ephemeral:
		return misbuilt("not_ephemeral")
	case after.life.action != "delete":
		return misbuilt("no_native_delete")
	case after.life.idle:
		return misbuilt("idle_armed")
	case o == (provider.Owner{}):
		return unsafe("no_owner_proof")
	case !end.set: // the cloud may set its times a moment after the status
		return wait("deadline_pending")
	case end.at.Before(o.Expires) || end.at.After(o.Expires.Add(lateEnd)):
		return misbuilt("bad_delete_time")
	case after.toolbox == "":
		return wait("toolbox_pending")
	}
	return network
}

// Inspect returns the owner next to a fault of the gate, so that the sandbox can still be deleted. Each
// look that doesn't end at PhaseReady takes back what an earlier one has allowed.
func (a *Adapter) Inspect(ctx context.Context, ref provider.Ref) (provider.Observation, error) {
	if !sandboxID(ref.ID) {
		return provider.Observation{Ref: ref}, provider.Reject(provider.FaultTerminal, name, "inspect", "the sandbox ID is not valid")
	}
	seen, ended := a.glance(ref.ID)
	obs, err := a.observe(ctx, ref, ended)
	switch {
	case err == nil && (obs.Phase == provider.PhaseRemoving || obs.Phase == provider.PhaseGone):
		a.end(ref.ID)
	case err != nil || obs.Phase != provider.PhaseReady:
		a.evict(ref.ID)
	case !a.admit(ref.ID, seen, obs.Cutoff):
		obs.Phase, obs.Reason = provider.PhasePending, reasonChanged
	}
	return obs, err
}

func (a *Adapter) observe(ctx context.Context, ref provider.Ref, ended bool) (provider.Observation, error) {
	b, err := a.bind(ctx, "inspect")
	if err != nil {
		return provider.Observation{Ref: ref}, err
	}
	m, err := a.machine(ctx, b, "inspect", ref.ID, ended || a.c.ReaperOnly)
	if err != nil {
		return stranger(ref, m), err
	}
	told := func(m machine, phase provider.Phase, reason string) provider.Observation {
		return provider.Observation{Ref: ref, Phase: phase, Owner: m.owner(a.c.Account), Created: m.created.at, Cutoff: m.life.end.at, Unhealthy: phase == provider.PhaseInactive, Reason: reason}
	}
	blame := func(m machine, v verdict) (provider.Observation, error) {
		return told(m, provider.PhasePending, v.code), &provider.Fault{Kind: v.kind, Effect: provider.EffectAccepted, Provider: name, Op: "inspect", Status: http.StatusOK, Code: v.code}
	}
	phase := m.phase()
	switch {
	case m.origin != "": // also while it ends, because its labels are those of another sandbox
		return blame(m, unsafe(m.origin))
	case m.oddPorts: // also when it has ended, because such a record proves nothing
		return blame(m, unsafe("ports_exposed"))
	case phase != provider.PhasePending && phase != provider.PhaseReady:
		return told(m, phase, m.reason()), nil
	case ended: // a flaw would only keep its deletion from ending
		return told(m, provider.PhasePending, m.reason()), nil
	case m.queued() && !m.bounded():
		return blame(m, misbuilt("bad_create_deadline"))
	case phase == provider.PhasePending || a.c.ReaperOnly:
		return told(m, provider.PhasePending, m.reason()), nil
	}
	p, err := a.policy(ctx, b, "inspect", ref.ID, time.Time{})
	if err != nil {
		return told(m, provider.PhasePending, "policy_unread"), err
	}
	again, err := a.machine(ctx, b, "inspect", ref.ID, false)
	if err != nil {
		if provider.AsFault(err).Code == provider.CodeWrongSandbox {
			return stranger(ref, again), err
		}
		return told(m, provider.PhasePending, "policy_unread"), err
	}
	v := a.gate(m, p, again)
	if v.fatal() {
		return blame(again, v)
	}
	return told(again, v.phase, cmp.Or(v.code, again.reason())), nil
}

// The caller compares the ID, so a reply about another sandbox keeps the name that it has.
func stranger(ref provider.Ref, m machine) provider.Observation {
	if m.id == ref.ID {
		return provider.Observation{Ref: ref}
	}
	return provider.Observation{Ref: provider.Ref{ID: m.id}}
}

func (a *Adapter) List(ctx context.Context, pool string) iter.Seq2[provider.Sandbox, error] {
	return func(yield func(provider.Sandbox, error) bool) {
		if !provider.ValidPool(pool) {
			yield(provider.Sandbox{}, provider.Reject(provider.FaultTerminal, name, "list", "the pool ID is not valid"))
			return
		}
		b, err := a.bind(ctx, "list")
		if err != nil {
			yield(provider.Sandbox{}, err)
			return
		}
		filter := fmt.Sprintf(`{%q:%q}`, provider.LabelPool, pool)
		q := url.Values{"labels": {filter}, "limit": {strconv.Itoa(pageSize)}, "sort": {"created_at"}, "order": {"asc"}}
		walk := walk{pages: httpx.Pages{Provider: name}, ids: map[string]bool{}}
		for range maxPages {
			r, err := a.ask(ctx, b, "list", httpx.Req{Method: "GET", Path: "/sandboxes/search", Query: q, Replay: true, Cleanup: true}, http.StatusOK, listMax)
			if err != nil {
				yield(provider.Sandbox{}, err)
				return
			}
			rows, next, err := walk.page(r)
			if err != nil {
				yield(provider.Sandbox{}, err)
				return
			}
			for _, m := range rows {
				if m.labels[provider.LabelPool] != pool {
					continue
				}
				sb := provider.Sandbox{ID: m.id, Owner: m.owner(a.c.Account), RawLabels: m.labels, Created: m.created.at, Phase: m.listed(), Reason: cmp.Or(m.origin, m.reason())}
				sb.Unhealthy = sb.Phase == provider.PhaseInactive
				if !yield(sb, nil) {
					return
				}
			}
			if next == "" {
				return
			}
			q.Set("cursor", next)
		}
		yield(provider.Sandbox{}, walk.pages.Broken("too_many_pages", "the list has no end"))
	}
}

// A row says nothing about the network, so it never makes a sandbox ready. Without a version and a date
// a deleted one stays in sight.
func (m machine) listed() provider.Phase {
	if m.status == "running" {
		return provider.PhaseUnknown
	}
	return m.phase()
}

type walk struct {
	pages httpx.Pages
	ids   map[string]bool
	exact *int64
	least int64
}

// Each page counts the whole list, and no later page takes that back.
func (w *walk) count(total int64, relation string) bool {
	switch {
	case total < 0:
		return false
	case relation == "eq" && (w.exact == nil || *w.exact == total):
		w.exact = &total
	case relation == "gte":
		w.least = max(w.least, total)
	default:
		return false
	}
	return w.exact == nil || w.least <= *w.exact && int64(len(w.ids)) <= *w.exact
}

func (w *walk) whole() bool {
	seen := int64(len(w.ids))
	return seen >= w.least && (w.exact == nil || seen == *w.exact)
}

func (w *walk) page(r record) ([]machine, string, error) {
	var cursor httpx.Cursor
	raw := r.at("next_cursor")
	if raw != nil && cursor.UnmarshalJSON(raw) != nil {
		return nil, "", w.pages.Broken("bad_cursor", "the cursor is empty or no text")
	}
	list, total, relation := r.rows("sandboxes"), need[int64](r, "total"), need[string](r, "total_relation")
	if r.err() != nil {
		return nil, "", w.pages.Broken("incomplete_page", "a page has no rows or no count")
	}
	if len(list) > pageSize {
		return nil, "", w.pages.Broken("oversized_page", "a page has more rows than were asked for")
	}
	var rows []machine
	for _, row := range list {
		m := row.machine()
		need[string](row, "cursor")
		switch {
		case r.err() != nil || m.odd() || !sandboxID(m.id) || m.labels == nil:
			return nil, "", w.pages.Broken("bad_row", "a row has no valid sandbox ID, no status or no labels, or a port or a date that is none")
		case w.ids[m.id]:
			return nil, "", w.pages.Broken("repeated_row", "a sandbox is in the list twice")
		}
		w.ids[m.id] = true
		rows = append(rows, m)
	}
	fits := w.count(total, relation)
	next, err := w.pages.After(cursor, true)
	if err != nil {
		return nil, "", err
	}
	if !fits || next == "" && !w.whole() {
		return nil, "", w.pages.Broken("incomplete_list", "the list and its count don't fit together")
	}
	return rows, next, nil
}

// The reply only says that the cloud will do it. Inspect has the proof.
func (a *Adapter) Delete(ctx context.Context, ref provider.Ref, _ string) (provider.Observation, error) {
	obs := provider.Observation{Ref: ref}
	if !sandboxID(ref.ID) {
		return obs, provider.Reject(provider.FaultTerminal, name, "delete", "the sandbox ID is not valid")
	}
	b, err := a.bind(ctx, "delete")
	if err != nil {
		return obs, err
	}
	a.end(ref.ID)
	r, err := a.ask(ctx, b, "delete", httpx.Req{Method: "DELETE", Path: "/sandboxes/" + url.PathEscape(ref.ID), Cleanup: true}, http.StatusAccepted, replyMax)
	if err != nil {
		return obs, err
	}
	id, status := need[string](r, "id"), need[string](r, "status")
	if r.err() != nil {
		return obs, incomplete("delete", http.StatusAccepted, r.err())
	}
	if !sandboxID(id) {
		id = ""
	}
	if err := provider.Named(name, "delete", ref.ID, id); err != nil {
		return provider.Observation{Ref: provider.Ref{ID: id}}, err
	}
	if status != "deleting" && status != "deleted" {
		return obs, &provider.Fault{Provider: name, Op: "delete", Status: http.StatusAccepted, Code: "bad_delete_reply", Err: errors.New("the sandbox is not being deleted")}
	}
	return provider.Observation{Ref: provider.Ref{ID: ref.ID}, Phase: provider.PhaseRemoving}, nil
}
