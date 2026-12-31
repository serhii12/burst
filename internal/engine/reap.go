package engine

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
)

// ReapOptions tunes one sweep.
type ReapOptions struct {
	// Stateless settles no local lease. A host that never ran a job uses it. A lease that is
	// there anyway still tells which sandbox it has, so that a copy never passes for it.
	Stateless   bool
	DryRun      bool
	Skew        time.Duration // tolerance for a wrong clock
	OrphanGrace time.Duration // time to run "burst collect" after a crash
	CreateGrace time.Duration // time before a reserved lease counts as dead
	PerAccount  time.Duration // limit for one account
}

// ReapItem is one decision about one sandbox or lease.
type ReapItem struct {
	Action string `json:"action"` // keep, delete, would_delete, pending, failed, alert or close
	Reason string `json:"reason"`
	ID     string `json:"id,omitempty"`
	Lease  string `json:"lease,omitempty"`
}

// ReapAccount is the sweep of one account.
type ReapAccount struct {
	Account string     `json:"account"`
	Seen    int        `json:"seen"`
	Kept    int        `json:"kept"`
	Deleted int        `json:"deleted"` // confirmed by the cloud
	Pending int        `json:"pending"` // asked for or due, but not confirmed
	Failed  int        `json:"failed"`
	Alerts  int        `json:"alerts"`
	Debt    int        `json:"debt,omitempty"` // open leases and receipts whose sandbox isn't theirs any more
	ListOK  bool       `json:"list_ok"`
	Errors  []string   `json:"errors,omitempty"`
	Items   []ReapItem `json:"items,omitempty"`
}

// ReapReport is the whole sweep.
type ReapReport struct {
	Time     time.Time     `json:"time"`
	Busy     bool          `json:"busy,omitempty"` // another sweep is running
	Accounts []ReapAccount `json:"accounts"`
}

// ExitCode is 3 while a sandbox may still exist: a deletion is open, or a list is
// broken, so nobody knows. It is 1 after an alert or another error, else 0.
func (r ReapReport) ExitCode() int {
	code := ExitOK
	for _, a := range r.Accounts {
		if a.Failed > 0 || a.Pending > 0 || a.Debt > 0 || !a.ListOK {
			return ExitDebt
		}
		if a.Alerts > 0 || len(a.Errors) > 0 {
			code = ExitJobFailed
		}
	}
	return code
}

type sweep struct {
	e    *Engine
	o    ReapOptions
	key  provider.AccountKey
	p    provider.Provider
	out  ReapAccount
	good map[string]provider.Sandbox // verified and unique, by lease
	bad  map[string]bool             // leases that an unverified or copied row names

	badRemote map[string]struct{} // remote IDs of those rows, which may name no lease
	owner     map[string]string   // remote ID of each good row to its lease
	carriers  map[string][]string // remote IDs that ever proved a lease, by lease: rows, receipts and answers
	receipts  []lease.Receipt     // every open deletion at the start of the sweep, of all accounts
	damaged   bool                // there are receipts that nobody can read
	open      []lease.Receipt     // deletions of earlier sweeps that nobody has asked about yet
	queue     []*removal
	leased    []string      // sandboxes that only the leases tell of, in a sweep that settles none
	patience  time.Duration // for an account lock that another process holds
}

// Reap deletes what is past its expiry, unhealthy or without an owner process. A
// row that it can't prove, or a lease that appears twice, is only an alert.
func (e *Engine) Reap(ctx context.Context, o ReapOptions) (ReapReport, error) {
	rep := ReapReport{Time: time.Now().UTC().Round(time.Second), Accounts: []ReapAccount{}}
	lock, ok, err := e.store.Disk().TryLock(filepath.Join(e.store.Dir(), "reap.lock"))
	if err != nil {
		return rep, err
	}
	if !ok {
		rep.Busy = true
		return rep, nil
	}
	defer lock.Unlock()
	receipts, damage := e.store.Receipts()
	var sweeps []*sweep
	for _, p := range e.profiles {
		k := p.Provider.Traits().Account
		if !slices.ContainsFunc(sweeps, func(s *sweep) bool { return s.key == k }) {
			sweeps = append(sweeps, &sweep{
				e: e, o: o, key: k, p: p.Provider, out: ReapAccount{Account: k.String()}, patience: lockPatience,
				good: map[string]provider.Sandbox{}, bad: map[string]bool{}, badRemote: map[string]struct{}{}, owner: map[string]string{}, carriers: map[string][]string{},
				receipts: receipts, damaged: damage != nil,
				open: slices.DeleteFunc(slices.Clone(receipts), func(r lease.Receipt) bool { return r.Account != k }),
			})
		}
	}
	var wg sync.WaitGroup
	for _, s := range sweeps {
		wg.Go(func() { // one slow cloud must not hold up the others
			ctx, cancel := context.WithTimeout(ctx, o.PerAccount)
			defer cancel()
			for _, r := range receipts {
				s.witness(r.Lease, r.RemoteID)
			}
			s.remote(ctx)
			if s.out.ListOK && o.Stateless {
				s.recall()
			} else if s.out.ListOK {
				s.local(ctx)
			}
			s.follow(ctx) // also after a broken scan, which says nothing about it
			s.remove(ctx)
		})
	}
	wg.Wait()
	for _, s := range sweeps {
		rep.Accounts = append(rep.Accounts, s.out)
	}
	rep.Accounts = append(rep.Accounts, e.unreachable(ctx, o, sweeps, receipts, damage)...)
	if o.DryRun {
		return rep, nil
	}
	return rep, e.record(rep)
}

// unreachable reports the debts that no sweep could follow: their account isn't in
// the config any more, or their file can't be read. They never look clean.
func (e *Engine) unreachable(ctx context.Context, o ReapOptions, sweeps []*sweep, receipts []lease.Receipt, damage error) []ReapAccount {
	var strangers []*sweep
	reached := func(k provider.AccountKey) bool {
		return slices.ContainsFunc(sweeps, func(s *sweep) bool { return s.key == k })
	}
	add := func(k provider.AccountKey, id, leaseID string) {
		i := slices.IndexFunc(strangers, func(s *sweep) bool { return s.key == k })
		if i < 0 {
			i, strangers = len(strangers), append(strangers, &sweep{key: k, out: ReapAccount{Account: Printable(k.String())}})
			strangers[i].error(errors.New("this account has open deletions, but no profile or key here reaches it, so put it back into the config"))
		}
		strangers[i].note("pending", "unknown_account", id, leaseID)
	}
	for _, r := range receipts {
		if !reached(r.Account) {
			add(r.Account, r.RemoteID, r.Lease)
		}
	}
	if !o.Stateless {
		leases, _ := e.store.List() // each sweep has reported the damaged ones
		for _, l := range leases {
			if reached(l.Account) || !l.Debt() {
				continue
			}
			if held, free, err := e.store.TryAcquire(l.ID); err == nil && free {
				add(l.Account, l.RemoteID, l.ID)
				e.letGo(ctx, held)
			}
		}
	}
	if damage != nil {
		lostTrack := &sweep{out: ReapAccount{Account: "unknown"}}
		lostTrack.error(damage)
		lostTrack.note("failed", "unreadable_receipt", "", "")
		strangers = append(strangers, lostTrack)
	}
	out := make([]ReapAccount, len(strangers))
	for i, s := range strangers {
		out[i] = s.out
	}
	return out
}

func (s *sweep) note(action, reason, id, leaseID string) {
	switch action {
	case "keep":
		s.out.Kept++
	case "delete":
		s.out.Deleted++
	case "pending":
		s.out.Pending++
	case "failed":
		s.out.Failed++
	case "alert":
		s.out.Alerts++
	}
	s.out.Items = append(s.out.Items, ReapItem{Action: action, Reason: reason, ID: provider.SafeCode(id), Lease: provider.SafeCode(leaseID)})
}

func (s *sweep) error(err error) { s.out.Errors = append(s.out.Errors, clip(Printable(err.Error()))) }

// remote is pass A: one full scan, then one decision per sandbox. After a broken
// scan there is no decision, because the missing part may hold a duplicate.
func (s *sweep) remote(ctx context.Context) {
	signed := map[string][]provider.Sandbox{} // by lease, whatever state or ID the row has
	var order []string
	s.out.ListOK = true
	for sb, err := range s.p.List(ctx, s.e.pool) {
		if err != nil {
			s.out.ListOK = false
			s.error(err)
			return
		}
		proven := s.e.prove(s.key, sb.Owner) == nil
		if sb.Phase == provider.PhaseGone && !proven {
			continue
		}
		if sb.Phase != provider.PhaseGone {
			s.out.Seen++
		}
		if !proven {
			s.distrust(sb.ID, sb.RawLabels[provider.LabelLease], "unverified")
			continue
		}
		id := sb.Owner.Lease
		if signed[id] == nil {
			order = append(order, id)
		}
		signed[id] = append(signed[id], sb)
		s.witness(id, sb.ID)
	}
	for _, id := range order {
		switch rows := signed[id]; {
		case len(rows) > 1:
			for _, sb := range rows {
				s.distrust(sb.ID, id, "duplicate_lease")
			}
		case rows[0].Phase == provider.PhaseGone: // needs no decision, but tells of a copy
		case rows[0].ID == "": // nobody can ask about it or delete it
			s.distrust("", id, "unverified")
		default:
			s.good[id], s.owner[rows[0].ID] = rows[0], id
			s.decide(ctx, rows[0])
		}
	}
}

// distrust raises an alert for a row. The sweep then deletes neither its sandbox nor
// another one of the same lease.
func (s *sweep) distrust(id, leaseID, reason string) {
	s.bad[leaseID] = true
	if id != "" {
		s.badRemote[id] = struct{}{}
	}
	s.note("alert", reason, id, leaseID)
}

// witness notes a sandbox that has carried the proof of a lease, in whatever phase.
func (s *sweep) witness(leaseID, id string) {
	if !slices.Contains(s.carriers[leaseID], id) {
		s.carriers[leaseID] = append(s.carriers[leaseID], id)
	}
}

// twin reports whether another sandbox of the lease is known than this one. One of
// the two is a copy, and nobody can say which.
func (s *sweep) twin(leaseID, id string) bool {
	l, _ := s.e.store.Get(leaseID) // without a lease the carriers still tell
	return s.rival(l, leaseID, id)
}

// rival asks an open lease that knows its sandbox, and everything that this sweep has seen.
func (s *sweep) rival(l lease.Lease, leaseID, id string) bool {
	if l.RemoteID != "" && !l.Phase.Terminal() && l.RemoteID != id {
		return true
	}
	return slices.ContainsFunc(s.carriers[leaseID], func(other string) bool { return other != id })
}

func (s *sweep) decide(ctx context.Context, sb provider.Sandbox) {
	id := sb.Owner.Lease
	expired := time.Now().After(sb.Owner.Expires.Add(s.o.Skew))
	switch {
	case s.twin(id, sb.ID): // the scan hides the other one
		if sb.Phase == provider.PhaseRemoving {
			s.remember(sb)
		}
		s.distrust(sb.ID, id, "duplicate_lease")
		s.out.Debt++
		return
	case sb.Phase == provider.PhaseRemoving:
		s.remember(sb)
		s.note("pending", "removing", sb.ID, id)
		return
	case sb.Unhealthy:
		s.drop(ctx, sb, nil, "unhealthy")
		return
	case s.o.Stateless && expired:
		s.drop(ctx, sb, nil, "expired")
		return
	case s.o.Stateless:
		s.note("keep", "active_foreign", sb.ID, id)
		return
	}
	held, ok, err := s.e.store.TryAcquire(id)
	switch {
	case expired && (err != nil || !ok):
		s.drop(ctx, sb, nil, "expired") // the expiry beats a live holder and a foreign host
		return
	case errors.Is(err, lease.ErrNotFound):
		s.note("keep", "other_host", sb.ID, id)
		return
	case err != nil:
		s.error(err)
		s.note("keep", "unreadable_lease", sb.ID, id)
		return
	case !ok:
		s.note("keep", "live_holder", sb.ID, id)
		return
	}
	l := held.Lease()
	if s.rival(l, id, sb.ID) {
		s.distrust(sb.ID, id, "duplicate_lease")
		s.out.Debt++
	} else if reason := s.fate(l, expired); reason != "" {
		s.drop(ctx, sb, held, reason)
		return // the end of the removal releases the lease
	} else {
		s.note("keep", "collect_grace", sb.ID, id)
	}
	s.release(ctx, held)
}

// fate says why the sandbox of a lease without a process must go, or "" while a
// collect may still come.
func (s *sweep) fate(l lease.Lease, expired bool) string {
	switch {
	case expired:
		return "expired"
	case l.Phase == lease.Deleting || l.Phase.Terminal():
		return "finish_delete"
	case l.Phase == lease.Creating || l.Phase == lease.Reserved:
		return "abandoned_create"
	case time.Since(l.Updated) > s.o.OrphanGrace:
		return "orphaned"
	}
	return ""
}

// remember keeps a receipt of a deletion that somebody else began. The cloud may hide
// the sandbox long before it is gone. Only an open lease with its ID is as good.
func (s *sweep) remember(sb provider.Sandbox) {
	id := sb.Owner.Lease
	_, known := s.receipt(sb.ID, id) // one line for one deletion
	l, err := s.e.store.Get(id)
	told := !s.o.Stateless && err == nil && !l.Phase.Terminal() && l.RemoteID == sb.ID
	if known || told || s.o.DryRun {
		return
	}
	if err := s.e.store.KeepReceipt(lease.Receipt{Account: s.key, RemoteID: sb.ID, Lease: id, Asked: time.Now().UTC().Round(0)}); err != nil {
		s.error(err)
	}
}

// drop queues the deletion of a sandbox that the scan has proven, through its
// lease when this process holds one that can still tell the story.
func (s *sweep) drop(ctx context.Context, sb provider.Sandbox, held *lease.Held, reason string) {
	id := sb.Owner.Lease
	r := &removal{ref: provider.Ref{ID: sb.ID}, lease: id, reason: reason, done: "delete"}
	if held != nil {
		if l := held.Lease(); s.o.DryRun || l.Phase.Terminal() || l.Phase == lease.Reserved {
			s.release(ctx, held)
		} else {
			r.hold(held)
			r.ref.ID = sb.ID // the reply of the create may never have come
		}
	}
	if s.o.DryRun {
		s.note("would_delete", reason, sb.ID, id)
		return
	}
	if old, known := s.receipt(sb.ID, id); known {
		r.slip, r.last = true, old.Asked
		r.ref.DeleteOp = cmp.Or(r.ref.DeleteOp, old.DeleteOp)
	}
	r.taken = r.ref.DeleteOp != ""
	s.queue = append(s.queue, r)
}

// receipt takes the open deletion of a sandbox out of the list. One that began for another
// lease is left there: that lease may have no other memory of the sandbox.
func (s *sweep) receipt(id, leaseID string) (lease.Receipt, bool) {
	i := slices.IndexFunc(s.open, func(r lease.Receipt) bool { return r.RemoteID == id && (r.Lease == leaseID || r.Lease == "") })
	if i < 0 {
		return lease.Receipt{}, false
	}
	r := s.open[i]
	s.open = slices.Delete(s.open, i, i+1)
	return r, true
}

// follow queues each open deletion that the scan didn't meet. A sandbox that is off
// the list isn't gone before the cloud says so.
func (s *sweep) follow(ctx context.Context) {
	for _, r := range s.open {
		owner, seen := s.owner[r.RemoteID]
		_, unproven := s.badRemote[r.RemoteID]
		switch {
		case s.o.DryRun:
			short, cancel := context.WithTimeout(ctx, callLimit)
			if obs, err := look(short, s.p, r.Ref()); err != nil || obs.Phase != provider.PhaseGone {
				s.note("pending", "finish_delete", r.RemoteID, r.Lease)
			}
			cancel()
		case seen && owner != r.Lease:
			s.astray(r.Lease, r.RemoteID, owner)
		default:
			s.queue = append(s.queue, &removal{
				ref: provider.Ref{ID: r.RemoteID, DeleteOp: r.DeleteOp}, lease: r.Lease, reason: "finish_delete", done: "delete",
				slip: true, stray: true, taken: r.DeleteOp != "", brief: r.DeleteOp != "", asked: r.Asked, last: latest(r.Asked, r.Looked),
				frozen: unproven || s.bad[r.Lease], // the scan has just refused to touch it, or a twin of it
			})
		}
	}
}

// astray reports a debt whose sandbox now proves to belong to another lease. The
// scan has judged that sandbox already, so it gets no second line.
func (s *sweep) astray(leaseID, id, owner string) {
	s.out.Debt++
	s.out.Alerts++
	s.error(fmt.Errorf("lease %s stays open: its sandbox %s has the labels of lease %s now", provider.SafeCode(leaseID), provider.SafeCode(id), provider.SafeCode(owner)))
}

// release gives a lease back. A blocked account may cost the sweep a short wait
// once, but never the time that the other deletions need.
func (s *sweep) release(ctx context.Context, held *lease.Held) {
	if held == nil {
		return
	}
	l := held.Lease()
	ctx, cancel := context.WithTimeout(ctx, s.patience)
	defer cancel()
	err := s.e.gate.release(ctx, held)
	switch {
	case err == nil:
	case provider.AsFault(err).Kind == provider.FaultCanceled:
		s.patience = 0 // from here on one try each
		s.note("pending", "account_locked", l.RemoteID, l.ID)
	default:
		s.error(err)
	}
}

// judge books the end of one deletion. Only a proof counts as done.
func (s *sweep) judge(ctx context.Context, err error, done, reason, id, leaseID string) {
	switch {
	case err == nil:
		s.note(done, reason, id, leaseID)
	case errors.Is(err, errRemoving):
		s.note("pending", reason, id, leaseID)
	case ctx.Err() != nil:
		s.note("pending", "out_of_time", id, leaseID)
	default:
		s.error(err)
		s.note("failed", reason, id, leaseID)
	}
}

// closing sets an outcome for a lease that has none yet.
func closing(l lease.Lease, reason string) func(*lease.Lease) {
	return func(n *lease.Lease) {
		if l.Outcome != lease.OutcomeNone {
			return
		}
		switch reason {
		case "expired":
			n.Outcome, n.Detail = lease.OutcomeExpired, "reaped: "+reason
		case "gone":
			n.Outcome, n.Detail = lease.OutcomeLost, "the sandbox disappeared"
		default:
			n.Outcome, n.Detail = lease.OutcomeInfraFailed, "reaped: "+reason
		}
	}
}

// local is pass B: it looks for the leases that the scan of pass A didn't show. A
// row that is missing there is a reason to ask, and no proof of anything.
func (s *sweep) local(ctx context.Context) {
	leases, err := s.e.store.List()
	if err != nil {
		s.error(err)
	}
	for _, l := range leases {
		_, listed := s.good[l.ID]
		_, unproven := s.badRemote[l.RemoteID]
		if l.Account != s.key || l.Phase.Terminal() || listed || s.bad[l.ID] || unproven && l.RemoteID != "" {
			continue // an unproven sandbox is still there, whatever its labels say
		}
		held, ok, err := s.e.store.TryAcquire(l.ID)
		if err != nil {
			s.error(err)
			continue
		}
		if !ok || s.close(ctx, held) {
			continue
		}
		s.release(ctx, held)
	}
}

// recall collects the hidden sandboxes that the leases on this machine tell of. A stateless
// sweep only asks whose they are. It settles none of them.
func (s *sweep) recall() {
	leases, _ := s.e.store.List() // one that can't be read tells nothing
	for _, l := range leases {
		_, listed := s.owner[l.RemoteID]
		_, unproven := s.badRemote[l.RemoteID]
		if l.Account == s.key && !l.Phase.Terminal() && l.RemoteID != "" && !listed && !unproven {
			s.leased = append(s.leased, l.RemoteID)
		}
	}
}

// close ends a lease that never had a sandbox, and queues one that has. It reports
// whether the queue keeps the lease.
func (s *sweep) close(ctx context.Context, held *lease.Held) bool {
	if l := held.Lease(); l.RemoteID == "" && s.owes(l.ID) && !s.adopt(held) {
		return false // whatever the scan says, it had a sandbox
	}
	l := held.Lease()
	owner, seen := s.owner[l.RemoteID]
	switch {
	case l.Phase.Terminal(): // it ended since the listing
	case l.RemoteID != "" && seen:
		s.receipt(l.RemoteID, l.ID) // the same debt, which needs no second line
		s.astray(l.ID, l.RemoteID, owner)
	case s.o.DryRun:
	case l.RemoteID == "" && s.damaged: // the receipt of its sandbox may be the broken one
	case l.Phase == lease.Reserved && time.Since(l.Updated) < s.o.CreateGrace:
	case l.Phase == lease.Creating && l.RemoteID == "" && !time.Now().After(l.Expires.Add(s.o.Skew)):
		// A create request may still turn into a sandbox. Only a clean scan after the
		// expiry proves that it didn't.
	case l.Phase == lease.Reserved || l.Phase == lease.Creating && l.RemoteID == "":
		if open, err := s.e.store.Owes(l.ID); open || err != nil {
			return false // the disk has the last word: a receipt means that it had a sandbox
		}
		s.judge(ctx, held.Advance(lease.Abandoned, abandonedAs("never_created")), "close", "never_created", l.RemoteID, l.ID)
	default:
		r := &removal{lease: l.ID, reason: "finish_delete", done: "delete", stray: true}
		r.hold(held)
		if old, known := s.receipt(l.RemoteID, l.ID); known {
			r.slip = true
			r.ref.DeleteOp = cmp.Or(r.ref.DeleteOp, old.DeleteOp)
		}
		r.taken = r.ref.DeleteOp != ""
		s.queue = append(s.queue, r)
		return true
	}
	return false
}

// owes reports whether a deletion for this lease is open, on whatever account.
func (s *sweep) owes(leaseID string) bool {
	return slices.ContainsFunc(s.receipts, func(r lease.Receipt) bool { return r.Lease == leaseID })
}

// adopt gives a lease that never learned its sandbox the one that an open receipt
// names. With several of them, each receipt goes its own way and the lease waits.
func (s *sweep) adopt(held *lease.Held) bool {
	id, n := "", 0
	for _, r := range s.open {
		if r.Lease == held.Lease().ID {
			id, n = r.RemoteID, n+1
		}
	}
	if n != 1 || s.o.DryRun || held.Lease().Phase != lease.Creating {
		return false
	}
	if err := held.Note(true, func(l *lease.Lease) { l.RemoteID = id }); err != nil {
		s.error(err)
		return false
	}
	return true
}

func abandonedAs(reason string) func(*lease.Lease) {
	return func(n *lease.Lease) {
		n.Evidence = lease.EvidenceNeverExists
		if n.Outcome == lease.OutcomeNone {
			n.Outcome, n.Detail = lease.OutcomeInfraFailed, reason
		}
	}
}

const (
	maxReapLog   = 1 << 20
	lockPatience = 2 * time.Second
)

// record writes the status file and one log line per real action.
func (e *Engine) record(rep ReapReport) error {
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return fmt.Errorf("reap status: %w", err)
	}
	if err := e.store.Disk().WriteAtomic(filepath.Join(e.store.Dir(), "reap.status"), append(raw, '\n'), 0o600, false); err != nil {
		return err
	}
	var b strings.Builder
	for _, a := range rep.Accounts {
		for _, it := range a.Items {
			if it.Action != "keep" {
				fmt.Fprintf(&b, "%s %s %s %s id=%s lease=%s\n", rep.Time.Format(time.RFC3339), a.Account, it.Action, it.Reason, it.ID, it.Lease)
			}
		}
		for _, msg := range a.Errors {
			fmt.Fprintf(&b, "%s %s error %q\n", rep.Time.Format(time.RFC3339), a.Account, msg)
		}
	}
	if b.Len() == 0 {
		return nil
	}
	name := filepath.Join(e.store.Dir(), "reap.log")
	old, err := e.store.Disk().ReadFile(name)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("reap log: %w", err)
	}
	next := append(old, b.String()...)
	if len(next) > maxReapLog {
		next = next[len(next)-maxReapLog/2:]
		if i := slices.Index(next, '\n'); i >= 0 {
			next = next[i+1:]
		}
	}
	return e.store.Disk().WriteAtomic(name, next, 0o600, false)
}

// ReadReapStatus returns the last sweep of this machine.
func ReadReapStatus(s *lease.Store) (ReapReport, error) {
	var r ReapReport
	raw, err := s.Disk().ReadFile(filepath.Join(s.Dir(), "reap.status"))
	if err != nil {
		return r, err
	}
	return r, json.Unmarshal(raw, &r)
}
