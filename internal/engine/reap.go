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
	Debt    int        `json:"debt,omitempty"` // open leases and deletions that only an alert tells of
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
	seen census

	receipts []lease.Receipt // every open deletion at the start of the sweep, of all accounts
	damaged  bool            // there are receipts that nobody can read
	open     []lease.Receipt // deletions of earlier sweeps that nobody has asked about yet
	queue    []*removal
	leased   []string      // hidden sandboxes of leases that this sweep leaves alone
	patience time.Duration // for an account lock that another process holds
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
				seen: newCensus(), receipts: receipts, damaged: damage != nil,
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
				s.seen.witness(r.Lease, r.RemoteID)
			}
			for at := sweepScan; at != sweepDone; at = at.after(s.out.ListOK, o.Stateless) {
				s.run(ctx, at)
			}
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
		strangers[i].note(actPending, "unknown_account", id, leaseID)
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
		lostTrack.note(actFailed, "unreadable_receipt", "", "")
		strangers = append(strangers, lostTrack)
	}
	out := make([]ReapAccount, len(strangers))
	for i, s := range strangers {
		out[i] = s.out
	}
	return out
}

func (s *sweep) run(ctx context.Context, at sweepStage) {
	switch at {
	case sweepScan:
		s.remote(ctx)
	case sweepRecall:
		s.recall()
	case sweepLocal:
		s.local(ctx)
	case sweepFollow:
		s.follow(ctx)
	case sweepGlance:
		s.arrange()
		s.glance(ctx)
	case sweepSearch:
		s.search(ctx)
	case sweepGlanceAgain:
		s.glance(ctx)
	case sweepAsk, sweepAskAgain:
		s.request(ctx)
	case sweepProve:
		s.prove(ctx)
	}
}

func (s *sweep) note(action reapAction, reason, id, leaseID string) {
	switch action {
	case actKeep:
		s.out.Kept++
	case actDelete:
		s.out.Deleted++
	case actPending:
		s.out.Pending++
	case actFailed:
		s.out.Failed++
	case actAlert:
		s.out.Alerts++
	}
	s.out.Items = append(s.out.Items, ReapItem{Action: string(action), Reason: reason, ID: provider.SafeCode(id), Lease: provider.SafeCode(leaseID)})
}

func (s *sweep) error(err error) { s.out.Errors = append(s.out.Errors, clip(Printable(err.Error()))) }

// remote is pass A: one full scan, then one decision per sandbox. After a broken
// scan there is no decision, because the missing part may hold a duplicate.
func (s *sweep) remote(ctx context.Context) {
	s.out.ListOK = true
	for sb, err := range s.p.List(ctx, s.e.pool) {
		if err != nil {
			s.out.ListOK = false
			s.error(err)
			return
		}
		proven := s.e.prove(s.key, sb.Owner) == nil
		if sb.Phase != provider.PhaseGone {
			s.out.Seen++
		}
		switch {
		case proven:
			s.seen.see(sb)
		case sb.Phase != provider.PhaseGone:
			s.distrust(sb.ID, sb.RawLabels[provider.LabelLease], "unverified", rowUnproven)
		case sb.RawLabels[provider.LabelLease] != "": // provider.Find counts it as a sandbox of the lease too
			s.seen.hint(sb.RawLabels[provider.LabelLease], sb.ID)
		}
	}
	for _, id := range s.seen.order {
		rows := s.seen.signed[id]
		switch s.seen.leases[id] {
		case scanUnique:
			if rows[0].ID == "" { // nobody can ask about it or delete it
				s.distrust("", id, "unverified", rowUnproven)
				continue
			}
			s.seen.owner[rows[0].ID] = id
			s.decide(ctx, rows[0])
		case scanTainted:
			for _, sb := range rows {
				if len(rows) > 1 || sb.Phase != provider.PhaseGone {
					s.distrust(sb.ID, id, "duplicate_lease", copyKnown)
				}
				if sb.Phase == provider.PhaseRemoving && sb.ID != "" { // the alert ends with the row, the sandbox may not
					s.remember(sb)
					s.out.Debt++
				}
			}
		}
	}
}

// distrust raises an alert for a sandbox. The sweep then deletes neither this one nor
// another one of the same lease.
func (s *sweep) distrust(id, leaseID, reason string, ev scanEvent) {
	s.seen.distrust(id, leaseID, ev)
	s.note(actAlert, reason, id, leaseID)
}

// twin asks the lease on this machine, and everything that this sweep has seen.
func (s *sweep) twin(leaseID, id string) bool {
	l, _ := s.e.store.Get(leaseID) // without a lease the carriers still tell
	return s.seen.rival(l, leaseID, id)
}

// copied stops everything around a sandbox whose lease has another one too.
func (s *sweep) copied(id, leaseID string) {
	s.distrust(id, leaseID, "duplicate_lease", copyKnown)
	s.out.Debt++
}

func (s *sweep) idle(l lease.Lease) bool { return time.Since(l.Updated) > s.o.OrphanGrace }

// decide carries out the verdict on a unique row. It takes the lease only when that matters.
func (s *sweep) decide(ctx context.Context, sb provider.Sandbox) {
	id := sb.Owner.Lease
	f := rowFacts{
		copied: s.twin(id, sb.ID) || s.seen.isHinted(id), removing: sb.Phase == provider.PhaseRemoving, unhealthy: sb.Unhealthy,
		expired: time.Now().After(sb.Owner.Expires.Add(s.o.Skew)), stateless: s.o.Stateless,
	}
	action, reason := f.verdict()
	var held *lease.Held
	if action == "" {
		h, ok, err := s.e.store.TryAcquire(id)
		switch {
		case errors.Is(err, lease.ErrNotFound):
			f.view = leaseMissing
		case err != nil:
			f.view = leaseUnreadable
		case !ok:
			f.view = leaseBusy
		default:
			held = h
			f.view, f.phase, f.idle, f.copied = leaseTaken, h.Lease().Phase, s.idle(h.Lease()), s.seen.rival(h.Lease(), id, sb.ID)
		}
		if action, reason = f.verdict(); action == actKeep && f.view == leaseUnreadable {
			s.error(err)
		}
	}
	switch action {
	case actDelete:
		s.drop(ctx, sb, held, reason)
		return // the end of the removal releases the lease
	case actAlert:
		s.copied(sb.ID, id)
	default:
		s.note(action, reason, sb.ID, id)
		if !f.removing {
			s.receipt(sb.ID, id) // preserve the receipt on disk without overriding a keep verdict
		}
	}
	if f.removing { // after the verdict, because a copy has tainted the lease by now
		s.remember(sb)
	}
	s.release(ctx, held)
}

// remember keeps a receipt of a deletion that somebody else began. The cloud may hide
// the sandbox long before it is gone. An open lease with its ID is as good, but not a tainted one.
func (s *sweep) remember(sb provider.Sandbox) {
	id := sb.Owner.Lease
	_, known := s.receipt(sb.ID, id) // one line for one deletion
	l, err := s.e.store.Get(id)
	told := !s.o.Stateless && s.seen.leases[id] != scanTainted && err == nil && !l.Phase.Terminal() && l.RemoteID == sb.ID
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
	r := &removal{ref: provider.Ref{ID: sb.ID}, lease: id, reason: reason, done: actDelete}
	if held != nil {
		if s.o.DryRun || held.Lease().Phase.Terminal() || !s.created(held) {
			s.release(ctx, held)
		} else {
			r.hold(held)
			r.ref.ID = sb.ID // the reply of the create may never have come
		}
	}
	if s.o.DryRun {
		s.note(actWouldDelete, reason, sb.ID, id)
		return
	}
	if old, known := s.receipt(sb.ID, id); known {
		r.slip, r.last = true, old.Asked
		r.ref.DeleteOp = cmp.Or(r.ref.DeleteOp, old.DeleteOp)
	}
	r.enter(delDue)
	s.queue = append(s.queue, r)
}

// created corrects a lease that says that no create has left yet, although its sandbox is
// there. Else it would end as one that never had any.
func (s *sweep) created(held *lease.Held) bool {
	l := held.Lease()
	if l.Phase != lease.Reserved {
		return true
	}
	if err := held.Apply(lease.CreateBegins{Attempt: l.Attempt, Key: l.CreateKey}); err != nil {
		s.error(err)
		return false
	}
	return true
}

// receipt takes the open deletion of a sandbox out of the list, the newest if there are several.
// One of another lease is left there: that lease may have no other memory of the sandbox.
func (s *sweep) receipt(id, leaseID string) (last lease.Receipt, known bool) {
	s.open = slices.DeleteFunc(s.open, func(r lease.Receipt) bool { // the oldest comes first
		mine := r.RemoteID == id && (r.Lease == leaseID || r.Lease == "")
		if mine {
			last, known = r, true
		}
		return mine
	})
	return last, known
}

// follow queues each open deletion that the scan didn't meet. A sandbox that is off
// the list isn't gone before the cloud says so.
func (s *sweep) follow(ctx context.Context) {
	for _, r := range s.open {
		owner, seen := s.seen.owner[r.RemoteID]
		switch {
		case s.o.DryRun:
			short, cancel := context.WithTimeout(ctx, callLimit)
			if obs, err := look(short, s.p, r.Ref()); err != nil || obs.Phase != provider.PhaseGone {
				s.note(actPending, "finish_delete", r.RemoteID, r.Lease)
			}
			cancel()
		case seen && owner != r.Lease:
			s.astray(r.Lease, r.RemoteID, owner)
		default:
			next := &removal{
				ref: provider.Ref{ID: r.RemoteID, DeleteOp: r.DeleteOp}, lease: r.Lease, reason: "finish_delete", done: actDelete,
				slip: true, unlisted: true, brief: r.DeleteOp != "", asked: r.Asked, last: latest(r.Asked, r.Looked),
				frozen: s.seen.isBanned(r.RemoteID) || s.seen.leases[r.Lease] == scanTainted, // the scan has just refused to touch it, or a twin of it
			}
			next.enter(delHidden)
			s.queue = append(s.queue, next)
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
		s.note(actPending, "account_locked", l.RemoteID, l.ID)
	default:
		s.error(err)
	}
}

// judge books the end of one deletion. Only a proof counts as done.
func (s *sweep) judge(ctx context.Context, err error, done reapAction, reason, id, leaseID string) {
	switch {
	case err == nil:
		s.note(done, reason, id, leaseID)
	case errors.Is(err, errRemoving):
		s.note(actPending, reason, id, leaseID)
	case ctx.Err() != nil:
		s.note(actPending, "out_of_time", id, leaseID)
	default:
		s.error(err)
		s.note(actFailed, reason, id, leaseID)
	}
}

// closing is the outcome for a lease that has none yet.
func closing(l lease.Lease, reason string) lease.Work {
	switch {
	case l.Outcome != lease.OutcomeNone:
		return lease.Work{}
	case reason == "expired":
		return lease.Work{Outcome: lease.OutcomeExpired, Detail: "reaped: " + reason}
	case reason == "gone":
		return lease.Work{Outcome: lease.OutcomeLost, Detail: "the sandbox disappeared"}
	case reason == "never_created":
		return lease.Work{Outcome: lease.OutcomeInfraFailed, Detail: reason}
	}
	return lease.Work{Outcome: lease.OutcomeInfraFailed, Detail: "reaped: " + reason}
}

// local is pass B: it looks for the leases that the scan of pass A didn't show. A
// row that is missing there is a reason to ask, and no proof of anything.
func (s *sweep) local(ctx context.Context) {
	leases, err := s.e.store.List()
	if err != nil {
		s.error(err)
	}
	for _, l := range leases {
		if l.Account == s.key && !l.Phase.Terminal() && !s.settles(ctx, l) {
			s.mention(l)
		}
	}
}

// settles takes a lease that no row has shown. It reports whether the queue has it now.
func (s *sweep) settles(ctx context.Context, l lease.Lease) bool {
	if row := s.seen.leases[l.ID]; row == scanUnique || row == scanTainted || s.seen.isBanned(l.RemoteID) {
		return false // a banned sandbox is still there, whatever its labels say
	}
	held, ok, err := s.e.store.TryAcquire(l.ID)
	switch {
	case err != nil:
		s.error(err)
		return false
	case !ok:
		return false
	case s.close(ctx, held):
		return true
	}
	s.release(ctx, held)
	return false
}

// recall mentions what the leases on this machine tell of. A stateless sweep settles none.
func (s *sweep) recall() {
	leases, _ := s.e.store.List() // one that can't be read tells nothing
	for _, l := range leases {
		if l.Account == s.key && !l.Phase.Terminal() {
			s.mention(l)
		}
	}
}

// mention notes the hidden sandbox of a lease that this sweep leaves alone. It may carry the
// labels of a due one, so the sweep has to ask whose it is before the first request.
func (s *sweep) mention(l lease.Lease) {
	if _, listed := s.seen.owner[l.RemoteID]; l.RemoteID != "" && !listed && !s.seen.isBanned(l.RemoteID) {
		s.leased = append(s.leased, l.RemoteID)
	}
}

// close ends a lease that never had a sandbox, and queues one that has. It reports
// whether the queue keeps the lease.
func (s *sweep) close(ctx context.Context, held *lease.Held) bool {
	if l := held.Lease(); l.RemoteID == "" && s.owes(l.ID) && !s.adopt(held) {
		return false // whatever the scan says, it had a sandbox
	}
	l := held.Lease()
	owner, elsewhere := s.seen.owner[l.RemoteID]
	f := localFacts{phase: l.Phase, named: l.RemoteID != "", elsewhere: elsewhere, dry: s.o.DryRun, damaged: s.damaged}
	if f.young = !time.Now().After(l.Expires.Add(s.o.Skew)); l.Phase == lease.Reserved {
		f.young = time.Since(l.Updated) < s.o.CreateGrace
	}
	switch f.verdict() {
	case localAstray:
		s.receipt(l.RemoteID, l.ID) // the same debt, which needs no second line
		s.astray(l.ID, l.RemoteID, owner)
	case localAbandon:
		if open, err := s.e.store.Owes(l.ID); open || err != nil {
			return false // the disk has the last word: a receipt means that it had a sandbox
		}
		s.judge(ctx, held.Apply(lease.NothingCreated{Work: closing(l, "never_created")}), actClose, "never_created", l.RemoteID, l.ID)
	case localQueue:
		r := &removal{lease: l.ID, reason: "finish_delete", done: actDelete, unlisted: true}
		r.hold(held)
		if old, known := s.receipt(l.RemoteID, l.ID); known {
			r.slip = true
			r.ref.DeleteOp = cmp.Or(r.ref.DeleteOp, old.DeleteOp)
		}
		r.enter(delHidden)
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
	if err := held.Apply(lease.RemoteNamed{ID: id}); err != nil {
		s.error(err)
		return false
	}
	return true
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
			if it.Action != string(actKeep) {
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
