package lease

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

// at returns a lease as a run leaves it in a phase.
func at(p Phase) Lease {
	l := newLease("l1")
	l.Version, l.Phase, l.Cleanup = 1, p, CleanupPending
	switch p {
	case Reserved:
		l.Cleanup = CleanupNone
	case Deleted:
		l.RemoteID, l.Cleanup, l.Evidence = "vm", CleanupConfirmed, EvidenceProvider
	case Abandoned:
		l.Cleanup, l.Evidence = CleanupConfirmed, EvidenceNeverExists
	default:
		l.RemoteID = "vm"
	}
	return l
}

// TestEachEventKnowsItsPhases lists all phases that take an event, and where it leads.
func TestEachEventKnowsItsPhases(t *testing.T) {
	bad := Work{Outcome: OutcomeInfraFailed, Detail: "x"}
	stay := func(ps ...Phase) map[Phase]Phase {
		out := map[Phase]Phase{}
		for _, p := range ps {
			out[p] = p
		}
		return out
	}
	for name, tt := range map[string]struct {
		ev   Event
		want map[Phase]Phase
	}{
		"create begins":          {CreateBegins{Attempt: 1, Key: "k"}, map[Phase]Phase{Reserved: Creating}},
		"remote named":           {RemoteNamed{ID: "vm"}, stay(Creating, Ready, Running, Collecting, Deleting)},
		"another remote":         {RemoteNamed{ID: "vm-2"}, nil},
		"create runs":            {RemoteNamed{ID: "vm", CreateOp: "op"}, stay(Creating)},
		"boot ends":              {BootEnds{WorkDir: "/w"}, map[Phase]Phase{Creating: Ready}},
		"job begins":             {JobBegins{MaxLog: 1}, map[Phase]Phase{Ready: Running}},
		"start confirmed":        {StartConfirmed{}, stay(Running)},
		"job ends":               {JobEnds{Work: bad}, map[Phase]Phase{Running: Collecting}},
		"job ends, nobody knows": {JobEnds{}, nil},
		"patch received":         {PatchReceived{SHA256: "s"}, stay(Collecting)},
		"outcome known":          {OutcomeKnown{Work: bad}, stay(Reserved, Creating, Ready, Running, Collecting, Deleting, Deleted, Abandoned)},
		"review without a patch": {ReviewEnds{Verdict: "clean", Outcome: OutcomeOK}, nil},
		"deletion begins":        {DeletionBegins{Work: bad}, map[Phase]Phase{Creating: Deleting, Ready: Deleting, Running: Deleting, Collecting: Deleting, Deleting: Deleting}},
		"deletion runs":          {DeletionRuns{Op: "op"}, stay(Deleting)},
		"deletion blocked":       {DeletionBlocked{Detail: "no"}, stay(Deleting)},
		"deletion proven":        {DeletionProven{Evidence: EvidenceOperation}, map[Phase]Phase{Deleting: Deleted}},
		"deletion without proof": {DeletionProven{}, nil},
		"deletion, wrong proof":  {DeletionProven{Evidence: EvidenceNeverExists}, nil},
		"nothing created":        {NothingCreated{Work: bad}, map[Phase]Phase{Reserved: Abandoned}}, // the others have a sandbox
	} {
		for _, p := range []Phase{Reserved, Creating, Ready, Running, Collecting, Deleting, Deleted, Abandoned} {
			before := at(p)
			after, err := Step(before, tt.ev)
			to, legal := tt.want[p]
			switch {
			case !legal && (!errors.Is(err, ErrTransition) || fmt.Sprint(after) != fmt.Sprint(before)):
				t.Errorf("%s in %s: %s %v", name, p, after.Phase, err)
			case legal && (err != nil || after.Phase != to || after.Validate() != nil):
				t.Errorf("%s in %s: %s %v, want %s", name, p, after.Phase, err, to)
			}
		}
	}
}

func TestEventsKeepTheStoryTogether(t *testing.T) {
	l := at(Reserved)
	exit := 3
	step := func(ev Event) {
		t.Helper()
		var err error
		if l, err = Step(l, ev); err != nil {
			t.Fatal(err)
		}
	}
	step(CreateBegins{Attempt: 2, Key: "k"})
	step(RemoteNamed{CreateOp: "c1"})
	step(RemoteNamed{ID: "vm"})
	if l.Attempt != 2 || l.CreateKey != "k" || l.RemoteID != "vm" || l.CreateOp != "c1" || l.Cleanup != CleanupPending {
		t.Errorf("%+v", l)
	}
	step(BootEnds{WorkDir: "/w"})
	if l.CreateOp != "" || l.WorkDir != "/w" {
		t.Errorf("%+v", l)
	}
	step(JobBegins{MaxLog: 9})
	step(JobEnds{Work: Work{Outcome: OutcomeJobFailed, Exit: &exit, Detail: "exit 3"}})
	step(PatchReceived{SHA256: "s1", Bytes: 1})
	if l.Unreviewed || l.Outcome != OutcomeJobFailed {
		t.Errorf("no review can turn a failed job to ok: %+v", l)
	}
	step(ReviewEnds{Verdict: "clean", Outcome: OutcomeJobFailed, Detail: "exit 3"})
	step(PatchReceived{SHA256: "s1", Bytes: 1})
	if l.Verdict != "clean" {
		t.Error("the same patch lost its verdict")
	}
	step(PatchReceived{SHA256: "s2", Bytes: 2})
	if l.Verdict != "" {
		t.Error("another patch has the verdict of the first one")
	}
	step(DeletionBegins{}) // it has nothing to add
	step(DeletionRuns{Op: "d1"})
	if l.Outcome != OutcomeJobFailed || l.Exit != &exit || l.DeleteOp != "d1" || l.Cleanup != CleanupRemoving {
		t.Errorf("%+v", l)
	}
	step(DeletionBlocked{Detail: "stuck"})
	if l.DeleteOp != "d1" || l.Cleanup != CleanupBlocked || l.Detail != "stuck" {
		t.Errorf("%+v", l)
	}
	step(DeletionBlocked{Forget: true})
	if l.DeleteOp != "" || l.Detail != "stuck" {
		t.Errorf("%+v", l)
	}
	step(DeletionProven{Evidence: EvidenceNotFound})
	if l.Evidence != EvidenceNotFound || l.Cleanup != CleanupConfirmed || l.Outcome != OutcomeJobFailed {
		t.Errorf("%+v", l)
	}
	if _, err := Step(l, OutcomeKnown{Work: Work{Outcome: OutcomeOK}}); !errors.Is(err, ErrTransition) {
		t.Errorf("a final outcome changed: %v", err)
	}
}

// TestNoLeaseIsInAnImpossibleState puts single fields where no event can put them.
func TestNoLeaseIsInAnImpossibleState(t *testing.T) {
	for name, tt := range map[string]struct {
		from   Phase
		change func(*Lease)
	}{
		"a phase that nobody knows":         {Running, func(l *Lease) { l.Phase = "bogus" }},
		"no phase":                          {Running, func(l *Lease) { l.Phase = "" }},
		"a reserved one with a sandbox":     {Reserved, func(l *Lease) { l.RemoteID = "vm" }},
		"a reserved one to clean up":        {Reserved, func(l *Lease) { l.Cleanup = CleanupPending }},
		"a ready one without a sandbox":     {Ready, func(l *Lease) { l.RemoteID = "" }},
		"a running one that is removed":     {Running, func(l *Lease) { l.Cleanup = CleanupRemoving }},
		"a running one that is blocked":     {Running, func(l *Lease) { l.Cleanup = CleanupBlocked }},
		"a running one with a deletion":     {Running, func(l *Lease) { l.DeleteOp = "op" }},
		"a running one with a create":       {Running, func(l *Lease) { l.CreateOp = "op" }},
		"a running one with evidence":       {Running, func(l *Lease) { l.Evidence = EvidenceProvider }},
		"a deleting one that is confirmed":  {Deleting, func(l *Lease) { l.Cleanup = CleanupConfirmed }},
		"a deleted one that is pending":     {Deleted, func(l *Lease) { l.Cleanup = CleanupPending }},
		"a deleted one that never was":      {Deleted, func(l *Lease) { l.Evidence = EvidenceNeverExists }},
		"an abandoned one with a sandbox":   {Abandoned, func(l *Lease) { l.RemoteID = "vm" }},
		"an abandoned one that was deleted": {Abandoned, func(l *Lease) { l.Evidence = EvidenceProvider }},
		"a ready one with a start":          {Ready, func(l *Lease) { l.StartAck = true }},
		"a creating one with a deadline":    {Creating, func(l *Lease) { l.RunUntil = time.Now() }},
		"a time limit below zero":           {Running, func(l *Lease) { l.TimeoutNS = -1 }},
		"a posture that nobody knows":       {Running, func(l *Lease) { l.Posture = 9 }},
		"a size that nobody knows":          {Running, func(l *Lease) { l.Size = 9 }},
		"a deleting one of nobody":          {Deleting, func(l *Lease) { l.RemoteID = "" }},
		"a deleted one of nobody":           {Deleted, func(l *Lease) { l.RemoteID = "" }},
		"a deleted one without a proof":     {Deleted, func(l *Lease) { l.Evidence = "" }},
		"a proof that nobody knows":         {Deleted, func(l *Lease) { l.Evidence = "trust_me" }},
		"a patch that is ok unseen":         {Deleted, func(l *Lease) { l.PatchSHA, l.Outcome = "s", OutcomeOK }},
		"a verdict without a patch":         {Deleted, func(l *Lease) { l.Verdict = "clean" }},
		"a broken review without a patch":   {Deleted, func(l *Lease) { l.Unreviewed, l.Outcome = true, OutcomePatchRejected }},
		"a broken review that is ok":        {Deleted, func(l *Lease) { l.Unreviewed, l.PatchSHA, l.Outcome = true, "s", OutcomeOK }},
		"a broken review with a verdict": {Deleted, func(l *Lease) {
			l.Unreviewed, l.PatchSHA, l.Outcome, l.Verdict = true, "s", OutcomePatchRejected, "clean"
		}},
	} {
		l := at(tt.from)
		if err := l.Validate(); err != nil {
			t.Fatalf("%s: %v", tt.from, err)
		}
		if tt.change(&l); !errors.Is(l.Validate(), ErrTransition) {
			t.Errorf("%s: %v", name, l.Validate())
		}
	}
}

// TestOnlyEventsMoveALease: a lease in use offers no free callback, neither for a phase nor for a
// note. It could write a proof, a verdict or an outcome that no event stands for.
func TestOnlyEventsMoveALease(t *testing.T) {
	held := reflect.TypeFor[*Held]()
	if held.Implements(reflect.TypeFor[interface {
		Advance(Phase, func(*Lease)) error
	}]()) {
		t.Error("a phase takes a callback")
	}
	if held.Implements(reflect.TypeFor[interface {
		Note(bool, func(*Lease)) error
	}]()) {
		t.Error("a note takes a callback")
	}
}

// TestAFactMovesNothing notes each fact in each phase. Everything else in the lease must stay, and
// the disk must hold the same.
func TestAFactMovesNothing(t *testing.T) {
	exit := 0
	good := Work{Outcome: OutcomeOK, Exit: &exit}
	s := openMem(t)
	h := reserve(t, s)
	for _, ev := range []Event{
		CreateBegins{Attempt: 2, Key: "k"}, RemoteNamed{ID: "vm", CreateOp: "c1"}, BootEnds{WorkDir: "/w"}, JobBegins{MaxLog: 9}, JobEnds{Work: good},
		PatchReceived{SHA256: "s", Bytes: 1, Work: good}, DeletionBegins{}, DeletionRuns{Op: "d1"}, DeletionProven{Evidence: EvidenceOperation},
	} {
		if err := h.Apply(ev); err != nil {
			t.Fatal(err)
		}
		for name, tt := range map[string]struct {
			note func() error
			undo func(l *Lease, before Lease)
		}{
			"probed":   {func() error { return h.Probed("/x", "u") }, func(l *Lease, b Lease) { l.WorkDir, l.GuestUser = b.WorkDir, b.GuestUser }},
			"logged":   {func() error { return h.Logged(7) }, func(l *Lease, b Lease) { l.LogOffset = b.LogOffset }},
			"left out": {func() error { return h.LeftOut([]string{"p"}) }, func(l *Lease, b Lease) { l.Skipped = b.Skipped }},
			"reported": {h.Reported, func(l *Lease, b Lease) { l.Report = b.Report }},
		} {
			before := h.Lease()
			if err := tt.note(); err != nil {
				t.Fatalf("%s in %s: %v", name, before.Phase, err)
			}
			after, stored := h.Lease(), Lease{}
			if got, err := s.Get(before.ID); err != nil || got.LogOffset != after.LogOffset || got.WorkDir != after.WorkDir || got.Report != after.Report || len(got.Skipped) != len(after.Skipped) {
				t.Errorf("%s in %s: the disk has %+v %v", name, before.Phase, got, err)
			} else {
				stored = got
			}
			for _, l := range []*Lease{&after, &stored} {
				tt.undo(l, before)
				l.Updated, l.Exit = before.Updated, before.Exit
				if fmt.Sprint(*l) != fmt.Sprint(before) {
					t.Errorf("%s in %s changed more: %+v, before %+v", name, before.Phase, *l, before)
				}
			}
		}
	}
}

// TestADiskErrorTakesOnlyThePhaseBack: the step that a phase announces must not happen
// then. But a fact that is known stays known.
func TestADiskErrorTakesOnlyThePhaseBack(t *testing.T) {
	s, full := openMem(t), errors.New("disk full")
	h := reserve(t, s)
	id := h.Lease().ID
	if err := h.Apply(CreateBegins{Attempt: 1}); err != nil {
		t.Fatal(err)
	}
	s.disk.Spoil(s.Path(id), full)
	if err := h.Apply(RemoteNamed{ID: "vm"}); !errors.Is(err, full) || h.Lease().RemoteID != "vm" {
		t.Errorf("the sandbox is forgotten: %+v %v", h.Lease(), err)
	}
	if err := h.Apply(DeletionBegins{Work: Work{Outcome: OutcomeLost}}); !errors.Is(err, full) || h.Lease().Phase != Creating || h.Lease().Outcome != OutcomeNone {
		t.Errorf("%+v %v", h.Lease(), err)
	}
	if err := h.Apply(DeletionRuns{Op: "op"}); !errors.Is(err, ErrTransition) || h.Lease().DeleteOp != "" {
		t.Errorf("a deletion runs that never began: %+v %v", h.Lease(), err)
	}
	s.disk.Spoil(s.Path(id), nil)
	if err := h.Apply(DeletionBegins{}); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Get(id); err != nil || got.RemoteID != "vm" || got.Phase != Deleting {
		t.Errorf("%+v %v", got, err)
	}
}

// TestNoPatchComesBeforeItsCollection: each phase before the collection, and a lease that never had
// a sandbox, has nothing that a patch or its review could leave behind.
func TestNoPatchComesBeforeItsCollection(t *testing.T) {
	for _, p := range []Phase{Reserved, Creating, Ready, Running, Collecting, Deleting, Deleted, Abandoned} {
		may := p == Collecting || p == Deleting || p == Deleted
		for name, change := range map[string]func(*Lease){
			"a patch":         func(l *Lease) { l.PatchSHA, l.PatchBytes = "s", 1 },
			"a verdict":       func(l *Lease) { l.PatchSHA, l.Verdict, l.Outcome = "s", "clean", OutcomeOK },
			"a broken review": func(l *Lease) { l.PatchSHA, l.Unreviewed, l.Outcome = "s", true, OutcomePatchRejected },
		} {
			l := at(p)
			if change(&l); (l.Validate() == nil) != may || !may && !errors.Is(l.Validate(), ErrTransition) {
				t.Errorf("%s in %s: %v", name, p, l.Validate())
			}
		}
	}
}

// TestAPatchWaitsForItsReview: good work isn't ok while its patch has no verdict. A failure that
// comes in between is no such wait, so no later review may hide it.
func TestAPatchWaitsForItsReview(t *testing.T) {
	good := Work{Outcome: OutcomeOK}
	step := func(l Lease, ev Event) Lease {
		t.Helper()
		l, err := Step(l, ev)
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	l := step(at(Collecting), PatchReceived{SHA256: "s1", Work: good})
	if l.Outcome != OutcomePatchRejected || !l.Unreviewed || l.Work().Outcome != OutcomePatchRejected || !l.Work().Unreviewed {
		t.Errorf("%+v", l)
	}
	if _, err := Step(l, DeletionBegins{Work: good}); !errors.Is(err, ErrTransition) {
		t.Errorf("a deletion makes it ok: %v", err)
	}
	if d := step(l, DeletionBegins{Work: l.Work()}); !d.Unreviewed {
		t.Errorf("a deletion ends the wait: %+v", d)
	}
	for _, o := range []Outcome{OutcomeInfraFailed, OutcomePatchRejected} {
		if f := step(l, OutcomeKnown{Work: Work{Outcome: o, Detail: "x"}}); f.Unreviewed || f.Outcome != o || f.Detail != "x" {
			t.Errorf("%s: %+v", o, f)
		}
	}
	l = step(l, ReviewEnds{Verdict: "clean", Outcome: OutcomeOK})
	if again := step(l, PatchReceived{SHA256: "s1", Work: l.Work()}); again.Outcome != OutcomeOK || again.Verdict != "clean" {
		t.Errorf("the same patch once more: %+v", again)
	}
	if other := step(l, PatchReceived{SHA256: "s2", Work: l.Work()}); other.Outcome != OutcomePatchRejected || !other.Unreviewed || other.Verdict != "" {
		t.Errorf("another patch: %+v", other)
	}
}

// TestLeasesOfAnOlderVersion loads files from the disk. What an older version wrote in trouble
// is repaired, and what nobody ever wrote is damage.
func TestLeasesOfAnOlderVersion(t *testing.T) {
	const tail = `"pool":"p0123456789abcdef","account":{"provider":"fake","account_id":"a"},"profile":"one","attempt":1,"created":"2026-01-02T03:04:05Z","updated":"2026-01-02T03:04:05Z","expires":"2026-01-02T04:04:05Z","log_offset":0`
	for name, tt := range map[string]struct {
		fields  string
		phase   Phase // empty for damage
		cleanup Cleanup
		outcome Outcome
		gap     bool // it loads, but no event may leave such a state behind
	}{
		"a running job":                          {`"phase":"running","cleanup":"pending","remote_id":"vm","outcome":""`, Running, CleanupPending, OutcomeNone, false},
		"a job of an agent":                      {`"phase":"running","cleanup":"pending","remote_id":"vm","outcome":"","posture":"agent_proxy","size":2,"timeout_ns":60000000000,"run_until":"2026-01-02T03:34:05Z","start_ack":true`, Running, CleanupPending, OutcomeNone, false},
		"a posture of the future":                {`"phase":"running","cleanup":"pending","remote_id":"vm","outcome":"","posture":"agent_root"`, "", "", "", false},
		"the end":                                {`"phase":"deleted","cleanup":"confirmed","evidence":"op_completed","remote_id":"vm","delete_op":"op","outcome":"ok"`, Deleted, CleanupConfirmed, OutcomeOK, false},
		"the end, without a word why":            {`"phase":"deleted","cleanup":"confirmed","outcome":"ok"`, Deleted, CleanupConfirmed, OutcomeOK, true},
		"the disk refused the begin of a delete": {`"phase":"running","cleanup":"removing","remote_id":"vm","delete_op":"op","outcome":""`, Deleting, CleanupRemoving, OutcomeNone, false},
		"such a delete is blocked":               {`"phase":"collecting","cleanup":"blocked","remote_id":"vm","delete_op":"op","outcome":"ok"`, Deleting, CleanupBlocked, OutcomeOK, false},
		"a delete by others that didn't go on":   {`"phase":"running","cleanup":"blocked","remote_id":"vm","outcome":""`, Running, CleanupPending, OutcomeNone, false},
		"a review that was killed":               {`"phase":"deleted","cleanup":"confirmed","evidence":"op_completed","remote_id":"vm","outcome":"ok","patch_sha":"s","unreviewed":true`, Deleted, CleanupConfirmed, OutcomePatchRejected, false},
		"a patch that nobody reviewed":           {`"phase":"deleted","cleanup":"confirmed","evidence":"op_completed","remote_id":"vm","outcome":"ok","patch_sha":"s"`, Deleted, CleanupConfirmed, OutcomePatchRejected, false},
		"a crash before the review":              {`"phase":"collecting","cleanup":"pending","remote_id":"vm","outcome":"ok","patch_sha":"s"`, Collecting, CleanupPending, OutcomePatchRejected, false},
		"a patch with its verdict":               {`"phase":"deleted","cleanup":"confirmed","evidence":"op_completed","remote_id":"vm","outcome":"ok","patch_sha":"s","verdict":"clean"`, Deleted, CleanupConfirmed, OutcomeOK, false},
		"an end that names no sandbox":           {`"phase":"deleted","cleanup":"confirmed","evidence":"not_found_verified","outcome":"lost"`, Deleted, CleanupConfirmed, OutcomeLost, true},
		"a deletion that names no sandbox":       {`"phase":"deleting","cleanup":"pending","outcome":"lost"`, Deleting, CleanupPending, OutcomeLost, true},
		"a proof that nobody knows":              {`"phase":"deleted","cleanup":"confirmed","evidence":"trust_me","remote_id":"vm","outcome":"ok"`, "", "", "", false},
		"a patch of a job that still runs":       {`"phase":"running","cleanup":"pending","remote_id":"vm","outcome":"","patch_sha":"s"`, "", "", "", false},
		"a phase of the future":                  {`"phase":"paused","cleanup":"pending","remote_id":"vm","outcome":""`, "", "", "", false},
		"abandoned with a sandbox":               {`"phase":"abandoned","cleanup":"confirmed","remote_id":"vm","outcome":""`, "", "", "", false},
		"deleted and pending":                    {`"phase":"deleted","cleanup":"pending","remote_id":"vm","outcome":""`, "", "", "", false},
	} {
		s, id := open(t), provider.NewLeaseID()
		if err := errors.Join(s.disk.AddDir(s.Path(id)), s.disk.WriteAtomic(s.Path(id, "lease.json"), []byte(`{"version":1,"id":"`+id+`",`+tail+`,`+tt.fields+`}`), 0o600, false)); err != nil {
			t.Fatal(err)
		}
		l, err := s.Get(id)
		if tt.phase == "" {
			if err == nil || !strings.Contains(err.Error(), "damaged") {
				t.Errorf("%s: %+v %v", name, l, err)
			}
			continue
		}
		if agent := name == "a job of an agent"; agent != (l.Posture == provider.PostureAgentProxy) || agent != l.StartAck || agent == l.RunUntil.IsZero() || agent != (l.Size == provider.SizeMedium) {
			t.Errorf("%s: %+v", name, l)
		}
		if err != nil || l.Phase != tt.phase || l.Cleanup != tt.cleanup || l.Outcome != tt.outcome || (l.Validate() != nil) != tt.gap {
			t.Errorf("%s: %+v %v", name, l, err)
		}
		if _, err := Step(l, OutcomeKnown{}); tt.gap && !errors.Is(err, ErrTransition) {
			t.Errorf("%s goes on as it is: %v", name, err)
		}
		if named, err := Step(l, RemoteNamed{ID: "vm"}); tt.gap && l.Phase == Deleting && (err != nil || named.Validate() != nil) {
			t.Errorf("%s can't learn its sandbox: %v", name, err)
		}
	}
}
