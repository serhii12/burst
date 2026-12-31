package lease

import (
	"errors"
	"fmt"
	"strings"
	"testing"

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

// TestNoCallbackBreaksALease: a change that goes along with a phase or a fact can't
// reach what belongs to the machine.
func TestNoCallbackBreaksALease(t *testing.T) {
	s := openMem(t)
	h := reserve(t, s)
	evil := func(l *Lease) { l.Phase, l.Cleanup, l.Detail = Deleted, CleanupRemoving, "x" }
	if err := h.Advance(Creating, evil); err != nil || h.Lease().Phase != Creating || h.Lease().Cleanup != CleanupPending || h.Lease().Detail != "x" {
		t.Errorf("%+v %v", h.Lease(), err)
	}
	if err := h.Note(true, func(l *Lease) { evil(l); l.RemoteID, l.Evidence = "vm", EvidenceProvider }); err != nil || h.Lease().Phase != Creating || h.Lease().Cleanup != CleanupPending || h.Lease().Evidence != "" {
		t.Errorf("%+v %v", h.Lease(), err)
	}
	before := h.Lease()
	for name, err := range map[string]error{
		"abandoned with a sandbox":  h.Advance(Abandoned, nil),
		"a deletion of nobody":      h.Note(true, func(l *Lease) { l.DeleteOp = "op" }),
		"a verdict without a patch": h.Advance(Deleting, func(l *Lease) { l.Verdict = "clean" }),
	} {
		if got, _ := s.Get(before.ID); !errors.Is(err, ErrTransition) || h.Lease().Phase != Creating || fmt.Sprint(got) != fmt.Sprint(before) {
			t.Errorf("%s: %+v %v", name, h.Lease(), err)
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

// TestLeasesOfAnOlderVersion loads files from the disk. What an older version wrote in trouble
// is repaired, and what nobody ever wrote is damage.
func TestLeasesOfAnOlderVersion(t *testing.T) {
	const tail = `"pool":"p0123456789abcdef","account":{"provider":"fake","account_id":"a"},"profile":"one","attempt":1,"created":"2026-01-02T03:04:05Z","updated":"2026-01-02T03:04:05Z","expires":"2026-01-02T04:04:05Z","log_offset":0`
	for name, tt := range map[string]struct {
		fields  string
		phase   Phase // empty for damage
		cleanup Cleanup
		outcome Outcome
	}{
		"a running job":                          {`"phase":"running","cleanup":"pending","remote_id":"vm","outcome":""`, Running, CleanupPending, OutcomeNone},
		"the end":                                {`"phase":"deleted","cleanup":"confirmed","evidence":"op_completed","remote_id":"vm","delete_op":"op","outcome":"ok"`, Deleted, CleanupConfirmed, OutcomeOK},
		"the end, without a word why":            {`"phase":"deleted","cleanup":"confirmed","outcome":"ok"`, Deleted, CleanupConfirmed, OutcomeOK},
		"the disk refused the begin of a delete": {`"phase":"running","cleanup":"removing","remote_id":"vm","delete_op":"op","outcome":""`, Deleting, CleanupRemoving, OutcomeNone},
		"such a delete is blocked":               {`"phase":"collecting","cleanup":"blocked","remote_id":"vm","delete_op":"op","outcome":"ok"`, Deleting, CleanupBlocked, OutcomeOK},
		"a delete by others that didn't go on":   {`"phase":"running","cleanup":"blocked","remote_id":"vm","outcome":""`, Running, CleanupPending, OutcomeNone},
		"a review that was killed":               {`"phase":"deleted","cleanup":"confirmed","evidence":"op_completed","remote_id":"vm","outcome":"ok","patch_sha":"s","unreviewed":true`, Deleted, CleanupConfirmed, OutcomePatchRejected},
		"a phase of the future":                  {`"phase":"paused","cleanup":"pending","remote_id":"vm","outcome":""`, "", "", ""},
		"abandoned with a sandbox":               {`"phase":"abandoned","cleanup":"confirmed","remote_id":"vm","outcome":""`, "", "", ""},
		"deleted and pending":                    {`"phase":"deleted","cleanup":"pending","remote_id":"vm","outcome":""`, "", "", ""},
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
		if err != nil || l.Phase != tt.phase || l.Cleanup != tt.cleanup || l.Outcome != tt.outcome || l.Validate() != nil {
			t.Errorf("%s: %+v %v", name, l, err)
		}
	}
}
