package engine

import (
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func TestASweepHasOneOrder(t *testing.T) {
	const rest = " follow glance ask search glance ask prove"
	names := map[sweepStage]string{
		sweepScan: "scan", sweepRecall: "recall", sweepLocal: "local", sweepFollow: "follow", sweepGlance: "glance", sweepAsk: "ask",
		sweepSearch: "search", sweepGlanceAgain: "glance", sweepAskAgain: "ask", sweepProve: "prove",
	}
	for _, tt := range []struct {
		complete, stateless bool
		want                string
	}{{true, false, "scan local" + rest}, {true, true, "scan recall" + rest}, {false, false, "scan" + rest}, {false, true, "scan" + rest}} {
		got, steps := "scan", 0
		for at := sweepScan.after(tt.complete, tt.stateless); at != sweepDone && steps < 20; at = at.after(tt.complete, tt.stateless) {
			got, steps = got+" "+names[at], steps+1
		}
		if got != tt.want {
			t.Errorf("complete %v, stateless %v: %s", tt.complete, tt.stateless, got)
		}
	}
}

func TestATaintedLeaseStaysTainted(t *testing.T) {
	for s := scanAbsent; s <= scanTainted; s++ {
		for ev := rowProven; ev <= copyKnown; ev++ {
			want := scanTainted
			if s == scanAbsent && ev == rowProven {
				want = scanUnique
			} else if s == scanAbsent && ev == rowEnded {
				want = scanEnded
			}
			if got := s.after(ev); got != want {
				t.Errorf("state %d, event %d: %d, want %d", s, ev, got, want)
			}
		}
	}
}

func TestTheVerdictOnARow(t *testing.T) {
	type facts = rowFacts
	for name, tt := range map[string]struct {
		f    facts
		want string
	}{
		"a copy beats everything":       {facts{copied: true, removing: true, unhealthy: true, expired: true, stateless: true}, "alert duplicate_lease"},
		"removing":                      {facts{removing: true, unhealthy: true, expired: true}, "pending removing"},
		"unhealthy needs no lease":      {facts{unhealthy: true}, "delete unhealthy"},
		"stateless":                     {facts{stateless: true}, "keep active_foreign"},
		"stateless and expired":         {facts{stateless: true, expired: true}, "delete expired"},
		"the lease decides":             {facts{}, " "},
		"the lease decides, if expired": {facts{expired: true}, " "},
		"another host":                  {facts{view: leaseMissing}, "keep other_host"},
		"another host, expired":         {facts{view: leaseMissing, expired: true}, "delete expired"},
		"unreadable":                    {facts{view: leaseUnreadable}, "keep unreadable_lease"},
		"unreadable, expired":           {facts{view: leaseUnreadable, expired: true}, "delete expired"},
		"busy":                          {facts{view: leaseBusy}, "keep live_holder"},
		"busy, expired":                 {facts{view: leaseBusy, expired: true}, "delete expired"},
		"ours, expired":                 {facts{view: leaseTaken, phase: lease.Running, expired: true}, "delete expired"},
		"ours, fresh":                   {facts{view: leaseTaken, phase: lease.Running}, "keep collect_grace"},
		"ours, idle":                    {facts{view: leaseTaken, phase: lease.Collecting, idle: true}, "delete orphaned"},
		"ours, reserved":                {facts{view: leaseTaken, phase: lease.Reserved}, "delete abandoned_create"},
		"ours, creating":                {facts{view: leaseTaken, phase: lease.Creating}, "delete abandoned_create"},
		"ours, deleting":                {facts{view: leaseTaken, phase: lease.Deleting}, "delete finish_delete"},
		"ours, deleted":                 {facts{view: leaseTaken, phase: lease.Deleted, idle: true}, "delete finish_delete"},
		"ours, but a copy by its lease": {facts{view: leaseTaken, phase: lease.Running, expired: true, copied: true}, "alert duplicate_lease"},
	} {
		if action, reason := tt.f.verdict(); string(action)+" "+reason != tt.want {
			t.Errorf("%s: %s %s, want %s", name, action, reason, tt.want)
		}
	}
}

func TestTheVerdictOnAnUnlistedLease(t *testing.T) {
	type facts = localFacts
	for name, tt := range map[string]struct {
		f    facts
		want localVerdict
	}{
		"deleted":                    {facts{phase: lease.Deleted, named: true, elsewhere: true}, localSkip},
		"running":                    {facts{phase: lease.Running, named: true}, localQueue},
		"running, a dry run":         {facts{phase: lease.Running, named: true, dry: true}, localSkip},
		"running, damaged receipt":   {facts{phase: lease.Running, named: true, damaged: true}, localQueue},
		"another lease has it":       {facts{phase: lease.Running, named: true, elsewhere: true, dry: true}, localAstray},
		"creating with a name":       {facts{phase: lease.Creating, named: true, young: true}, localQueue},
		"creating, too early":        {facts{phase: lease.Creating, young: true}, localSkip},
		"creating, too late":         {facts{phase: lease.Creating}, localAbandon},
		"creating, damaged receipt":  {facts{phase: lease.Creating, damaged: true}, localSkip},
		"creating, a dry run":        {facts{phase: lease.Creating, dry: true}, localSkip},
		"reserved, too early":        {facts{phase: lease.Reserved, young: true}, localSkip},
		"reserved, too late":         {facts{phase: lease.Reserved}, localAbandon},
		"deleting, nobody knows who": {facts{phase: lease.Deleting}, localQueue},
	} {
		if got := tt.f.verdict(); got != tt.want {
			t.Errorf("%s: %d, want %d", name, got, tt.want)
		}
	}
}

// TestTheNewestReceiptCounts: an older version could leave two for one sandbox. They are one
// debt, and an operation that the newer one doesn't name was given up.
func TestTheNewestReceiptCounts(t *testing.T) {
	other := lease.Receipt{RemoteID: "vm", Lease: "l2", DeleteOp: "op2"}
	s := &sweep{open: []lease.Receipt{{RemoteID: "vm", DeleteOp: "op1"}, other, {RemoteID: "vm", Lease: "l1"}, {RemoteID: "vm-2", Lease: "l1"}}}
	if r, known := s.receipt("vm", "l1"); !known || r.Lease != "l1" || r.DeleteOp != "" || len(s.open) != 2 || s.open[0] != other {
		t.Errorf("%+v, left %+v", r, s.open)
	}
	if r, known := s.receipt("vm", "l1"); known {
		t.Errorf("%+v", r)
	}
}

// TestAForgedTwinTaintsBoth: one row has the proof, another one only names the same lease. The
// proof may be the copied one, so nobody can say which sandbox is ours.
func TestAForgedTwinTaintsBoth(t *testing.T) {
	for _, id := range []string{"aaa", "zzz"} { // listed before and after the proven one
		for _, stateless := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/stateless=%v", id, stateless), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := newFoggy()
					l := newLab(t, profile("one", f))
					dead := l.halt(lease.Running)
					f.Add(provider.Sandbox{ID: id, Phase: provider.PhaseReady, RawLabels: map[string]string{provider.LabelPool: l.pool, provider.LabelLease: dead.ID}})
					time.Sleep(48 * time.Minute)
					for range 2 {
						rep := l.sweep(f, stateless)
						if len(f.asks) != 0 || rep.ExitCode() == ExitOK || l.only().Phase != lease.Running || !slices.Equal(reasons(rep), []string{"alert:duplicate_lease", "alert:unverified"}) {
							t.Errorf("exit %d, requests %v, lease %s, %+v", rep.ExitCode(), f.asks, l.only().Phase, rep.Accounts)
						}
					}
					f.Vanish(id)
					if rep := l.sweep(f, stateless); rep.ExitCode() != ExitOK || len(f.IDs()) != 0 {
						t.Errorf("alone again: exit %d, left %v, %+v", rep.ExitCode(), f.IDs(), rep.Accounts)
					}
				})
			})
		}
	}
}

// TestAReservedLeaseWithASandboxHadOne: the disk lost the note that a create had left. The scan
// shows its sandbox, so the lease must not end as one that never had any.
func TestAReservedLeaseWithASandboxHadOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFoggy()
		l := newLab(t, profile("one", f))
		dead := l.halt(lease.Reserved)
		owner, err := providertest.TestKeyring(t).Sign(provider.Owner{Provider: f.Key.Provider, AccountID: f.Key.AccountID, Pool: l.pool, Lease: dead.ID, Expires: dead.Expires})
		if err != nil {
			t.Fatal(err)
		}
		f.Add(provider.Sandbox{ID: "vm", Phase: provider.PhaseReady, RawLabels: owner.Labels(), Owner: owner})
		if rep := l.sweep(f, false); rep.ExitCode() != ExitOK || !slices.Equal(reasons(rep), []string{"delete:abandoned_create"}) {
			t.Errorf("exit %d, %+v", rep.ExitCode(), rep.Accounts)
		}
		time.Sleep(time.Hour)
		if rep := l.sweep(f, false); rep.ExitCode() != ExitOK || len(rep.Accounts[0].Items) != 0 {
			t.Errorf("exit %d, %+v", rep.ExitCode(), rep.Accounts)
		}
		if ls := l.only(); ls.Phase != lease.Deleted || ls.RemoteID != "vm" || ls.Evidence != lease.EvidenceProvider || len(f.IDs()) != 0 {
			t.Errorf("left %v, %+v", f.IDs(), ls)
		}
	})
}
