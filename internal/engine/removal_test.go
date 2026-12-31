package engine

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

// relabel gives a sandbox the labels of o, as somebody with a dashboard could.
func relabel(f *providertest.Fake, id string, o provider.Owner) {
	f.Edit(id, func(sb *provider.Sandbox) {
		sb.RawLabels = o.Labels()
		sb.Owner = provider.OwnerFromLabels(f.Key, sb.RawLabels)
	})
}

// stranger signs an owner that has nothing to do with the leases of l.
func (l *lab) stranger(pool string) provider.Owner {
	l.t.Helper()
	o, err := providertest.TestKeyring(l.t).Sign(provider.Owner{Provider: "fake", AccountID: "a", Pool: pool, Lease: provider.NewLeaseID(), Expires: time.Now().Add(100 * time.Hour)})
	if err != nil {
		l.t.Fatal(err)
	}
	return o
}

func TestAMissingRowAllowsNoDeletion(t *testing.T) {
	for name, tt := range map[string]struct {
		change func(l *lab, f *providertest.Fake, id string)
		want   []string
	}{
		"pool label gone": {func(_ *lab, f *providertest.Fake, id string) {
			f.Edit(id, func(sb *provider.Sandbox) {
				delete(sb.RawLabels, provider.LabelPool)
				sb.Owner = provider.OwnerFromLabels(f.Key, sb.RawLabels)
			})
		}, []string{"alert:unverified"}},
		"all labels gone": {func(_ *lab, f *providertest.Fake, id string) {
			f.Edit(id, func(sb *provider.Sandbox) { sb.RawLabels, sb.Owner = nil, provider.Owner{} })
		}, []string{"alert:unverified"}},
		"another valid lease":         {func(l *lab, f *providertest.Fake, id string) { relabel(f, id, l.stranger(l.pool)) }, []string{"keep:other_host"}},
		"a valid lease of other pool": {func(l *lab, f *providertest.Fake, id string) { relabel(f, id, l.stranger(provider.NewPoolID())) }, []string{"alert:unverified"}},
	} {
		for _, at := range []lease.Phase{lease.Running, lease.Deleting} {
			t.Run(fmt.Sprintf("%s/%s", name, at), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := providertest.NewFake("a")
					l := newLab(t, profile("one", f))
					dead := l.halt(at)
					tt.change(l, f, dead.RemoteID)
					time.Sleep(48 * time.Minute)
					for range 2 { // the doubt stays until the sandbox is gone
						rep, err := l.engine.Reap(t.Context(), reapOptions())
						if err != nil || !slices.Equal(reasons(rep), tt.want) || rep.ExitCode() != ExitDebt || f.Calls("delete") != 0 || len(f.IDs()) != 1 || l.only().Phase != at {
							t.Errorf("exit %d, %d deletes, lease %s: %+v %v", rep.ExitCode(), f.Calls("delete"), l.only().Phase, rep.Accounts, err)
						}
					}
					f.Vanish(dead.RemoteID)
					rep, err := l.engine.Reap(t.Context(), reapOptions())
					if err != nil || !slices.Equal(reasons(rep), []string{"close:gone"}) || rep.ExitCode() != ExitOK || l.only().Evidence != lease.EvidenceNotFound {
						t.Errorf("after the end: %+v %v", rep.Accounts, err)
					}
				})
			})
		}
	}
}

// blind shows no sandbox in its lists, but knows them all.
type blind struct{ *providertest.Fake }

func (*blind) List(context.Context, string) iter.Seq2[provider.Sandbox, error] {
	return func(func(provider.Sandbox, error) bool) {}
}

// TestAMissingRowOfOursIsJudged: the cloud itself says that the hidden sandbox is
// alive and ours. Then the same rules hold as for a listed one.
func TestAMissingRowOfOursIsJudged(t *testing.T) {
	for want, after := range map[string]time.Duration{"keep:collect_grace": time.Minute, "delete:orphaned": 20 * time.Minute, "delete:expired": 48 * time.Minute} {
		synctest.Test(t, func(t *testing.T) {
			f := &blind{providertest.NewFake("a")}
			l := newLab(t, profile("one", f))
			l.halt(lease.Running)
			time.Sleep(after)
			rep, err := l.engine.Reap(t.Context(), reapOptions())
			if gone := len(f.IDs()) == 0; err != nil || !slices.Equal(reasons(rep), []string{want}) || rep.ExitCode() != ExitOK || gone != l.only().Phase.Terminal() || gone != strings.HasPrefix(want, "delete") {
				t.Errorf("%s: left %v, %+v %v", want, f.IDs(), rep.Accounts, err)
			}
		})
	}
}

// TestASecondSandboxOfALeaseIsAnAlert: the scan shows a copy, while the sandbox that
// the lease knows is hidden. Deleting the copy would make the lease forget it.
func TestASecondSandboxOfALeaseIsAnAlert(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		l := newLab(t, profile("one", f))
		dead := l.halt(lease.Running)
		var copied provider.Sandbox
		f.Edit(dead.RemoteID, func(sb *provider.Sandbox) {
			copied = *sb
			sb.RawLabels, sb.Owner = nil, provider.Owner{}
		})
		copied.ID = "copy"
		f.Add(copied)
		time.Sleep(48 * time.Minute)
		rep, err := l.engine.Reap(t.Context(), reapOptions())
		if err != nil || !slices.Equal(reasons(rep), []string{"alert:duplicate_lease"}) || rep.ExitCode() != ExitDebt || f.Calls("delete") != 0 || l.only().RemoteID != dead.RemoteID {
			t.Errorf("%d deletes, %+v %+v %v", f.Calls("delete"), l.only(), rep.Accounts, err)
		}
	})
}

// TestCollectLeavesAForeignSandboxAlone in every phase of the lease and of the
// sandbox. One that is on its way out needs the same proof as any other.
func TestCollectLeavesAForeignSandboxAlone(t *testing.T) {
	for _, at := range []lease.Phase{lease.Ready, lease.Running, lease.Collecting, lease.Deleting} {
		for _, phase := range []provider.Phase{provider.PhaseReady, provider.PhaseInactive, provider.PhaseRemoving} {
			for _, pool := range []string{"", provider.NewPoolID()} {
				t.Run(fmt.Sprintf("%s/%s/other pool=%v", at, phase, pool != ""), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						f := providertest.NewFake("a")
						l := newLab(t, profile("one", f))
						dead := l.halt(at)
						relabel(f, dead.RemoteID, l.stranger(cmp.Or(pool, l.pool)))
						f.Edit(dead.RemoteID, func(sb *provider.Sandbox) { sb.Phase = phase })
						execs := f.Calls("exec")
						res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false)
						if err == nil || !res.Lease.Debt() || f.Calls("delete") != 0 || f.Calls("exec") != execs || len(f.IDs()) != 1 || len(l.log("alert")) != 1 {
							t.Errorf("%d deletes, %d commands, %+v %v", f.Calls("delete"), f.Calls("exec")-execs, res.Lease, err)
						}
					})
				})
			}
		}
	}
}

// TestCollectOfAGoneSandboxSendsNothing: the cloud says that it's gone, so there is
// nobody left to run a command or to delete.
func TestCollectOfAGoneSandboxSendsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		l := newLab(t, profile("one", f))
		dead := l.halt(lease.Running)
		f.Vanish(dead.RemoteID)
		execs := f.Calls("exec")
		res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false)
		if ls := res.Lease; err != nil || ls.Phase != lease.Deleted || ls.Evidence != lease.EvidenceNotFound || ls.Outcome != lease.OutcomeLost || f.Calls("delete") != 0 || f.Calls("exec") != execs {
			t.Errorf("%d deletes, %d commands, %+v %v", f.Calls("delete"), f.Calls("exec")-execs, ls, err)
		}
	})
}

// doubtful answers like its Fake, and changes each answer about a sandbox once doubt is set.
type doubtful struct {
	*providertest.Fake
	doubt func(provider.Observation) (provider.Observation, error)
}

func (d *doubtful) Inspect(ctx context.Context, ref provider.Ref) (provider.Observation, error) {
	obs, err := d.Fake.Inspect(ctx, ref)
	if d.doubt == nil || err != nil || obs.Phase == provider.PhaseGone {
		return obs, err
	}
	return d.doubt(obs)
}

// rewrite changes a lease on the disk, between two processes.
func (l *lab) rewrite(id string, change func(*lease.Lease)) {
	l.t.Helper()
	file := l.store.Path(id, "lease.json")
	raw, err := l.store.Disk().ReadFile(file)
	var ls lease.Lease
	if err := errors.Join(err, json.Unmarshal(raw, &ls)); err != nil {
		l.t.Fatal(err)
	}
	change(&ls)
	raw, err = json.Marshal(ls)
	if err := errors.Join(err, l.store.Disk().WriteAtomic(file, raw, 0o600, false)); err != nil {
		l.t.Fatal(err)
	}
}

// TestCollectRunsNothingInADoubtfulSandbox: the controller has died, and the sandbox is still
// ours. But it isn't ready or its isolation isn't proven, so it only gets deleted.
func TestCollectRunsNothingInADoubtfulSandbox(t *testing.T) {
	in := func(phase provider.Phase) func(provider.Observation) (provider.Observation, error) {
		return func(obs provider.Observation) (provider.Observation, error) { obs.Phase = phase; return obs, nil }
	}
	refused := func(phase provider.Phase, kind provider.FaultKind, code string) func(provider.Observation) (provider.Observation, error) {
		return func(obs provider.Observation) (provider.Observation, error) {
			obs.Phase = phase
			return obs, &provider.Fault{Kind: kind, Effect: provider.EffectAccepted, Op: "inspect", Code: code}
		}
	}
	for name, tt := range map[string]struct {
		doubt   func(provider.Observation) (provider.Observation, error)
		outcome lease.Outcome // unless the lease remembers a failure
		detail  string
	}{
		"isolation unproven":     {refused(provider.PhaseUnknown, provider.FaultIsolation, "network_mismatch"), lease.OutcomeInfraFailed, "network_mismatch"},
		"ready, but no deadline": {refused(provider.PhaseReady, provider.FaultConfig, "no_delete_at"), lease.OutcomeInfraFailed, "no_delete_at"},
		"pending":                {in(provider.PhasePending), lease.OutcomeInfraFailed, "sandbox is pending"},
		"unknown":                {in(provider.PhaseUnknown), lease.OutcomeInfraFailed, "sandbox is unknown"},
		"failed":                 {in(provider.PhaseFailed), lease.OutcomeInfraFailed, "sandbox is failed"},
		"inactive":               {in(provider.PhaseInactive), lease.OutcomeLost, "sandbox is inactive"},
	} {
		for _, at := range []lease.Phase{lease.Running, lease.Collecting} {
			for _, known := range []bool{false, true} { // how the work ended
				t.Run(fmt.Sprintf("%s/%s/known=%v", name, at, known), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						f := &doubtful{Fake: providertest.NewFake("a")}
						l := newLab(t, profile("one", f))
						dead := l.halt(at)
						outcome, detail, one := tt.outcome, tt.detail, 1
						if known {
							outcome, detail = lease.OutcomeJobFailed, "exit 1"
						}
						l.rewrite(dead.ID, func(ls *lease.Lease) {
							if ls.Outcome, ls.Exit, ls.Detail = lease.OutcomeNone, nil, ""; known {
								ls.Outcome, ls.Exit, ls.Detail = lease.OutcomeJobFailed, &one, "exit 1"
							}
						})
						var sent []string
						f.OnCall = func(op string, _ provider.Ref) {
							if op == "exec" || op == "put" || op == "get" {
								sent = append(sent, op)
							}
						}
						f.doubt = tt.doubt
						looks := f.Calls("inspect")
						res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false)
						if ls := res.Lease; err != nil || ls.Outcome != outcome || !strings.Contains(ls.Detail, detail) || ls.Phase != lease.Deleted || len(f.IDs()) != 0 || f.Calls("delete") != 1 {
							t.Errorf("%d deletes, left %v, %+v %v", f.Calls("delete"), f.IDs(), ls, err)
						}
						if len(sent) != 0 || f.Calls("inspect")-looks != 2 { // one look before the work, one before the delete
							t.Errorf("sent %v after %d looks", sent, f.Calls("inspect")-looks)
						}
					})
				})
			}
		}
	}
}

// TestBootLeavesAForeignSandboxAlone: the create names a sandbox whose labels don't
// prove that it's ours, from the first look on or only at the end of the boot.
func TestBootLeavesAForeignSandboxAlone(t *testing.T) {
	for name, owner := range map[string]func(l *lab) provider.Owner{
		"another lease": func(l *lab) provider.Owner { return l.stranger(l.pool) },
		"another pool":  func(l *lab) provider.Owner { return l.stranger(provider.NewPoolID()) },
		"no proof":      func(*lab) provider.Owner { return provider.Owner{} },
	} {
		for _, from := range []int{1, 3} {
			for _, phase := range []provider.Phase{provider.PhaseReady, provider.PhaseRemoving, provider.PhaseFailed} {
				t.Run(fmt.Sprintf("%s/look %d/%s", name, from, phase), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						f := providertest.NewFake("a")
						f.BootPolls = 5
						l := newLab(t, profile("one", f))
						f.OnCall = func(op string, ref provider.Ref) {
							if op == "inspect" && f.Calls("inspect") == from {
								o := owner(l)
								f.Edit(ref.ID, func(sb *provider.Sandbox) { sb.RawLabels, sb.Owner, sb.Phase = o.Labels(), o, phase })
							}
						}
						res := l.wave(t.Context(), 1, nil)
						if len(f.IDs()) != 1 || f.Calls("delete")+f.Calls("exec") != 0 || ExitCode(res, false) != ExitDebt || len(l.log("alert")) != 1 {
							t.Errorf("%d deletes, %d commands, left %v, exit %d, alerts %v", f.Calls("delete"), f.Calls("exec"), f.IDs(), ExitCode(res, false), l.log("alert"))
						}
					})
				})
			}
		}
	}
}

// TestALabelChangeStopsTheDelete: the sandbox was ours at the boot. While the job runs
// it gets other labels, and from then on it isn't ours to delete.
func TestALabelChangeStopsTheDelete(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		l := newLab(t, profile("one", f))
		f.NewGuest = scripted(func(id string, g *providertest.ScriptedGuest) {
			g.Steps = func(step string) error {
				if step == "poll" {
					relabel(f, id, l.stranger(provider.NewPoolID()))
				}
				return nil
			}
		})
		res := l.wave(t.Context(), 1, nil)
		if len(f.IDs()) != 1 || f.Calls("delete") != 0 || ExitCode(res, false) != ExitDebt || res[0].Lease.Outcome != lease.OutcomeOK || len(l.log("alert")) != 1 {
			t.Errorf("%d deletes, exit %d, %+v", f.Calls("delete"), ExitCode(res, false), res[0].Lease)
		}
	})
}

// TestTheBootProofOutlastsAnOutage: at the end the cloud answers no question, but
// takes the delete. The labels were right at the boot, and nothing speaks against it.
func TestTheBootProofOutlastsAnOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		l := newLab(t, profile("one", f))
		f.Fail = func(op string, _ int) error {
			if op == "inspect" && l.only().Phase != lease.Creating {
				return fault(provider.FaultRetryable, provider.EffectUncertain)
			}
			return nil
		}
		if res := l.wave(t.Context(), 1, nil); ExitCode(res, false) != ExitOK || len(f.IDs()) != 0 {
			t.Errorf("exit %d, left %v: %+v", ExitCode(res, false), f.IDs(), res[0].Lease)
		}
	})
}

// deaf hides a sandbox after the first delete request and loses its reply. The
// request itself works only when it arrives.
type deaf struct {
	hiding
	arrives, cured bool
}

func (d *deaf) Delete(ctx context.Context, ref provider.Ref, key string) (provider.Observation, error) {
	if d.cured {
		return d.Fake.Delete(ctx, ref, key)
	}
	if d.arrives {
		d.Fake.Delete(ctx, ref, key)
	} else {
		d.Fake.Delete(ctx, provider.Ref{ID: "nowhere"}, key)
	}
	return provider.Observation{Ref: ref}, &provider.Fault{Kind: provider.FaultRetryable, Op: "delete", Code: "reply_lost"}
}

// TestALostDeleteReplyStaysADebt runs sweep after sweep, each in a new process.
// None may look clean before the sandbox is gone.
func TestALostDeleteReplyStaysADebt(t *testing.T) {
	for _, arrives := range []bool{true, false} {
		for _, stateless := range []bool{true, false} {
			t.Run(fmt.Sprintf("arrives=%v/stateless=%v", arrives, stateless), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := &deaf{hiding: hiding{providertest.NewFake("a")}, arrives: arrives}
					l := newLab(t, profile("one", f))
					l.halt(lease.Running)
					time.Sleep(48 * time.Minute)
					f.DeletePolls = 1 << 20
					o := reapOptions()
					o.Stateless = stateless
					for i := range 4 {
						l.restart(profile("one", f))
						rep, err := l.engine.Reap(t.Context(), o)
						if open, _ := l.store.Receipts(); err != nil || rep.ExitCode() != ExitDebt || len(f.IDs()) != 1 || (len(open) == 1) != stateless {
							t.Fatalf("sweep %d: exit %d, left %v, open %v, %+v %v", i+1, rep.ExitCode(), f.IDs(), open, rep.Accounts, err)
						}
						time.Sleep(time.Minute)
					}
					f.DeletePolls, f.cured = 0, true
					rep, err := l.engine.Reap(t.Context(), o)
					if open, _ := l.store.Receipts(); err != nil || rep.ExitCode() != ExitOK || len(f.IDs()) != 0 || len(open) != 0 || len(rep.Accounts[0].Items) != 1 {
						t.Errorf("cured: exit %d, left %v, open %v, %+v %v", rep.ExitCode(), f.IDs(), open, rep.Accounts, err)
					}
				})
			})
		}
	}
}

// amnesiac takes a deletion, hides the sandbox and does nothing. Later it either
// denies the operation or shows the sandbox alive.
type amnesiac struct {
	*providertest.Fake
	denies, cured bool
	asked         int
}

func (a *amnesiac) List(ctx context.Context, pool string) iter.Seq2[provider.Sandbox, error] {
	if a.asked == 0 {
		return a.Fake.List(ctx, pool)
	}
	return func(func(provider.Sandbox, error) bool) {}
}

func (a *amnesiac) Delete(ctx context.Context, ref provider.Ref, key string) (provider.Observation, error) {
	if a.asked++; a.cured {
		return a.Fake.Delete(ctx, ref, key)
	}
	ref.DeleteOp = fmt.Sprintf("op%d", a.asked)
	return provider.Observation{Ref: ref, Phase: provider.PhaseRemoving}, nil
}

func (a *amnesiac) Inspect(ctx context.Context, ref provider.Ref) (provider.Observation, error) {
	if ref.DeleteOp != "" && a.denies {
		return provider.Observation{Ref: ref, Phase: provider.PhaseFailed}, &provider.Fault{Effect: provider.EffectAccepted, Op: "delete", Code: "operation_forgotten"}
	}
	return a.Fake.Inspect(ctx, ref)
}

func TestAForgottenDeletionStaysADebt(t *testing.T) {
	for _, denies := range []bool{true, false} {
		for _, stateless := range []bool{true, false} {
			t.Run(fmt.Sprintf("denies=%v/stateless=%v", denies, stateless), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := &amnesiac{Fake: providertest.NewFake("a"), denies: denies}
					l := newLab(t, profile("one", f))
					l.halt(lease.Running)
					time.Sleep(48 * time.Minute)
					o := reapOptions()
					o.Stateless = stateless
					for i := range 4 {
						l.restart(profile("one", f))
						rep, err := l.engine.Reap(t.Context(), o)
						if err != nil || rep.ExitCode() != ExitDebt || len(f.IDs()) != 1 || f.asked != i+1 {
							t.Fatalf("sweep %d: exit %d, %d requests, %+v %v", i+1, rep.ExitCode(), f.asked, rep.Accounts, err)
						}
						time.Sleep(time.Minute)
					}
					f.cured = true
					rep, err := l.engine.Reap(t.Context(), o)
					if open, _ := l.store.Receipts(); err != nil || rep.ExitCode() != ExitOK || len(f.IDs()) != 0 || len(open) != 0 {
						t.Errorf("cured: exit %d, left %v, open %v, %+v %v", rep.ExitCode(), f.IDs(), open, rep.Accounts, err)
					}
				})
			})
		}
	}
}

// TestTheReceiptComesBeforeTheRequest looks at the disk at the moment of the call.
func TestTheReceiptComesBeforeTheRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		l := newLab(t, profile("one", f))
		dead := l.halt(lease.Running)
		time.Sleep(48 * time.Minute)
		f.OnCall = func(op string, ref provider.Ref) {
			open, err := l.store.Receipts()
			if op == "delete" && (err != nil || len(open) != 1 || open[0].RemoteID != ref.ID || open[0].Lease != dead.ID || open[0].Account != f.Key) {
				t.Errorf("the request left with %+v on the disk (%v)", open, err)
			}
		}
		o := reapOptions()
		o.Stateless = true
		if rep, err := l.engine.Reap(t.Context(), o); err != nil || rep.ExitCode() != ExitOK || f.Calls("delete") != 1 {
			t.Errorf("%d deletes, %+v %v", f.Calls("delete"), rep.Accounts, err)
		}
	})
}

// TestAnOldReceiptProvesNothing: the sandbox of a receipt has other labels by now.
func TestAnOldReceiptProvesNothing(t *testing.T) {
	for _, visible := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			f := providertest.NewFake("a")
			l := newLab(t, profile("one", f))
			dead, pool := l.halt(lease.Running), l.pool
			if !visible {
				pool = provider.NewPoolID()
			}
			relabel(f, dead.RemoteID, l.stranger(pool))
			if err := l.store.KeepReceipt(lease.Receipt{Account: f.Key, RemoteID: dead.RemoteID, Lease: dead.ID, Asked: time.Now()}); err != nil {
				t.Fatal(err)
			}
			o := reapOptions()
			o.Stateless = true
			rep, err := l.engine.Reap(t.Context(), o)
			if open, _ := l.store.Receipts(); err != nil || rep.ExitCode() != ExitDebt || f.Calls("delete") != 0 || len(open) != 1 || len(rep.Accounts[0].Items) != 1 {
				t.Errorf("visible %v: exit %d, %d deletes, open %v, %+v %v", visible, rep.ExitCode(), f.Calls("delete"), open, rep.Accounts, err)
			}
		})
	}
}

// TestAReceiptDoesNotPickATwin: an earlier sweep asked for one sandbox. Now the scan
// shows a copy next to it, and nobody can say which one is which.
func TestAReceiptDoesNotPickATwin(t *testing.T) {
	for _, forged := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			f := providertest.NewFake("a")
			l := newLab(t, profile("one", f))
			dead := l.halt(lease.Running)
			l.store.KeepReceipt(lease.Receipt{Account: f.Key, RemoteID: dead.RemoteID, Lease: dead.ID, Asked: time.Now()})
			var copied provider.Sandbox
			f.Edit(dead.RemoteID, func(sb *provider.Sandbox) { copied = *sb })
			if copied.ID = "copy"; forged { // then the twin hides the real one, which the scan misses
				copied.Owner = provider.Owner{}
				f.Edit(dead.RemoteID, func(sb *provider.Sandbox) {
					sb.RawLabels = map[string]string{provider.LabelLease: dead.ID}
				})
			}
			f.Add(copied)
			time.Sleep(48 * time.Minute)
			o := reapOptions()
			o.Stateless = true
			rep, err := l.engine.Reap(t.Context(), o)
			if err != nil || rep.ExitCode() != ExitDebt || f.Calls("delete") != 0 || !slices.Contains(reasons(rep), "pending:finish_delete") {
				t.Errorf("forged %v: %d deletes, %+v %v", forged, f.Calls("delete"), rep.Accounts, err)
			}
		})
	}
}

// TestABrokenScanDeletesNothing also holds for the receipts of earlier sweeps.
func TestABrokenScanDeletesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		l := newLab(t, profile("one", f))
		dead := l.halt(lease.Running)
		l.store.KeepReceipt(lease.Receipt{Account: f.Key, RemoteID: dead.RemoteID, Lease: dead.ID, Asked: time.Now()})
		time.Sleep(48 * time.Minute)
		f.ListBreaksAfter = 1
		rep, err := l.engine.Reap(t.Context(), reapOptions())
		if err != nil || rep.ExitCode() != ExitDebt || f.Calls("delete") != 0 || !slices.Equal(reasons(rep), []string{"pending:finish_delete"}) {
			t.Errorf("%d deletes, %+v %v", f.Calls("delete"), rep.Accounts, err)
		}
	})
}

// TestDebtsWithoutAnAccountAreReported removes the account from the config, or spoils
// the file. No sweep can follow such a debt, so it must never look clean.
func TestDebtsWithoutAnAccountAreReported(t *testing.T) {
	for _, stateless := range []bool{true, false} {
		for _, dry := range []bool{true, false} {
			t.Run(fmt.Sprintf("stateless=%v/dry=%v", stateless, dry), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					old, other := providertest.NewFake("old"), providertest.NewFake("other")
					o := reapOptions()
					o.Stateless, o.DryRun = stateless, dry
					reap := func(l *lab) (ReapReport, ReapAccount) {
						t.Helper()
						l.restart(profile("two", other))
						rep, err := l.engine.Reap(t.Context(), o)
						if err != nil {
							t.Fatal(err)
						}
						return rep, rep.Accounts[len(rep.Accounts)-1]
					}
					l := newLab(t, profile("one", old))
					r := lease.Receipt{Account: old.Key, RemoteID: "vm1", DeleteOp: "op1", Lease: provider.NewLeaseID(), Asked: time.Now().UTC()}
					l.store.KeepReceipt(r)
					if rep, a := reap(l); rep.ExitCode() != ExitDebt || a.Account != "fake/old" || !slices.Equal(reasons(rep), []string{"pending:unknown_account"}) {
						t.Errorf("a receipt: exit %d %+v", rep.ExitCode(), rep.Accounts)
					}
					if open, _ := l.store.Receipts(); len(open) != 1 || old.Calls("delete")+old.Calls("inspect") != 0 {
						t.Errorf("open %v", open)
					}
					l.store.DropReceipt(r)
					if rep, _ := reap(l); rep.ExitCode() != ExitOK {
						t.Errorf("without a receipt: %+v", rep.Accounts)
					}
					file := filepath.Join(l.store.Dir(), "deletions", "x.json")
					l.store.Disk().WriteAtomic(file, []byte("{"), 0o600, false)
					if rep, a := reap(l); rep.ExitCode() != ExitDebt || a.Failed != 1 || len(a.Errors) != 1 || !strings.Contains(a.Errors[0], "x.json") {
						t.Errorf("a damaged receipt: exit %d %+v", rep.ExitCode(), rep.Accounts)
					}
					l.store.Disk().RemoveAll(file)
					l.restart(profile("one", old))
					l.halt(lease.Deleting)
					if rep, _ := reap(l); (rep.ExitCode() == ExitDebt) == stateless { // a stateless sweep ignores the leases
						t.Errorf("a lease: exit %d %+v", rep.ExitCode(), rep.Accounts)
					}
				})
			})
		}
	}
}

// TestADeletionOfOthersIsWatched: another host deletes the sandbox. The cloud hides
// it before it is gone, and this host has no lease that would remember it.
func TestADeletionOfOthersIsWatched(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &blind{providertest.NewFake("a")}
		l := newLab(t, profile("one", f.Fake))
		dead := l.halt(lease.Running)
		f.Edit(dead.RemoteID, func(sb *provider.Sandbox) { sb.Phase = provider.PhaseRemoving })
		o := reapOptions()
		o.Stateless = true
		for i, p := range []provider.Provider{f.Fake, f.Fake, f, f} {
			l.restart(profile("one", p))
			if rep, err := l.engine.Reap(t.Context(), o); err != nil || rep.ExitCode() != ExitDebt || len(rep.Accounts[0].Items) != 1 || f.Calls("delete") != 0 {
				t.Errorf("sweep %d: exit %d, %d deletes, %+v %v", i+1, rep.ExitCode(), f.Calls("delete"), rep.Accounts, err)
			}
		}
		f.Vanish(dead.RemoteID)
		if rep, err := l.engine.Reap(t.Context(), o); err != nil || rep.ExitCode() != ExitOK {
			t.Errorf("gone: %+v %v", rep.Accounts, err)
		}
	})
}

// slow gives each call some time, and lets one sandbox hang for ever.
type slow struct {
	*providertest.Fake
	remove, look time.Duration
	stuck        string
	deaf         bool // the reply to each delete request gets lost
	asked        map[string]int
	mu           *sync.Mutex // of seen, because looks may come at once
	seen         map[string]int
}

func (s *slow) wait(ctx context.Context, id string, d time.Duration) error {
	if id == s.stuck {
		d = time.Hour
	}
	return sleep(ctx, d)
}

func (s *slow) Delete(ctx context.Context, ref provider.Ref, key string) (provider.Observation, error) {
	s.asked[ref.ID]++
	if err := s.wait(ctx, ref.ID, s.remove); err != nil {
		return provider.Observation{Ref: ref}, provider.AsFault(err)
	}
	if s.deaf {
		return provider.Observation{Ref: ref}, &provider.Fault{Kind: provider.FaultRetryable, Op: "delete", Code: "reply_lost"}
	}
	return s.Fake.Delete(ctx, ref, key)
}

func (s *slow) Inspect(ctx context.Context, ref provider.Ref) (provider.Observation, error) {
	s.mu.Lock()
	s.seen[ref.ID]++
	s.mu.Unlock()
	if err := s.wait(ctx, ref.ID, s.look); err != nil {
		return provider.Observation{Ref: ref}, provider.AsFault(err)
	}
	return s.Fake.Inspect(ctx, ref)
}

// TestNoSandboxStarves gives 12 expired sandboxes to one sweep of 40 seconds. Their
// deletions take far longer than that, but each must be asked for at once.
func TestNoSandboxStarves(t *testing.T) {
	const machines = 12
	for name, tt := range map[string]struct {
		cloud  slow
		first  int // sandboxes with a request after one sweep
		sweeps int // until each has one
	}{
		"slow deletions":           {slow{}, machines, 1},
		"slow answers about them":  {slow{look: 5 * time.Second}, machines, 1},
		"slow requests":            {slow{remove: 5 * time.Second}, 8, 2},
		"slow and lost requests":   {slow{remove: 5 * time.Second, deaf: true}, 8, 2},
		"one sandbox hangs":        {slow{stuck: "vm0001"}, machines, 1},
		"one hangs, the rest slow": {slow{stuck: "vm0001", remove: 4 * time.Second, look: 4 * time.Second}, 7, 3},
	} {
		for _, stateless := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/stateless=%v", name, stateless), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := tt.cloud
					f.Fake, f.asked, f.mu, f.seen = providertest.NewFake("a"), map[string]int{}, &sync.Mutex{}, map[string]int{}
					l := newLab(t, profile("one", f.Fake))
					for range machines {
						l.halt(lease.Running)
					}
					time.Sleep(48 * time.Minute)
					f.DeletePolls = 1 << 20
					o := reapOptions()
					o.Stateless = stateless
					sweep := func() ReapReport {
						t.Helper()
						l.restart(profile("one", &f))
						start := time.Now()
						rep, err := l.engine.Reap(t.Context(), o)
						if err != nil || time.Since(start) > 41*time.Second {
							t.Fatalf("%s %v", time.Since(start), err)
						}
						time.Sleep(time.Minute)
						return rep
					}
					rep := sweep()
					if a := rep.Accounts[0]; len(f.asked) < tt.first || rep.ExitCode() != ExitDebt || a.Pending+a.Failed != machines {
						t.Errorf("%d sandboxes got a request in the first sweep: %+v", len(f.asked), a)
					}
					for range tt.sweeps - 1 {
						sweep()
					}
					if len(f.asked) != machines {
						t.Errorf("%d sandboxes got a request in %d sweeps", len(f.asked), tt.sweeps)
					}
					f.DeletePolls, f.deaf = 1, false
					for i := 0; len(f.IDs()) > 0 && i < 30; i++ {
						if f.stuck != "" && i == 15 {
							if left := f.IDs(); !slices.Equal(left, []string{f.stuck}) {
								t.Errorf("one hanging sandbox holds up %v", left)
							}
							f.stuck = ""
						}
						rep = sweep()
					}
					if left := f.IDs(); len(left) != 0 || sweep().ExitCode() != ExitOK {
						t.Errorf("left %v, looks %v, last sweep %+v", left, f.seen, rep.Accounts)
					}
				})
			})
		}
	}
}

func TestLookKeepsOperationAndSandboxApart(t *testing.T) {
	gone := &provider.Fault{Kind: provider.FaultGone}
	f := &unknown{Fake: providertest.NewFake("a"), op: gone}
	f.Add(provider.Sandbox{ID: "vm", Phase: provider.PhaseReady})
	if obs, err := look(t.Context(), f, provider.Ref{ID: "vm", DeleteOp: "op"}); err != nil || obs.Phase != provider.PhaseReady {
		t.Errorf("an unknown operation: %+v %v", obs, err)
	}
	f.vm = gone
	if obs, err := look(t.Context(), f, provider.Ref{ID: "vm", DeleteOp: "op"}); err != nil || obs.Phase != provider.PhaseGone {
		t.Errorf("an unknown sandbox: %+v %v", obs, err)
	}
	f.vm = errors.New("no network")
	if obs, err := look(t.Context(), f, provider.Ref{ID: "vm"}); err == nil || obs.Phase == provider.PhaseGone {
		t.Errorf("no answer: %+v %v", obs, err)
	}
}

// unknown answers with an error of its own for operations and for sandboxes.
type unknown struct {
	*providertest.Fake
	op, vm error
}

func (u *unknown) Inspect(ctx context.Context, ref provider.Ref) (provider.Observation, error) {
	if ref.DeleteOp != "" && u.op != nil {
		return provider.Observation{Ref: ref}, u.op
	}
	if u.vm != nil {
		return provider.Observation{Ref: ref}, u.vm
	}
	return u.Fake.Inspect(ctx, ref)
}

// foggy hides some sandboxes from its lists, and lets each question about others hang
// until the caller gives up. It notes when each sandbox was asked about or deleted.
type foggy struct {
	*providertest.Fake
	hidden, hangs map[string]bool
	late          map[string]int // so many questions hang before the first answer

	mu          sync.Mutex
	looks, asks map[string]int
	glances     map[string]int       // the short looks at once, before a request
	asked       map[string]time.Time // the first request
	order       []string             // of looks and requests
}

func newFoggy() *foggy {
	return &foggy{
		Fake: providertest.NewFake("a"), hidden: map[string]bool{}, hangs: map[string]bool{}, late: map[string]int{},
		looks: map[string]int{}, asks: map[string]int{}, glances: map[string]int{}, asked: map[string]time.Time{},
	}
}

func (f *foggy) List(ctx context.Context, pool string) iter.Seq2[provider.Sandbox, error] {
	return func(yield func(provider.Sandbox, error) bool) {
		for sb, err := range f.Fake.List(ctx, pool) {
			if !f.hidden[sb.ID] && !yield(sb, err) {
				return
			}
		}
	}
}

func (f *foggy) Inspect(ctx context.Context, ref provider.Ref) (provider.Observation, error) {
	f.mu.Lock()
	if end, ok := ctx.Deadline(); ok && time.Until(end) < 3*time.Second {
		f.glances[ref.ID]++
	} else {
		f.looks[ref.ID]++
		f.order = append(f.order, "look "+ref.ID)
	}
	hangs := f.hangs[ref.ID] || f.looks[ref.ID]+f.glances[ref.ID] <= f.late[ref.ID]
	f.mu.Unlock()
	if hangs {
		<-ctx.Done()
		return provider.Observation{Ref: ref}, provider.AsFault(ctx.Err())
	}
	return f.Fake.Inspect(ctx, ref)
}

func (f *foggy) Delete(ctx context.Context, ref provider.Ref, key string) (provider.Observation, error) {
	f.mu.Lock()
	if f.asks[ref.ID]++; f.asks[ref.ID] == 1 {
		f.asked[ref.ID] = time.Now()
	}
	f.order = append(f.order, "ask "+ref.ID)
	f.mu.Unlock()
	return f.Fake.Delete(ctx, ref, key)
}

// sweep runs one reap in a new process.
func (l *lab) sweep(p provider.Provider, stateless bool) ReapReport {
	l.t.Helper()
	l.restart(profile("one", p))
	o := reapOptions()
	o.Stateless = stateless
	start := time.Now()
	rep, err := l.engine.Reap(l.t.Context(), o)
	if err != nil || time.Since(start) > o.PerAccount+time.Second {
		l.t.Fatalf("a sweep of %s: %v", time.Since(start), err)
	}
	return rep
}

// TestHangingLooksHoldUpNoDueDeletion: nobody has ever tried the hidden ones, but an
// earlier sweep has tried the visible one. It still goes first, after one short look at them.
func TestHangingLooksHoldUpNoDueDeletion(t *testing.T) {
	for _, hanging := range []int{4, 40} {
		t.Run(fmt.Sprint(hanging), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFoggy()
				l := newLab(t, profile("one", f))
				due := l.halt(lease.Deleting).RemoteID
				for range hanging {
					id := l.halt(lease.Running).RemoteID
					f.hidden[id], f.hangs[id] = true, true
				}
				time.Sleep(48 * time.Minute)
				f.order = nil
				start := time.Now()
				rep := l.sweep(f, false)
				if f.order[0] != "ask "+due || len(f.order) < 2 || slices.Contains(f.IDs(), due) || len(f.asks) != 1 || rep.ExitCode() != ExitDebt || rep.Accounts[0].Pending != hanging {
					t.Errorf("order %q, left %v, %+v", f.order, f.IDs(), rep.Accounts)
				}
				if took := f.asked[due].Sub(start); took > 3*time.Second {
					t.Errorf("the request left only after %s", took)
				}
			})
		})
	}
}

// TestHiddenSandboxesTakeTurns: four of them hang for ever. A fifth one that is due and
// a sixth one that is on its way out must still get their answers.
func TestHiddenSandboxesTakeTurns(t *testing.T) {
	for _, stateless := range []bool{false, true} {
		t.Run(fmt.Sprintf("stateless=%v", stateless), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFoggy()
				l := newLab(t, profile("one", f))
				hide := func(op string) string {
					dead := l.halt(lease.Running)
					f.hidden[dead.RemoteID] = true
					if stateless {
						if err := l.store.KeepReceipt(lease.Receipt{Account: f.Key, RemoteID: dead.RemoteID, Lease: dead.ID, DeleteOp: op, Asked: time.Now().UTC()}); err != nil {
							t.Fatal(err)
						}
					} else if op != "" {
						held, _, err := l.store.TryAcquire(dead.ID)
						if err != nil {
							t.Fatal(err)
						}
						if err := errors.Join(held.Apply(lease.DeletionBegins{}), held.Apply(lease.DeletionRuns{Op: op}), held.Release(t.Context())); err != nil {
							t.Fatal(err)
						}
					}
					return dead.RemoteID
				}
				var stuck []string
				for range 4 {
					id := hide("")
					stuck = append(stuck, id)
					f.hangs[id] = true
				}
				due, leaving := hide(""), hide("op1")
				time.Sleep(48 * time.Minute)
				f.Vanish(leaving)
				clear(f.looks)
				rep := l.sweep(f, stateless)
				if f.looks[leaving] == 0 || slices.ContainsFunc(rep.Accounts[0].Items, func(i ReapItem) bool { return i.ID == leaving && i.Action != "delete" }) {
					t.Errorf("no time was left for the proof: %v %+v", f.looks, rep.Accounts)
				}
				for range 2 {
					time.Sleep(time.Minute)
					l.sweep(f, stateless)
				}
				if left := f.IDs(); f.asks[due] != 1 || !slices.Equal(left, stuck) {
					t.Errorf("requests %v, looks %v, left %v", f.asks, f.looks, left)
				}
				for _, id := range stuck {
					if n := f.looks[id]; n < 1 || n > 2 || f.asks[id] != 0 {
						t.Errorf("%s: %d looks in three sweeps, %d requests", id, n, f.asks[id])
					}
				}
			})
		})
	}
}

// TestAnUntriedSandboxIsNeverDeleted: the time runs out before the last of the hidden
// ones gets its look. The steps after that must not delete it unseen.
func TestAnUntriedSandboxIsNeverDeleted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFoggy()
		l := newLab(t, profile("one", f))
		for range 6 {
			id := l.halt(lease.Running).RemoteID
			f.hidden[id], f.hangs[id] = true, true
			relabel(f.Fake, id, l.stranger(l.pool))
		}
		time.Sleep(48 * time.Minute)
		for range 6 {
			if rep := l.sweep(f, false); len(f.asks) != 0 || rep.ExitCode() != ExitDebt || len(f.IDs()) != 6 {
				t.Fatalf("requests %v, %+v", f.asks, rep.Accounts)
			}
		}
	})
}

// TestALookIsNoProgress: the reaper notes its look in the lease. The time of the last
// change must stay, or an orphan would never be old enough.
func TestALookIsNoProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFoggy()
		l := newLab(t, profile("one", f))
		dead := l.halt(lease.Running)
		f.hidden[dead.RemoteID] = true
		for i, want := range []string{"keep:collect_grace", "keep:collect_grace", "delete:orphaned"} {
			time.Sleep(6 * time.Minute)
			if rep := l.sweep(f, false); !slices.Equal(reasons(rep), []string{want}) {
				t.Errorf("sweep %d: %+v", i+1, rep.Accounts)
			}
		}
	})
}

// TestARemovalOutlivesALeaseWithoutItsID: the controller died before it could store the
// ID. Somebody else deletes the sandbox, and the cloud hides it long before the end.
func TestARemovalOutlivesALeaseWithoutItsID(t *testing.T) {
	for _, busy := range []bool{false, true} { // a living process may still hold the lease
		t.Run(fmt.Sprintf("busy=%v", busy), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFoggy()
				l := newLab(t, profile("one", f))
				dead := l.halt(lease.Creating)
				var held *lease.Held
				if busy {
					held, _, _ = l.store.TryAcquire(dead.ID)
				}
				f.Edit("vm0001", func(sb *provider.Sandbox) { sb.Phase = provider.PhaseRemoving })
				check := func(when string) {
					t.Helper()
					rep := l.sweep(f, false)
					open, err := l.store.Receipts()
					if rep.ExitCode() != ExitDebt || l.only().Phase != lease.Creating || err != nil || len(open) != 1 || open[0].Lease != dead.ID || f.Calls("delete") != 0 {
						t.Errorf("%s: exit %d, lease %s, open %v, %+v", when, rep.ExitCode(), l.only().Phase, open, rep.Accounts)
					}
				}
				check("listed")
				f.hidden["vm0001"] = true
				check("hidden")
				time.Sleep(48 * time.Minute)
				check("hidden and expired")
				check("once more")
				f.Vanish("vm0001")
				if held != nil {
					held.Release(t.Context())
				}
				rep := l.sweep(f, false)
				if open, _ := l.store.Receipts(); rep.ExitCode() != ExitOK || len(open) != 0 || l.only().Phase != lease.Deleted {
					t.Errorf("gone: exit %d, open %v, %+v, %+v", rep.ExitCode(), open, l.only(), rep.Accounts)
				}
			})
		})
	}
}

// TestALeaseWithAnOpenDeletionHadASandbox: the receipt names the lease, and the scan
// shows nothing. The sandbox lives on, so the deletion is asked for.
func TestALeaseWithAnOpenDeletionHadASandbox(t *testing.T) {
	keep := func(l *lab, f *foggy, leaseID string, ids ...string) {
		for _, id := range ids {
			if err := l.store.KeepReceipt(lease.Receipt{Account: f.Key, RemoteID: id, Lease: leaseID, Asked: time.Now().UTC()}); err != nil {
				l.t.Fatal(err)
			}
		}
	}
	setup := func(t *testing.T) (*lab, *foggy, lease.Lease) {
		f := newFoggy()
		l := newLab(t, profile("one", f))
		dead := l.halt(lease.Creating)
		f.hidden["vm0001"] = true
		time.Sleep(48 * time.Minute)
		return l, f, dead
	}
	t.Run("alive", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			l, f, dead := setup(t)
			keep(l, f, dead.ID, "vm0001")
			rep := l.sweep(f, false)
			if ls := l.only(); rep.ExitCode() != ExitOK || len(f.IDs()) != 0 || f.asks["vm0001"] != 1 || ls.Phase != lease.Deleted || ls.RemoteID != "vm0001" || len(rep.Accounts[0].Items) != 1 {
				t.Errorf("exit %d, left %v, %+v, %+v", rep.ExitCode(), f.IDs(), ls, rep.Accounts)
			}
		})
	})
	t.Run("two receipts", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			l, f, dead := setup(t)
			keep(l, f, dead.ID, "vm0001", "vm0002")
			f.hangs["vm0002"] = true
			if rep := l.sweep(f, false); rep.ExitCode() != ExitDebt || l.only().Phase != lease.Creating {
				t.Errorf("exit %d, %+v, %+v", rep.ExitCode(), l.only(), rep.Accounts)
			}
		})
	})
	t.Run("a damaged receipt", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			l, f, _ := setup(t)
			file := filepath.Join(l.store.Dir(), "deletions", "x.json")
			l.store.Disk().WriteAtomic(file, []byte("{"), 0o600, false)
			if rep := l.sweep(f, false); rep.ExitCode() != ExitDebt || l.only().Phase != lease.Creating {
				t.Errorf("exit %d, %+v, %+v", rep.ExitCode(), l.only(), rep.Accounts)
			}
		})
	})
	t.Run("collect", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := newFoggy()
			l := newLab(t, profile("one", f))
			dead := l.halt(lease.Creating)
			f.hidden["vm0001"] = true
			keep(l, f, dead.ID, "vm0001")
			res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false)
			if err != nil || !res.Lease.Debt() || !errors.Is(res.Err, errOwed) {
				t.Errorf("%+v %v", res, err)
			}
		})
	})
}

// TestEachSignedRowOfALeaseCounts: one machine is due. A second row has the same proof,
// and is without an ID, unhealthy or on its way out. No sandbox may be deleted then.
func TestEachSignedRowOfALeaseCounts(t *testing.T) {
	for name, change := range map[string]func(sb *provider.Sandbox){
		"no ID":     func(sb *provider.Sandbox) { sb.ID = "" },
		"unhealthy": func(sb *provider.Sandbox) { sb.ID, sb.Unhealthy = "copy", true },
		"removing":  func(sb *provider.Sandbox) { sb.ID, sb.Phase = "copy", provider.PhaseRemoving },
		"failed":    func(sb *provider.Sandbox) { sb.ID, sb.Phase = "copy", provider.PhaseFailed },
	} {
		for _, stateless := range []bool{false, true} {
			for _, sick := range []bool{false, true} { // the first machine is unhealthy too
				t.Run(fmt.Sprintf("%s/stateless=%v/sick=%v", name, stateless, sick), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						f := newFoggy()
						l := newLab(t, profile("one", f))
						dead := l.halt(lease.Running)
						var row provider.Sandbox
						f.Edit(dead.RemoteID, func(sb *provider.Sandbox) { row, sb.Unhealthy = *sb, sick })
						change(&row)
						f.Add(row)
						time.Sleep(48 * time.Minute)
						for range 2 {
							rep := l.sweep(f, stateless)
							if a := rep.Accounts[0]; len(f.asks) != 0 || a.Alerts != 2 || rep.ExitCode() == ExitOK || l.only().Phase != lease.Running || !slices.Equal(reasons(rep), []string{"alert:duplicate_lease", "alert:duplicate_lease"}) {
								t.Errorf("exit %d, requests %v, %+v", rep.ExitCode(), f.asks, a)
							}
						}
					})
				})
			}
		}
	}
}

// TestACopyNeverPassesForTheSandboxOfALease: the scan shows only a copy, and hides the
// sandbox that the lease knows. No reason to delete comes before that.
func TestACopyNeverPassesForTheSandboxOfALease(t *testing.T) {
	for name, tt := range map[string]struct {
		after  time.Duration
		change func(sb *provider.Sandbox)
		busy   bool
	}{
		"unhealthy":             {0, func(sb *provider.Sandbox) { sb.Unhealthy = true }, false},
		"unhealthy and expired": {48 * time.Minute, func(sb *provider.Sandbox) { sb.Unhealthy = true }, false},
		"removing":              {0, func(sb *provider.Sandbox) { sb.Phase = provider.PhaseRemoving }, false},
		"expired, live holder":  {48 * time.Minute, func(*provider.Sandbox) {}, true},
	} {
		for _, stateless := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/stateless=%v", name, stateless), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := newFoggy()
					l := newLab(t, profile("one", f))
					dead := l.halt(lease.Running)
					f.hidden[dead.RemoteID] = true
					var row provider.Sandbox
					f.Edit(dead.RemoteID, func(sb *provider.Sandbox) { row = *sb })
					row.ID = "copy"
					tt.change(&row)
					f.Add(row)
					if tt.busy {
						l.store.TryAcquire(dead.ID)
					}
					time.Sleep(tt.after)
					for range 2 {
						if rep := l.sweep(f, stateless); len(f.asks) != 0 || rep.ExitCode() != ExitDebt || !slices.Contains(reasons(rep), "alert:duplicate_lease") || l.only().RemoteID != dead.RemoteID {
							t.Errorf("exit %d, requests %v, %+v", rep.ExitCode(), f.asks, rep.Accounts)
						}
					}
				})
			})
		}
	}
}

// TestAReceiptOfACopyDeletesNothing: somebody began to delete the copy and stopped. Now
// both sandboxes of the lease are alive and hidden, and only the lease tells them apart.
func TestAReceiptOfACopyDeletesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFoggy()
		l := newLab(t, profile("one", f))
		dead := l.halt(lease.Running)
		f.hidden[dead.RemoteID] = true
		var row provider.Sandbox
		f.Edit(dead.RemoteID, func(sb *provider.Sandbox) { row = *sb })
		row.ID, row.Phase = "copy", provider.PhaseRemoving
		f.Add(row)
		l.sweep(f, false)
		if open, _ := l.store.Receipts(); len(open) != 1 || open[0].RemoteID != "copy" {
			t.Fatalf("open %v", open)
		}
		f.hidden["copy"] = true
		f.Edit("copy", func(sb *provider.Sandbox) { sb.Phase = provider.PhaseReady })
		for range 2 {
			if rep := l.sweep(f, false); len(f.asks) != 0 || rep.ExitCode() != ExitDebt || !slices.Contains(reasons(rep), "alert:duplicate_lease") {
				t.Errorf("exit %d, requests %v, %+v", rep.ExitCode(), f.asks, rep.Accounts)
			}
		}
	})
}

// TestAnOpenDeletionTellsOfATwin: a host without leases has asked for one sandbox, and
// the cloud hides it. Now a second one of the same lease comes up in the scan.
func TestAnOpenDeletionTellsOfATwin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFoggy()
		l := newLab(t, profile("one", f))
		dead := l.halt(lease.Running)
		if err := l.store.Disk().RemoveAll(l.store.Path(dead.ID)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(48 * time.Minute)
		f.DeletePolls = 1 << 20
		l.sweep(f, true)
		var row provider.Sandbox
		f.Edit(dead.RemoteID, func(sb *provider.Sandbox) { row = *sb })
		row.ID, f.hidden[dead.RemoteID] = "copy", true
		f.Add(row)
		for range 2 {
			if rep := l.sweep(f, true); f.asks["copy"] != 0 || rep.ExitCode() != ExitDebt || !slices.Contains(reasons(rep), "alert:duplicate_lease") {
				t.Errorf("exit %d, requests %v, %+v", rep.ExitCode(), f.asks, rep.Accounts)
			}
		}
		f.DeletePolls = 0 // the first one ends, and then the other one is alone
		l.sweep(f, true)
		if rep := l.sweep(f, true); rep.ExitCode() != ExitOK || len(f.IDs()) != 0 {
			t.Errorf("exit %d, left %v, %+v", rep.ExitCode(), f.IDs(), rep.Accounts)
		}
	})
}

// mixedUp answers about one sandbox with the ID of another one, or with none. The
// labels are the right ones, so only the ID gives it away.
type mixedUp struct {
	*foggy
	says     string
	on       string // inspect or delete
	from     int    // the first wrong answer
	op       string // for a deletion that goes on
	answered int
}

func (m *mixedUp) Inspect(ctx context.Context, ref provider.Ref) (provider.Observation, error) {
	obs, err := m.foggy.Inspect(ctx, ref)
	if m.answered++; m.on == "inspect" && m.answered >= m.from {
		obs.Ref.ID = m.says
	}
	return obs, err
}

func (m *mixedUp) Delete(ctx context.Context, ref provider.Ref, key string) (provider.Observation, error) {
	if m.on != "delete" {
		return m.foggy.Delete(ctx, ref, key)
	}
	m.asks[ref.ID]++
	return provider.Observation{Ref: provider.Ref{ID: m.says, DeleteOp: m.op}, Phase: provider.PhaseGone}, nil
}

// TestAnAnswerAboutAnotherSandboxAllowsNothing in the reaper, for a lease and for a
// receipt. A hidden sandbox is known by that answer alone.
func TestAnAnswerAboutAnotherSandboxAllowsNothing(t *testing.T) {
	for _, says := range []string{"vm-2", ""} {
		for _, stateless := range []bool{false, true} {
			for _, end := range []provider.Phase{provider.PhaseReady, provider.PhaseRemoving, provider.PhaseGone} {
				t.Run(fmt.Sprintf("%q/stateless=%v/%s", says, stateless, end), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						f := &mixedUp{foggy: newFoggy(), says: says, on: "inspect", from: 1 << 30}
						l := newLab(t, profile("one", f))
						dead := l.halt(lease.Running)
						f.hidden[dead.RemoteID], f.from = true, 0
						f.Edit(dead.RemoteID, func(sb *provider.Sandbox) { sb.Phase = end })
						if stateless {
							l.store.KeepReceipt(lease.Receipt{Account: f.Key, RemoteID: dead.RemoteID, Lease: dead.ID, Asked: time.Now().UTC()})
						}
						time.Sleep(48 * time.Minute)
						for range 2 {
							rep := l.sweep(f, stateless)
							open, _ := l.store.Receipts()
							if len(f.asks) != 0 || rep.ExitCode() != ExitDebt || rep.Accounts[0].Alerts != 1 || l.only().Phase != lease.Running || (len(open) == 1) != stateless {
								t.Errorf("exit %d, requests %v, lease %s, open %v, %+v", rep.ExitCode(), f.asks, l.only().Phase, open, rep.Accounts)
							}
						}
					})
				})
			}
		}
	}
}

// TestADeleteReplyAboutAnotherSandboxProvesNothing: the request was right, but the reply
// calls another sandbox gone.
func TestADeleteReplyAboutAnotherSandboxProvesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &mixedUp{foggy: newFoggy(), says: "vm-2", on: "delete"}
		l := newLab(t, profile("one", f))
		res := l.wave(t.Context(), 1, nil)
		if ExitCode(res, false) != ExitDebt || res[0].Lease.Phase != lease.Deleting || len(f.asks) != 1 {
			t.Errorf("a run: exit %d, requests %v, %+v", ExitCode(res, false), f.asks, res[0].Lease)
		}
		for _, stateless := range []bool{false, true} {
			time.Sleep(48 * time.Minute)
			if rep := l.sweep(f, stateless); rep.ExitCode() != ExitDebt || rep.Accounts[0].Alerts != 1 || l.only().Phase != lease.Deleting {
				t.Errorf("stateless %v: exit %d, %+v", stateless, rep.ExitCode(), rep.Accounts)
			}
		}
	})
}

// TestARunRefusesAnAnswerAboutAnotherSandbox at the boot, at the end, and in a collect.
// It must not learn the other ID either.
func TestARunRefusesAnAnswerAboutAnotherSandbox(t *testing.T) {
	for _, says := range []string{"vm-2", ""} {
		for from, outcome := range map[int]lease.Outcome{1: lease.OutcomeInfraFailed, 2: lease.OutcomeOK} {
			t.Run(fmt.Sprintf("%q/look %d", says, from), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := &mixedUp{foggy: newFoggy(), says: says, on: "inspect", from: from}
					l := newLab(t, profile("one", f))
					res := l.wave(t.Context(), 1, nil)
					ls := res[0].Lease
					if len(f.asks) != 0 || ExitCode(res, false) != ExitDebt || ls.RemoteID != "vm0001" || ls.Outcome != outcome || len(l.log("alert")) != 1 || from == 1 && f.Calls("exec") != 0 {
						t.Errorf("exit %d, requests %v, %d commands, %+v", ExitCode(res, false), f.asks, f.Calls("exec"), ls)
					}
				})
			})
		}
		t.Run(fmt.Sprintf("%q/collect", says), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := &mixedUp{foggy: newFoggy(), says: says, on: "inspect", from: 1 << 30}
				l := newLab(t, profile("one", f))
				dead := l.halt(lease.Running)
				execs := f.Calls("exec")
				f.from = 0
				res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false)
				if err == nil || !res.Lease.Debt() || len(f.asks) != 0 || f.Calls("exec") != execs || len(l.log("alert")) != 1 {
					t.Errorf("requests %v, %d commands, %+v %v", f.asks, f.Calls("exec")-execs, res.Lease, err)
				}
			})
		})
	}
}

// TestATamperedReceiptIsNoCleanSweep: the ID in the receipt is one byte off. The cloud
// calls that sandbox gone, while the real one lives on.
func TestATamperedReceiptIsNoCleanSweep(t *testing.T) {
	for _, stateless := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			f := newFoggy()
			l := newLab(t, profile("one", f))
			dead := l.halt(lease.Running)
			f.hidden[dead.RemoteID] = true
			if err := errors.Join(
				l.store.KeepReceipt(lease.Receipt{Account: f.Key, RemoteID: dead.RemoteID, Lease: dead.ID, Asked: time.Now().UTC()}),
				l.store.Disk().RemoveAll(l.store.Path(dead.ID)), // another host has the lease
			); err != nil {
				t.Fatal(err)
			}
			dir := filepath.Join(l.store.Dir(), "deletions")
			files, err := l.store.Disk().Entries(dir)
			if err != nil || len(files) != 1 {
				t.Fatal(files, err)
			}
			file := filepath.Join(dir, files[0].Name)
			raw, _ := l.store.Disk().ReadFile(file)
			l.store.Disk().WriteAtomic(file, []byte(strings.Replace(string(raw), "vm0001", "vm0002", 1)), 0o600, false)
			for range 2 {
				rep := l.sweep(f, stateless)
				last := rep.Accounts[len(rep.Accounts)-1]
				if rep.ExitCode() != ExitDebt || last.Failed != 1 || !strings.Contains(strings.Join(last.Errors, "\n"), files[0].Name) || !l.store.Disk().Exists(file) || len(f.IDs()) != 1 {
					t.Errorf("stateless %v: exit %d, %+v", stateless, rep.ExitCode(), rep.Accounts)
				}
			}
		})
	}
}

// vague gives answers of its own to the questions of a run, one after the other. The
// last one repeats, and nil hands the question on.
type vague struct {
	*foggy
	answers []func(provider.Ref) (provider.Observation, error)
	seen    int
}

func (v *vague) Inspect(ctx context.Context, ref provider.Ref) (provider.Observation, error) {
	say := v.answers[min(v.seen, len(v.answers)-1)]
	if v.seen++; say == nil {
		return v.foggy.Inspect(ctx, ref)
	}
	return say(ref)
}

// TestOnlyAnOutageLetsTheBootProofCount: the labels were right at the boot. At the end
// the cloud does answer, but the answer proves nothing. Then nothing is deleted.
func TestOnlyAnOutageLetsTheBootProofCount(t *testing.T) {
	silent := func(f provider.Fault) func(provider.Ref) (provider.Observation, error) {
		return func(ref provider.Ref) (provider.Observation, error) { return provider.Observation{Ref: ref}, &f }
	}
	bare := func(f provider.Fault) func(provider.Ref) (provider.Observation, error) {
		return func(ref provider.Ref) (provider.Observation, error) {
			return provider.Observation{Ref: ref, Phase: provider.PhaseReady, Created: time.Now()}, &f
		}
	}
	noDate := provider.Fault{Kind: provider.FaultConfig, Effect: provider.EffectAccepted, Op: "inspect", Code: "no_delete_at"}
	away := provider.Fault{Kind: provider.FaultRetryable, Status: 503}
	for name, tt := range map[string]struct {
		end func(provider.Ref) (provider.Observation, error)
		ok  bool
	}{
		"no labels and no delete time":    {bare(noDate), false},
		"no labels and a passing error":   {bare(away), false},
		"no labels and no network":        {bare(provider.Fault{Kind: provider.FaultRetryable}), false},
		"ambiguous HTTP 200":              {silent(provider.Fault{Kind: provider.FaultTerminal, Status: 200, Code: "ambiguous_reply"}), false},
		"HTTP 200 without the right JSON": {silent(provider.Fault{Kind: provider.FaultTerminal, Status: 200}), false},
		"HTTP 200 that breaks off":        {silent(provider.Fault{Kind: provider.FaultRetryable, Status: 200}), false},
		"unclear HTTP 404":                {silent(provider.Fault{Kind: provider.FaultRetryable, Status: 404}), false},
		"unclear HTTP 409":                {silent(provider.Fault{Kind: provider.FaultRetryable, Status: 409}), false},
		"a revoked key":                   {silent(provider.Fault{Kind: provider.FaultAuth, Effect: provider.EffectRejected, Status: 401}), false},
		"a redirect":                      {silent(provider.Fault{Kind: provider.FaultTerminal, Status: 302}), false},
		"HTTP 503":                        {silent(away), true},
		"HTTP 429":                        {silent(provider.Fault{Kind: provider.FaultRateLimited, Effect: provider.EffectRejected, Status: 429}), true},
		"no network":                      {silent(provider.Fault{Kind: provider.FaultRetryable}), true},
		"no answer in time":               {silent(provider.Fault{Kind: provider.FaultCanceled, Err: context.DeadlineExceeded}), true},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := &vague{foggy: newFoggy(), answers: []func(provider.Ref) (provider.Observation, error){nil, tt.end}}
				l := newLab(t, profile("one", f))
				res := l.wave(t.Context(), 1, nil)
				code, alerts := ExitDebt, 1
				if tt.ok {
					code, alerts = ExitOK, 0
				}
				if (len(f.asks) == 1) != tt.ok || (len(f.IDs()) == 0) != tt.ok || ExitCode(res, false) != code || len(l.log("alert")) != alerts || res[0].Lease.Outcome != lease.OutcomeOK {
					t.Errorf("exit %d, requests %v, left %v, alerts %v, %+v", ExitCode(res, false), f.asks, f.IDs(), l.log("alert"), res[0].Lease)
				}
			})
		})
	}
	// The last word before the outage is the one that counts, not the best one.
	for name, last := range map[string]func(provider.Ref) (provider.Observation, error){
		"no labels":          bare(noDate),
		"ambiguous HTTP 200": silent(provider.Fault{Kind: provider.FaultTerminal, Status: 200, Code: "ambiguous_reply"}),
	} {
		t.Run("boot ends with "+name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := &vague{foggy: newFoggy(), answers: []func(provider.Ref) (provider.Observation, error){nil, last, silent(away)}}
				f.BootPolls = 5
				l := newLab(t, profile("one", f))
				if res := l.wave(t.Context(), 1, nil); len(f.asks) != 0 || len(f.IDs()) != 1 || ExitCode(res, false) != ExitDebt {
					t.Errorf("exit %d, requests %v, left %v", ExitCode(res, false), f.asks, f.IDs())
				}
			})
		})
	}
}

// TestAReceiptOutlivesTheTrouble: the lease never learned its sandbox, so only the
// receipt tells that there was one. It must stay until the lease has its end.
func TestAReceiptOutlivesTheTrouble(t *testing.T) {
	const id = "vm0001"
	for name, tt := range map[string]struct {
		hurt   func(l *lab, f *foggy, dead lease.Lease) (heal func())
		sweeps int // in trouble
	}{
		"unhealthy and listed": {func(_ *lab, f *foggy, _ lease.Lease) func() {
			f.Edit(id, func(sb *provider.Sandbox) { sb.Unhealthy = true })
			return func() {}
		}, 1},
		"broken scan": {func(_ *lab, f *foggy, _ lease.Lease) func() {
			f.Vanish(id)
			f.ListBreaksAfter = 1
			return func() { f.ListBreaksAfter = 0 }
		}, 3},
		"busy lease": {func(l *lab, f *foggy, dead lease.Lease) func() {
			held, ok, err := l.store.TryAcquire(dead.ID)
			if !ok || err != nil {
				l.t.Fatal(ok, err)
			}
			f.Vanish(id)
			return func() { held.Release(l.t.Context()) }
		}, 3},
		"busy lease, alive and hidden": {func(l *lab, f *foggy, dead lease.Lease) func() {
			held, ok, err := l.store.TryAcquire(dead.ID)
			if !ok || err != nil {
				l.t.Fatal(ok, err)
			}
			f.hidden[id] = true
			return func() { held.Release(l.t.Context()) }
		}, 3},
		"the adoption can't be written": {func(l *lab, f *foggy, dead lease.Lease) func() {
			f.Vanish(id)
			l.store.Disk().Spoil(l.store.Path(dead.ID), errors.New("disk full"))
			return func() { l.store.Disk().Spoil(l.store.Path(dead.ID), nil) }
		}, 3},
	} {
		for _, stateless := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/stateless=%v", name, stateless), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := newFoggy()
					l := newLab(t, profile("one", f))
					dead := l.halt(lease.Creating)
					if err := l.store.KeepReceipt(lease.Receipt{Account: f.Key, RemoteID: id, Lease: dead.ID, Asked: time.Now().UTC()}); err != nil {
						t.Fatal(err)
					}
					time.Sleep(48 * time.Minute)
					heal := tt.hurt(l, f, dead)
					for i := range tt.sweeps {
						rep := l.sweep(f, stateless)
						open, err := l.store.Receipts()
						if err != nil || len(open) != 1 || open[0].RemoteID != id || rep.ExitCode() != ExitDebt || l.only().Phase != lease.Creating {
							t.Fatalf("sweep %d: exit %d, open %v, lease %s, %+v %v", i+1, rep.ExitCode(), open, l.only().Phase, rep.Accounts, err)
						}
					}
					heal()
					rep := l.sweep(f, false)
					open, err := l.store.Receipts()
					if ls := l.only(); err != nil || rep.ExitCode() != ExitOK || len(open) != 0 || len(f.IDs()) != 0 || ls.Phase != lease.Deleted || ls.RemoteID != id || ls.Evidence == lease.EvidenceNeverExists {
						t.Errorf("after the trouble: exit %d, open %v, left %v, %+v, %+v %v", rep.ExitCode(), open, f.IDs(), ls, rep.Accounts, err)
					}
				})
			})
		}
	}
}

// TestTwoReceiptsOfOneLeaseBothEnd: neither may wait for the other one for ever, and
// the last of them still tells the lease that it had a sandbox.
func TestTwoReceiptsOfOneLeaseBothEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFoggy()
		l := newLab(t, profile("one", f))
		dead := l.halt(lease.Creating)
		f.Vanish("vm0001")
		for _, id := range []string{"vm0001", "vm0002"} {
			if err := l.store.KeepReceipt(lease.Receipt{Account: f.Key, RemoteID: id, Lease: dead.ID, Asked: time.Now().UTC()}); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(48 * time.Minute)
		if rep := l.sweep(f, false); rep.ExitCode() != ExitDebt || l.only().Phase != lease.Creating {
			t.Errorf("exit %d, lease %s, %+v", rep.ExitCode(), l.only().Phase, rep.Accounts)
		}
		rep := l.sweep(f, false)
		if open, _ := l.store.Receipts(); rep.ExitCode() != ExitOK || len(open) != 0 || l.only().Phase != lease.Deleted {
			t.Errorf("exit %d, open %v, %+v, %+v", rep.ExitCode(), open, l.only(), rep.Accounts)
		}
	})
}

// TestACopyIsFoundWhereverItShows: two sandboxes carry the proof of one lease. The list
// shows one of them or none, and a receipt or a lease tells of the other one.
func TestACopyIsFoundWhereverItShows(t *testing.T) {
	keep := func(l *lab, f *foggy, id, leaseID string) {
		l.t.Helper()
		if err := l.store.KeepReceipt(lease.Receipt{Account: f.Key, RemoteID: id, Lease: leaseID, Asked: time.Now().UTC()}); err != nil {
			l.t.Fatal(err)
		}
	}
	clone := func(f *foggy, id string, phase provider.Phase) {
		var row provider.Sandbox
		f.Edit(id, func(sb *provider.Sandbox) { row = *sb })
		row.ID, row.Phase = "copy", phase
		f.Add(row)
	}
	for name, tt := range map[string]struct {
		after time.Duration
		setup func(l *lab, f *foggy, dead lease.Lease)
		only  string // "stateless", "leases" or "" for both
	}{
		"active copy listed, original in a receipt": {time.Minute, func(l *lab, f *foggy, dead lease.Lease) {
			clone(f, dead.RemoteID, provider.PhaseReady)
			f.hidden[dead.RemoteID] = true
			keep(l, f, dead.RemoteID, dead.ID)
		}, ""},
		"expired copy listed, original in a receipt": {48 * time.Minute, func(l *lab, f *foggy, dead lease.Lease) {
			clone(f, dead.RemoteID, provider.PhaseReady)
			f.hidden[dead.RemoteID] = true
			keep(l, f, dead.RemoteID, dead.ID)
		}, ""},
		"active copy listed, original in a lease": {20 * time.Minute, func(_ *lab, f *foggy, dead lease.Lease) {
			clone(f, dead.RemoteID, provider.PhaseReady)
			f.hidden[dead.RemoteID] = true
		}, ""},
		"expired copy listed, original in a lease": {48 * time.Minute, func(_ *lab, f *foggy, dead lease.Lease) {
			clone(f, dead.RemoteID, provider.PhaseReady)
			f.hidden[dead.RemoteID] = true
		}, ""},
		"active copy listed, original in a busy lease": {time.Minute, func(l *lab, f *foggy, dead lease.Lease) {
			clone(f, dead.RemoteID, provider.PhaseReady)
			f.hidden[dead.RemoteID] = true
			l.store.TryAcquire(dead.ID)
		}, ""},
		"gone copy listed, original listed": {48 * time.Minute, func(_ *lab, f *foggy, dead lease.Lease) {
			clone(f, dead.RemoteID, provider.PhaseGone)
		}, ""},
		"gone copy listed, original in a receipt": {48 * time.Minute, func(l *lab, f *foggy, dead lease.Lease) {
			clone(f, dead.RemoteID, provider.PhaseGone)
			f.hidden[dead.RemoteID] = true
			keep(l, f, dead.RemoteID, dead.ID)
		}, ""},
		"gone copy listed, original in a lease": {48 * time.Minute, func(_ *lab, f *foggy, dead lease.Lease) {
			clone(f, dead.RemoteID, provider.PhaseGone)
			f.hidden[dead.RemoteID] = true
		}, "leases"},
		"both hidden, the copy in a receipt of another lease": {48 * time.Minute, func(l *lab, f *foggy, dead lease.Lease) {
			clone(f, dead.RemoteID, provider.PhaseReady)
			f.hidden[dead.RemoteID], f.hidden["copy"] = true, true
			keep(l, f, dead.RemoteID, dead.ID)
			time.Sleep(time.Second)
			keep(l, f, "copy", provider.NewLeaseID())
		}, ""},
	} {
		for _, stateless := range []bool{true, false} {
			if tt.only != "" && (tt.only == "stateless") != stateless {
				continue
			}
			t.Run(fmt.Sprintf("%s/stateless=%v", name, stateless), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := newFoggy()
					l := newLab(t, profile("one", f))
					dead := l.halt(lease.Running)
					tt.setup(l, f, dead)
					before, _ := l.store.Receipts()
					time.Sleep(tt.after)
					for i := range 2 {
						rep := l.sweep(f, stateless)
						open, _ := l.store.Receipts()
						if len(f.asks) != 0 || rep.ExitCode() == ExitOK || !slices.Contains(reasons(rep), "alert:duplicate_lease") || len(f.IDs()) != 2 || len(open) != len(before) || l.only().Phase != lease.Running {
							t.Errorf("sweep %d: exit %d, requests %v, left %v, open %v, %+v", i+1, rep.ExitCode(), f.asks, f.IDs(), open, rep.Accounts)
						}
					}
				})
			})
		}
	}
}

// TestAHiddenCopyIsFoundBeforeTheFirstRequest: one sandbox is due. Another one got its labels
// and is hidden, so only a look tells. It must come before the request, not after it.
func TestAHiddenCopyIsFoundBeforeTheFirstRequest(t *testing.T) {
	for _, known := range []string{"receipt", "running deletion", "lease"} { // what tells of the copy
		for _, listed := range []bool{true, false} { // the first sandbox
			for _, stateless := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/listed=%v/stateless=%v", known, listed, stateless), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						l, f, first, second := twoOfOneLease(t, known)
						if !listed {
							f.hidden[first.RemoteID] = true
							l.keep(f.Key, first.RemoteID, first.ID, "")
						}
						before, _ := l.store.Receipts()
						for i := range 2 {
							f.order = nil
							rep := l.sweep(f, stateless)
							open, _ := l.store.Receipts()
							if len(f.asks) != 0 || rep.ExitCode() != ExitDebt || !slices.Contains(reasons(rep), "alert:duplicate_lease") || !slices.Equal(f.IDs(), []string{first.RemoteID, second.RemoteID}) || len(open) != len(before) {
								t.Errorf("sweep %d: exit %d, order %q, left %v, open %v, %+v", i+1, rep.ExitCode(), f.order, f.IDs(), open, rep.Accounts)
							}
						}
					})
				})
			}
		}
	}
}

// twoOfOneLease gives a second, hidden sandbox the labels of the first one. Both are due. A
// receipt, one with an operation, or a lease of its own is all that tells of the second one.
func twoOfOneLease(t *testing.T, known string) (l *lab, f *foggy, first, second lease.Lease) {
	t.Helper()
	f = newFoggy()
	l = newLab(t, profile("one", f))
	first, second = l.halt(lease.Running), l.halt(lease.Running)
	var owner provider.Owner
	f.Edit(first.RemoteID, func(sb *provider.Sandbox) { owner = sb.Owner })
	relabel(f.Fake, second.RemoteID, owner)
	f.hidden[second.RemoteID] = true
	if known != "lease" {
		if err := l.store.Disk().RemoveAll(l.store.Path(second.ID)); err != nil {
			t.Fatal(err)
		}
		l.keep(f.Key, second.RemoteID, second.ID, map[string]string{"running deletion": "op1"}[known])
	}
	time.Sleep(48 * time.Minute)
	clear(f.looks)
	return l, f, first, second
}

func (l *lab) keep(k provider.AccountKey, id, leaseID, op string) {
	l.t.Helper()
	if err := l.store.KeepReceipt(lease.Receipt{Account: k, RemoteID: id, Lease: leaseID, DeleteOp: op, Asked: time.Now().UTC().Round(0)}); err != nil {
		l.t.Fatal(err)
	}
}

// TestALateAnswerStopsTheNextRequest: the first request fails, and nobody knew of a copy by
// then. The look at another deletion shows one, so no second request may leave.
func TestALateAnswerStopsTheNextRequest(t *testing.T) {
	for _, listed := range []bool{true, false} {
		for _, stateless := range []bool{true, false} {
			t.Run(fmt.Sprintf("listed=%v/stateless=%v", listed, stateless), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					l, f, first, second := twoOfOneLease(t, "running deletion")
					if !listed {
						f.hidden[first.RemoteID] = true
						l.keep(f.Key, first.RemoteID, first.ID, "")
					}
					f.late[second.RemoteID] = 1 // the short look before the request gets no answer
					f.Fail = func(op string, _ int) error {
						if op == "delete" {
							return fault(provider.FaultRetryable, provider.EffectUncertain)
						}
						return nil
					}
					f.order = nil
					rep := l.sweep(f, stateless)
					if f.asks[first.RemoteID] != 1 || f.asks[second.RemoteID] != 0 || rep.ExitCode() != ExitDebt || !slices.Contains(reasons(rep), "alert:duplicate_lease") {
						t.Errorf("exit %d, order %q, %+v", rep.ExitCode(), f.order, rep.Accounts)
					}
				})
			})
		}
	}
}

// TestAReceiptOutlivesANewOwner: the lease never learned its sandbox, and only a receipt has
// the ID. Then the sandbox gets the labels of another lease, and is deleted as that one's.
func TestAReceiptOutlivesANewOwner(t *testing.T) {
	const id = "vm0001"
	for name, change := range map[string]func(sb *provider.Sandbox){
		"unhealthy": func(sb *provider.Sandbox) { sb.Unhealthy = true },
		"removing":  func(sb *provider.Sandbox) { sb.Phase = provider.PhaseRemoving },
	} {
		for _, here := range []bool{false, true} { // the other lease is on this machine, and knows no sandbox either
			for _, stateless := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/here=%v/stateless=%v", name, here, stateless), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						f := newFoggy()
						l := newLab(t, profile("one", f))
						dead, other := l.halt(lease.Creating), l.stranger(l.pool)
						if here {
							l.halt(lease.Creating)
							f.Edit("vm0002", func(sb *provider.Sandbox) { other = sb.Owner })
							f.Vanish("vm0002")
						}
						l.keep(f.Key, id, dead.ID, "")
						relabel(f.Fake, id, other)
						f.Edit(id, change)
						rep := l.sweep(f, stateless)
						open, err := l.store.Receipts()
						if ls, _ := l.store.Get(dead.ID); err != nil || rep.ExitCode() != ExitDebt || ls.Phase != lease.Creating || !slices.ContainsFunc(open, func(r lease.Receipt) bool { return r.RemoteID == id && r.Lease == dead.ID }) {
							t.Errorf("sweep 1: exit %d, open %+v, lease %s, %+v %v", rep.ExitCode(), open, ls.Phase, rep.Accounts, err)
						}
						if slices.Contains(f.IDs(), id) {
							f.Vanish(id) // whoever began that deletion ends it
						}
						time.Sleep(48 * time.Minute)
						rep = l.sweep(f, false)
						open, err = l.store.Receipts()
						leases, _ := l.store.List()
						if err != nil || rep.ExitCode() != ExitOK || len(open) != 0 || slices.Contains(reasons(rep), "close:never_created") {
							t.Errorf("sweep 2: exit %d, open %+v, %+v %v", rep.ExitCode(), open, rep.Accounts, err)
						}
						for _, ls := range leases {
							if ls.Phase != lease.Deleted || ls.RemoteID != id || ls.Evidence == lease.EvidenceNeverExists {
								t.Errorf("lease %+v", ls)
							}
						}
					})
				})
			}
		}
	}
}

// TestALeaseOutlastsItsReceipt: a stateless sweep sees the end of the sandbox, but settles no
// lease. As long as the lease names that sandbox, no other one passes for it.
func TestALeaseOutlastsItsReceipt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFoggy()
		l := newLab(t, profile("one", f))
		dead := l.halt(lease.Running)
		var row provider.Sandbox
		f.Edit(dead.RemoteID, func(sb *provider.Sandbox) { row = *sb })
		row.ID = "copy"
		time.Sleep(48 * time.Minute)
		if rep := l.sweep(f, true); rep.ExitCode() != ExitOK || len(f.IDs()) != 0 {
			t.Fatalf("exit %d, left %v, %+v", rep.ExitCode(), f.IDs(), rep.Accounts)
		}
		f.Add(row)
		for range 2 {
			if rep := l.sweep(f, true); f.asks["copy"] != 0 || rep.ExitCode() != ExitDebt || !slices.Equal(reasons(rep), []string{"alert:duplicate_lease"}) {
				t.Errorf("exit %d, requests %v, %+v", rep.ExitCode(), f.asks, rep.Accounts)
			}
		}
		if res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false); err != nil || res.Lease.Phase != lease.Deleted {
			t.Fatalf("%+v %v", res.Lease, err)
		}
		if rep := l.sweep(f, true); rep.ExitCode() != ExitOK || len(f.IDs()) != 0 {
			t.Errorf("the lease is settled: exit %d, left %v, %+v", rep.ExitCode(), f.IDs(), rep.Accounts)
		}
	})
}

// stored reads the lease as it is on the disk, without the repair of a load.
func (l *lab) stored(id string) (ls lease.Lease) {
	l.t.Helper()
	raw, err := l.store.Disk().ReadFile(l.store.Path(id, "lease.json"))
	if err := errors.Join(err, json.Unmarshal(raw, &ls)); err != nil {
		l.t.Fatal(err)
	}
	return ls
}

// TestADeletedLeaseRemembersItsSandbox: the lease never learned the ID, and the deletion
// that a receipt tells of ends in this sweep. No request of ours names the sandbox.
func TestADeletedLeaseRemembersItsSandbox(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFoggy()
		l := newLab(t, profile("one", f))
		dead := l.halt(lease.Creating)
		l.keep(f.Key, "vm0001", dead.ID, "op1")
		f.DeletePolls = 1
		if _, err := f.Fake.Delete(t.Context(), provider.Ref{ID: "vm0001"}, "k"); err != nil {
			t.Fatal(err)
		}
		rep := l.sweep(f, false)
		if ls := l.stored(dead.ID); rep.ExitCode() != ExitOK || ls.Phase != lease.Deleted || ls.RemoteID != "vm0001" || ls.Validate() != nil {
			t.Errorf("exit %d, %+v, %+v", rep.ExitCode(), ls, rep.Accounts)
		}
	})
}

// TestALeaseLearnsItsSandboxFromABadEnd: only the scan knows the sandbox of the lease, and only a
// receipt the operation. The operation doesn't end well, and the lease must remember both.
func TestALeaseLearnsItsSandboxFromABadEnd(t *testing.T) {
	const id = "vm0001"
	stalled := &provider.Fault{Effect: provider.EffectAccepted, Op: "delete", Code: "deletion_blocked"}
	for name, tt := range map[string]struct {
		answer func(ref provider.Ref) (provider.Observation, error) // about the operation
		want   string
		op     string // that the next sweep asks about
	}{
		"ignored": {nil, "pending:abandoned_create", ""},
		"given up": {func(ref provider.Ref) (provider.Observation, error) {
			return provider.Observation{Ref: ref, Phase: provider.PhaseFailed}, stalled
		}, "failed:abandoned_create", ""},
		"blocked": {func(ref provider.Ref) (provider.Observation, error) {
			return provider.Observation{Ref: ref}, stalled
		}, "failed:abandoned_create", "op1"},
		"disputed": {func(provider.Ref) (provider.Observation, error) {
			return provider.Observation{Ref: provider.Ref{ID: "other"}, Phase: provider.PhaseReady}, nil
		}, "alert:unverified", "op1"},
	} {
		for _, at := range []lease.Phase{lease.Reserved, lease.Creating} {
			t.Run(name+"/"+string(at), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := &operated{foggy: newFoggy(), answer: tt.answer}
					l := newLab(t, profile("one", f))
					dead := l.halt(at)
					if at == lease.Reserved {
						owner, err := providertest.TestKeyring(t).Sign(provider.Owner{Provider: f.Key.Provider, AccountID: f.Key.AccountID, Pool: l.pool, Lease: dead.ID, Expires: dead.Expires})
						if err != nil {
							t.Fatal(err)
						}
						f.Add(provider.Sandbox{ID: id, Phase: provider.PhaseReady, RawLabels: owner.Labels(), Owner: owner})
					}
					l.keep(f.Key, id, dead.ID, "op1")
					rep := l.sweep(f, false)
					if a := rep.Accounts[0]; rep.ExitCode() != ExitDebt || len(f.asks) != 0 || !slices.Equal(reasons(rep), []string{tt.want}) || strings.Contains(strings.Join(a.Errors, " "), lease.ErrTransition.Error()) || strings.Contains(strings.Join(a.Errors, " "), "not on the disk") {
						t.Errorf("exit %d, requests %v, %+v", rep.ExitCode(), f.asks, a)
					}
					if ls := l.stored(dead.ID); ls.Phase != lease.Deleting || ls.RemoteID != id || ls.Cleanup != lease.CleanupBlocked || ls.Validate() != nil {
						t.Errorf("%+v", ls)
					}
					if open, err := l.store.Receipts(); err != nil || len(open) != 1 || open[0].DeleteOp != tt.op {
						t.Errorf("open %+v %v", open, err)
					}
				})
			})
		}
	}
}

// operated answers each question about an operation in its own way.
type operated struct {
	*foggy
	answer func(ref provider.Ref) (provider.Observation, error)
}

func (o *operated) Inspect(ctx context.Context, ref provider.Ref) (provider.Observation, error) {
	if ref.DeleteOp != "" && o.answer != nil {
		return o.answer(ref)
	}
	return o.foggy.Inspect(ctx, ref)
}

// TestADeletionOfOthersLeavesTheLeaseAsItIs: somebody else began to delete the sandbox of a
// fresh lease, and it came back. Nobody here has asked for anything, so a collect may come.
func TestADeletionOfOthersLeavesTheLeaseAsItIs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFoggy()
		l := newLab(t, profile("one", f))
		dead := l.halt(lease.Running)
		f.hidden[dead.RemoteID] = true
		f.Edit(dead.RemoteID, func(sb *provider.Sandbox) { sb.Phase = provider.PhaseRemoving })
		f.OnCall = func(op string, _ provider.Ref) {
			if op == "inspect" {
				time.AfterFunc(time.Nanosecond, func() { f.Edit(dead.RemoteID, func(sb *provider.Sandbox) { sb.Phase = provider.PhaseReady }) })
			}
		}
		if rep := l.sweep(f, false); rep.ExitCode() != ExitDebt || len(f.asks) != 0 {
			t.Errorf("exit %d, requests %v, %+v", rep.ExitCode(), f.asks, rep.Accounts)
		}
		if ls := l.stored(dead.ID); ls.Phase != lease.Running || ls.Cleanup != lease.CleanupPending || ls.Validate() != nil {
			t.Errorf("%+v", ls)
		}
		if rep := l.sweep(f, false); !slices.Equal(reasons(rep), []string{"keep:collect_grace"}) {
			t.Errorf("%+v", rep.Accounts)
		}
	})
}

// TestTheDiskMayComeBackDuringADelete: it refuses only the note that a delete begins. What
// comes after it still makes one story.
func TestTheDiskMayComeBackDuringADelete(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFoggy()
		l := newLab(t, profile("one", f))
		f.DeletePolls = 1 << 20
		dir := ""
		f.OnCall = func(op string, _ provider.Ref) {
			if op == "inspect" && l.only().Phase == lease.Running { // the last look before the delete
				dir = l.store.Path(l.only().ID)
				l.store.Disk().Spoil(dir, errors.New("disk full"))
			}
			if op == "delete" {
				l.store.Disk().Spoil(dir, nil)
			}
		}
		res := l.wave(t.Context(), 1, nil)
		ls := l.stored(res[0].Lease.ID)
		if ExitCode(res, false) != ExitDebt || dir == "" || ls.Validate() != nil || ls.Phase != lease.Deleting || ls.DeleteOp == "" || ls.Cleanup != lease.CleanupRemoving || ls.Outcome != lease.OutcomeOK {
			t.Errorf("exit %d, %+v", ExitCode(res, false), ls)
		}
	})
}

// TestARemovalNextToATwinKeepsItsReceipt: the proven sandbox is on its way out, and a row without
// a proof names its lease too. Later the cloud hides both, and the sandbox still lives.
func TestARemovalNextToATwinKeepsItsReceipt(t *testing.T) {
	for _, stateless := range []bool{false, true} {
		for _, stays := range []bool{false, true} { // the twin stays in the list
			t.Run(fmt.Sprintf("stateless=%v/stays=%v", stateless, stays), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := newFoggy()
					l := newLab(t, profile("one", f))
					dead := l.halt(lease.Running)
					if err := l.store.Disk().RemoveAll(l.store.Path(dead.ID)); err != nil { // another host has the lease
						t.Fatal(err)
					}
					f.Edit(dead.RemoteID, func(sb *provider.Sandbox) { sb.Phase = provider.PhaseRemoving })
					f.Add(provider.Sandbox{ID: "twin", Phase: provider.PhaseReady, RawLabels: map[string]string{provider.LabelPool: l.pool, provider.LabelLease: dead.ID}})
					check := func(when string) {
						t.Helper()
						rep := l.sweep(f, stateless)
						if open, err := l.store.Receipts(); err != nil || rep.ExitCode() != ExitDebt || len(f.asks) != 0 || len(open) != 1 || open[0].RemoteID != dead.RemoteID || open[0].Lease != dead.ID {
							t.Errorf("%s: exit %d, requests %v, open %+v, %+v %v", when, rep.ExitCode(), f.asks, open, rep.Accounts, err)
						}
					}
					check("listed")
					check("listed again")
					f.hidden[dead.RemoteID] = true
					if !stays {
						f.Vanish("twin")
					}
					check("hidden")
					f.Vanish(dead.RemoteID)
					f.Vanish("twin")
					rep := l.sweep(f, stateless)
					if open, err := l.store.Receipts(); err != nil || rep.ExitCode() != ExitOK || len(open) != 0 {
						t.Errorf("gone: exit %d, open %+v, %+v %v", rep.ExitCode(), open, rep.Accounts, err)
					}
				})
			})
		}
	}
}

// TestATwinHidesNoRemovalFromTheNextSweep: this machine has the lease of a sandbox that somebody
// else removes. A twin makes the sweep leave that lease alone, and a stateless one settles none.
func TestATwinHidesNoRemovalFromTheNextSweep(t *testing.T) {
	for name, twin := range map[string]func(l *lab, f *foggy, dead lease.Lease){
		"a row without a proof": func(l *lab, f *foggy, dead lease.Lease) {
			f.Add(provider.Sandbox{ID: "twin", Phase: provider.PhaseReady, RawLabels: map[string]string{provider.LabelPool: l.pool, provider.LabelLease: dead.ID}})
		},
		"a receipt": func(l *lab, f *foggy, dead lease.Lease) { l.keep(f.Key, "twin", dead.ID, "") },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFoggy()
				l := newLab(t, profile("one", f))
				dead := l.halt(lease.Running)
				f.Edit(dead.RemoteID, func(sb *provider.Sandbox) { sb.Phase = provider.PhaseRemoving })
				twin(l, f, dead)
				check := func(when string, stateless bool) {
					t.Helper()
					rep := l.sweep(f, stateless)
					open, err := l.store.Receipts()
					kept := slices.ContainsFunc(open, func(r lease.Receipt) bool { return r.RemoteID == dead.RemoteID && r.Lease == dead.ID })
					if err != nil || !kept || rep.ExitCode() != ExitDebt || len(f.asks) != 0 || l.only().Phase != lease.Running {
						t.Errorf("%s: exit %d, requests %v, open %+v, %+v %v", when, rep.ExitCode(), f.asks, open, rep.Accounts, err)
					}
				}
				check("listed", false)
				f.hidden[dead.RemoteID] = true
				check("only the twin is listed", false)
				f.Vanish("twin")
				check("both hidden", true)
				check("both hidden, once more", true)
				f.Vanish(dead.RemoteID)
				rep := l.sweep(f, false)
				if open, err := l.store.Receipts(); err != nil || rep.ExitCode() != ExitOK || len(open) != 0 || l.only().Phase != lease.Deleted {
					t.Errorf("gone: exit %d, open %+v, lease %s, %+v %v", rep.ExitCode(), open, l.only().Phase, rep.Accounts, err)
				}
			})
		})
	}
}

// TestAGoneTwinWithoutAProofCountsToo: a row names the lease of a due sandbox, has no proof, and
// its own sandbox is gone. provider.Find refuses such a pair, so the reaper must too.
func TestAGoneTwinWithoutAProofCountsToo(t *testing.T) {
	for _, id := range []string{"aaa", "zzz"} { // listed before and after the proven one
		for _, hidden := range []bool{false, true} { // the proven one
			for _, stateless := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/hidden=%v/stateless=%v", id, hidden, stateless), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						f := newFoggy()
						l := newLab(t, profile("one", f))
						dead := l.halt(lease.Running)
						if f.hidden[dead.RemoteID] = hidden; hidden && stateless {
							l.keep(f.Key, dead.RemoteID, dead.ID, "")
						}
						f.Add(provider.Sandbox{ID: id, Phase: provider.PhaseGone, RawLabels: map[string]string{provider.LabelPool: l.pool, provider.LabelLease: dead.ID}})
						time.Sleep(48 * time.Minute)
						for range 2 {
							if rep := l.sweep(f, stateless); len(f.asks) != 0 || rep.ExitCode() != ExitDebt || !slices.Equal(reasons(rep), []string{"alert:duplicate_lease"}) || l.only().Phase != lease.Running {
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
}

// echoing lists one more row, which may have the ID of another one.
type echoing struct {
	*foggy
	row   provider.Sandbox
	first bool // before all others
}

func (e *echoing) List(ctx context.Context, pool string) iter.Seq2[provider.Sandbox, error] {
	return func(yield func(provider.Sandbox, error) bool) {
		if e.first && !yield(e.row, nil) {
			return
		}
		for sb, err := range e.foggy.List(ctx, pool) {
			if !yield(sb, err) {
				return
			}
		}
		if !e.first {
			yield(e.row, nil)
		}
	}
}

// TestAGoneRowWithTheSameIDIsNoEcho: a due sandbox has two rows, and the one without a proof says
// that it is gone. provider.Find refuses that pair, although both have the same ID.
func TestAGoneRowWithTheSameIDIsNoEcho(t *testing.T) {
	for _, first := range []bool{false, true} {
		for _, stateless := range []bool{false, true} {
			for _, removing := range []bool{false, true} {
				t.Run(fmt.Sprintf("first=%v/stateless=%v/removing=%v", first, stateless, removing), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						f := newFoggy()
						l := newLab(t, profile("one", f))
						dead := l.halt(lease.Running)
						if removing {
							f.Edit(dead.RemoteID, func(sb *provider.Sandbox) { sb.Phase = provider.PhaseRemoving })
						}
						both := &echoing{foggy: f, first: first, row: provider.Sandbox{
							ID: dead.RemoteID, Phase: provider.PhaseGone, RawLabels: map[string]string{provider.LabelPool: l.pool, provider.LabelLease: dead.ID},
						}}
						if _, _, err := provider.Find(t.Context(), both, l.pool, dead.ID); err == nil {
							t.Fatal("provider.Find accepts the pair")
						}
						time.Sleep(48 * time.Minute)
						for range 2 {
							rep := l.sweep(both, stateless)
							if a := rep.Accounts[0]; len(f.asks) != 0 || rep.ExitCode() != ExitDebt || a.Alerts != 1 || !slices.Contains(reasons(rep), "alert:duplicate_lease") || l.only().Phase != lease.Running {
								t.Errorf("exit %d, requests %v, lease %s, %+v", rep.ExitCode(), f.asks, l.only().Phase, a)
							}
							if open, err := l.store.Receipts(); err != nil || (len(open) == 1) != removing {
								t.Errorf("open %+v %v", open, err)
							}
						}
						if removing {
							return
						}
						if rep := l.sweep(f, stateless); rep.ExitCode() != ExitOK || len(f.IDs()) != 0 {
							t.Errorf("alone again: exit %d, left %v, %+v", rep.ExitCode(), f.IDs(), rep.Accounts)
						}
					})
				})
			}
		}
	}
}

// TestAGoneRowOfItsOwnClosesALease: the cloud drops the proof from the row of a sandbox that has
// ended. That is no twin, so the lease must still get its end.
func TestAGoneRowOfItsOwnClosesALease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFoggy()
		l := newLab(t, profile("one", f))
		dead := l.halt(lease.Running)
		f.Edit(dead.RemoteID, func(sb *provider.Sandbox) {
			sb.Phase, sb.Owner = provider.PhaseGone, provider.Owner{}
			sb.RawLabels = map[string]string{provider.LabelPool: l.pool, provider.LabelLease: dead.ID}
		})
		if rep := l.sweep(f, false); rep.ExitCode() != ExitOK || !slices.Equal(reasons(rep), []string{"close:gone"}) || l.only().Phase != lease.Deleted {
			t.Errorf("exit %d, lease %s, %+v", rep.ExitCode(), l.only().Phase, rep.Accounts)
		}
	})
}

// TestALeaseLeftAloneStillTellsOfACopy: the sweep can't settle the lease of the hidden copy, as a
// process holds it or the scan shows a twin of it. A look at the copy must come first anyway.
func TestALeaseLeftAloneStillTellsOfACopy(t *testing.T) {
	for _, busy := range []bool{true, false} {
		t.Run(fmt.Sprintf("busy=%v", busy), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l, f, first, second := twoOfOneLease(t, "lease")
				if busy {
					if _, ok, err := l.store.TryAcquire(second.ID); !ok || err != nil {
						t.Fatal(ok, err)
					}
				} else {
					owner, err := providertest.TestKeyring(t).Sign(provider.Owner{Provider: f.Key.Provider, AccountID: f.Key.AccountID, Pool: l.pool, Lease: second.ID, Expires: second.Expires})
					if err != nil {
						t.Fatal(err)
					}
					f.Add(provider.Sandbox{ID: "twin", Phase: provider.PhaseReady, RawLabels: owner.Labels(), Owner: owner})
				}
				for i := range 2 {
					clear(f.glances)
					rep := l.sweep(f, false)
					if len(f.asks) != 0 || f.glances[second.RemoteID] != 1 || rep.ExitCode() != ExitDebt || !slices.Contains(reasons(rep), "alert:duplicate_lease") || !slices.Contains(f.IDs(), first.RemoteID) {
						t.Errorf("sweep %d: exit %d, requests %v, glances %v, left %v, %+v", i+1, rep.ExitCode(), f.asks, f.glances, f.IDs(), rep.Accounts)
					}
				}
			})
		})
	}
}

// twice leaves two receipt files of an older version for one deletion.
func (l *lab) twice(k provider.AccountKey, id, leaseID string) {
	l.t.Helper()
	dir, disk := filepath.Join(l.store.Dir(), "deletions"), l.store.Disk()
	names := func() (out []string) {
		files, err := disk.Entries(dir)
		if err != nil {
			l.t.Fatal(err)
		}
		for _, f := range files {
			out = append(out, f.Name)
		}
		return out
	}
	other := provider.NewLeaseID() // it takes the first file, so the lease gets the second one
	l.keep(k, id, other, "")
	first := names()
	time.Sleep(time.Second)
	l.keep(k, id, leaseID, "")
	raw, err := disk.ReadFile(filepath.Join(dir, first[0]))
	if err == nil {
		err = disk.WriteAtomic(filepath.Join(dir, first[0]), []byte(strings.Replace(string(raw), other, leaseID, 1)), 0o600, false)
	}
	if err != nil || len(first) != 1 || len(names()) != 2 {
		l.t.Fatal(first, names(), err)
	}
}

// TestTwoReceiptsOfOneDeletionAreOneDebt: they name the same sandbox and the same lease. One
// request is enough, and a lease that never learned its sandbox can take it from them.
func TestTwoReceiptsOfOneDeletionAreOneDebt(t *testing.T) {
	const id = "vm0001"
	for _, gone := range []bool{false, true} {
		for _, at := range []lease.Phase{lease.Creating, lease.Abandoned} { // Abandoned: another host has the lease
			t.Run(fmt.Sprintf("gone=%v/%s", gone, at), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := newFoggy()
					l := newLab(t, profile("one", f))
					dead := l.halt(lease.Creating)
					l.twice(f.Key, id, dead.ID)
					if at == lease.Abandoned {
						if err := l.store.Disk().RemoveAll(l.store.Path(dead.ID)); err != nil {
							t.Fatal(err)
						}
					}
					f.hidden[id] = true
					want := 1
					if gone {
						f.Vanish(id)
						want = 0
					}
					time.Sleep(48 * time.Minute)
					rep := l.sweep(f, false)
					files, err := l.store.Disk().Entries(filepath.Join(l.store.Dir(), "deletions"))
					if err != nil || rep.ExitCode() != ExitOK || f.asks[id] != want || len(rep.Accounts[0].Items) != 1 || len(files) != 0 || len(f.IDs()) != 0 {
						t.Errorf("exit %d, requests %v, left %v, %d files, %+v %v", rep.ExitCode(), f.asks, f.IDs(), len(files), rep.Accounts, err)
					}
					if at == lease.Creating {
						if ls := l.only(); ls.Phase != lease.Deleted || ls.RemoteID != id {
							t.Errorf("%+v", ls)
						}
					}
				})
			})
		}
	}
}

// TestAReceiptDoesNotOverrideAKeptSandbox: a prior removing twin wrote a receipt, then the twin
// disappears and the sandbox is ready again under a live holder.
func TestAReceiptDoesNotOverrideAKeptSandbox(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFoggy()
		l := newLab(t, profile("one", f))
		live := l.halt(lease.Running)
		held, ok, err := l.store.TryAcquire(live.ID)
		if err != nil || !ok {
			t.Fatalf("acquire: %v %v", ok, err)
		}
		defer held.Release(t.Context())
		f.Edit(live.RemoteID, func(sb *provider.Sandbox) { sb.Phase = provider.PhaseRemoving })
		both := &echoing{foggy: f, row: provider.Sandbox{
			ID: "twin", Phase: provider.PhaseReady, RawLabels: map[string]string{provider.LabelPool: l.pool, provider.LabelLease: live.ID},
		}}
		if rep := l.sweep(both, false); rep.ExitCode() != ExitDebt || len(f.asks) != 0 {
			t.Fatalf("first sweep: exit %d, asks %v, %+v", rep.ExitCode(), f.asks, rep.Accounts)
		}
		f.Edit(live.RemoteID, func(sb *provider.Sandbox) { sb.Phase = provider.PhaseReady })
		rep := l.sweep(f, false)
		if len(f.asks) != 0 || len(f.IDs()) != 1 || !slices.Contains(reasons(rep), "keep:live_holder") {
			t.Errorf("second sweep: asks %v, left %v, reasons %v, %+v", f.asks, f.IDs(), reasons(rep), rep.Accounts)
		}
		if open, err := l.store.Receipts(); err != nil || len(open) != 1 {
			t.Errorf("receipt lost: %+v %v", open, err)
		}
	})
}
