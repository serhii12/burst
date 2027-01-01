package lease

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

func newSession(name string) Lease {
	l := newLease(provider.NewLeaseID())
	l.Kind, l.Name = KindSession, name
	return l
}

// session reserves one and takes it up to the moment before its user gets it.
func session(t *testing.T, s *Store, name string) *Held {
	t.Helper()
	h, d, err := s.Reserve(t.Context(), newSession(name), Limits{})
	if err != nil || d != nil {
		t.Fatal(d, err)
	}
	for _, ev := range []Event{CreateBegins{Attempt: 1, Key: "k"}, RemoteNamed{ID: "vm"}, BootEnds{WorkDir: "/w"}} {
		if err := h.Apply(ev); err != nil {
			t.Fatal(err)
		}
	}
	return h
}

func TestASessionOpensOnce(t *testing.T) {
	s := openMem(t)
	h := session(t, s, "dev")
	before := h.Lease()
	if before.Version != 2 || before.Kind != KindSession || before.Managed(time.Now()) || !before.CleanupDebt(time.Now()) {
		t.Fatalf("%+v", before)
	}
	now := time.Now().UTC().Round(0)
	for name, ev := range map[string]Event{
		"before it was made": SessionOpened{At: before.Created.Add(-time.Second)},
		"at its expiry":      SessionOpened{At: before.Expires},
		"in a local time":    SessionOpened{At: now.In(time.FixedZone("x", 3600))},
		"without a time":     SessionOpened{},
		"a job instead":      JobBegins{MaxLog: 1, Until: now},
	} {
		if err := h.Apply(ev); !errors.Is(err, ErrTransition) || h.Lease().Phase != Ready || !h.Lease().OpenedAt.IsZero() {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := h.Apply(SessionOpened{At: now}); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(before.ID)
	if err != nil || !got.OpenedAt.Equal(now) || got.Phase != Ready || !got.Managed(now) || got.CleanupDebt(now) || !got.Debt() {
		t.Errorf("%+v %v", got, err)
	}
	if got.Managed(got.Expires) || !got.CleanupDebt(got.Expires) {
		t.Error("an overdue session is still managed")
	}
	if err := h.Apply(SessionOpened{At: now}); !errors.Is(err, ErrTransition) {
		t.Errorf("it opens twice: %v", err)
	}
	for _, ev := range []Event{DeletionBegins{Work: Work{Outcome: OutcomeCanceled}}, DeletionProven{Evidence: EvidenceProvider}} {
		if err := h.Apply(ev); err != nil || !h.Lease().OpenedAt.Equal(now) || h.Lease().Kind != KindSession {
			t.Errorf("%+v %v", h.Lease(), err)
		}
	}
}

func TestOnlyAReadySessionOpens(t *testing.T) {
	now := time.Now().UTC()
	good := at(Ready)
	good.Version, good.Kind, good.WorkDir, good.Created = 2, KindSession, "/w", now.Add(-time.Minute)
	if _, err := Step(good, SessionOpened{At: now}); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*Lease){
		"a job":                  func(l *Lease) { l.Version, l.Kind = 1, KindJob },
		"no sandbox":             func(l *Lease) { l.RemoteID = "" },
		"no work directory":      func(l *Lease) { l.WorkDir = "" },
		"it failed":              func(l *Lease) { l.Outcome = OutcomeInfraFailed },
		"it is being deleted":    func(l *Lease) { l.Phase = Deleting },
		"it is still being made": func(l *Lease) { l.Phase = Creating },
	} {
		l := good
		change(&l)
		if _, err := Step(l, SessionOpened{At: now}); !errors.Is(err, ErrTransition) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestNoSessionLooksLikeAJob(t *testing.T) {
	now, exit := time.Now().UTC(), 1
	good := at(Deleting)
	good.Version, good.Kind, good.Created, good.OpenedAt, good.Outcome = 2, KindSession, now.Add(-time.Minute), now, OutcomeCanceled
	if err := good.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*Lease){
		"the version of a job":    func(l *Lease) { l.Version = 1 },
		"a version of the future": func(l *Lease) { l.Version = 3 },
		"no kind":                 func(l *Lease) { l.Kind = KindJob },
		"another kind":            func(l *Lease) { l.Kind = "daemon" },
		"a wave":                  func(l *Lease) { l.Wave = "w1" },
		"a place in a wave":       func(l *Lease) { l.Index = new(0) },
		"a deadline":              func(l *Lease) { l.RunUntil = now },
		"a started job":           func(l *Lease) { l.StartAck = true },
		"a log":                   func(l *Lease) { l.LogOffset = 1 },
		"a patch":                 func(l *Lease) { l.PatchSHA = "s" },
		"a report":                func(l *Lease) { l.Report = true },
		"an exit code":            func(l *Lease) { l.Exit = &exit },
		"the end of a good job":   func(l *Lease) { l.Outcome = OutcomeOK },
		"the end of a bad job":    func(l *Lease) { l.Outcome = OutcomeJobFailed },
		"opened too early":        func(l *Lease) { l.OpenedAt = l.Created.Add(-1) },
		"opened too late":         func(l *Lease) { l.OpenedAt = l.Expires },
		"running":                 func(l *Lease) { l.Phase, l.OpenedAt = Running, time.Time{} },
		"opened while it is made": func(l *Lease) { l.Phase = Creating },
	} {
		l := good
		if change(&l); !errors.Is(l.Validate(), ErrTransition) {
			t.Errorf("%s: %v", name, l.Validate())
		}
	}
	job := at(Ready)
	if job.OpenedAt = now; !errors.Is(job.Validate(), ErrTransition) {
		t.Error("a job was opened")
	}
}

// TestAFailedHandoffIsNone: whoever gets an error here deletes the sandbox, so nothing may say that
// it is open.
func TestAFailedHandoffIsNone(t *testing.T) {
	s, full := openMem(t), errors.New("disk full")
	h := session(t, s, "")
	s.disk.Spoil(s.Path(h.Lease().ID), full)
	if err := h.Apply(SessionOpened{At: time.Now().UTC()}); !errors.Is(err, full) || !h.Lease().OpenedAt.IsZero() {
		t.Errorf("%+v %v", h.Lease(), err)
	}
	s.disk.Spoil(s.Path(h.Lease().ID), nil)
	if got, err := s.Get(h.Lease().ID); err != nil || !got.OpenedAt.IsZero() {
		t.Errorf("%+v %v", got, err)
	}
}

func TestAVersionHasOneKind(t *testing.T) {
	const damaged = Kind("damaged")
	const tail = `"pool":"p0123456789abcdef","account":{"provider":"fake","account_id":"a"},"profile":"one","phase":"ready","created":"2026-01-02T03:04:05Z","updated":"2026-01-02T03:04:05Z","expires":"2026-01-02T04:04:05Z","remote_id":"vm","work_dir":"/w","log_offset":0,"outcome":"","cleanup":"pending"`
	for head, want := range map[string]Kind{
		`"version":1`:                                   KindJob,
		`"version":2,"kind":"session"`:                  KindSession,
		`"version":1,"kind":"session"`:                  damaged,
		`"version":1,"kind":""`:                         damaged,
		`"version":1,"kind":null`:                       damaged,
		`"version":2`:                                   damaged,
		`"version":2,"kind":""`:                         damaged,
		`"version":2,"kind":"job"`:                      damaged,
		`"version":3,"kind":"session"`:                  damaged,
		`"version":null`:                                damaged,
		`"attempt":1`:                                   damaged,
		`"version":2,"version":1`:                       damaged,
		`"Version":2,"version":1`:                       damaged,
		`"version":2,"kind":"session","kind":"session"`: damaged,
		`"version":2,"kind":"session","KIND":""`:        damaged,
		`"version":2,"kind":"session","opened_at":"2026-01-02T03:04:06Z"`:                                    KindSession,
		`"version":2,"kind":"session","opened_at":"2026-01-02T03:04:06Z","opened_at":"0001-01-01T00:00:00Z"`: damaged,
		`"version":2,"kind":"session","opened_at":"2026-01-02T03:04:06Z","Opened_At":"0001-01-01T00:00:00Z"`: damaged,
		`"version":2,"kind":"session","name":"dev","name":"other"`:                                           damaged,
		`"version":2,"kind":"session","\u212aind":"session"`:                                                 damaged, // the sign for Kelvin
		`"version":1,"expires":"2026-01-02T03:04:05Z"`:                                                       damaged,
		`"version":1,"Account":{"provider":"fake","account_id":"b"}`:                                         damaged,
		`"version":1,"later":{"a":[{"b":1},{"b":1}]}`:                                                        KindJob,
		`"version":1,"later":{"a":[{"b":1,"B":1}]}`:                                                          damaged,
		`"version":1,"later":{"\u0390":1,"\u1fd3":2}`:                                                        damaged,
		`"version":1,"later":{"\ufb05":1,"\ufb06":2}`:                                                        damaged,
		`"version":1,"later":{"Key":1,"kEY":2}`:                                                              damaged,
		`"version":1,"later":{"\u0390":1,"\u03b9":2}`:                                                        KindJob,
		`"version":1,"later":` + strings.Repeat("[", 5000) + strings.Repeat("]", 5000):                       damaged,
	} {
		s, id := openMem(t), provider.NewLeaseID()
		if err := errors.Join(s.disk.AddDir(s.Path(id)), s.disk.WriteAtomic(s.Path(id, "lease.json"), []byte(`{`+head+`,"id":"`+id+`",`+tail+`}`), 0o600, false)); err != nil {
			t.Fatal(err)
		}
		l, err := s.Get(id)
		switch {
		case want == damaged && (err == nil || errors.Is(err, ErrNotFound) || !strings.Contains(err.Error(), "damaged")):
			t.Errorf("%.120s loads as %q: %v", head, l.Kind, err)
		case want != damaged && (err != nil || l.Kind != want):
			t.Errorf("%.120s: %q %v", head, l.Kind, err)
		}
	}
}

// TestADamagedSessionIsNotRepaired: no older version ever wrote a session, so nothing excuses one that
// looks like an old job. A repair would let a reaper delete it before its expiry.
func TestADamagedSessionIsNotRepaired(t *testing.T) {
	const tail = `"pool":"p0123456789abcdef","account":{"provider":"fake","account_id":"a"},"profile":"one","created":"2026-01-02T03:04:05Z","updated":"2026-01-02T03:04:05Z","expires":"2026-01-02T04:04:05Z","log_offset":0,"outcome":""`
	for name, fields := range map[string]string{
		"a delete that nobody noted":  `"phase":"ready","cleanup":"removing","remote_id":"vm"`,
		"an operation without phase":  `"phase":"ready","cleanup":"pending","remote_id":"vm","delete_op":"op"`,
		"blocked before the delete":   `"phase":"ready","cleanup":"blocked","remote_id":"vm"`,
		"created and removing":        `"phase":"creating","cleanup":"removing","remote_id":"vm"`,
		"deleting without a sandbox":  `"phase":"deleting","cleanup":"pending"`,
		"deleted without a sandbox":   `"phase":"deleted","cleanup":"confirmed","evidence":"op_completed"`,
		"deleted without an evidence": `"phase":"deleted","cleanup":"confirmed","remote_id":"vm"`,
	} {
		for head, want := range map[string]bool{`"version":1`: true, `"version":2,"kind":"session"`: false} {
			s, id := openMem(t), provider.NewLeaseID()
			if err := errors.Join(s.disk.AddDir(s.Path(id)), s.disk.WriteAtomic(s.Path(id, "lease.json"), []byte(`{`+head+`,"id":"`+id+`",`+tail+`,`+fields+`}`), 0o600, false)); err != nil {
				t.Fatal(err)
			}
			if l, err := s.Get(id); (err == nil) != want || !want && !strings.Contains(err.Error(), "damaged") {
				t.Errorf("%s, %s: %+v %v", head, name, l, err)
			}
		}
	}
}

// frozenGet is how the releases before sessions read a lease. It may never change.
func frozenGet(s *Store, id string) (string, error) {
	var l struct {
		Version int    `json:"version"`
		ID      string `json:"id"`
		Phase   string `json:"phase"`
	}
	raw, err := s.disk.ReadFile(s.Path(id, "lease.json"))
	if err != nil {
		return "", fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	if err := json.Unmarshal(raw, &l); err != nil {
		return "", fmt.Errorf("lease %s is damaged: %w", id, err)
	}
	if l.Version != 1 {
		return "", fmt.Errorf("lease %s is damaged: it has version %d, this burst reads 1", id, l.Version)
	}
	return l.Phase, nil
}

// TestAnOlderBurstKeepsASession: an older burst frees the slot of a lease that it can't find, and
// removes its directory. So for it a session must be there and unreadable, never missing.
func TestAnOlderBurstKeepsASession(t *testing.T) {
	s := openMem(t)
	open, job := session(t, s, "dev"), reserve(t, s)
	if err := open.Apply(SessionOpened{At: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	if _, err := frozenGet(s, open.Lease().ID); err == nil || errors.Is(err, ErrNotFound) || !strings.Contains(err.Error(), "version 2") {
		t.Errorf("a session: %v", err)
	}
	if phase, err := frozenGet(s, job.Lease().ID); err != nil || phase != "reserved" {
		t.Errorf("a job: %q %v", phase, err)
	}
}

// TestAJobKeepsItsBytes: a lease of a job looks on the disk as before there were sessions.
func TestAJobKeepsItsBytes(t *testing.T) {
	const golden = `{
  "version": 1,
  "id": "l00112233445566778899",
  "wave": "w1",
  "name": "lint",
  "index": 0,
  "pool": "p0123456789abcdef",
  "account": {
    "provider": "fake",
    "account_id": "a"
  },
  "profile": "one",
  "phase": "ready",
  "attempt": 1,
  "create_key": "k",
  "created": "2026-01-02T03:04:05Z",
  "updated": "2026-01-02T03:04:05Z",
  "expires": "2026-01-02T04:04:05Z",
  "remote_id": "vm",
  "named": "2026-01-02T03:04:05Z",
  "work_dir": "/w",
  "log_offset": 0,
  "outcome": "",
  "cleanup": "pending"
}
`
	s, id := openMem(t), "l00112233445566778899"
	if err := errors.Join(s.disk.AddDir(s.Path(id)), s.disk.WriteAtomic(s.Path(id, "lease.json"), []byte(golden), 0o600, false)); err != nil {
		t.Fatal(err)
	}
	h, ok, err := s.TryAcquire(id)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	if err := h.save(true); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.disk.ReadFile(s.Path(id, "lease.json")); string(got) != golden {
		t.Errorf("got %s", got)
	}
}

func TestTheNameOfAnOpenSessionIsItsOwn(t *testing.T) {
	s := openMem(t)
	try := func(l Lease) error {
		t.Helper()
		h, d, err := s.Reserve(t.Context(), l, Limits{})
		if d != nil {
			t.Fatal(d)
		}
		if err == nil {
			err = errors.Join(h.Apply(NothingCreated{}), h.Release(t.Context()))
		}
		return err
	}
	first := session(t, s, "dev")
	if err := try(newSession("dev")); !errors.Is(err, ErrNameTaken) || !strings.Contains(err.Error(), first.Lease().ID) {
		t.Errorf("a second one: %v", err)
	}
	other, job := newSession("dev"), newLease(provider.NewLeaseID())
	other.Pool, job.Name = "pfedcba9876543210", "dev"
	for name, l := range map[string]Lease{"another name": newSession("dev-2"), "no name": newSession(""), "another pool": other, "a job": job} {
		if err := try(l); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := errors.Join(first.Apply(DeletionBegins{}), first.Apply(DeletionProven{Evidence: EvidenceProvider})); err != nil {
		t.Fatal(err)
	}
	if err := try(newSession("dev")); err != nil {
		t.Errorf("after the end of the first one: %v", err)
	}
	if err := s.disk.WriteAtomic(s.Path(first.Lease().ID, "lease.json"), []byte("{"), 0o600, false); err != nil {
		t.Fatal(err)
	}
	if err := try(newSession("dev")); err == nil || errors.Is(err, ErrNameTaken) {
		t.Errorf("next to a damaged lease: %v", err)
	}
	if err := try(newSession("")); err != nil {
		t.Errorf("without a name: %v", err)
	}
}

// TestOpenSessionsAreNoDebt: what fills the slots decides whether a wait, the user or reap brings
// one back.
func TestOpenSessionsAreNoDebt(t *testing.T) {
	type fill func(t *testing.T, s *Store)
	unopened := func(t *testing.T, s *Store) { session(t, s, "").Release(t.Context()) }
	opened := func(t *testing.T, s *Store) {
		h := session(t, s, "")
		if err := errors.Join(h.Apply(SessionOpened{At: time.Now().UTC()}), h.Release(t.Context())); err != nil {
			t.Fatal(err)
		}
	}
	overdue := func(t *testing.T, s *Store) { opened(t, s); time.Sleep(time.Hour) }
	booting := func(t *testing.T, s *Store) { session(t, s, "") }
	worker := func(t *testing.T, s *Store) { reserve(t, s) }
	dead := func(t *testing.T, s *Store) {
		h := reserve(t, s)
		h.Apply(CreateBegins{})
		h.Release(t.Context())
	}
	damaged := func(t *testing.T, s *Store) {
		h := session(t, s, "")
		id := h.Lease().ID
		h.Release(t.Context())
		s.disk.WriteAtomic(s.Path(id, "lease.json"), []byte("{"), 0o600, false)
	}
	for name, tt := range map[string]struct {
		slots           []fill
		stuck, occupied bool
	}{
		"two sessions":              {[]fill{opened, opened}, false, true},
		"a session and a debt":      {[]fill{opened, dead}, true, false},
		"a session and a worker":    {[]fill{opened, worker}, false, false},
		"a debt and a worker":       {[]fill{dead, worker}, false, false},
		"an overdue session":        {[]fill{overdue, opened}, true, false},
		"a crashed start":           {[]fill{opened, unopened}, true, false},
		"a session that boots":      {[]fill{opened, booting}, false, false},
		"a session nobody can read": {[]fill{opened, damaged}, true, false},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := openMem(t)
				for _, f := range tt.slots {
					f(t, s)
				}
				for reason, lim := range map[string]Limits{"max_live": {MaxLive: 2}, "profile_max_live": {ProfileMaxLive: 2}, "awake_ram": {MemoryMiB: 1}} {
					next := newLease(provider.NewLeaseID())
					next.AwakeMiB = 2
					_, d, err := s.Reserve(t.Context(), next, lim)
					if err != nil || d == nil || d.Reason != reason || d.Stuck != tt.stuck || d.Occupied != tt.occupied {
						t.Errorf("%s: %+v %v", reason, d, err)
					}
					b, err := s.Backlog(t.Context(), next, lim)
					if err != nil || b.Debt != tt.stuck || b.Blocked != tt.stuck || b.Occupied != tt.occupied {
						t.Errorf("%s: %+v %v", reason, b, err)
					}
				}
				if b, _ := s.Backlog(t.Context(), newLease(provider.NewLeaseID()), Limits{MaxLive: 3}); b.Blocked || b.Occupied {
					t.Error("a free slot is blocked")
				}
			})
		})
	}
}

func TestAScratchIsNoWave(t *testing.T) {
	s, id := openMem(t), ScratchID()
	lock, err := s.NewWave(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	if live, err := s.LiveWaves(); err != nil || len(live) != 0 || ValidWave(id) {
		t.Errorf("%v %v", live, err)
	}
	if err := s.CancelWave(id); !errors.Is(err, ErrNotFound) {
		t.Errorf("cancel: %v", err)
	}
	if n, err := s.Prune(t.Context(), 0); n.Waves != 0 || err != nil {
		t.Errorf("prune took one in use: %+v %v", n, err)
	}
	lock.Unlock()
	if n, err := s.Prune(t.Context(), 0); n.Waves != 1 || err != nil {
		t.Errorf("prune left one of a dead process: %+v %v", n, err)
	}
}
