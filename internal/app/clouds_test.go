package app

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/engine"
	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/guest"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/patch"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/agent37"
	"github.com/serhii12/burst/internal/provider/boat"
	"github.com/serhii12/burst/internal/provider/heaven"
	"github.com/serhii12/burst/internal/provider/instabox"
	"github.com/serhii12/burst/internal/provider/providertest"
	"github.com/serhii12/burst/internal/source"
)

// wire answers the requests of a real Adapter without a socket, so that the tests
// can run in virtual time. It counts them by method and path.
type wire struct {
	answer func(r *http.Request) (int, string)

	mu    sync.Mutex
	calls []string
}

func (w *wire) RoundTrip(r *http.Request) (*http.Response, error) {
	w.mu.Lock()
	w.calls = append(w.calls, r.Method+" "+r.URL.Path)
	w.mu.Unlock()
	status, body := w.answer(r)
	return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}, r.Context().Err()
}

func (w *wire) count(prefix string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := 0
	for _, c := range w.calls {
		if strings.HasPrefix(c, prefix) {
			n++
		}
	}
	return n
}

const testPool = "p0123456789abcdef"

func stateInMemory(t *testing.T) *lease.Store {
	t.Helper()
	s, err := lease.OpenOn(fsx.NewMemDisk(), "/state")
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func engineOn(t *testing.T, s *lease.Store, p provider.Provider, slots int) *engine.Engine {
	return engine.New(engine.Options{
		Store: s, Keys: providertest.TestKeyring(t), Pool: testPool, Policy: patch.DefaultPolicy(),
		Profiles: []engine.Profile{{Name: "one", Provider: p, Account: engine.Account{MaxLive: slots}}},
	})
}

func waveOf(n int) engine.WaveSpec {
	w := engine.WaveSpec{Source: engine.Source{Wave: "w1", Dir: "/state/waves/w1", Manifest: source.Manifest{Bytes: 1}}, Size: provider.SizeSmall, TTL: time.Hour, Parallel: n, MaxAttempts: 2}
	for range n {
		w.Tasks = append(w.Tasks, engine.Task{Name: "t", NoPatch: true, Job: guest.Job{Command: "true", Timeout: time.Minute, MaxLog: 1 << 20}})
	}
	return w
}

// oldDeletion leaves a lease whose process died while it deleted its sandbox.
func oldDeletion(t *testing.T, s *lease.Store, k provider.AccountKey) {
	t.Helper()
	held, denied, err := s.Reserve(t.Context(), lease.Lease{ID: provider.NewLeaseID(), Pool: testPool, Account: k, Profile: "one", Expires: time.Now().Add(time.Hour)}, lease.Limits{})
	if err != nil || denied != nil {
		t.Fatal(denied, err)
	}
	for _, step := range []error{
		held.Advance(lease.Creating, nil), held.Note(true, func(l *lease.Lease) { l.RemoteID = "old" }), held.Advance(lease.Deleting, nil), held.Release(t.Context()),
	} {
		if step != nil {
			t.Fatal(step)
		}
	}
}

// TestALateOldAnswerSellsNoStarts: two processes share an account at Boat with one
// start left. The answer "all twelve are left" was asked for first and comes last.
func TestALateOldAnswerSellsNoStarts(t *testing.T) {
	limits := func(used int) string {
		return fmt.Sprintf(`{"ok":true,"type":"limits.info","canStart":true,"starts":{"minute":{"limit":12,"used":%d,"remaining":%d}}}`, used, 12-used)
	}
	for name, tt := range map[string]struct {
		slow     time.Duration // of the first process
		apart    time.Duration
		old, new int
	}{
		"the new answer alone":           {0, 0, 11, 11},
		"the old answer comes last":      {3 * time.Second, time.Second, 0, 11},
		"asked at the same moment":       {3 * time.Second, 0, 0, 11},
		"the careful one was asked last": {0, 100 * time.Millisecond, 11, 11},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var posts []time.Duration
				var mu sync.Mutex
				start := time.Now()
				adapter := func(slow time.Duration, used int) provider.Provider {
					first := true
					w := &wire{answer: func(r *http.Request) (int, string) {
						switch {
						case r.URL.Path == "/api/v1/limits":
							if first {
								first = false
								time.Sleep(slow)
							}
							return 200, limits(used)
						case r.Method == "POST":
							mu.Lock()
							posts = append(posts, time.Since(start))
							mu.Unlock()
							<-r.Context().Done() // the cloud thinks about it
							return 500, `{}`
						}
						return 200, `{"ok":true,"type":"sandbox.list","sandboxes":[],"pageInfo":{"hasMore":false,"nextCursor":null}}`
					}}
					a, err := boat.New(boat.Config{Account: provider.AccountKey{Provider: "boat", AccountID: "a"}, Key: func() string { return "k" }, Transport: w})
					if err != nil {
						t.Fatal(err)
					}
					return a
				}
				s := stateInMemory(t)
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				var wg sync.WaitGroup
				wg.Go(func() { engineOn(t, s, adapter(tt.slow, tt.old), 0).Wave(ctx, waveOf(3)) })
				wg.Go(func() {
					time.Sleep(tt.apart)
					engineOn(t, s, adapter(0, tt.new), 0).Wave(ctx, waveOf(3))
				})
				wg.Wait()
				if len(posts) != 1 {
					t.Errorf("create requests at %v, one start was left", posts)
				}
			})
		})
	}
}

// TestHeavenFullOfOldSandboxes: only the create hears that the project is full. An
// old deletion explains it, so the wave ends soon and with the code for a debt.
func TestHeavenFullOfOldSandboxes(t *testing.T) {
	for _, at := range []string{"POST /v2/sandboxes", "GET /v2/project"} {
		t.Run(at, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := &wire{answer: func(r *http.Request) (int, string) {
					switch r.Method + " " + r.URL.Path {
					case at:
						return 429, `{"error":{"code":"too_many_sandboxes","message":"x","retry_after_seconds":60}}`
					case "GET /v2/project":
						return 200, `{"project":{"id":"` + providertest.ProjectID + `"},"actions":["create","idle","pause","status","exec","result","files","delete"]}`
					}
					return 200, `{"sandboxes":[],"next_cursor":null}`
				}}
				k := provider.AccountKey{Provider: "heaven", AccountID: providertest.ProjectID}
				a, err := heaven.New(heaven.Config{Account: k, Key: func() string { return "k" }, Transport: w})
				if err != nil {
					t.Fatal(err)
				}
				s := stateInMemory(t)
				oldDeletion(t, s, k)
				start := time.Now()
				res, err := engineOn(t, s, a, 2).Wave(t.Context(), waveOf(1))
				if err != nil || engine.ExitCode(res, false) != engine.ExitDebt || time.Since(start) > 6*time.Minute || w.count("GET /v2/project") > 5 || w.count("POST /v2/sandboxes") > 2 {
					t.Errorf("exit %d after %s: %v, %+v", engine.ExitCode(res, false), time.Since(start), w.calls, res)
				}
			})
		})
	}
}

// TestAContradictingListDeletesNothing: the first page of Boat says both "more" and
// "no more". The next page has a copy of the sandbox, so it may not be deleted.
func TestAContradictingListDeletesNothing(t *testing.T) {
	k := provider.AccountKey{Provider: "boat", AccountID: "a"}
	owner, err := providertest.TestKeyring(t).Sign(provider.Owner{Provider: k.Provider, AccountID: k.AccountID, Pool: testPool, Lease: provider.NewLeaseID(), Expires: time.Now().Add(-time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	labels, err := json.Marshal(owner.Labels())
	if err != nil {
		t.Fatal(err)
	}
	row := func(id string) string { return fmt.Sprintf(`{"id":%q,"state":"ready","labels":%s}`, id, labels) }
	for name, tt := range map[string]struct {
		pageInfo string
		code     int
		deletes  int
		listOK   bool
	}{
		"contradicting":    {`{"hasMore":true,"hasMore":false,"nextCursor":null}`, engine.ExitDebt, 0, false},
		"in two cases":     {`{"hasMore":true,"HasMore":false,"nextCursor":null}`, engine.ExitDebt, 0, false},
		"two cursors":      {`{"hasMore":false,"nextCursor":"B","nextCursor":null}`, engine.ExitDebt, 0, false},
		"two pages":        {`{"hasMore":true,"nextCursor":"B"}`, engine.ExitJobFailed, 0, true}, // the copy is an alert
		"really one page":  {`{"hasMore":false,"nextCursor":null}`, engine.ExitOK, 1, true},
		"two page objects": {`{"hasMore":true,"nextCursor":"B"},"pageInfo":{"hasMore":false,"nextCursor":null}`, engine.ExitDebt, 0, false},
	} {
		for _, stateless := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/stateless=%v", name, stateless), func(t *testing.T) {
				w := &wire{answer: func(r *http.Request) (int, string) {
					switch {
					case r.Method == "DELETE":
						return 404, `{"ok":false,"code":"not_found"}`
					case r.URL.Query().Get("cursor") == "B":
						return 200, `{"ok":true,"type":"sandbox.list","sandboxes":[` + row("copy") + `],"pageInfo":{"hasMore":false,"nextCursor":null}}`
					}
					return 200, `{"ok":true,"type":"sandbox.list","sandboxes":[` + row("first") + `],"pageInfo":` + tt.pageInfo + `}`
				}}
				a, err := boat.New(boat.Config{Account: k, Key: func() string { return "k" }, Transport: w})
				if err != nil {
					t.Fatal(err)
				}
				rep, err := engineOn(t, stateInMemory(t), a, 0).Reap(t.Context(), engine.ReapOptions{Stateless: stateless, Skew: time.Minute, PerAccount: time.Minute})
				if err != nil || rep.ExitCode() != tt.code || rep.Accounts[0].ListOK != tt.listOK || w.count("DELETE") != tt.deletes {
					t.Errorf("exit %d, requests %v, %+v %v", rep.ExitCode(), w.calls, rep.Accounts, err)
				}
			})
		}
	}
}

// TestReapAfterAnAccountLeftTheConfig runs the command itself, with the receipt of
// an account that the config no longer knows.
func TestReapAfterAnAccountLeftTheConfig(t *testing.T) {
	h := newHost(t, "fake", "heaven")
	r := lease.Receipt{Account: provider.AccountKey{Provider: "heaven", AccountID: providertest.ProjectID}, RemoteID: "sb-0001", Lease: provider.NewLeaseID(), Asked: time.Now().UTC()}
	if err := h.store().KeepReceipt(r); err != nil {
		t.Fatal(err)
	}
	h.edit(func(c map[string]any) {
		delete(object(t, c, "accounts"), "heaven-main")
		delete(object(t, c, "profiles"), "heaven")
		c["order"] = []string{"fake"}
	})
	for _, args := range [][]string{{"reap"}, {"reap", "--stateless"}, {"reap", "--quiet"}, {"reap", "--dry-run"}} {
		code, _, errs := h.run(args...)
		if code != engine.ExitDebt || !strings.Contains(errs, "heaven/"+providertest.ProjectID) || !strings.Contains(errs, "put it back into the config") {
			t.Errorf("%v: exit %d\n%s", args, code, errs)
		}
	}
	open, err := h.store().Receipts()
	if err != nil || !slices.Equal(open, []lease.Receipt{r}) {
		t.Errorf("%+v %v", open, err)
	}
	if err := h.store().Disk().WriteAtomic(filepath.Join(h.store().Dir(), "deletions", "broken.json"), []byte("{"), 0o600, false); err != nil {
		t.Fatal(err)
	}
	if err := h.store().DropReceipt(r); err != nil {
		t.Fatal(err)
	}
	if code, _, errs := h.run("reap", "--quiet"); code != engine.ExitDebt || !strings.Contains(errs, "broken.json") {
		t.Errorf("a damaged receipt: exit %d\n%s", code, errs)
	}
}

// TestAContradictingAgent37ListDeletesNothing: the list says "no more" and "more" in two
// fields. An expired machine in it stays, because a copy may be on the missing part.
func TestAContradictingAgent37ListDeletesNothing(t *testing.T) {
	k := provider.AccountKey{Provider: "agent37", AccountID: "a"}
	owner, err := providertest.TestKeyring(t).Sign(provider.Owner{Provider: k.Provider, AccountID: k.AccountID, Pool: testPool, Lease: provider.NewLeaseID(), Expires: time.Now().Add(-time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	labels, err := json.Marshal(owner.Labels())
	if err != nil {
		t.Fatal(err)
	}
	row := fmt.Sprintf(`{"id":"first","status":"running","metadata":%s}`, labels)
	for body, complete := range map[string]bool{
		`{"data":[` + row + `],"more":false}`:                 true,
		`{"data":[` + row + `],"more":false,"HAS_MORE":true}`: false,
		`{"data":[` + row + `],"HAS_MORE":true}`:              false,
		`{"HAS_MORE":true,"data":[` + row + `],"more":false}`: false,
		`{"data":[],"more":false,"HAS_MORE":true}`:            false,
		`{"data":[` + row + `],"more":false,"HAſ_MORE":true}`: false,
		`{"data":[],"more":false,"HAſ_MORE":true}`:            false,
	} {
		for _, stateless := range []bool{true, false} {
			w := &wire{answer: func(r *http.Request) (int, string) {
				if r.Method == "DELETE" {
					return 200, `{"id":"first","deleted":true}`
				}
				return 200, body
			}}
			a, err := agent37.New(agent37.Config{Account: k, Key: func() string { return "k" }, Transport: w, Type: "vm", Region: "us"})
			if err != nil {
				t.Fatal(err)
			}
			rep, err := engineOn(t, stateInMemory(t), a, 0).Reap(t.Context(), engine.ReapOptions{Stateless: stateless, Skew: time.Minute, PerAccount: time.Minute})
			if err != nil || rep.Accounts[0].ListOK != complete || (w.count("DELETE") == 1) != complete || (rep.ExitCode() == engine.ExitOK) != complete || !complete && rep.ExitCode() != engine.ExitDebt {
				t.Errorf("%s: exit %d, requests %v, %+v %v", body, rep.ExitCode(), w.calls, rep.Accounts, err)
			}
		}
	}
}

// wireFunc is a cloud without a socket that writes its replies itself.
type wireFunc func(r *http.Request) (*http.Response, error)

func (f wireFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// lastWord is a reply to the question at the end of a run. Status 0 means no network.
type lastWord struct {
	status   int
	location string
	cut      bool
}

func (w lastWord) reply() (*http.Response, error) {
	if w.status == 0 {
		return nil, io.ErrUnexpectedEOF
	}
	h, body := http.Header{}, io.Reader(strings.NewReader("{}"))
	if w.location != "" {
		h.Set("Location", w.location)
	}
	if w.cut {
		body = io.MultiReader(strings.NewReader(`{"ok":tr`), iotest.ErrReader(io.ErrUnexpectedEOF))
	}
	return &http.Response{StatusCode: w.status, Header: h, Body: io.NopCloser(body)}, nil
}

// smallCloud speaks just enough of one vendor to boot the sandbox "vm". labels stands for the
// ones of the create request.
type smallCloud struct {
	adapter             func(http.RoundTripper) (provider.Provider, error)
	labels              string // their field in the create request
	made, seen, missing string
	other               map[string]string // by path
}

func smallClouds() map[string]smallCloud {
	key := func() string { return "k" }
	account := func(name string) provider.AccountKey { return provider.AccountKey{Provider: name, AccountID: "a"} }
	return map[string]smallCloud{
		"boat": {
			func(w http.RoundTripper) (provider.Provider, error) {
				return boat.New(boat.Config{Account: account("boat"), Key: key, Transport: w})
			}, "labels",
			`{"ok":true,"type":"sandbox.created","sandbox":{"id":"vm","state":"ready","holdsCreatorLogins":false,"labels":LABELS}}`,
			`{"ok":true,"type":"sandbox.info","sandbox":{"id":"vm","state":"ready","holdsCreatorLogins":false,"labels":LABELS}}`,
			`{"ok":false,"code":"not_found"}`,
			map[string]string{"/api/v1/limits": `{"ok":true,"type":"limits.info","canStart":true}`},
		},
		"heaven": {
			func(w http.RoundTripper) (provider.Provider, error) {
				return heaven.New(heaven.Config{Account: provider.AccountKey{Provider: "heaven", AccountID: providertest.ProjectID}, Key: key, Transport: w})
			}, "labels",
			`{"sandbox":"vm","run":"run","state":"running","started_at":"2026-12-31T00:00:00Z","labels":LABELS}`,
			`{"sandbox":"vm","run":"run","state":"running","started_at":"2026-12-31T00:00:00Z","labels":LABELS}`,
			`{"error":{"code":"not_found"}}`,
			map[string]string{"/v2/project": `{"project":{"id":"` + providertest.ProjectID + `"},"actions":["create","idle","pause","status","exec","result","files","delete"]}`},
		},
		"instabox": {
			func(w http.RoundTripper) (provider.Provider, error) {
				return instabox.New(instabox.Config{Account: account("instabox"), Key: key, Transport: w, TemplateID: "agent-browser"})
			}, "metadata",
			`{"id":"op","machineId":"vm","type":"create","state":"succeeded"}`,
			`{"id":"vm","state":"running","runtime":{"ready":true},"deleteAt":"2000-01-01T01:05:00Z","vault":false,"metadata":LABELS}`,
			`{"error":{"code":"not_found"}}`,
			map[string]string{
				"/v1/orgs": `{"orgs":[{"id":"a","tier":"pro"}]}`, "/v1/usage": `{"machines":0}`,
				"/v1/operations/op": `{"id":"op","machineId":"vm","type":"create","state":"succeeded"}`,
			},
		},
		"agent37": {
			func(w http.RoundTripper) (provider.Provider, error) {
				return agent37.New(agent37.Config{Account: account("agent37"), Key: key, Transport: w, Type: "vm", Region: "us"})
			}, "metadata",
			`{"id":"vm","status":"running","mount_path":"/work","metadata":LABELS}`,
			`{"id":"vm","status":"running","mount_path":"/work","metadata":LABELS}`,
			`{"error":{"code":"not_found"}}`,
			map[string]string{"/v1/billing": `{"memory_limit_gb":64,"auto_top_up":false}`},
		},
	}
}

// TestOnlyARealOutageEndsWithADelete runs a job on each Adapter. The labels are right at the
// boot, and the first command breaks. Then the cloud says something odd about the sandbox.
func TestOnlyARealOutageEndsWithADelete(t *testing.T) {
	cut, away, lost := lastWord{status: 200, cut: true}, lastWord{status: 503}, lastWord{}
	nowhere := lastWord{status: 302, location: "https://%zz/"}
	for cloud, sim := range smallClouds() {
		for name, tt := range map[string]struct {
			words  []lastWord
			outage bool
		}{
			"200 cut, 503, 503":           {[]lastWord{cut, away, away}, false},
			"200 cut, no network":         {[]lastWord{cut, lost, lost}, false},
			"302 to a broken place x3":    {[]lastWord{nowhere, nowhere, nowhere}, false},
			"600":                         {[]lastWord{{status: 600}}, false},
			"503, 503, 503":               {[]lastWord{away, away, away}, true},
			"no network, 503, no network": {[]lastWord{lost, away, lost}, true},
		} {
			t.Run(cloud+"/"+name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var mu sync.Mutex
					labels, worked, asked, deletes, alerts := "", false, 0, 0, 0
					ok := func(status int, body string) (*http.Response, error) {
						return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(strings.ReplaceAll(body, "LABELS", labels)))}, nil
					}
					p, err := sim.adapter(wireFunc(func(r *http.Request) (*http.Response, error) {
						mu.Lock()
						defer mu.Unlock()
						switch body := sim.other[r.URL.Path]; {
						case r.Method == "DELETE":
							deletes++
							return ok(404, sim.missing)
						case body != "":
							return ok(200, body)
						case r.Method == "POST" && labels == "":
							var req map[string]json.RawMessage
							if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
								t.Error(err)
							}
							labels = string(req[sim.labels])
							return ok(200, sim.made)
						case r.Method == "POST":
							worked = true
							return ok(400, "{}")
						case !worked:
							return ok(200, sim.seen)
						}
						asked++
						return tt.words[min(asked, len(tt.words))-1].reply()
					}))
					if err != nil {
						t.Fatal(err)
					}
					e := engine.New(engine.Options{
						Store: stateInMemory(t), Keys: providertest.TestKeyring(t), Pool: testPool, Policy: patch.DefaultPolicy(),
						Profiles: []engine.Profile{{Name: "one", Provider: p}},
						Events: func(e engine.Event) {
							if e.Kind == "alert" {
								alerts++
							}
						},
					})
					res, err := e.Wave(t.Context(), waveOf(1))
					if err != nil || !worked || asked == 0 {
						t.Fatalf("no command and no question at the end, so this proves nothing: %+v %v", res, err)
					}
					code := engine.ExitCode(res, false)
					if (deletes > 0) != tt.outage || (alerts == 1) == tt.outage || (code == engine.ExitDebt) == tt.outage {
						t.Errorf("DELETE=%d exit=%d alerts=%d after %d questions: %+v", deletes, code, alerts, asked, res[0].Lease)
					}
				})
			})
		}
	}
}
