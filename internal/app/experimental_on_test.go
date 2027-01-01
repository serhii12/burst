//go:build experimental_adapters

package app

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/engine"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/patch"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/e2b"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func e2bPart(options string) part {
	return part{account: provider.AccountKey{Provider: "e2b", AccountID: "a"}, options: []byte(options)}
}

func TestE2BProfiles(t *testing.T) {
	for options, want := range map[string]string{
		`{"template":"t"}`: "", `{"template":"t","deny_egress":true,"guest_user":"user","wait_docker":true}`: "", `{"template":"t","egress":["a.com"],"dns":["1.1.1.1"]}`: "",
		`{}`: "template is missing", ``: "template is missing", `{"template":"t","env":{}}`: "unknown field", `{"template":"t","domain":"x"}`: "unknown field", `{"template":"t","url":"x"}`: "unknown field",
		`{"template":"t","egress":["a.com"]}`: "dns", `{"template":"t"} {}`: "follows the JSON",
	} {
		p, guest, err := buildProvider(e2bPart(options))
		if want == "" {
			if err != nil || p.Traits().Provider != "e2b" || strings.Contains(options, "guest_user") != (guest.GuestUser == "user") {
				t.Errorf("%s: %+v %v", options, guest, err)
			}
		} else if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", options, err, want)
		}
	}
	reaper := e2bPart("")
	reaper.reaperOnly = true
	p, _, err := buildProvider(reaper)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Create(t.Context(), provider.Spec{}); provider.AsFault(err).Kind != provider.FaultConfig {
		t.Errorf("a reaper creates: %v", err)
	}
	if _, _, err := buildProvider(part{account: provider.AccountKey{Provider: "aws", AccountID: "a"}}); err == nil || !strings.Contains(err.Error(), "boxd or e2b") {
		t.Errorf("%v", err)
	}
	for kind, want := range map[provider.FaultKind]string{provider.FaultFunds: "Look at the bill: https://console.e2b.dev/?tab=billing", provider.FaultConfig: ""} {
		if got := fix("e2b", &provider.Fault{Kind: kind}); got != want {
			t.Errorf("%s: %q, want %q", kind, got, want)
		}
	}
	if got := experimentalClockHost("e2b", ""); got != "https://api.e2b.app" || experimentalClockHost("aws", "") != "" {
		t.Errorf("clock of %q", got)
	}
	out, err := exec.Command("go", "list", "-tags", "experimental_adapters", "-deps", "../../cmd/burst").Output()
	if err != nil || !strings.Contains(string(out), "internal/provider/e2b\n") {
		t.Errorf("the tagged build has no E2B: %v", err)
	}
}

func e2bHost(t *testing.T) (*host, *providertest.E2B) {
	t.Helper()
	h, sim := newHost(t, "e2b"), providertest.NewE2B(t)
	h.clouds["e2b"] = sim.Cloud
	h.edit(func(c map[string]any) {
		object(t, c, "profiles", "e2b")["options"] = map[string]any{"template": providertest.E2BTemplate}
	})
	return h, sim
}

func TestE2BEndToEnd(t *testing.T) {
	t.Parallel()
	h, sim := e2bHost(t)
	code, out, errs := h.run("run", "--repo", h.repo, "--report", "r.xml", "--size", "s", "--", "bash", "-c", `echo "it's $1"; echo two >> a.txt; echo r > r.xml`, "x", "a b")
	if code != 0 || out != "it's a b\n" || len(sim.Alive()) != 0 {
		t.Fatalf("exit %d out %q alive %v\n%s", code, out, sim.Alive(), errs)
	}
	l := h.leases()[0]
	if l.Verdict != "clean" || !l.Report || l.Cleanup != lease.CleanupConfirmed || l.Evidence != lease.EvidenceOperation {
		t.Errorf("%+v", l)
	}
	if code, _, errs = h.run("apply", l.ID); code != 0 {
		t.Errorf("apply: %d %s", code, errs)
	}
	if b, _ := os.ReadFile(filepath.Join(h.repo, "a.txt")); string(b) != "one\ntwo\n" {
		t.Errorf("tree has %q", b)
	}
	if code, _, errs = h.run("reap"); code != 0 || !strings.Contains(errs, "0 seen") {
		t.Errorf("reap: %d %s", code, errs)
	}
	code, out, errs = h.run("run", "--repo", h.repo, "--size", "s", "--", "bash", "-c", "exit 7")
	if code != engine.ExitJobFailed || len(sim.Alive()) != 0 {
		t.Errorf("a job with exit code 7: %d %s\n%s", code, out, errs)
	}
	for _, r := range sim.Requests("", "") {
		if strings.Contains(string(r.Body), h.repo) || strings.Contains(r.Path, h.repo) {
			t.Errorf("%s %s shows a local path", r.Method, r.Path)
		}
	}
}

func TestE2BDoctor(t *testing.T) {
	t.Parallel()
	h, sim := e2bHost(t)
	code, out, _ := h.run("doctor")
	if code != 0 || !strings.Contains(out, "ok    profile e2b") || !strings.Contains(out, "the cloud deletes the sandbox by itself") {
		t.Errorf("%d\n%s", code, out)
	}
	sim.DefaultBuild["envdVersion"] = "0.5.0"
	if code, out, _ = h.run("doctor"); code != 1 || !strings.Contains(out, "build it again") {
		t.Errorf("an old template: %d\n%s", code, out)
	}
	sim.Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
		providertest.WriteJSON(w, 401, providertest.E2BError(401, ""))
		return true
	}
	if code, out, _ = h.run("doctor"); code != 1 || !strings.Contains(out, "Make a new key: https://console.e2b.dev/?tab=keys") {
		t.Errorf("a bad key: %d\n%s", code, out)
	}
	sim.Hook = nil
	h.edit(func(c map[string]any) { object(t, c, "profiles", "e2b")["options"] = map[string]any{} })
	if code, out, _ = h.run("doctor"); code != 1 || !strings.Contains(out, "template is missing") {
		t.Errorf("no template: %d\n%s", code, out)
	}
}

// signed returns the owner of a new lease of this host.
func (h *host) signed(expires time.Duration) provider.Owner {
	h.t.Helper()
	c, err := loadConfig(h.path("config.json"), reaperOnly)
	if err != nil {
		h.t.Fatal(err)
	}
	_, ring, partial, err := c.loadSecrets()
	if err != nil || partial != nil {
		h.t.Fatal(err, partial)
	}
	o, err := ring.Sign(provider.Owner{Provider: "e2b", AccountID: accountID("e2b"), Pool: c.Pool, Lease: provider.NewLeaseID(), Expires: time.Now().Add(expires)})
	if err != nil {
		h.t.Fatal(err)
	}
	return o
}

// TestE2BReap leaves an old, a sleeping and a fresh sandbox behind, for each kind of host.
func TestE2BReap(t *testing.T) {
	t.Parallel()
	for _, mode := range [][]string{{"reap"}, {"reap", "--stateless"}} {
		t.Run(strings.Join(mode, " "), func(t *testing.T) {
			t.Parallel()
			h, sim := e2bHost(t)
			if len(mode) == 2 {
				h.edit(func(c map[string]any) { c["profiles"], c["order"] = map[string]any{}, []string{} })
			}
			sim.Sandbox("old1", h.signed(-time.Hour), "running")
			sim.Sandbox("old2", h.signed(-time.Hour), "paused")
			sim.Sandbox("new1", h.signed(time.Hour), "running")
			if len(mode) == 2 {
				if code, out, errs := h.run("doctor", "--reaper"); code != 0 || !strings.Contains(out, "the key can list, 3 sandboxes") {
					t.Errorf("doctor --reaper: %d\n%s%s", code, out, errs)
				}
			}
			if code, _, errs := h.run(mode...); code != 0 || !slices.Equal(sim.Alive(), []string{"new1"}) {
				t.Errorf("exit %d, alive %v\n%s", code, sim.Alive(), errs)
			}
			for _, r := range sim.Requests("", "") {
				if list := r.Method == "GET" && r.Path == "/v2/sandboxes"; !list && r.Path != "/sandboxes/old1" && r.Path != "/sandboxes/old2" {
					t.Errorf("a reaper asked for %s %s", r.Method, r.Path)
				}
			}
		})
	}
}

// crashed stores the lease of a job whose process died while it ran in a real sandbox.
func (h *host) crashed() lease.Lease {
	h.t.Helper()
	t := h.t
	c, err := loadConfig(h.path("config.json"), runsJobs)
	if err != nil {
		t.Fatal(err)
	}
	keys, _, _, err := c.loadSecrets()
	if err != nil {
		t.Fatal(err)
	}
	profiles, err := c.profiles(keys, provider.SizeSmall, "burst/test", h.build)
	if err != nil {
		t.Fatal(err)
	}
	p, o := profiles[0].Provider, h.signed(time.Hour)
	held, denied, err := h.store().Reserve(t.Context(), lease.Lease{ID: o.Lease, Pool: o.Pool, Account: p.Traits().Account, Profile: "e2b", Size: provider.SizeSmall, Expires: o.Expires}, lease.Limits{})
	if err != nil || denied != nil {
		t.Fatal(denied, err)
	}
	if err := held.Apply(lease.CreateBegins{Attempt: 1, Key: o.Lease + "-1"}); err != nil {
		t.Fatal(err)
	}
	obs, err := p.Create(t.Context(), provider.Spec{Owner: o, Attempt: 1, Size: provider.SizeSmall, TTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range []lease.Event{lease.RemoteNamed{ID: obs.Ref.ID}, lease.BootEnds{WorkDir: "/home/user/burst"}, lease.JobBegins{MaxLog: 1 << 20}} {
		if err := held.Apply(step); err != nil {
			t.Fatal(err)
		}
	}
	if err := held.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	return held.Lease()
}

// TestE2BCollectFromAnOpenSandbox: the owner is proven, so the engine goes on after the failed
// look. The Adapter still has to keep each command at home, and the sandbox has to go.
func TestE2BCollectFromAnOpenSandbox(t *testing.T) {
	t.Parallel()
	for name, open := range map[string]bool{"closed": false, "open": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h, sim := e2bHost(t)
			l := h.crashed()
			sim.HideNetwork = open
			_, _, errs := h.run("collect", l.ID)
			if sent := len(sim.Requests("", "/process")) + len(sim.Requests("", "/files")); (sent == 0) != open {
				t.Errorf("%d guest requests\n%s", sent, errs)
			}
			if l = h.leases()[0]; len(sim.Alive()) != 0 || l.Phase != lease.Deleted || l.Outcome != lease.OutcomeInfraFailed {
				t.Errorf("left %v, %+v\n%s", sim.Alive(), l, errs)
			}
		})
	}
}

// smallE2B is an E2B with one sandbox and no socket, for tests in virtual time.
type smallE2B struct {
	t        *testing.T
	labels   string
	born     time.Time
	lag      time.Duration // until a list shows the sandbox
	ignores  int           // so many deletions do nothing
	creates  int
	deletes  int
	conflict string // the error code of each create, which still makes the sandbox
}

func (c *smallE2B) RoundTrip(r *http.Request) (*http.Response, error) {
	if err := r.Context().Err(); err != nil {
		return nil, err
	}
	reply := func(status int, body string, header ...string) (*http.Response, error) {
		h := http.Header{}
		for i := 0; i+1 < len(header); i += 2 {
			h.Set(header[i], header[i+1])
		}
		return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(strings.NewReader(body)), ContentLength: int64(len(body))}, nil
	}
	alive := c.labels != ""
	switch r.Method + " " + r.URL.Path {
	case "GET /v2/templates/t":
		return reply(200, `{"defaultBuild":{"cpuCount":2,"memoryMB":4096,"envdVersion":"0.12.0"}}`)
	case "POST /v2/sandboxes":
		var q struct {
			Metadata json.RawMessage `json:"metadata"`
		}
		if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
			c.t.Error(err)
		}
		c.creates++
		c.labels, c.born = string(q.Metadata), time.Now()
		return reply(409, fmt.Sprintf(`{"code":409,"message":"x","error_code":%q}`, c.conflict))
	case "GET /v2/sandboxes":
		if !alive || time.Since(c.born) < c.lag {
			return reply(200, `[]`, "X-Total-Running", "0")
		}
		return reply(200, `[{"sandboxID":"vm","state":"running","metadata":`+c.labels+`}]`, "X-Total-Running", "1")
	case "GET /sandboxes/vm":
		if alive {
			return reply(200, `{"sandboxID":"vm","state":"running","metadata":`+c.labels+`}`)
		}
	case "DELETE /sandboxes/vm":
		if c.deletes++; alive {
			if c.deletes > c.ignores {
				c.labels = ""
			}
			return reply(204, "")
		}
	default:
		c.t.Errorf("asked for %s %s", r.Method, r.URL.Path)
	}
	return reply(404, `{"code":404,"message":"x"}`)
}

func (c *smallE2B) adapter() provider.Provider {
	a, err := e2b.New(e2b.Config{Account: provider.AccountKey{Provider: "e2b", AccountID: "a"}, Key: func() string { return "k" }, Transport: c, Template: "t"})
	if err != nil {
		c.t.Fatal(err)
	}
	return a
}

// TestE2BDeletionThatDoesNothing: E2B takes the deletion with a 204, but the sandbox runs on.
// The first pass has to give the deletion up, or no later one would ask again.
func TestE2BDeletionThatDoesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &smallE2B{t: t, ignores: 1, born: time.Now().Add(-2 * time.Hour)}
		o, err := providertest.TestKeyring(t).Sign(provider.Owner{Provider: "e2b", AccountID: "a", Pool: testPool, Lease: provider.NewLeaseID(), Expires: time.Now().Add(-time.Hour)})
		if err != nil {
			t.Fatal(err)
		}
		labels, err := json.Marshal(o.Labels())
		if err != nil {
			t.Fatal(err)
		}
		c.labels = string(labels)
		e := engineOn(t, stateInMemory(t), c.adapter(), 0)
		for pass, want := range []int{engine.ExitDebt, engine.ExitOK, engine.ExitOK} {
			rep, err := e.Reap(t.Context(), engine.ReapOptions{Stateless: true, Skew: time.Minute, PerAccount: 40 * time.Second})
			if err != nil || rep.ExitCode() != want || c.deletes != min(pass+1, 2) {
				t.Errorf("pass %d: exit %d after %d deletions, %+v %v", pass+1, rep.ExitCode(), c.deletes, rep.Accounts, err)
			}
		}
		if c.labels != "" {
			t.Error("the sandbox still runs")
		}
	})
}

// TestE2BCreateWithoutAnAnswer: a list that lags proves nothing, so the lease stays open as a debt
// until a reap finds the sandbox.
func TestE2BCreateWithoutAnAnswer(t *testing.T) {
	for name, tt := range map[string]struct {
		lag      time.Duration
		conflict string
		debt     bool
	}{
		"in the list at once":  {0, "idempotency_in_progress", false},
		"after one second":     {time.Second, "idempotency_in_progress", false},
		"after three seconds":  {3 * time.Second, "idempotency_in_progress", true},
		"unknown, but listed":  {0, "idempotency_outcome_unknown", false},
		"unknown, and lagging": {3 * time.Second, "idempotency_outcome_unknown", true},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := &smallE2B{t: t, lag: tt.lag, conflict: tt.conflict}
				s := stateInMemory(t)
				e := engineOn(t, s, c.adapter(), 0)
				w := waveOf(1)
				w.MaxAttempts = 1
				res, err := e.Wave(t.Context(), w)
				if err != nil || c.creates != 1 {
					t.Fatalf("%d creates, %+v %v", c.creates, res, err)
				}
				l := res[0].Lease
				if tt.debt {
					if l.Phase != lease.Creating || engine.ExitCode(res, false) != engine.ExitDebt || c.deletes != 0 || c.labels == "" {
						t.Errorf("%+v, %d deletions", l, c.deletes)
					}
				} else if l.Phase != lease.Deleted || l.RemoteID != "vm" || c.labels != "" {
					t.Errorf("%+v, %d deletions", l, c.deletes)
				}
				time.Sleep(2 * time.Hour)
				rep, err := e.Reap(t.Context(), engine.ReapOptions{Skew: time.Minute, PerAccount: 40 * time.Second})
				if err != nil || rep.ExitCode() != engine.ExitOK || c.labels != "" {
					t.Errorf("a reap after the expiry: exit %d, %+v %v", rep.ExitCode(), rep.Accounts, err)
				}
			})
		})
	}
}

type protoPart struct {
	text   string
	number uint64
}

// protoParts reads a message that has no fixed numbers in it, by the numbers of its fields.
func protoParts(t *testing.T, s string) map[uint64][]protoPart {
	t.Helper()
	out, b := map[uint64][]protoPart{}, []byte(s)
	next := func() uint64 {
		v, n := binary.Uvarint(b)
		if n <= 0 {
			t.Fatalf("a broken message: %x", s)
		}
		b = b[n:]
		return v
	}
	for len(b) > 0 {
		tag, p := next(), protoPart{}
		if p.number = next(); tag&7 == 2 {
			if p.number > uint64(len(b)) {
				t.Fatalf("a broken message: %x", s)
			}
			p.text, b = string(b[:p.number]), b[p.number:]
		}
		out[tag>>3] = append(out[tag>>3], p)
	}
	return out
}

const proxyKey = "bxds_aB3xaB3xaB3xaB3xaB3xaB3x"

// agentBoxd adds machines with a real shell to smallBoxd. Each of them gets key as its login.
type agentBoxd struct {
	*smallBoxd
	places []string // that the secret is replaced in
	key    string
	login  string // the variable that has key
	guests map[string]*providertest.ShellGuest
	wrote  int
}

func secretRow(name string, places ...string) string {
	row := protoText(1, name) + protoText(2, "secret") + protoText(3, "unattached") + protoText(6, "api.anthropic.com")
	for _, p := range places {
		row += protoText(8, p)
	}
	return protoText(1, row)
}

func (b *agentBoxd) RoundTrip(r *http.Request) (*http.Response, error) {
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, err
	}
	r = r.Clone(r.Context())
	r.Body = io.NopCloser(bytes.NewReader(raw))
	resp, call := (*http.Response)(nil), strings.TrimPrefix(r.URL.Path, "/boxd.api.v1.BoxdApi/")
	if !slices.Contains([]string{"ListOrgs", "ListVars", "CreateVm", "Exec", "FsRead", "FsWrite"}, call) {
		if resp, err = b.smallBoxd.RoundTrip(r); err != nil || call != "DestroyVm" {
			return resp, err
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if call == "DestroyVm" {
		for id, g := range b.guests {
			if b.rows[id] == "" {
				g.Destroy()
			}
		}
		return resp, nil
	}
	b.calls = append(b.calls, call)
	var frames []map[uint64][]protoPart
	for len(raw) > 0 {
		size := 5 + int(binary.BigEndian.Uint32(raw[1:5]))
		frames = append(frames, protoParts(b.t, string(raw[5:size])))
		raw = raw[size:]
	}
	return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/grpc-web+proto"}}, Body: io.NopCloser(strings.NewReader(b.say(r.Context(), call, frames) + protoFrame(0x80, "grpc-status:0\r\n")))}, nil
}

func (b *agentBoxd) say(ctx context.Context, call string, frames []map[uint64][]protoPart) string {
	in := frames[0]
	text := func(field uint64) string {
		if len(in[field]) != 1 {
			b.t.Errorf("%s has field %d %d times", call, field, len(in[field]))
			return ""
		}
		return in[field][0].text
	}
	switch call {
	case "ListOrgs":
		return protoFrame(0, protoText(1, protoText(1, providertest.ProjectID)+protoNumber(3, 1)+protoText(4, "agents")))
	case "ListVars":
		if text(2) == "secret" {
			return protoFrame(0, secretRow("ANTHROPIC_API_KEY", b.places...))
		}
		return protoFrame(0, "")
	case "CreateVm":
		id, spec := fmt.Sprintf("vm_%d", len(b.guests)+1), protoParts(b.t, text(15))
		if len(spec[12]) != 1 || spec[12][0].text != "ANTHROPIC_API_KEY" || len(spec[8]) != 0 {
			b.t.Errorf("the spec has the secrets %+v and the variables %+v", spec[12], spec[8])
		}
		row := protoText(1, id) + protoText(2, text(1)) + protoText(5, "running") + protoNumber(15, 2) + protoNumber(16, 8<<30) + protoNumber(17, uint64(time.Now().Unix())) +
			protoText(22, providertest.ProjectID) + protoText(23, providertest.ProjectID) + protoNumber(26, 1)
		for _, e := range spec[7] {
			row += protoText(28, e.text)
		}
		row += protoNumber(30, uint64(time.Now().Add(time.Duration(in[16][0].number)*time.Second).UnixMilli()))
		for _, l := range spec[4] {
			row += protoText(34, l.text)
		}
		b.rows[id] = row + protoText(35, text(15)) + protoText(36, text(15)) + protoNumber(41, 1)
		g := providertest.NewShellGuest(b.t)
		g.Alias, g.Shell, g.Env = "/home/boxd/burst", []string{"/bin/sh", "-c"}, []string{b.login + "=" + b.key}
		b.guests[id] = g
		return protoFrame(0, protoText(1, id)+protoText(2, text(1)))
	case "Exec":
		res, err := b.guests[text(5)].Exec(ctx, provider.Command{Script: text(4), Timeout: time.Minute})
		if err != nil {
			b.t.Error(err)
		}
		return protoFrame(0, protoText(1, string(res.Stdout))) + protoFrame(0, protoText(1, string(res.Stderr))+protoNumber(10, 1)) + protoFrame(0, protoNumber(6, uint64(res.Exit)))
	case "FsWrite":
		data := ""
		for _, f := range frames[1:] {
			data += f[5][0].text
		}
		b.wrote++
		if err := b.guests[text(1)].Put(text(2), strings.NewReader(data), int64(len(data))); err != nil {
			b.t.Error(err)
		}
		return protoFrame(0, protoNumber(1, uint64(len(data)))+protoText(2, protoText(2, text(2))+protoNumber(3, 1)+protoNumber(5, uint64(len(data)))))
	}
	var data bytes.Buffer
	if _, err := b.guests[text(1)].Get(text(2), &data, 1<<30); err != nil {
		b.t.Error(err)
	}
	return protoFrame(0, protoText(1, protoText(2, text(2))+protoNumber(3, 1)+protoNumber(5, uint64(data.Len())))) + protoFrame(0, protoText(2, data.String())+protoNumber(3, 1)+protoNumber(4, uint64(data.Len())))
}

// agentHost has one boxd profile with the options, next to a cloud that gives key to each machine.
func agentHost(t *testing.T, key, options string) (*agentBoxd, *host, func(args ...string) (int, string)) {
	t.Helper()
	h := newHost(t, "boxd")
	if err := os.WriteFile(h.path("secrets", "boxd.key"), []byte(boxdKey+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	h.edit(func(c map[string]any) { object(t, c, "profiles", "boxd")["options"] = json.RawMessage(options) })
	cloud := &agentBoxd{smallBoxd: &smallBoxd{t: t, host: "boxd.sh:9443", rows: map[string]string{}}, places: []string{"headers"}, key: key, login: "ANTHROPIC_API_KEY", guests: map[string]*providertest.ShellGuest{}}
	return cloud, h, func(args ...string) (int, string) {
		var out, errs output
		env := h.env(args, &out, &errs)
		env.build = func(p part) (provider.Provider, guestOptions, error) { p.transport = cloud; return buildProvider(p) }
		env.date = func(context.Context, string, string) (time.Time, error) { return time.Now(), nil }
		return Main(t.Context(), env), out.String() + errs.String()
	}
}

const agentOptions = `{"egress":["api.anthropic.com"],"allow_host_bound_secrets":["ANTHROPIC_API_KEY"]}`

func TestBoxdAgentEndToEnd(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		key, job string
		login    string
		places   []string
		code     int
		creates  int
		uploads  bool
		verdict  string
		says     string
	}{
		"a job with the placeholder":       {key: proxyKey, job: `case $ANTHROPIC_API_KEY in bxds_*) echo two >> a.txt ;; esac`, creates: 1, uploads: true, verdict: patch.Clean},
		"a job that writes it down":        {key: proxyKey, job: `echo "$ANTHROPIC_API_KEY" >> a.txt`, code: engine.ExitJobFailed, creates: 1, uploads: true, verdict: patch.Reject},
		"a raw key in the sandbox":         {key: "sk-ant-" + "api03-aB3xaB3xaB3x", job: "true", code: engine.ExitInfra, creates: 1, says: "raw_agent_secret"},
		"no placeholder in the sandbox":    {key: "", job: "true", code: engine.ExitInfra, creates: 1, says: "agent_auth_missing"},
		"another secret in the sandbox":    {key: proxyKey, login: "OTHER_KEY", job: "true", code: engine.ExitInfra, creates: 1, says: "agent_auth_missing"},
		"a secret that is replaced in all": {key: proxyKey, job: "true", places: []string{"headers", "body"}, code: engine.ExitInfra, says: "secret_replace_in"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cloud, h, run := agentHost(t, tt.key, agentOptions)
			if tt.places != nil {
				cloud.places = tt.places
			}
			cloud.login = cmp.Or(tt.login, cloud.login)
			code, text := run("run", "--repo", h.repo, "--profile", "boxd", "--size", "s", "--", "sh", "-c", tt.job)
			if code != tt.code || cloud.count("CreateVm") != tt.creates || len(cloud.rows) != 0 || (cloud.wrote > 0) != tt.uploads || !strings.Contains(text, tt.says) || strings.Contains(text, "sk-ant-api03") {
				t.Fatalf("exit %d, %d creates, %d uploads, %d machines left\n%s", code, cloud.count("CreateVm"), cloud.wrote, len(cloud.rows), text)
			}
			if !tt.uploads {
				return
			}
			l := h.leases()[0]
			if l.Posture != provider.PostureAgentProxy || l.Verdict != tt.verdict || l.Cleanup != lease.CleanupConfirmed {
				t.Errorf("%+v", l)
			}
			verdict, err := os.ReadFile(h.store().Path(l.ID, "verdict.json"))
			if err != nil || strings.Contains(string(verdict), "proxy_placeholder") != (tt.verdict == patch.Reject) || strings.Contains(string(verdict), proxyKey) {
				t.Errorf("%s %v", verdict, err)
			}
		})
	}
}

func TestBoxdAgentConfig(t *testing.T) {
	t.Parallel()
	cloud, h, run := agentHost(t, proxyKey, agentOptions)
	if code, text := run("doctor"); code != 0 || !strings.Contains(text, "only the secrets of this profile") || cloud.count("ListVars") != 4 {
		t.Errorf("doctor: exit %d\n%s", code, text)
	}
	cloud.calls = nil
	if code, text := run("run", "--repo", h.repo, "--", "true"); code != 4 || !strings.Contains(text, "agent_proxy") || len(cloud.calls) != 0 {
		t.Errorf("without the name of the profile: exit %d, sent %v\n%s", code, cloud.calls, text)
	}
	for options, why := range map[string]string{
		`{"deny_egress":true,"allow_host_bound_secrets":["ANTHROPIC_API_KEY"]}`:                                 "deny_egress",
		`{"allow_host_bound_secrets":["ANTHROPIC_API_KEY"]}`:                                                    "needs egress",
		`{"egress":[],"allow_host_bound_secrets":["ANTHROPIC_API_KEY"]}`:                                        "needs egress",
		`{"egress":["api.anthropic.com"],"allow_host_bound_secrets":["ANTHROPIC_API_KEY","ANTHROPIC_API_KEY"]}`: "twice",
		`{"egress":["api.anthropic.com"],"allow_host_bound_secrets":["LD_PRELOAD"]}`:                            "entry 1 is no name",
		`{"egress":["api.anthropic.com"],"allow_host_bound_secrets":["model_KEY"]}`:                             "entry 1 is no name",
		`{"egress":["api.anthropic.com"],"allow_host_bound_secrets":[""]}`:                                      "entry 1 is no name",
	} {
		h.edit(func(c map[string]any) { object(t, c, "profiles", "boxd")["options"] = json.RawMessage(options) })
		if code, text := run("run", "--repo", h.repo, "--profile", "boxd", "--", "true"); code != 4 || !strings.Contains(text, why) || len(cloud.calls) != 0 {
			t.Errorf("%s: exit %d, sent %v\n%s", options, code, cloud.calls, text)
		}
	}
}

// TestTheBoxdGuideGivesAGoodConfig puts the JSON of the guide into a fresh config, step by step.
func TestTheBoxdGuideGivesAGoodConfig(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile(filepath.Join("..", "..", "docs", "providers", "boxd.md"))
	if err != nil {
		t.Fatal(err)
	}
	guide, _, _ := strings.Cut(string(raw), "\n## Use your own cluster\n")
	fences := regexp.MustCompile("(?s)```json\n(.*?)```").FindAllStringSubmatch(guide, -1)
	if len(fences) != 2 {
		t.Fatalf("%d configs in the guide", len(fences))
	}
	h := newHost(t)
	for i, want := range [][]string{{"boxd"}, {"boxd", "boxd-claude"}} {
		part := map[string]any{}
		if err := json.Unmarshal([]byte("{"+fences[i][1]+"}"), &part); err != nil {
			t.Fatal(err)
		}
		h.edit(func(c map[string]any) { maps.Copy(c, part) })
		c, err := loadConfig(h.path("config.json"), runsJobs)
		if err != nil {
			t.Fatalf("step %d: %v", i+1, err)
		}
		for _, a := range c.Accounts {
			os.WriteFile(h.path(filepath.FromSlash(a.KeyFile)), []byte(boxdKey+"\n"), 0o600)
		}
		keys, _, _, err := c.loadSecrets()
		if err != nil {
			t.Fatalf("step %d: %v", i+1, err)
		}
		profiles, err := c.profiles(keys, provider.SizeSmall, "burst/test", buildProvider)
		if err != nil || !slices.Equal(c.Order, want) || len(profiles) != len(want) {
			t.Fatalf("step %d: %d profiles, order %v, %v", i+1, len(profiles), c.Order, err)
		}
		for j, p := range profiles {
			if got := p.Provider.Traits().Secrets; (len(got) > 0) != (want[j] == "boxd-claude") {
				t.Errorf("step %d: %s has the secrets %q", i+1, p.Name, got)
			}
		}
	}
}
