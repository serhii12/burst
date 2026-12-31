package app

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"debug/buildinfo"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
	"github.com/serhii12/burst/internal/release"
)

func TestMain(m *testing.M) {
	// The child half of TestKillNineThenCollect: a real burst process that
	// talks to a simulated cloud of the parent.
	if url := os.Getenv("BURST_TEST_CLOUD"); url != "" {
		tr := &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}} // the test server signs itself
		os.Exit(Main(context.Background(), Env{Args: os.Args[1:], Stdin: os.Stdin, Stdout: os.Stdout, Stderr: os.Stderr, policyPath: "/nonexistent", build: func(p part) (provider.Provider, guestOptions, error) {
			p.endpoint, p.transport = url, tr
			return buildProvider(p)
		}}))
	}
	providertest.Main(m)
}

// host is one machine with a home directory, a repo and a config.
type host struct {
	t      *testing.T
	home   string
	repo   string
	clouds map[string]*providertest.Cloud
	fake   *providertest.Fake
	policy string
	stdin  string
	skew   time.Duration          // of the clocks of the clouds
	site   *providertest.Releases // nil: no command may ask for a release
	tag    string                 // stamp of the release that runs
	exe    string
}

func accountID(cloud string) string {
	if cloud == "boat" || cloud == "agent37" || cloud == "fake" {
		return "acct-" + cloud
	}
	return providertest.ProjectID
}

func options(cloud string) string {
	switch cloud {
	case "boat":
		return `{"org":"acct-boat"}`
	case "instabox":
		return `{"template_id":"agent-browser"}`
	case "agent37":
		return `{"type":"vm","region":"eu"}`
	}
	return `{}`
}

func git(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=/dev/null", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1", "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@t", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@t"}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v %s", args, err, out)
	}
	return string(out)
}

// newHost runs "burst init" and adds one profile per cloud.
func newHost(t *testing.T, clouds ...string) *host {
	t.Helper()
	dir, _ := filepath.EvalSymlinks(t.TempDir())
	h := &host{t: t, home: filepath.Join(dir, "home"), repo: filepath.Join(dir, "repo"), clouds: map[string]*providertest.Cloud{}, policy: filepath.Join(dir, "no-policy.json")}
	os.MkdirAll(h.home, 0o700)
	os.MkdirAll(h.repo, 0o755)
	os.WriteFile(filepath.Join(h.repo, "a.txt"), []byte("one\n"), 0o644)
	git(t, h.repo, "init", "-q")
	git(t, h.repo, "add", "-A")
	git(t, h.repo, "commit", "-qm", "x")
	if code, out, errText := h.run("init"); code != 0 {
		t.Fatalf("init: %d %s %s", code, out, errText)
	}
	h.edit(func(c map[string]any) {
		accounts, profiles, order := map[string]any{}, map[string]any{}, []string{}
		for _, name := range clouds {
			accounts[name+"-main"] = map[string]any{"provider": name, "account_id": accountID(name), "key_file": "secrets/" + name + ".key", "max_live": 10}
			profiles[name] = map[string]any{"account": name + "-main", "options": json.RawMessage(options(name))}
			order = append(order, name)
			os.WriteFile(h.path("secrets", name+".key"), []byte(providertest.Key+"\n"), 0o600)
		}
		c["accounts"], c["profiles"], c["order"] = accounts, profiles, order
	})
	for _, name := range clouds {
		switch name {
		case "heaven":
			h.clouds[name] = providertest.NewHeaven(t)
		case "boat":
			h.clouds[name] = providertest.NewBoat(t)
		case "instabox":
			h.clouds[name] = providertest.NewInstabox(t)
		case "agent37":
			h.clouds[name] = providertest.NewAgent37(t)
		case "fake":
			h.fake = providertest.NewFake(accountID("fake"))
			h.fake.NewGuest = func(string) providertest.Guest { return providertest.NewShellGuest(t) }
		}
	}
	return h
}

func (h *host) path(elem ...string) string {
	return filepath.Join(append([]string{h.home, ".config", "burst"}, elem...)...)
}

func (h *host) edit(change func(map[string]any)) {
	h.t.Helper()
	raw, err := os.ReadFile(h.path("config.json"))
	if err != nil {
		h.t.Fatal(err)
	}
	c := map[string]any{}
	json.Unmarshal(raw, &c)
	change(c)
	raw, _ = json.Marshal(c)
	os.WriteFile(h.path("config.json"), raw, 0o600)
}

// object walks into nested JSON objects.
func object(t *testing.T, c map[string]any, keys ...string) map[string]any {
	t.Helper()
	for _, k := range keys {
		next, ok := c[k].(map[string]any)
		if !ok {
			t.Fatalf("the config has no object %q", k)
		}
		c = next
	}
	return c
}

func (h *host) build(p part) (provider.Provider, guestOptions, error) {
	if p.account.Provider == "fake" {
		return h.fake, guestOptions{}, nil
	}
	c := h.clouds[p.account.Provider]
	p.endpoint, p.endpoint2, p.transport = c.URL, c.URL2, c.Transport
	return buildProvider(p)
}

func (h *host) run(args ...string) (int, string, string) {
	return h.runCtx(h.t.Context(), nil, args...)
}

// output is a buffer that is safe to read while the command runs.
type output struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (o *output) Write(p []byte) (int, error) { o.mu.Lock(); defer o.mu.Unlock(); return o.b.Write(p) }
func (o *output) String() string              { o.mu.Lock(); defer o.mu.Unlock(); return o.b.String() }

func (h *host) runCtx(ctx context.Context, live *output, args ...string) (int, string, string) {
	if live == nil {
		live = &output{}
	}
	var errs output
	env := map[string]string{"HOME": h.home}
	code := Main(ctx, Env{Args: args, Stdin: strings.NewReader(h.stdin), Stdout: live, Stderr: &errs, getenv: func(k string) string { return env[k] }, policyPath: h.policy, policyUID: uint32(os.Geteuid()), build: h.build,
		date:       func(context.Context, string) (time.Time, error) { return time.Now().Add(h.skew), nil }, // no test talks to a real cloud
		releaseTag: h.tag, exe: func() (string, error) { return h.exe, nil }, release: func() *release.Client {
			if h.site == nil {
				h.t.Errorf("burst %v asks for a release", args)
				h.site = providertest.NewReleases(h.t)
			}
			return release.New(release.Options{Transport: h.site.Transport, UserAgent: userAgent()})
		}})
	return code, live.String(), errs.String()
}

func (h *host) store() *lease.Store {
	s, err := lease.Open(filepath.Join(h.home, ".local/state/burst"))
	if err != nil {
		h.t.Fatal(err)
	}
	return s
}

func (h *host) leases() []lease.Lease {
	l, err := h.store().List()
	if err != nil {
		h.t.Fatal(err)
	}
	return l
}

func TestEveryCloudEndToEnd(t *testing.T) {
	for _, cloud := range []string{"heaven", "boat", "instabox", "agent37"} {
		t.Run(cloud, func(t *testing.T) {
			t.Parallel()
			h := newHost(t, cloud)
			sim := h.clouds[cloud]
			sim.BootPolls, sim.DeletePolls = 1, 1
			code, out, errs := h.run("run", "--repo", h.repo, "--report", "r.xml", "--size", "s", "--", "bash", "-c", `echo "it's $1"; echo two >> a.txt; echo r > r.xml`, "x", "a b")
			if code != 0 || out != "it's a b\n" || len(sim.Alive()) != 0 {
				t.Fatalf("exit %d out %q alive %v\n%s", code, out, sim.Alive(), errs)
			}
			l := h.leases()[0]
			if l.Verdict != "clean" || !l.Report || l.Cleanup != lease.CleanupConfirmed {
				t.Errorf("%+v", l)
			}
			if code, _, errs = h.run("apply", l.ID, "--check"); code != 0 {
				t.Errorf("apply --check: %d %s", code, errs)
			}
			if code, _, errs = h.run("apply", l.ID); code != 0 {
				t.Errorf("apply: %d %s", code, errs)
			}
			if b, _ := os.ReadFile(filepath.Join(h.repo, "a.txt")); string(b) != "one\ntwo\n" {
				t.Errorf("tree has %q", b)
			}
			if st := git(t, h.repo, "diff", "--cached", "--name-only"); st != "" {
				t.Errorf("staged %q", st)
			}
			if code, _, errs = h.run("reap"); code != 0 || !strings.Contains(errs, "0 seen") {
				t.Errorf("reap: %d %s", code, errs)
			}
			if code, _, _ = h.run("prune", "--older", "0s"); code != 0 || len(h.leases()) != 0 {
				t.Error("prune")
			}
			for _, r := range sim.Requests("", "") {
				if bytes.Contains(r.Body, []byte(h.repo)) || strings.Contains(r.Path, h.repo) {
					t.Errorf("%s %s shows a local path", r.Method, r.Path)
				}
			}
		})
	}
}

func TestMixedWaveFailsOver(t *testing.T) {
	t.Parallel()
	h := newHost(t, "instabox", "heaven", "agent37")
	var once sync.Once
	h.clouds["instabox"].Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
		limited := false
		if r.Method == "POST" && r.URL.Path == "/v1/machines" {
			once.Do(func() { limited = true })
		}
		if limited {
			w.Header().Set("Retry-After", "600")
			providertest.WriteJSON(w, 429, map[string]any{"error": map[string]any{"code": "rate_limited", "retryable": true}})
		}
		return limited
	}
	h.edit(func(c map[string]any) {
		object(t, c, "accounts", "heaven-main")["max_live"] = 2
	})
	h.stdin = `{"name":"lint","argv":["echo","lint"],"no_patch":true}

{"name":"fail","command":"echo oops; exit 4","timeout":"5m"}
{"name":"edit","command":"cat setup.txt > b.txt","setup":"echo s > setup.txt"}
{"argv":["true"]}
{"argv":["true"]}
{"argv":["true"]}
`
	code, out, errs := h.run("wave", "--repo", h.repo, "--jobs", "-", "--parallel", "6", "--json", "--size", "s")
	if code != 1 {
		t.Fatalf("exit %d\n%s\n%s", code, out, errs)
	}
	results, profiles := map[string]resultLine{}, map[string]int{}
	var done struct {
		Event string
		Exit  int
	}
	for line := range strings.Lines(out) {
		var r resultLine
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("not JSON: %q", line)
		}
		if r.Event == "result" {
			results[r.Task] = r
			profiles[r.Profile]++
		}
		json.Unmarshal([]byte(line), &done)
	}
	if len(results) != 6 || done.Event != "done" || done.Exit != 1 {
		t.Fatalf("%d results, %+v", len(results), done)
	}
	if r := results["fail"]; r.Outcome != lease.OutcomeJobFailed || r.Exit == nil || *r.Exit != 4 {
		t.Errorf("%+v", r)
	}
	if r := results["edit"]; r.Patch == "" || r.Verdict != "clean" {
		t.Errorf("%+v", r)
	}
	if results["lint"].Patch != "" || results["job-5"].Outcome != lease.OutcomeOK {
		t.Errorf("%+v", results)
	}
	if profiles["heaven"]+profiles["agent37"] < 1 {
		t.Errorf("no failover: %v", profiles)
	}
	for name, c := range h.clouds {
		if len(c.Alive()) != 0 {
			t.Errorf("%s still has %v", name, c.Alive())
		}
	}
}

func TestBoatWithPersonalLoginsNeverRunsAJob(t *testing.T) {
	t.Parallel()
	h := newHost(t, "boat")
	sim := h.clouds["boat"]
	sim.HoldsLogins = true
	code, out, errs := h.run("run", "--repo", h.repo, "--", "echo", "ran")
	if code != 2 || strings.Contains(out, "ran") || len(sim.Alive()) != 0 || len(sim.Requests("DELETE", "")) != 1 || len(sim.Requests("POST", "/commands")) != 0 {
		t.Errorf("exit %d out %q alive %v\n%s", code, out, sim.Alive(), errs)
	}
	if n := len(sim.Requests("POST", "/sandboxes")); n != 1 {
		t.Errorf("%d creates on a profile that failed its isolation", n)
	}
}

func TestShardsAndPrefixes(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	code, out, errs := h.run("wave", "--repo", h.repo, "--shards", "3", "--no-patch", "--", "echo", "{i}/{n}")
	lines := strings.Split(strings.TrimSpace(out), "\n")
	slices.Sort(lines)
	if code != 0 || !slices.Equal(lines, []string{"[shard-1] 1/3", "[shard-2] 2/3", "[shard-3] 3/3"}) {
		t.Errorf("%d %q %s", code, lines, errs)
	}
}

func TestHostileOutputCannotDriveTheTerminal(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	code, out, errs := h.run("run", "--repo", h.repo, "--name", "e\x1b[31mvil", "--", "bash", "-c", `printf 'a\033]0;x\007b\n'; printf '\033[2J' >&2; touch $'x\033[1m'`)
	if strings.ContainsAny(out+errs, "\x1b\x07") || !strings.HasPrefix(out, "[e[31mvil] a]0;xb\n") {
		t.Errorf("%d %q %q", code, out, errs)
	}
}

func TestUsageErrorsMakeNoSandbox(t *testing.T) {
	h := newHost(t, "fake")
	secret := filepath.Join(h.home, "env")
	os.WriteFile(secret, []byte("A="+providertest.Key+"\n"), 0o600)
	login := filepath.Join(h.home, "env2")
	os.WriteFile(login, []byte("A=sk-ant-oat01-xxxx\n"), 0o600)
	h.stdin = `{"argv":["a"],"shell":true}`
	run := func(args ...string) []string { return append([]string{"run", "--repo", h.repo}, args...) }
	for name, args := range map[string][]string{
		"no command": {}, "unknown command": {"fly"}, "no job": run(), "bad flag": run("--nope", "--", "x"), "bad size": run("--size", "xl", "--", "x"),
		"stray argument": run("x", "--", "y"), "timeout over ttl": run("--ttl", "10m", "--timeout", "9m", "--", "x"), "negative ttl": run("--ttl", "-5m", "--", "x"),
		"unknown profile": run("--profile", "zz", "--", "x"), "own key in env": run("--env-file", secret, "--", "x"), "login in env": run("--env-file", login, "--", "x"),
		"own key in argv": run("--", "echo", providertest.Key), "report escape": run("--report", "../x", "--", "x"), "patch conflict": run("--no-patch", "--patch", "always", "--", "x"),
		"binary without config": run("--allow-binary", "--", "x"), "not a repo": {"run", "--repo", h.home, "--", "x"}, "ttl over the cloud": run("--ttl", "48h", "--", "x"),
		"unknown job field": {"wave", "--repo", h.repo, "--jobs", "-"}, "both wave forms": {"wave", "--jobs", "-", "--shards", "2", "--", "x"},
		"unknown lease": {"collect", provider.NewLeaseID()}, "status of an unknown lease": {"status", provider.NewLeaseID()}, "cancel of an unknown lease": {"cancel", provider.NewLeaseID()},
		"apply of an unknown lease": {"apply", provider.NewLeaseID()}, "cancel of an unknown wave": {"cancel", "--wave", "w0"}, "cancel of a path": {"cancel", "--wave", "../leases"},
		"one unknown profile": run("--profile", "fake,zz", "--", "x"), "apply nothing": {"apply"}, "cancel nothing": {"cancel"}, "print nothing": {"print"}, "bad age": {"prune", "--older", "soon"},
	} {
		if code, _, errs := h.run(args...); code != 4 || errs == "" && len(args) > 0 {
			t.Errorf("%s: exit %d %q", name, code, errs)
		}
	}
	if n := h.fake.Calls("create") + h.fake.Calls("preflight") + h.fake.Calls("list"); n != 0 {
		t.Errorf("%d cloud calls for wrong usage", n)
	}
	if left, _ := filepath.Glob(filepath.Join(h.home, ".local/state/burst/waves/*")); len(left) != 0 {
		t.Errorf("exported before the checks: %v", left)
	}
	for _, args := range [][]string{{"help"}, {"version"}, {"run", "-h"}, {"print", "cron"}} {
		if code, _, _ := h.run(args...); code != 0 {
			t.Errorf("%v: exit %d", args, code)
		}
	}
}

func TestBuildVersion(t *testing.T) {
	t.Parallel()
	if v := buildVersion(); v == "" || strings.HasPrefix(v, "v") || userAgent() != "burst/"+v {
		t.Errorf("version %q, agent %q", v, userAgent())
	}
	root, dir := repoRoot(t), t.TempDir()
	for _, want := range []string{"7.8.9", "1.0.0", "0.0.0", ""} {
		bin := filepath.Join(dir, "burst"+want)
		build := exec.Command("go", "build", "-o", bin, "./cmd/burst")
		if want != "" {
			stamp, overlay := bin+".go", bin+".json"
			os.WriteFile(stamp, []byte("package app\n\nconst releaseTag = \"v"+want+"\"\n"), 0o600)
			raw, _ := json.Marshal(map[string]map[string]string{"Replace": {filepath.Join(root, "internal/app/release_tag.go"): stamp}})
			os.WriteFile(overlay, raw, 0o600)
			build.Args = slices.Insert(build.Args, 2, "-overlay", overlay)
		}
		build.Dir = root
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("%v %s", err, out)
		}
		if want == "" { // then Git names the version, which is a release tag in a tagged checkout
			info, err := buildinfo.ReadFile(bin)
			if err != nil {
				t.Fatal(err)
			}
			want = "0.0.0-dev"
			if v := info.Main.Version; v != "" && v != "(devel)" {
				want = strings.TrimPrefix(v, "v")
			}
		}
		if out, err := exec.Command(bin, "version").Output(); err != nil || string(out) != "burst "+want+"\n" {
			t.Errorf("printed %q, want %s (%v)", out, want, err)
		}
	}
}

// records decodes every line of out. A line that is no JSON object fails the test.
func records(t *testing.T, out string) []map[string]any {
	t.Helper()
	var all []map[string]any
	for line := range strings.Lines(out) {
		var r map[string]any
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("not JSON: %q", line)
		}
		all = append(all, r)
	}
	return all
}

// oneProblem checks that out is exactly one error record with the right fields.
func oneProblem(t *testing.T, what, out string, exit int, code, next string) {
	t.Helper()
	all := records(t, out)
	if len(all) != 1 {
		t.Errorf("%s: %d records in %q", what, len(all), out)
		return
	}
	r := all[0]
	message, _ := r["message"].(string)
	_, hasNext := r["next"]
	if r["event"] != "error" || r["exit"] != float64(exit) || r["code"] != code || message == "" || len(message) > maxMessage || strings.Contains(message, "\n") ||
		hasNext != (next != "") || hasNext && r["next"] != next || len(r) != map[bool]int{false: 4, true: 5}[hasNext] {
		t.Errorf("%s: %v, want exit %d, code %s, next %q", what, r, exit, code, next)
	}
}

func TestEveryEarlyFailureGivesOneRecord(t *testing.T) {
	h := newHost(t, "fake")
	id := provider.NewLeaseID()
	secret := filepath.Join(h.repo, "a.txt")
	for name, tt := range map[string]struct {
		args       []string
		code, next string
	}{
		"unknown command":  {[]string{"fly", "--json"}, "unknown_command", "burst help"},
		"json in front":    {[]string{"--json", "fly"}, "unknown_command", "burst help"},
		"bad flag":         {[]string{"run", "--json", "--nope", "--", "x"}, "usage", "burst run -h"},
		"bad flag first":   {[]string{"run", "--nope", "--json", "--", "x"}, "usage", "burst run -h"},
		"no job":           {[]string{"run", "--json"}, "usage", "burst run -h"},
		"bad size":         {[]string{"run", "--json", "--repo", h.repo, "--size", "xl", "--", "x"}, "usage", "burst run -h"},
		"unknown profile":  {[]string{"run", "--json", "--repo", h.repo, "--profile", "zz", "--", "x"}, "usage", "burst run -h"},
		"no repo":          {[]string{"run", "--json", "--repo", h.home, "--", "x"}, "export", ""},
		"unknown lease":    {[]string{"status", id, "--json"}, "not_found", "burst status"},
		"no such lease":    {[]string{"collect", "--json", id}, "not_found", "burst status"},
		"nothing to apply": {[]string{"apply", "--json=true"}, "usage", "burst apply -h"},
		"no config":        {[]string{"reap", "-json", "--config", filepath.Join(h.home, "none.json")}, "config", "burst doctor"},
		"print":            {[]string{"print", "nothing", "--json"}, "usage", "burst help"},
		"version":          {[]string{"version", "x", "--json"}, "usage", "burst version -h"},
	} {
		code, out, errs := h.run(tt.args...)
		if code != 4 || errs == "" {
			t.Errorf("%s: exit %d %q", name, code, errs)
		}
		oneProblem(t, name, out, 4, tt.code, tt.next)
		if i := slices.IndexFunc(tt.args, func(a string) bool { return strings.Contains(a, "json") && !strings.Contains(a, ".json") }); name != "print" && i > 0 { // print has no flags, so --json is one argument too many
			if _, out, plain := h.run(slices.Delete(slices.Clone(tt.args), i, i+1)...); out != "" || plain != errs {
				t.Errorf("%s: without --json it says %q and %q, with it %q", name, out, plain, errs)
			}
		}
	}
	os.WriteFile(secret, []byte("x "+providertest.Key), 0o644)
	_, out, _ := h.run("run", "--json", "--repo", h.repo, "--", "true")
	oneProblem(t, "secret", out, 4, "export", "")
	if strings.Contains(out, providertest.Key) {
		t.Error("the record shows the secret")
	}

	// None of these asks for JSON.
	for _, args := range [][]string{{"run", "--nope", "--", "x", "--json"}, {"run", "--name", "--json", "--nope", "--", "x"}, {"run", "--json", "--json=false", "--nope"}, {"fly", "--", "--json"}} {
		if _, out, _ := h.run(args...); out != "" {
			t.Errorf("%v printed %q", args, out)
		}
	}

	h.policy = filepath.Join(h.home, "policy.json")
	os.WriteFile(h.policy, []byte("null"), 0o644)
	for _, args := range [][]string{{"status", "--json"}, {"run", "--json", "-h"}, {"reap", "--nope", "--json"}, {"upgrade", "--json"}, {"version", "--check", "--json"}} {
		code, out, errs := h.run(args...)
		if code != 4 || !strings.Contains(errs, "host policy") {
			t.Errorf("%v: %d %s", args, code, errs)
		}
		oneProblem(t, args[0], out, 4, "policy_denied", "")
	}
}

func TestARefusedFlagIsNeverRepeated(t *testing.T) {
	t.Parallel()
	h := &host{t: t, home: t.TempDir(), policy: "/nonexistent", tag: "v1.2.9", exe: "/usr/local/bin/burst"}
	const link = "https://me:hunter2@example.com/x?sig=secret"
	for name, tt := range map[string]struct {
		args []string
		want string // on stderr
	}{
		"boolean":           {[]string{"run", "--json", "--no-patch=" + link, "--", "x"}, "--no-patch has a bad value, see: burst run -h"},
		"after a good flag": {[]string{"run", "--json", "--name", "a", "--include", "b", "--strict", "--ttl", link, "--", "x"}, "--ttl has a bad value, see: burst run -h"},
		"number":            {[]string{"wave", "--json", "--shards", link}, "--shards has a bad value, see: burst wave -h"},
		"after an argument": {[]string{"collect", "x", "--json", "--wait=" + link}, "--wait has a bad value, see: burst collect -h"},
		"without a value":   {[]string{"run", "--json", "--name"}, "--name needs a value, see: burst run -h"},
		"unknown":           {[]string{"demo", "--json", "--nope=" + link}, "unknown flag --nope, see: burst demo -h"},
		"unknown link":      {[]string{"version", "--json", "--" + link}, "unknown flag, see: burst version -h"},
		"bad syntax":        {[]string{"upgrade", "--json", "--=" + link}, "unknown flag, see: burst upgrade -h"},
		"command":           {[]string{link, "--json"}, "unknown command, run: burst help"},
	} {
		code, out, errs := h.run(tt.args...)
		if code != 4 || errs != "burst: "+tt.want+"\n" {
			t.Errorf("%s: exit %d, stderr %q, want only %q", name, code, errs, tt.want)
		}
		if all := records(t, out); len(all) != 1 || all[0]["message"] != tt.want {
			t.Errorf("%s: %q", name, out)
		}
	}
	// This one is an argument, and only the record hides it.
	if _, out, _ := h.run("print", link, "--json"); strings.Contains(out, "hunter2") {
		t.Errorf("the record shows %s", out)
	}
	if p := problem("run", 2, errors.New("open "+link+" failed")); p.Message != "open (URL) failed" {
		t.Errorf("message %q", p.Message)
	}
	if code, out, errs := h.run("upgrade", "-h"); code != 0 || out != "" || !strings.HasPrefix(errs, "Usage of burst upgrade:\n") || strings.Count(errs, "-json") != 1 {
		t.Errorf("-h: %d %q %q", code, out, errs)
	}
}

func TestAnEarlyInterruptIsNoDenial(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	h := &host{t: t, home: dir, policy: "/nonexistent", tag: "v1.2.9", exe: "/usr/local/bin/burst"}
	ctx, stop := context.WithCancel(t.Context())
	stop()
	for _, args := range [][]string{{"run", "--", "x"}, {"wave", "--shards", "1", "--", "x"}, {"status"}, {"cancel", "x"}, {"collect", "x"}, {"apply", "x"}, {"reap"}, {"doctor"}, {"init"}, {"prune"}, {"demo"}, {"upgrade"}, {"version", "--check"}} {
		if code, out, errs := h.runCtx(ctx, nil, args...); code != 130 || out != "" || errs == "" {
			t.Errorf("%v: exit %d %q %q", args, code, out, errs)
		}
		_, out, _ := h.runCtx(ctx, nil, slices.Insert(slices.Clone(args), 1, "--json")...)
		oneProblem(t, args[0], out, 130, "interrupted", "")
	}

	a := &app{Env: Env{policyPath: "/nonexistent"}, policy: hostPolicy{ForbidRoots: []string{dir}}}
	for what, err := range map[string]error{"admit": a.admit(ctx), "allowed": a.allowed(ctx, "--out", dir)} {
		if p := problem("run", 130, err); !errors.Is(err, context.Canceled) || p.Code != "interrupted" {
			t.Errorf("%s: %v gives %+v", what, err, p)
		}
	}
	// A real refusal stays one, also after Ctrl-C.
	h.policy = filepath.Join(dir, "policy.json")
	os.WriteFile(h.policy, fmt.Appendf(nil, `{"forbid_users":["%d"]}`, os.Geteuid()), 0o644)
	if code, out, _ := h.run("status", "--json"); code != 4 {
		t.Errorf("exit %d", code)
	} else {
		oneProblem(t, "denied", out, 4, "policy_denied", "")
	}
}

// TestAResultAndAnErrorDontRace needs the race detector to fail. Only some orders of the two show
// a race, so it tries many.
func TestAResultAndAnErrorDontRace(t *testing.T) {
	t.Parallel()
	for range 200 {
		var out output
		a := &app{Env: Env{Stdout: &out, Stderr: io.Discard}, json: true}
		v := &visit{a: a}
		var both sync.WaitGroup
		both.Go(func() { a.fail("doctor", 1, errors.New("x")) })
		both.Go(func() { v.say("ok", "x", "y") })
		both.Wait()
		before := out.String()
		if a.fail("doctor", 1, errors.New("x")); out.String() != before {
			t.Fatalf("an error record follows the result: %q", out.String())
		}
	}
}

func TestARecordOfAnErrorIsShortAndNeverFollowsAResult(t *testing.T) {
	t.Parallel()
	p := problem("run", 4, &usageError{errors.New("a\n\tb\x1b[31m " + strings.Repeat("é", 400))})
	if len(p.Message) > maxMessage || len(p.Message) < maxMessage-2 || !utf8.ValidString(p.Message) || !strings.HasPrefix(p.Message, "a b[31m é") {
		t.Errorf("%d bytes: %q", len(p.Message), p.Message)
	}
	for exit, want := range map[int][2]string{1: {"error", ""}, 2: {"infra", "burst doctor"}, 3: {"debt", "burst reap"}, 130: {"interrupted", "burst status"}} {
		if p := problem("collect", exit, errors.New("x")); p.Code != want[0] || p.Next != want[1] || p.Exit != exit {
			t.Errorf("%+v", p)
		}
	}

	h := newHost(t, "fake")
	if code, _, errs := h.run("run", "--repo", h.repo, "--", "bash", "-c", "mkdir .github; echo x > .github/x"); code != 1 {
		t.Fatalf("%d %s", code, errs)
	}
	code, out, errs := h.run("apply", "--json", h.leases()[0].ID)
	if all := records(t, out); code != 1 || len(all) != 1 || all[0]["level"] != "reject" || errs == "" {
		t.Errorf("%d %q %q", code, out, errs)
	}
}

func TestVersionCommand(t *testing.T) {
	t.Parallel()
	h := &host{t: t, home: t.TempDir(), policy: "/nonexistent", tag: "v1.2.9", exe: "/usr/local/bin/burst"}
	for args, want := range map[string]string{"": "burst 1.2.9\n", "--json": `{"event":"version","version":"1.2.9"}` + "\n"} {
		if code, out, errs := h.run(append([]string{"version"}, strings.Fields(args)...)...); code != 0 || out != want || errs != "" {
			t.Errorf("version %s: %d %q %q", args, code, out, errs)
		}
	}
	for _, args := range [][]string{{"x"}, {"--", "x"}, {"--nope"}, {"--config", "x"}, {"--check", "x"}} {
		if code, out, errs := h.run(append([]string{"version"}, args...)...); code != 4 || out != "" || errs == "" {
			t.Errorf("version %v: %d %q", args, code, out)
		}
	}
	// A broken policy never stands in the way of the plain version, only of the check.
	h.policy = filepath.Join(h.home, "policy.json")
	os.WriteFile(h.policy, []byte("null"), 0o644)
	if code, _, _ := h.run("version"); code != 0 {
		t.Errorf("exit %d behind a broken policy", code)
	}
}

func TestVersionCheck(t *testing.T) {
	t.Parallel()
	dir, _ := filepath.EvalSymlinks(t.TempDir())
	plain, brew := filepath.Join(dir, "bin", "burst"), filepath.Join(dir, "Cellar", "burst", "1.0", "bin", "burst")
	for _, f := range []string{plain, brew} {
		os.MkdirAll(filepath.Dir(f), 0o755)
		os.WriteFile(f, []byte(oldBurst), 0o755)
	}
	h := &host{t: t, home: t.TempDir(), policy: "/nonexistent", exe: plain, site: providertest.NewReleases(t)}
	h.site.Publish("v1.3.0", newBurst)
	for name, tt := range map[string]struct{ tag, exe, text, json string }{
		"older":    {"v1.2.9", plain, "burst 1.2.9\nlatest 1.3.0, run: burst upgrade\n", `{"event":"version","version":"1.2.9","latest":"1.3.0","update_available":true,"next":"burst upgrade"}`},
		"latest":   {"v1.3.0", plain, "burst 1.3.0\nthis is the latest\n", `{"event":"version","version":"1.3.0","latest":"1.3.0","update_available":false}`},
		"newer":    {"v1.10.0", plain, "burst 1.10.0\nthis is the latest\n", `{"event":"version","version":"1.10.0","latest":"1.3.0","update_available":false}`},
		"homebrew": {"v1.2.9", brew, "burst 1.2.9\nlatest 1.3.0, run: brew upgrade burst\n", `{"event":"version","version":"1.2.9","latest":"1.3.0","update_available":true,"next":"brew upgrade burst"}`},
		"own build": {"", plain, "burst " + buildVersion() + "\nlatest 1.3.0, but this is a development build\n",
			`{"event":"version","version":"` + buildVersion() + `","latest":"1.3.0","update_available":false}`},
	} {
		h.tag, h.exe = tt.tag, tt.exe
		before := len(h.site.Requests())
		if code, out, errs := h.run("version", "--check"); code != 0 || out != tt.text || errs != "" {
			t.Errorf("%s: %d %q %q", name, code, out, errs)
		}
		if code, out, errs := h.run("version", "--check", "--json"); code != 0 || out != tt.json+"\n" || errs != "" {
			t.Errorf("%s: %d %q %q", name, code, out, errs)
		}
		if n := len(h.site.Requests()) - before; n != 2 {
			t.Errorf("%s: %d requests for two checks", name, n)
		}
	}
	h.tag, h.exe = "v1.2.9", plain
	h.site.Latest = ""
	code, out, _ := h.run("version", "--check", "--json")
	if code != 2 {
		t.Errorf("exit %d without a release", code)
	}
	oneProblem(t, "no release", out, 2, "no_release", "")
}

func TestUpgrade(t *testing.T) {
	t.Parallel()
	machine := func(t *testing.T) *host {
		dir, _ := filepath.EvalSymlinks(t.TempDir())
		h := &host{t: t, home: dir, policy: "/nonexistent", tag: "v1.2.9", exe: filepath.Join(dir, "bin", "burst"), site: providertest.NewReleases(t)}
		h.site.Publish("v1.3.0", newBurst)
		os.MkdirAll(filepath.Dir(h.exe), 0o755)
		os.WriteFile(h.exe, []byte(oldBurst), 0o755)
		return h
	}
	mine := string(newBurst(runtime.GOOS + "_" + runtime.GOARCH))
	h := machine(t)
	if code, out, errs := h.run("upgrade"); code != 0 || out != "burst 1.2.9 -> 1.3.0 at "+h.exe+"\n" || errs != "" || content(t, h.exe) != mine {
		t.Errorf("%d %q %q", code, out, errs)
	}
	h.tag = "v1.3.0"
	if code, out, _ := h.run("upgrade"); code != 0 || out != "burst 1.3.0 is already the latest\n" {
		t.Errorf("%d %q", code, out)
	}
	if code, out, _ := h.run("upgrade", "--json"); code != 0 || out != fmt.Sprintf(`{"event":"version","version":"1.3.0","previous":"1.3.0","latest":"1.3.0","path":%q,"changed":false}`+"\n", h.exe) {
		t.Errorf("%d %q", code, out)
	}
	h = machine(t)
	if code, out, _ := h.run("upgrade", "--json"); code != 0 || out != fmt.Sprintf(`{"event":"version","version":"1.3.0","previous":"1.2.9","latest":"1.3.0","path":%q,"changed":true}`+"\n", h.exe) || content(t, h.exe) != mine {
		t.Errorf("%d %q", code, out)
	}

	name := "burst_v1.3.0_" + runtime.GOOS + "_" + runtime.GOARCH + ".tar.gz"
	answer := func(status int) func(*host) {
		return func(h *host) {
			h.site.Hook = func(w http.ResponseWriter, _ *http.Request) bool { w.WriteHeader(status); return true }
		}
	}
	for what, tt := range map[string]struct {
		spoil      func(h *host)
		args       []string
		exit       int
		code, next string
	}{
		"bad flag":     {nil, []string{"--force"}, 4, "usage", "burst upgrade -h"},
		"no config":    {nil, []string{"--config", "x"}, 4, "usage", "burst upgrade -h"},
		"argument":     {nil, []string{"v1.0.0"}, 4, "usage", "burst upgrade -h"},
		"tail":         {nil, []string{"--", "x"}, 4, "usage", "burst upgrade -h"},
		"own build":    {func(h *host) { h.tag = "" }, nil, 4, "dev_build", ""},
		"wrong digest": {func(h *host) { h.site.Files[name] = []byte("x") }, nil, 1, "checksum_mismatch", ""},
		"bad archive":  {func(h *host) { h.site.Files[name] = []byte("x"); h.site.Sum("v1.3.0") }, nil, 1, "bad_archive", ""},
		"redirect":     {answer(200), nil, 2, "redirect_rejected", ""},
		"outage":       {answer(503), nil, 2, "network", ""},
		"no network": {func(h *host) {
			h.site.Transport.DialContext = func(context.Context, string, string) (net.Conn, error) { return nil, errors.New("no route") }
		}, nil, 2, "network", ""},
		"no release": {func(h *host) { h.site.Latest = "" }, nil, 2, "no_release", ""},
		"unsafe":     {func(h *host) { os.Chmod(filepath.Dir(h.exe), 0o777) }, nil, 4, "target_unsafe", ""},
		"homebrew": {func(h *host) {
			h.exe = filepath.Join(h.home, "Cellar", "burst", "1", "bin", "burst")
			os.MkdirAll(filepath.Dir(h.exe), 0o755)
			os.WriteFile(h.exe, []byte(oldBurst), 0o755)
		}, nil, 4, "managed_install", "brew upgrade burst"},
		"forbidden place": {func(h *host) {
			h.policy = filepath.Join(h.home, "policy.json")
			os.WriteFile(h.policy, fmt.Appendf(nil, `{"forbid_roots":[%q]}`, filepath.Dir(h.exe)), 0o644)
		}, nil, 4, "policy_denied", ""},
		"link to a forbidden place": {func(h *host) {
			h.policy = filepath.Join(h.home, "policy.json")
			os.WriteFile(h.policy, fmt.Appendf(nil, `{"forbid_roots":[%q]}`, filepath.Dir(h.exe)), 0o644)
			link := filepath.Join(h.home, "burst")
			os.Symlink(h.exe, link)
			h.exe = link
		}, nil, 4, "policy_denied", ""},
	} {
		h := machine(t)
		if tt.spoil != nil {
			tt.spoil(h)
		}
		for _, asJSON := range []bool{false, true} {
			args := append([]string{"upgrade"}, tt.args...)
			if asJSON {
				args = slices.Insert(args, 1, "--json")
			}
			code, out, errs := h.run(args...)
			if code != tt.exit || errs == "" || content(t, h.exe) != oldBurst {
				t.Errorf("%s: exit %d %q", what, code, errs)
			}
			if asJSON {
				oneProblem(t, what, out, tt.exit, tt.code, tt.next)
			} else if out != "" || strings.HasPrefix(tt.next, "brew") && !strings.Contains(errs, tt.next) {
				t.Errorf("%s: %q %q", what, out, errs)
			}
		}
	}

	t.Run("interrupted", func(t *testing.T) {
		h := machine(t)
		ctx, stop := context.WithCancel(t.Context())
		h.site.Hook = func(_ http.ResponseWriter, r *http.Request) bool { stop(); <-r.Context().Done(); return true }
		code, out, _ := h.runCtx(ctx, nil, "upgrade", "--json")
		if code != 130 || content(t, h.exe) != oldBurst {
			t.Errorf("exit %d", code)
		}
		oneProblem(t, "interrupted", out, 130, "interrupted", "")
	})
}

// tree hashes the names, the modes and the content of everything below dir.
func tree(t *testing.T, dir string) string {
	t.Helper()
	sum := sha256.New()
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		fmt.Fprintln(sum, p, info.Mode(), info.ModTime().UnixNano())
		if raw, readErr := os.ReadFile(p); readErr == nil {
			sum.Write(raw)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(sum.Sum(nil))
}

// fuse is a context that looks at each check whether it is time to end.
type fuse struct {
	ended chan struct{}
	end   func()
	due   func() bool
}

func newFuse(due func() bool) fuse {
	ended := make(chan struct{})
	return fuse{ended, sync.OnceFunc(func() { close(ended) }), due}
}

func (f fuse) Deadline() (time.Time, bool) { return time.Time{}, false }
func (f fuse) Done() <-chan struct{}       { return f.ended }
func (f fuse) Value(any) any               { return nil }

func (f fuse) Err() error {
	if f.due() {
		f.end()
	}
	select {
	case <-f.ended:
		return context.Canceled
	default:
		return nil
	}
}

// snitch cancels a context as soon as a word shows up in the output.
type snitch struct {
	output
	word string
	stop func()
}

func (s *snitch) Write(p []byte) (int, error) {
	if strings.Contains(string(p), s.word) {
		s.stop()
	}
	return s.output.Write(p)
}

func TestDemo(t *testing.T) {
	home := t.TempDir()
	env := map[string]string{"HOME": home, "XDG_CONFIG_HOME": home + "/cfg", "XDG_STATE_HOME": home + "/state", "XDG_CACHE_HOME": home + "/cache"}
	for _, f := range []string{"cfg/burst/config.json", ".config/burst/config.json", "state/burst/leases/x", ".local/state/burst/leases/x", "cache/burst/scan/x", ".cache/burst/scan/x", ".gitconfig"} {
		os.MkdirAll(filepath.Dir(filepath.Join(home, f)), 0o700)
		os.WriteFile(filepath.Join(home, f), []byte("{broken"), 0o600)
	}
	before, here := tree(t, home), tree(t, ".")
	root, _ := filepath.EvalSymlinks(t.TempDir())
	run := func(ctx context.Context, out io.Writer, policy string, args ...string) (int, string) {
		t.Helper()
		var errs output
		code := Main(ctx, Env{Args: append([]string{"demo"}, args...), Stdin: strings.NewReader(""), Stdout: out, Stderr: &errs, policyPath: policy, policyUID: uint32(os.Geteuid()), demoRoot: root,
			getenv:  func(k string) string { return env[k] },
			build:   func(part) (provider.Provider, guestOptions, error) { panic("the demo builds a cloud") },
			date:    func(context.Context, string) (time.Time, error) { panic("the demo asks a cloud") },
			release: func() *release.Client { panic("the demo asks for a release") },
			exe:     func() (string, error) { panic("the demo looks for its binary") },
		})
		if left, _ := os.ReadDir(root); len(left) != 0 {
			t.Errorf("%v left %v", args, left)
		}
		if tree(t, home) != before || tree(t, ".") != here {
			t.Errorf("%v changed a file of the user", args)
		}
		return code, errs.String()
	}
	const none = "/nonexistent"
	hidden := func(what, text string) {
		t.Helper()
		if strings.Contains(text, "AKIA") || strings.Contains(text, "DEMODEMO") {
			t.Errorf("%s shows the key: %s", what, text)
		}
	}

	var human output
	start := time.Now()
	code, errs := run(t.Context(), &human, none)
	took := time.Since(start)
	t.Logf("the demo took %s", took)
	if code != 0 || errs != "" || took > 5*time.Second {
		t.Errorf("exit %d after %s: %s", code, took, errs)
	}
	hidden("the text", human.String())
	for _, want := range []string{"Local simulation · $0 · no account, no key, no network.", "blocked: config/app.conf (rule aws_key)", "review: clean, changes greeting.txt, applied: false",
		"review: reject, adds .github/workflows/pwn.yml (rule protected_path:.github/**), applied: false"} {
		if !strings.Contains(human.String(), want) {
			t.Errorf("no %q in\n%s", want, human.String())
		}
	}
	if !strings.HasSuffix(human.String(), "\nnext: burst init\n") {
		t.Errorf("the last line of\n%s", human.String())
	}

	var lines output
	if code, errs := run(t.Context(), &lines, none, "--json"); code != 0 || errs != "" {
		t.Errorf("exit %d: %s", code, errs)
	}
	hidden("the JSON", lines.String())
	want := `{"event":"demo","step":"secret_scan","expected":true,"blocked":true,"rule":"aws_key","path":"config/app.conf","message":"secret blocked before upload"}
{"event":"demo","step":"clean_job","simulated":true,"cost_usd":0,"verdict":"clean","files":["greeting.txt"],"applied":false,"message":"clean patch quarantined"}
{"event":"demo","step":"hostile_patch","expected":true,"verdict":"reject","rule":"protected_path:.github/**","path":".github/workflows/pwn.yml","applied":false,"message":"hostile patch rejected"}
{"event":"demo","step":"done","ok":true,"seconds":`
	if !strings.HasPrefix(lines.String(), want) || !strings.HasSuffix(lines.String(), `,"next":"burst init"}`+"\n") || len(records(t, lines.String())) != 4 {
		t.Errorf("records\n%s", lines.String())
	}

	for _, args := range [][]string{{"--config", "x"}, {"x"}, {"--", "x"}, {"--nope"}} {
		var out output
		code, errs := run(t.Context(), &out, none, args...)
		if code != 4 || errs == "" || out.String() != "" {
			t.Errorf("%v: %d %q", args, code, out.String())
		}
		out = output{}
		run(t.Context(), &out, none, append([]string{"--json"}, args...)...)
		oneProblem(t, "bad usage", out.String(), 4, "usage", "burst demo -h")
	}

	policy := filepath.Join(t.TempDir(), "policy.json")
	for _, text := range []string{"null", fmt.Sprintf(`{"forbid_roots":[%q]}`, root), fmt.Sprintf(`{"forbid_users":["%d"]}`, os.Geteuid())} {
		os.WriteFile(policy, []byte(text), 0o644)
		var out output
		was, _ := os.Stat(root)
		if code, _ := run(t.Context(), &out, policy, "--json"); code != 4 {
			t.Errorf("policy %s: exit %d", text, code)
		}
		if now, _ := os.Stat(root); !now.ModTime().Equal(was.ModTime()) {
			t.Errorf("policy %s: the demo wrote there first", text)
		}
		oneProblem(t, "policy", out.String(), 4, "policy_denied", "")
	}

	for _, step := range []string{"1. A key", "2. A job", "3. A hostile"} {
		ctx, stop := context.WithCancel(t.Context())
		out := &snitch{word: step, stop: stop}
		if code, errs := run(ctx, out, none); code != 130 || errs == "" || strings.Contains(out.String(), "done in") {
			t.Errorf("stopped after %q: exit %d %q\n%s", step, code, errs, out.String())
		}
		stop()
	}
	there := func(name string) bool {
		found, _ := filepath.Glob(filepath.Join(root, "burst-demo-*", name))
		return len(found) > 0
	}
	started := false
	for step, due := range map[string]func() bool{
		"the start":     func() bool { return there(".") },
		"secret_scan":   func() bool { return there("wave2") },
		"clean_job":     func() bool { return there("patch3") },
		"hostile_patch": func() bool { started = started || there("patch3"); return started && !there(".") },
	} {
		started = false
		var out output
		if code, _ := run(newFuse(due), &out, none, "--json"); code != 130 {
			t.Errorf("stopped after %s: exit %d", step, code)
		}
		oneProblem(t, "stopped after "+step, out.String(), 130, "interrupted", "")
	}

	if os.Geteuid() != 0 { // root may delete everywhere
		clean := root
		root = t.TempDir()
		ctx := newFuse(func() bool {
			if there("patch3") {
				os.Chmod(root, 0o500)
			}
			return false
		})
		var out output
		code := Main(ctx, Env{Args: []string{"demo", "--json"}, Stdin: strings.NewReader(""), Stdout: &out, Stderr: io.Discard, policyPath: none, demoRoot: root, getenv: func(k string) string { return env[k] }})
		os.Chmod(root, 0o700)
		if code != 1 {
			t.Errorf("exit %d without a cleanup", code)
		}
		oneProblem(t, "no cleanup", out.String(), 1, "demo_failed", "")
		root = clean
	}

	for name, script := range map[string]string{"no git": "", "old git": "#!/bin/sh\necho git version 2.39.5\n"} {
		bin := t.TempDir()
		if script != "" {
			os.WriteFile(filepath.Join(bin, "git"), []byte(script), 0o755)
		}
		t.Setenv("PATH", bin)
		var out output
		if code, errs := run(t.Context(), &out, none, "--json"); code != 4 || !strings.Contains(errs, "2.40 or newer") {
			t.Errorf("%s: exit %d %s", name, code, errs)
		}
		oneProblem(t, name, out.String(), 4, "git_missing", "")
	}
}

// TestProductionExcludesTestSupport keeps the simulated clouds and their failures out of the binary.
func TestProductionExcludesTestSupport(t *testing.T) {
	t.Parallel()
	cmd := exec.Command("go", "list", "-deps", "./cmd/burst")
	cmd.Dir = repoRoot(t)
	out, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	own := 0
	for dep := range strings.Lines(string(out)) {
		dep, ours := strings.CutPrefix(strings.TrimSpace(dep), "github.com/serhii12/burst/")
		if !ours && dep != "testing" && !strings.HasPrefix(dep, "net/http/httptest") {
			continue
		}
		own++
		if !ours || strings.Contains(dep, "providertest") || strings.Contains(dep, "fake") {
			t.Errorf("the binary holds %s", dep)
		}
	}
	if own < 10 {
		t.Errorf("only %d packages of burst in the binary", own)
	}
}

// TestNoCommandPhonesHome runs each command without a release site, which fails the test as
// soon as one asks for it. See runCtx.
func TestNoCommandPhonesHome(t *testing.T) {
	h := newHost(t, "fake")
	h.tag, h.exe = "v0.0.1", filepath.Join(h.home, "burst")
	id := provider.NewLeaseID()
	for _, args := range [][]string{{}, {"help"}, {"version"}, {"version", "--json"}, {"run", "--repo", h.repo, "--", "true"}, {"wave", "--repo", h.repo, "--shards", "1", "--", "true"},
		{"status"}, {"cancel", id}, {"collect", id}, {"apply", id}, {"reap"}, {"doctor"}, {"init"}, {"prune"}, {"print", "cron"}, {"demo"}, {"upgrade", "-h"}, {"version", "-h"}} {
		h.run(args...)
	}
}

func TestSecretInTheTreeStopsBeforeAnyCreate(t *testing.T) {
	h := newHost(t, "fake")
	os.WriteFile(filepath.Join(h.repo, "a.txt"), []byte("x "+providertest.Key), 0o644)
	code, _, errs := h.run("run", "--repo", h.repo, "--", "true")
	if code != 4 || !strings.Contains(errs, `"a.txt":1:own_provider_key`) || strings.Contains(errs, providertest.Key) || h.fake.Calls("create") != 0 {
		t.Errorf("%d %s", code, errs)
	}
	if left, _ := filepath.Glob(filepath.Join(h.home, ".local/state/burst/waves/*")); len(left) != 0 {
		t.Errorf("left %v", left)
	}
}

func TestInterruptAndCancel(t *testing.T) {
	wait := func(o *output) {
		for i := 0; !strings.Contains(o.String(), "up"); i++ {
			if i > 1000 {
				t.Fatal("the job never started")
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	t.Run("signal", func(t *testing.T) {
		t.Parallel()
		h := newHost(t, "fake")
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		var out output
		go func() { wait(&out); stop() }()
		code, _, errs := h.runCtx(ctx, &out, "run", "--repo", h.repo, "--", "bash", "-c", "echo work > w.txt; echo up; sleep 60")
		l := h.leases()[0]
		if code != 130 || len(h.fake.IDs()) != 0 || l.Outcome != lease.OutcomeCanceled || l.PatchBytes == 0 {
			t.Errorf("exit %d left %v %+v\n%s", code, h.fake.IDs(), l, errs)
		}
	})
	t.Run("cancel command", func(t *testing.T) {
		t.Parallel()
		h := newHost(t, "fake")
		var out output
		go func() { wait(&out); h.run("cancel", "--all") }()
		code, _, _ := h.runCtx(t.Context(), &out, "run", "--repo", h.repo, "--", "bash", "-c", "echo up; sleep 60")
		if l := h.leases()[0]; l.Outcome != lease.OutcomeCanceled || code != 2 || len(h.fake.IDs()) != 0 {
			t.Errorf("exit %d %+v", code, l)
		}
	})
}

func TestKillNineThenCollect(t *testing.T) {
	t.Parallel()
	h := newHost(t, "instabox")
	sim := h.clouds["instabox"]
	child := exec.Command(os.Args[0], "run", "--repo", h.repo, "--size", "s", "--", "bash", "-c", "echo up; sleep 3; echo two >> a.txt; echo end")
	child.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + h.home, "BURST_TEST_CLOUD=" + sim.URL}
	var errs output
	child.Stderr = &errs
	out, _ := child.StdoutPipe()
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	line := make([]byte, 3)
	if _, err := io.ReadFull(out, line); err != nil || string(line) != "up\n" {
		child.Process.Kill()
		child.Wait()
		t.Fatalf("child said %q %v\n%s", line, err, errs.String())
	}
	l := h.leases()[0]
	if code, _, msg := h.run("collect", l.ID); code != 4 || !strings.Contains(msg, "--wait") {
		t.Errorf("collected a live lease: %d %s", code, msg)
	}
	if code, _, _ := h.run("reap"); code != 0 || len(sim.Alive()) != 1 {
		t.Error("reap touched the sandbox of a live process")
	}
	child.Process.Kill() // SIGKILL: no cleanup code runs
	child.Wait()
	if len(sim.Alive()) != 1 {
		t.Fatal("the sandbox is gone already")
	}
	bundle := filepath.Join(h.home, "bundle")
	code, text, msg := h.run("collect", l.ID, "--out", bundle)
	if l = h.leases()[0]; code != 0 || !strings.HasSuffix(text, "end\n") || len(sim.Alive()) != 0 || l.Outcome != lease.OutcomeOK {
		t.Fatalf("exit %d out %q %+v\n%s", code, text, l, msg)
	}
	log, _ := os.ReadFile(filepath.Join(bundle, "out.log"))
	patch, _ := os.ReadFile(filepath.Join(bundle, l.PatchSHA+".patch"))
	if string(log) != "up\nend\n" || strings.Count(string(patch), "+two") != 1 {
		t.Errorf("bundle: log %q patch %q", log, patch)
	}
}

func TestStatelessReapFromAnotherHost(t *testing.T) {
	t.Parallel()
	laptop, hub := newHost(t, "heaven"), newHost(t, "heaven")
	hub.clouds = laptop.clouds
	sim := laptop.clouds["heaven"]
	// Same pool and same reap key, and nothing else in common.
	key, _ := os.ReadFile(laptop.path("secrets", "reap-k1.key"))
	os.WriteFile(hub.path("secrets", "reap-k1.key"), key, 0o600)
	pool := ""
	laptop.edit(func(c map[string]any) { pool = fmt.Sprint(c["pool"]) })
	hub.edit(func(c map[string]any) { c["pool"] = pool })
	rd, err := (&app{Env: Env{getenv: func(string) string { return laptop.home }, build: laptop.build}, config: laptop.path("config.json")}).start(t.Context(), provider.SizeSmall, runsJobs)
	if err != nil {
		t.Fatal(err)
	}
	c, _ := loadConfig(laptop.path("config.json"), runsJobs)
	_, ring, _, _ := c.loadSecrets()
	p := rd.names[0].Provider
	make := func(exp time.Duration) string {
		o, err := ring.Sign(provider.Owner{Provider: "heaven", AccountID: providertest.ProjectID, Pool: pool, Lease: provider.NewLeaseID(), Expires: time.Now().Add(exp)})
		if err != nil {
			t.Fatal(err)
		}
		obs, err := p.Create(t.Context(), provider.Spec{Owner: o, Attempt: 1, Size: provider.SizeSmall, TTL: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		return obs.Ref.ID
	}
	make(-10 * time.Minute)
	fresh := make(time.Hour)
	if code, _, errs := hub.run("reap", "--stateless"); code != 0 || !slices.Equal(sim.Alive(), []string{fresh}) {
		t.Errorf("exit %d alive %v\n%s", code, sim.Alive(), errs)
	}
	// A hub with another reap key must not delete, only alert.
	os.WriteFile(hub.path("secrets", "reap-k1.key"), []byte(strings.Repeat("ab", 32)), 0o600)
	make(-10 * time.Minute)
	if code, _, errs := hub.run("reap", "--stateless", "--quiet"); code != 1 || len(sim.Alive()) != 2 || !strings.Contains(errs, "alert unverified") {
		t.Errorf("exit %d alive %v\n%s", code, sim.Alive(), errs)
	}
}

func TestReapGoesOnWithoutOneKey(t *testing.T) {
	h := newHost(t, "fake", "heaven")
	os.Remove(h.path("secrets", "heaven.key"))
	code, _, errs := h.run("reap")
	if code != 1 || h.fake.Calls("list") != 1 || !strings.Contains(errs, "account heaven-main") {
		t.Errorf("%d %s", code, errs)
	}
	if code, _, _ := h.run("run", "--repo", h.repo, "--", "true"); code != 4 {
		t.Error("a run must refuse a partial config")
	}
}

func TestDoctorAndStatus(t *testing.T) {
	h := newHost(t, "fake")
	code, out, _ := h.run("doctor")
	if code != 0 || !strings.Contains(out, "ok    config") || !strings.Contains(out, "warn  reaper: has never run") {
		t.Errorf("%d\n%s", code, out)
	}
	h.run("reap")
	if _, out, _ = h.run("doctor", "--json"); !strings.Contains(out, `{"check":"reaper","level":"ok"`) {
		t.Errorf("%s", out)
	}
	h.fake.Fail = func(op string, _ int) error {
		if op == "preflight" {
			return provider.Reject(provider.FaultFunds, "fake", op, "empty wallet")
		}
		return nil
	}
	if code, out, _ = h.run("doctor"); code != 1 || !strings.Contains(out, "empty wallet") {
		t.Errorf("%d\n%s", code, out)
	}
	h.fake.Fail = nil
	h.run("run", "--repo", h.repo, "--name", "one", "--", "true")
	l := h.leases()[0]
	if code, out, _ = h.run("status"); code != 0 || !strings.Contains(out, l.ID) || !strings.Contains(out, "deleted") {
		t.Errorf("%d\n%s", code, out)
	}
	if _, out, _ = h.run("status", l.ID, "--json"); !strings.Contains(out, `"outcome":"ok"`) {
		t.Errorf("%s", out)
	}
	if _, out, _ = h.run("status", "--wave", "none"); strings.Contains(out, l.ID) {
		t.Errorf("%s", out)
	}
	os.Chmod(h.path("config.json"), 0o644)
	if code, out, _ = h.run("doctor"); code != 4 || !strings.Contains(out, "fail  config") {
		t.Errorf("%d\n%s", code, out)
	}
}

func TestApplyFlags(t *testing.T) {
	h := newHost(t, "fake")
	h.run("run", "--repo", h.repo, "--", "bash", "-c", "mkdir -p .github/workflows; echo x > .github/workflows/w.yml; echo y > run.sh")
	l := h.leases()[0]
	if l.Outcome != lease.OutcomePatchRejected {
		t.Fatalf("%+v", l)
	}
	code, _, errs := h.run("apply", l.ID, "--force")
	if code != 1 || !strings.Contains(errs, `--allow-path ".github/workflows/w.yml"`) {
		t.Errorf("%d %s", code, errs)
	}
	if code, _, _ = h.run("apply", l.ID, "--allow-path", ".github/workflows/w.yml"); code != 1 {
		t.Error("a warning needs --force")
	}
	if code, _, errs = h.run("apply", l.ID, "--allow-path", ".github/workflows/w.yml", "--force"); code != 0 {
		t.Errorf("%d %s", code, errs)
	}
	if _, err := os.Stat(filepath.Join(h.repo, "run.sh")); err != nil {
		t.Error(err)
	}
}

func TestInitKeepsAnExistingConfig(t *testing.T) {
	h := newHost(t)
	before, _ := os.ReadFile(h.path("config.json"))
	key, _ := os.ReadFile(h.path("secrets", "reap-k1.key"))
	if code, _, errs := h.run("init"); code != 0 || !strings.Contains(errs, "kept") {
		t.Errorf("%d %s", code, errs)
	}
	after, _ := os.ReadFile(h.path("config.json"))
	key2, _ := os.ReadFile(h.path("secrets", "reap-k1.key"))
	if !bytes.Equal(before, after) || !bytes.Equal(key, key2) || len(key) != 65 {
		t.Error("init replaced a file")
	}
	for p, want := range map[string]os.FileMode{h.path(): 0o700, h.path("secrets"): 0o700, h.path("config.json"): 0o600, h.path("secrets", "reap-k1.key"): 0o600} {
		if info, err := os.Stat(p); err != nil || info.Mode().Perm() != want {
			t.Errorf("%s: %v %v", p, info.Mode(), err)
		}
	}
}

func TestKitFilesMatchTheBinary(t *testing.T) {
	var c = defaults()
	if err := strict([]byte(exampleConfig), &c); err != nil {
		t.Fatal(err)
	}
	if err := c.check(runsJobs); err != nil {
		t.Fatal(err)
	}
	reaper := defaults()
	if err := errors.Join(strict([]byte(reaperConfig), &reaper), reaper.check(reaperOnly)); err != nil {
		t.Error(err)
	}
	if reaper.check(runsJobs) == nil {
		t.Error("a host without profiles may run jobs")
	}
	keys := secrets{accounts: map[string]fsx.Secret{}}
	for name := range reaper.Accounts {
		keys.accounts[name] = fsx.NewSecret(providertest.Key)
	}
	if got, err := reaper.reapers(keys, "burst/test", buildProvider); err != nil || len(got) != 4 {
		t.Errorf("%d reapers (%v)", len(got), err)
	}
	for _, name := range c.Order {
		p, a := c.Profiles[name], c.Accounts[c.Profiles[name].Account]
		if _, _, err := buildProvider(part{account: provider.AccountKey{Provider: a.Provider, AccountID: a.AccountID}, options: p.Options, maxSource: p.MaxSourceBytes}); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestConfigIsStrict(t *testing.T) {
	base := func() map[string]any {
		var c map[string]any
		json.Unmarshal([]byte(exampleConfig), &c)
		return c
	}
	account := func(c map[string]any, name string) map[string]any { return object(t, c, "accounts", name) }
	tests := map[string]func(map[string]any){
		"unknown field":      func(c map[string]any) { c["colour"] = 1 },
		"unknown nested":     func(c map[string]any) { account(c, "ibx-main")["max_lives"] = 1 },
		"version":            func(c map[string]any) { c["version"] = 2 },
		"pool":               func(c map[string]any) { c["pool"] = "x" },
		"active key":         func(c map[string]any) { object(t, c, "reap_keys")["active"] = "k9" },
		"number as duration": func(c map[string]any) { object(t, c, "reap")["skew"] = 5 },
		"skew":               func(c map[string]any) { object(t, c, "reap")["skew"] = "1s" },
		"no live limit":      func(c map[string]any) { delete(account(c, "ibx-main"), "max_live") },
		"twin accounts": func(c map[string]any) {
			account(c, "ibx-main")["provider"] = "boat"
			account(c, "ibx-main")["account_id"] = "team_replace_me"
		},
		"account unused": func(c map[string]any) {
			delete(object(t, c, "profiles"), "ibx")
			c["order"] = []string{"hvn", "boat", "a37eu"}
		},
		"order misses one": func(c map[string]any) { c["order"] = []string{"hvn", "boat", "a37eu"} },
		"order twice":      func(c map[string]any) { c["order"] = []string{"ibx", "ibx", "hvn", "boat", "a37eu"} },
		"deny exception":   func(c map[string]any) { object(t, c, "source")["deny"] = []string{"!.env"} },
		"relative dir":     func(c map[string]any) { c["patch_dir"] = "x" },
	}
	dir := filepath.Join(t.TempDir(), "burst")
	os.Mkdir(dir, 0o700)
	file := filepath.Join(dir, "config.json")
	write := func(raw []byte) error {
		os.WriteFile(file, raw, 0o600)
		_, err := loadConfig(file, runsJobs)
		return err
	}
	raw, _ := json.Marshal(base())
	if err := write(raw); err != nil {
		t.Fatal(err)
	}
	if write(append(raw, "{}"...)) == nil {
		t.Error("text after the config")
	}
	for name, change := range tests {
		c := base()
		change(c)
		raw, _ := json.Marshal(c)
		if write(raw) == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	for name, opts := range map[string]string{"instabox": `{"template_id":"agent-browser","region":"eu"}`, "boat": `{"noEnv":false}`, "heaven": `{"env":{}}`, "agent37": `{"type":"vm","region":"eu","env":{}}`, "aws": `{}`} {
		if _, _, err := buildProvider(part{account: provider.AccountKey{Provider: name, AccountID: providertest.ProjectID}, options: []byte(opts)}); err == nil {
			t.Errorf("%s took %s", name, opts)
		}
	}
	for in, want := range map[string]time.Duration{"14d": 336 * time.Hour, "1.5h": 90 * time.Minute, "0s": 0} {
		if got, err := parseDuration(in); err != nil || got != want {
			t.Errorf("%s: %s %v", in, got, err)
		}
	}
}

func TestHostPolicyFailsClosed(t *testing.T) {
	h := newHost(t, "fake")
	me := uint32(os.Geteuid())
	dir, _ := filepath.EvalSymlinks(t.TempDir())
	file := filepath.Join(dir, "policy.json")
	put := func(text string, mode os.FileMode) {
		os.Remove(file)
		os.WriteFile(file, []byte(text), 0o600)
		os.Chmod(file, mode)
	}
	good := fmt.Sprintf(`{"forbid_users":["nobody"],"forbid_roots":[%q]}`, filepath.Join(dir, "life"))
	put(good, 0o644)
	if _, err := loadPolicy(t.Context(), file, me); err != nil {
		t.Fatal(err)
	}
	if _, err := loadPolicy(t.Context(), file, me+1); err == nil {
		t.Error("wrong owner")
	}
	if p, err := loadPolicy(t.Context(), filepath.Join(dir, "none"), me); err != nil || len(p.ForbidUsers) != 0 {
		t.Error("a missing policy is no error")
	}
	bad := map[string]func(){
		"group writable": func() { put(good, 0o664) }, "world writable": func() { put(good, 0o646) }, "broken JSON": func() { put(`{"forbid_users":`, 0o644) },
		"empty": func() { put("", 0o644) }, "unknown field": func() { put(`{"forbid_user":["life"]}`, 0o644) }, "relative root": func() { put(`{"forbid_roots":["life"]}`, 0o644) },
		"root dir": func() { put(`{"forbid_roots":["/"]}`, 0o644) }, "null": func() { put("null", 0o644) }, "spaced null": func() { put("\n null\n", 0o644) }, "list": func() { put("[]", 0o644) },
		"doubled field":      func() { put(strings.TrimSuffix(good, "}")+`,"forbid_roots":[]}`, 0o644) },
		"doubled by case":    func() { put(strings.TrimSuffix(good, "}")+`,"Forbid_Roots":[]}`, 0o644) },
		"cut after 64 KiB":   func() { put(good+strings.Repeat(" ", maxPolicy)+"x", 0o644) },
		"larger than 64 KiB": func() { put(good+strings.Repeat(" ", maxPolicy), 0o644) },
		"symlink": func() {
			os.Remove(file)
			os.WriteFile(file+".real", []byte(good), 0o644)
			os.Symlink(file+".real", file)
		},
		"dangling":  func() { os.Remove(file); os.Symlink("/nowhere", file) },
		"directory": func() { os.Remove(file); os.Mkdir(file, 0o755) },
	}
	if me != 0 {
		bad["unreadable"] = func() { put(good, 0o000) }
	}
	h.policy = file
	for name, spoil := range bad {
		spoil()
		for _, cmd := range [][]string{{"status"}, {"reap"}, {"run", "--repo", h.repo, "--", "true"}, {"doctor"}} {
			if code, _, errs := h.run(cmd...); code != 4 || !strings.Contains(errs, "host policy") {
				t.Errorf("%s: %v gave %d %s", name, cmd[0], code, errs)
			}
		}
		if code, _, _ := h.run("print", "cron"); code != 0 {
			t.Errorf("%s: print must work", name)
		}
		os.RemoveAll(file)
	}
	if h.fake.Calls("create")+h.fake.Calls("list") != 0 {
		t.Error("a cloud call happened behind a broken policy")
	}
}

func TestHostPolicyPathsAndUsers(t *testing.T) {
	dir, _ := filepath.EvalSymlinks(t.TempDir())
	life := filepath.Join(dir, "life")
	os.MkdirAll(filepath.Join(life, "repo"), 0o755)
	os.Symlink(life, filepath.Join(dir, "link"))
	os.Symlink("/nowhere/x", filepath.Join(dir, "dangling"))
	p := hostPolicy{ForbidRoots: []string{life}}
	for path, ok := range map[string]bool{
		life: false, life + "/repo": false, life + "/new/dir": false, dir + "/link/repo": false, dir + "/link/new": false, dir + "/x/../life/repo": false,
		dir + "/lifeboat": true, dir: true, dir + "/work/new": true, "": true, dir + "/dangling/x": false,
	} {
		if err := p.checkPath(t.Context(), "x", path); (err == nil) != ok {
			t.Errorf("%s: %v", path, err)
		}
	}
	// The root itself may be a link.
	if err := (hostPolicy{ForbidRoots: []string{dir + "/link"}}).checkPath(t.Context(), "x", life+"/repo"); err == nil {
		t.Error("the target of a forbidden link is open")
	}
	uid := os.Geteuid()
	if err := (hostPolicy{ForbidUsers: []string{fmt.Sprint(uid)}}).checkUser(uid); err == nil {
		t.Error("uid")
	}
	if err := (hostPolicy{ForbidUsers: []string{"root"}}).checkUser(0); err == nil {
		t.Error("root")
	}
	if err := (hostPolicy{ForbidUsers: []string{"no-such-user"}}).checkUser(uid); err != nil {
		t.Error(err)
	}

	h := newHost(t, "fake")
	h.policy = filepath.Join(dir, "policy.json")
	os.WriteFile(h.policy, fmt.Appendf(nil, `{"forbid_roots":[%q]}`, h.repo), 0o644)
	for _, args := range [][]string{{"run", "--repo", h.repo, "--", "true"}, {"collect", provider.NewLeaseID(), "--out", h.repo + "/x"}, {"wave", "--repo", h.home, "--jobs", h.repo + "/a.txt"}} {
		if code, _, errs := h.run(args...); code != 4 || !strings.Contains(errs, "host policy") {
			t.Errorf("%v: %d %s", args[0], code, errs)
		}
	}
	// A linked worktree outside still belongs to the forbidden repo.
	wt := filepath.Join(filepath.Dir(h.repo), "wt")
	git(t, h.repo, "worktree", "add", "-q", wt)
	if code, _, errs := h.run("run", "--repo", wt, "--", "true"); code != 4 || !strings.Contains(errs, "Git directory") {
		t.Errorf("%d %s", code, errs)
	}
}

func TestUnknownLeaseGivesOneCleanError(t *testing.T) {
	h := newHost(t, "fake")
	id := provider.NewLeaseID()
	for _, cmd := range []string{"status", "cancel", "collect", "apply"} {
		code, out, errs := h.run(cmd, id)
		if code != 4 || out != "" || strings.Count(errs, "\n") != 1 || !strings.Contains(errs, id) {
			t.Errorf("%s: exit %d, out %q, err %q", cmd, code, out, errs)
		}
	}
}

func TestOnlyTheChosenProfileIsAsked(t *testing.T) {
	t.Parallel()
	h := newHost(t, "instabox", "heaven")
	if code, _, errs := h.run("run", "--repo", h.repo, "--profile", "instabox", "--size", "s", "--no-patch", "--", "true"); code != 0 {
		t.Fatalf("%d %s", code, errs)
	}
	if n := len(h.clouds["heaven"].Requests("", "")); n != 0 {
		t.Errorf("%d requests to a cloud that nobody chose", n)
	}
}

func TestTooLargeSourceStopsBeforeTheNetwork(t *testing.T) {
	h := newHost(t, "fake")
	h.fake.T.MaxSourceBytes = 10
	code, _, errs := h.run("run", "--repo", h.repo, "--", "true")
	if code != 4 || !strings.Contains(errs, "its limit is 10") || h.fake.Calls("preflight") != 0 {
		t.Errorf("exit %d after %d preflights: %s", code, h.fake.Calls("preflight"), errs)
	}
}

func TestFailedInstaboxCreateHandsOverAtOnce(t *testing.T) {
	t.Parallel()
	h := newHost(t, "instabox")
	sim := h.clouds["instabox"]
	sim.FailCreates = 1
	start := time.Now()
	code, _, errs := h.run("run", "--repo", h.repo, "--size", "s", "--no-patch", "--", "true")
	keys := map[string]bool{}
	for _, r := range sim.Requests("POST", "/v1/machines") {
		if strings.HasSuffix(r.Path, "/machines") {
			keys[r.Header.Get("Idempotency-Key")] = true
		}
	}
	if code != 0 || len(keys) != 2 || time.Since(start) > 60*time.Second || len(sim.Alive()) != 0 {
		t.Errorf("exit %d with %d keys after %s\n%s", code, len(keys), time.Since(start), errs)
	}
}

func TestCancelWaveStopsQueuedJobs(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	h.edit(func(c map[string]any) { object(t, c, "accounts", "fake-main")["max_live"] = 1 })
	var out output
	go func() {
		for i := 0; !strings.Contains(out.String(), "up") && i < 1000; i++ {
			time.Sleep(20 * time.Millisecond)
		}
		if code, _, errs := h.run("cancel", "--wave", h.leases()[0].Wave); code != 0 {
			t.Errorf("cancel: %d %s", code, errs)
		}
	}()
	code, _, errs := h.runCtx(t.Context(), &out, "wave", "--repo", h.repo, "--shards", "4", "--no-patch", "--", "bash", "-c", "echo up; sleep 60")
	for i := range 4 {
		if want := fmt.Sprintf("shard-%d: canceled", i+1); !strings.Contains(errs, want) {
			t.Errorf("the summary misses %q", want)
		}
	}
	if code != 2 || h.fake.Calls("create") != 1 || len(h.fake.IDs()) != 0 {
		t.Errorf("exit %d after %d creates\n%s", code, h.fake.Calls("create"), errs)
	}
}

func TestLostFilesDontBlockTheUser(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	if code, _, errs := h.run("run", "--repo", h.repo, "--", "bash", "-c", "echo two >> a.txt"); code != 0 {
		t.Fatalf("%d %s", code, errs)
	}
	l := h.leases()[0]
	os.Remove(h.store().Path(l.ID, "verdict.json"))
	if code, _, errs := h.run("apply", l.ID); code != 0 {
		t.Errorf("apply without a verdict: %d %s", code, errs)
	}
	if b, _ := os.ReadFile(filepath.Join(h.repo, "a.txt")); string(b) != "one\ntwo\n" {
		t.Errorf("tree has %q", b)
	}
	// The export of a wave is gone while its machine still runs.
	h.fake.Fail = func(op string, _ int) error {
		if op == "delete" {
			return provider.Reject(provider.FaultTerminal, "fake", op, "not now")
		}
		return nil
	}
	if code, _, _ := h.run("run", "--repo", h.repo, "--", "true"); code != 3 || len(h.fake.IDs()) != 1 {
		t.Fatalf("exit %d, left %v", code, h.fake.IDs())
	}
	h.fake.Fail = nil
	l = h.leases()[1]
	os.Remove(filepath.Join(h.store().WaveDir(l.Wave), "manifest.json"))
	if code, _, errs := h.run("collect", l.ID); code == 3 || len(h.fake.IDs()) != 0 || !strings.Contains(errs, "manifest") {
		t.Errorf("exit %d, left %v\n%s", code, h.fake.IDs(), errs)
	}
}

func TestDoctorShowsMoneyAndFixes(t *testing.T) {
	t.Parallel()
	h := newHost(t, "instabox")
	sim := h.clouds["instabox"]
	sim.Tier = "free" // it has the medium machine, but not the small one
	profile := func(out string) string {
		for l := range strings.Lines(out) {
			if strings.Contains(l, "profile instabox") {
				return l
			}
		}
		return ""
	}
	_, out, _ := h.run("doctor")
	if l := profile(out); !strings.HasPrefix(l, "ok") || !strings.Contains(l, "$12.50 credit left") || !strings.Contains(l, "1 of 500 machines") {
		t.Errorf("%s", out)
	}
	h.edit(func(c map[string]any) { c["defaults"] = map[string]any{"size": "small"} })
	if _, out, _ = h.run("doctor"); !strings.HasPrefix(profile(out), "fail") || !strings.Contains(out, "--size") {
		t.Errorf("the default size was not compared with the plan\n%s", out)
	}
	for _, tt := range []struct {
		cloud string
		kind  provider.FaultKind
		want  string
	}{{"boat", provider.FaultAuth, "boat api-key create"}, {"agent37", provider.FaultFunds, "/dashboard/cloud/billing"}, {"heaven", provider.FaultConfig, ""}, {"fake", provider.FaultAuth, ""}} {
		if got := fix(tt.cloud, &provider.Fault{Kind: tt.kind}); !strings.Contains(got, tt.want) || (got == "") != (tt.want == "") {
			t.Errorf("%s %s: %q", tt.cloud, tt.kind, got)
		}
	}
	h.skew = 5 * time.Minute
	if code, out, _ := h.run("doctor"); code != 1 || !strings.Contains(out, "fail  clock") {
		t.Errorf("a wrong clock: %d\n%s", code, out)
	}
	if got := fix("instabox", provider.Reject(provider.FaultFunds, "instabox", "preflight", "see https://dashboard.instabox.sh/card")); got != "" {
		t.Errorf("said twice: %q", got)
	}
}

// TestReaperHost is Mode B: accounts without profiles, and keys that may only
// list and delete.
func TestReaperHost(t *testing.T) {
	t.Parallel()
	h := newHost(t, "heaven", "boat", "instabox", "agent37")
	h.edit(func(c map[string]any) { c["profiles"], c["order"] = map[string]any{}, []string{} })
	for name, sim := range h.clouds {
		sim.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
			list := r.Method == "GET" && slices.Contains([]string{"/v2/sandboxes", "/api/v1/sandboxes", "/v1/machines", "/v1/instances"}, r.URL.Path)
			if !list {
				t.Errorf("%s: a reaper asked for %s %s", name, r.Method, r.URL.Path)
				providertest.WriteJSON(w, 403, map[string]any{"error": "forbidden"})
			}
			return !list
		}
	}
	code, out, errs := h.run("doctor", "--reaper")
	if code != 0 || strings.Count(out, "the key can list") != 4 || !strings.Contains(out, "The ci preset") || strings.Contains(out, "git") {
		t.Errorf("doctor --reaper: %d\n%s%s", code, out, errs)
	}
	if code, _, errs = h.run("reap", "--stateless"); code != 0 || strings.Count(errs, "0 seen") != 4 {
		t.Errorf("reap --stateless: %d %s", code, errs)
	}
	for _, args := range [][]string{{"run", "--repo", h.repo, "--", "true"}, {"doctor"}, {"reap"}} {
		if code, out, errs := h.run(args...); code != 4 || !strings.Contains(out+errs, "no profile") {
			t.Errorf("%v on a reaper config: %d %s%s", args, code, out, errs)
		}
	}
	h.clouds["boat"].Hook = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
		providertest.WriteJSON(w, 401, map[string]any{"error": "api_key_expired"})
		return true
	}
	if code, out, _ = h.run("doctor", "--reaper"); code != 1 || !strings.Contains(out, "can't list") || !strings.Contains(out, "api_key_expired") {
		t.Errorf("%d\n%s", code, out)
	}
}

// TestPolicyWithoutAViewOfTheRoot is the user burst-ctl: a private home hides the
// forbidden directory. Its own directories stay usable, and nothing else is.
func TestPolicyWithoutAViewOfTheRoot(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root sees everything")
	}
	dir, _ := filepath.EvalSymlinks(t.TempDir())
	agent, own := filepath.Join(dir, "agent"), filepath.Join(dir, "ctl")
	os.MkdirAll(filepath.Join(agent, "life", "repo"), 0o700)
	os.MkdirAll(own, 0o700)
	os.Symlink(filepath.Join(agent, "life"), filepath.Join(own, "link"))
	os.Chmod(agent, 0) // what 0700 means for another user
	defer os.Chmod(agent, 0o700)
	p := hostPolicy{ForbidRoots: []string{filepath.Join(agent, "life")}}
	for path, ok := range map[string]bool{
		own: true, own + "/state/new": true, agent: false, agent + "/life": false, agent + "/life/repo": false, agent + "/other": false,
		own + "/link": false, own + "/link/repo": false, "/usr/share": false, "/nowhere/new": false, // not ours, so it could be the target
	} {
		if err := p.checkPath(t.Context(), "x", path); (err == nil) != ok {
			t.Errorf("%s: %v", path, err)
		}
	}
	if got := p.blindSpots(t.Context()); !slices.Equal(got, p.ForbidRoots) {
		t.Errorf("blind spots %v", got)
	}
	h := newHost(t, "fake")
	h.policy = filepath.Join(dir, "policy.json")
	os.WriteFile(h.policy, fmt.Appendf(nil, `{"forbid_roots":[%q]}`, p.ForbidRoots[0]), 0o644)
	for _, args := range [][]string{{"init"}, {"reap", "--stateless"}, {"doctor"}} {
		if code, out, errs := h.run(args...); code != 0 {
			t.Errorf("%v: %d %s%s", args, code, out, errs)
		}
	}
	if _, out, _ := h.run("doctor"); !strings.Contains(out, "warn  host policy") {
		t.Errorf("the blind spot is silent\n%s", out)
	}
	os.Chmod(agent, 0o700)
	if got := p.blindSpots(t.Context()); len(got) != 0 {
		t.Errorf("blind spots %v", got)
	}
}
