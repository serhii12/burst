package app

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"debug/buildinfo"
	"encoding/base64"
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
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/serhii12/burst/internal/engine"
	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/guest"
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
	if os.Getenv("BURST_SDK_TEST_HELPER") == "1" {
		os.Exit(fakeBurst())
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
	agent  *providertest.Fake // for a profile with the option "posture"
	sizes  []provider.Size    // that Adapters were made for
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
		h.sizes = append(h.sizes, p.size)
		if bytes.Contains(p.options, []byte("posture")) {
			return h.agent, guestOptions{}, nil
		}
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
	code := Main(ctx, h.env(args, live, &errs))
	h.checkWire(args, code, live.String())
	return code, live.String(), errs.String()
}

func (h *host) env(args []string, stdout, stderr io.Writer) Env {
	env := map[string]string{"HOME": h.home}
	return Env{Args: args, Stdin: strings.NewReader(h.stdin), Stdout: stdout, Stderr: stderr, getenv: func(k string) string { return env[k] }, policyPath: h.policy, policyUID: uint32(os.Geteuid()), build: h.build,
		date:       func(context.Context, string, string) (time.Time, error) { return time.Now().Add(h.skew), nil }, // no test talks to a real cloud
		releaseTag: h.tag, exe: func() (string, error) { return h.exe, nil }, release: func() *release.Client {
			if h.site == nil {
				h.t.Errorf("burst %v asks for a release", args)
				h.site = providertest.NewReleases(h.t)
			}
			return release.New(release.Options{Transport: h.site.Transport, UserAgent: userAgent()})
		}}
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

// TestAnUnprovenIsolationNeverRunsAJob: the cloud takes the create request, but the machine that
// it shows isn't the one that the profile asked for.
func TestAnUnprovenIsolationNeverRunsAJob(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		cloud, options, code string
		drift                func(view map[string]any)
	}{
		"boat enforces nothing": {"boat", `{"org":"acct-boat","deny_egress":true}`, "network_not_enforced", func(view map[string]any) { object(t, view, "network")["status"] = "none" }},
		"boat is open":          {"boat", `{"org":"acct-boat","egress":["a.com"]}`, "network_mismatch", func(view map[string]any) { object(t, view, "network")["mode"] = "open" }},
		"boat lets others in":   {"boat", `{"org":"acct-boat","inbound":"boat-only"}`, "network_mismatch", func(view map[string]any) { object(t, view, "network")["inboundAllow"] = []string{"x"} }},
		"a fork with logins":    {"boat", forks, "holds_creator_logins", func(view map[string]any) { view["holdsCreatorLogins"] = view["id"] != providertest.Template }},
		"a fork with variables": {"boat", forks, "inherited_variables", func(view map[string]any) { view["variables"] = []string{"TEMPLATE_VAR"} }},
		"a fork with rules": {"boat", forks, "network_inherited", func(view map[string]any) {
			if view["id"] != providertest.Template {
				object(t, view, "network")["mode"] = "deny"
			}
		}},
		"a fork with a hidden list": {"boat", `{"org":"acct-boat","deny_egress":true,"fork_of":"` + providertest.Template + `"}`, "network_mismatch", func(view map[string]any) {
			if n := object(t, view, "network"); n["httpsAllow"] != nil {
				n["httpsAllow"] = []string{"192.0.43.8"}
			}
		}},
		"a fork with no valid stop": {"boat", forks, "no_cutoff", func(view map[string]any) {
			if view["id"] != providertest.Template {
				view["archiveAfter"] = "soon"
			}
		}},
		"instabox has a vault":  {"instabox", `{"template_id":"agent-browser","restricted":true}`, "vault_attached", func(view map[string]any) { view["vault"] = true }},
		"a vault, open network": {"instabox", `{"template_id":"agent-browser"}`, "vault_attached", func(view map[string]any) { view["vault"] = true }},
		"instabox is open":      {"instabox", `{"template_id":"agent-browser","restricted":true}`, "network_mismatch", func(view map[string]any) { view["networkPolicy"] = map[string]any{"outbound": "open"} }},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newHost(t, tt.cloud)
			h.edit(func(c map[string]any) {
				object(t, c, "profiles", tt.cloud)["options"] = json.RawMessage(tt.options)
			})
			sim := h.clouds[tt.cloud]
			sim.Drift = tt.drift
			var left []string
			if strings.Contains(tt.options, "fork_of") {
				left = h.template()
				h.boatOptions(tt.options, left...)
			}
			if tt.cloud == "boat" {
				sim.Tier = "500" // the plan that has network rules
			}
			code, out, errs := h.run("run", "--repo", h.repo, "--size", "s", "--", "echo", "ran")
			commands, creates := len(sim.Requests("POST", "/commands"))+len(sim.Requests("POST", "/exec")), 0
			for _, r := range sim.Requests("POST", "") {
				if strings.HasSuffix(r.Path, "/sandboxes") || strings.HasSuffix(r.Path, "/fork") || strings.HasSuffix(r.Path, "/machines") {
					creates++
				}
			}
			if code != 2 || strings.Contains(out, "ran") || !strings.Contains(errs, tt.code) || commands != 0 || creates != 1 || len(sim.Requests("DELETE", "")) != 1 || !slices.Equal(sim.Alive(), left) {
				t.Errorf("exit %d out %q, %d creates, %d commands, alive %v\n%s", code, out, creates, commands, sim.Alive(), errs)
			}
		})
	}
}

const forks = `{"org":"acct-boat","fork_of":"` + providertest.Template + `"}`

// template lets the boat profile fork a golden template, and returns what has to be left at the end.
func (h *host) template() []string {
	h.t.Helper()
	h.clouds["boat"].AddTemplate()
	h.edit(func(c map[string]any) {
		object(h.t, c, "profiles", "boat")["options"] = json.RawMessage(forks)
		object(h.t, c, "accounts", "boat-main")["protected_ids"] = []string{providertest.Template}
	})
	return []string{providertest.Template}
}

func (h *host) boatOptions(raw string, protected ...string) {
	h.t.Helper()
	h.edit(func(c map[string]any) {
		object(h.t, c, "profiles", "boat")["options"] = json.RawMessage(raw)
		object(h.t, c, "accounts", "boat-main")["protected_ids"] = protected
	})
}

func TestAGoldenTemplateEndToEnd(t *testing.T) {
	t.Parallel()
	h := newHost(t, "boat")
	sim, left := h.clouds["boat"], h.template()
	sim.BootPolls, sim.WipePolls, sim.DeletePolls = 1, 2, 1
	if code, out, errs := h.run("doctor"); !strings.Contains(out, "the template has variables, which no fork gets") || !strings.Contains(out, "snapshotsOff is false") {
		t.Errorf("doctor: %d\n%s%s", code, out, errs)
	}
	code, out, errs := h.run("run", "--repo", h.repo, "--size", "s", "--", "bash", "-c", "env; echo two >> a.txt")
	if code != 0 || strings.Contains(out, "ASCII_TOKEN") || strings.Contains(out, providertest.AsciiToken) || !strings.Contains(out, "BURST=1") || !slices.Equal(sim.Alive(), left) {
		t.Fatalf("exit %d alive %v\n%s%s", code, sim.Alive(), out, errs)
	}
	if code, _, errs = h.run("apply", h.leases()[0].ID); code != 0 {
		t.Errorf("apply: %d %s", code, errs)
	}
	if code, _, errs = h.run("reap"); code != 0 {
		t.Errorf("reap: %d %s", code, errs)
	}
	for _, r := range sim.Requests("", providertest.Template) {
		if r.Method+" "+r.Path != "GET /api/v1/sandboxes/"+providertest.Template && r.Method+" "+r.Path != "GET /api/v1/sandboxes/"+providertest.Template+"/network" && r.Method+" "+r.Path != "POST /api/v1/sandboxes/"+providertest.Template+"/fork" {
			t.Errorf("burst sent %s %s", r.Method, r.Path)
		}
	}
	if n := len(sim.Requests("POST", "/fork")); n != 1 {
		t.Errorf("%d forks", n)
	}
}

const logins = `"allow_provider_agents":"login","environment":"` + providertest.AgentEnvironment + `"`

// TestASubscriptionEndToEnd: the real login of a person is in the sandbox, and nothing that comes home has it.
func TestASubscriptionEndToEnd(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		more   string
		fork   bool
		github bool
	}{
		"stock": {}, "a fork": {more: `,"fork_of":"` + providertest.Template + `"`, fork: true}, "with GitHub": {more: `,"allow_github":true`, github: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newHost(t, "boat")
			sim := h.clouds["boat"]
			sim.AddAgentEnvironment()
			sim.AgentFiles = map[string]string{".claude/.credentials.json": `{"claudeAiOauth":{"accessToken":"` + providertest.AgentToken + `"}}`}
			sim.BootPolls, sim.DeletePolls = 1, 1
			var left []string
			if tt.fork {
				sim.AddAgentTemplate()
				sim.WipePolls, left = 2, []string{providertest.Template}
			}
			if tt.github {
				passGitHub(sim)
			}
			h.boatOptions(`{"org":"acct-boat",`+logins+tt.more+`}`, left...)
			if code, out, errs := h.run("doctor"); !strings.Contains(out, "that you trust") || strings.Contains(out, "a GitHub token of yours") != tt.github {
				t.Errorf("doctor: %d\n%s%s", code, out, errs)
			}
			if code, _, errs := h.run("run", "--repo", h.repo, "--", "true"); code != 4 || !strings.Contains(errs, "agent_login") || len(sim.Requests("POST", "")) != 0 {
				t.Errorf("no profile named: %d %s", code, errs)
			}
			const job = `cat ~/.claude/.credentials.json; echo; echo "key $CLAUDE_CODE_OAUTH_TOKEN"; echo fine; ls ~/.config/gh 2>/dev/null; cat ~/.claude/.credentials.json >> a.txt`
			code, out, errs := h.run("run", "--json", "--profile", "boat", "--repo", h.repo, "--size", "s", "--", "bash", "-c", job)
			ls := h.leases()
			if code != 1 || len(ls) != 1 || ls[0].Posture != provider.PostureAgentLogin || ls[0].Outcome != lease.OutcomePatchRejected || !slices.Equal(sim.Alive(), left) {
				t.Fatalf("exit %d alive %v\n%s%s", code, sim.Alive(), out, errs)
			}
			log, _ := os.ReadFile(h.store().Path(ls[0].ID, "out.log"))
			for where, text := range map[string]string{"the log": string(log), "the output": out, "stderr": errs} {
				if strings.Contains(text, providertest.AgentToken) || where != "stderr" && (strings.Count(text, "[redacted: anthropic_key]") != 2 || !strings.Contains(text, "fine")) {
					t.Errorf("%s: %s", where, text)
				}
			}
			if strings.Contains(string(log), "hosts.yml") != tt.github {
				t.Errorf("GitHub: %s", log)
			}
			if code, _, errs := h.run("apply", ls[0].ID); code == 0 || strings.Contains(errs, providertest.AgentToken) {
				t.Errorf("apply: %d %s", code, errs)
			}
			if code, _, errs := h.run("run", "--profile", "boat", "--repo", h.repo, "--size", "s", "--", "true"); code != 0 {
				t.Errorf("a clean job: %d %s", code, errs)
			}
			for _, r := range sim.Requests("", "/environments") {
				if r.Method != "GET" {
					t.Errorf("burst sent %s %s", r.Method, r.Path)
				}
			}
		})
	}
}

// TestEachFormOfALoginStaysInTheSandbox: the log, the output and both kinds of apply have to agree on what a
// token is.
func TestEachFormOfALoginStaysInTheSandbox(t *testing.T) {
	t.Parallel()
	b64 := base64.RawURLEncoding.EncodeToString
	signature := strings.Repeat("aB3x", 11)
	claude, refresh, port := "sk-ant-"+"oat01-"+signature, "rt_"+signature, "boat_tok_"+signature
	for name, tt := range map[string]struct{ text, mark, rule string }{
		"a JWT with its type first": {b64([]byte(`{"typ":"JWT","alg":"RS256"}`)) + "." + b64([]byte(`{"sub":"x"}`)) + "." + signature, "[redacted: agent_login]", "agent_login"},
		"a JWT with a key of 2 KiB": {b64([]byte(`{"kid":"`+strings.Repeat("k", 2100)+`","alg":"RS256"}`)) + "." + b64([]byte(`{"sub":"x"}`)) + "." + signature, "[redacted: agent_login]", "agent_login"},
		"a JWT with its chain":      {b64([]byte(`{"x5c":["`+strings.Repeat("k", 8<<10)+`"],"typ":"JWT"}`)) + "." + b64([]byte(`{"sub":"x"}`)) + "." + signature, "[redacted: agent_login]", "agent_login"},
		"a token in color":          {"\x1b[32m" + refresh + "\x1b[0m", "[redacted: agent_login]", "agent_login"},
		"a token after a line feed": {`{"out":"a\n` + claude + `\n"}`, "[redacted: anthropic_key]", "anthropic_key"},
		"the port token in JSON":    {`{"ASCII_TOKEN": "` + port + `"}`, `{"ASCII_TOKEN": "[redacted]"}`, "ascii_token"},
		"the port token in YAML":    {`ASCII_TOKEN: ` + port, `ASCII_TOKEN: [redacted]`, "ascii_token"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newHost(t, "boat")
			sim := h.clouds["boat"]
			sim.AddAgentEnvironment()
			sim.AgentFiles = map[string]string{"leak": tt.text + "\n"}
			h.boatOptions(`{"org":"acct-boat",` + logins + `}`)
			code, out, errs := h.run("run", "--json", "--profile", "boat", "--repo", h.repo, "--size", "s", "--", "bash", "-c", `cat ~/leak; echo fine; cat ~/leak >> a.txt`)
			ls := h.leases()
			if len(ls) != 1 || ls[0].Outcome != lease.OutcomePatchRejected || code != 1 {
				t.Errorf("exit %d\n%s%s", code, out, errs)
			}
			log, _ := os.ReadFile(h.store().Path(ls[0].ID, "out.log"))
			if string(log) != tt.mark+"\nfine\n" || strings.Contains(out+errs, signature) || !strings.Contains(out, "redacted") {
				t.Errorf("log %q\n%s%s", log, out, errs)
			}
			for _, flags := range [][]string{{"apply"}, {"apply", "--force"}} {
				if code, _, errs := h.run(append(flags, ls[0].ID)...); code != 1 || !strings.Contains(errs, tt.rule) || strings.Contains(errs, signature) {
					t.Errorf("%v: exit %d %s", flags, code, errs)
				}
			}
			if text, _ := os.ReadFile(filepath.Join(h.repo, "a.txt")); strings.Contains(string(text), signature) {
				t.Error("the token is in the repo")
			}
		})
	}
}

// TestNoPaidKeyGoesToALogin: the scan of the guest runs before the env file is there, so it can't see one.
func TestNoPaidKeyGoesToALogin(t *testing.T) {
	t.Parallel()
	h := newHost(t, "boat")
	sim := h.clouds["boat"]
	sim.AddAgentEnvironment()
	long := strings.Repeat("aB3x", 10)
	env := filepath.Join(h.home, "env")
	run := func(line string) (int, string) {
		os.WriteFile(env, []byte(line+"\n"), 0o600)
		code, out, errs := h.run("run", "--profile", "boat", "--repo", h.repo, "--size", "s", "--no-patch", "--env-file", env, "--", "true")
		if strings.Contains(out+errs, long) {
			t.Errorf("%.12s: the value is in the output", line)
		}
		return code, errs
	}
	h.boatOptions(`{"org":"acct-boat",` + logins + `}`)
	for line, why := range map[string]string{
		"OPENAI_API_KEY=sk-" + "svcacct-" + long: "sk-svcacct-", "ANTHROPIC_API_KEY=" + long: "paid key", "OPENAI_API_KEY=" + long: "paid key", "MOONSHOT_API_KEY=" + long: "paid key",
		"KIMI_API_KEY=" + long: "paid key", "CODEX_API_KEY=" + long: "paid key", "ANTHROPIC_AUTH_TOKEN=" + long: "paid key",
		"X=sk-" + "ant-api03-" + long: "sk-ant-", "X=sk-" + "proj-" + long: "sk-proj-", "X=sk-" + long: "sk-", "X=sk-" + "kimi-" + long: "sk-",
		"GH_TOKEN=github_pat_" + long: "allow_github", "GITHUB_TOKEN=x": "allow_github", "X=ghp_" + long: "allow_github", "X=https://u:ghs_" + long + "@github.com": "allow_github", "X=gho_" + long: "gho_",
	} {
		if code, errs := run(line); code != 4 || !strings.Contains(errs, why) || len(sim.Requests("", "")) != 0 {
			t.Errorf("%.20s: exit %d, %d requests, %s", line, code, len(sim.Requests("", "")), errs)
		}
	}
	if code, errs := run("OPENAI_API_KEY=\nSHADER=highp_float\nNOTE=task-" + "list-of-the-day"); code != 0 {
		t.Errorf("harmless: exit %d %s", code, errs)
	}
	passGitHub(sim)
	h.boatOptions(`{"org":"acct-boat",` + logins + `,"allow_github":true}`)
	if code, errs := run("GH_TOKEN=github_pat_" + long); code != 0 {
		t.Errorf("allowed GitHub: exit %d %s", code, errs)
	}
	made := len(sim.Requests("POST", ""))
	if code, errs := run("OPENAI_API_KEY=" + long); code != 4 || len(sim.Requests("POST", "")) != made {
		t.Errorf("a paid key with GitHub: exit %d %s", code, errs)
	}
}

func passGitHub(sim *providertest.Cloud) {
	env := sim.Environments[1]
	env["passGithub"] = true
	if effective, ok := env["effective"].(map[string]any); ok {
		effective["passGithub"] = true
	}
}

func TestABadLoginProfileMakesNoSandbox(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		options string
		change  func(sim *providertest.Cloud)
		code    int
		why     string
	}{
		"no environment":                {options: `"allow_provider_agents":"login"`, code: 4, why: "environment"},
		"an empty environment":          {options: `"allow_provider_agents":"login","environment":""`, code: 4, why: "be left out"},
		"a null environment":            {options: `"allow_provider_agents":"login","environment":null`, code: 4, why: "be left out"},
		"an empty choice":               {options: `"allow_provider_agents":"","environment":"burst-agents"`, code: 4, why: "be left out"},
		"a null choice":                 {options: `"allow_provider_agents":null`, code: 4, why: "be left out"},
		"a choice of no text":           {options: `"allow_provider_agents":true`, code: 4, why: "be left out"},
		"an unknown choice":             {options: `"allow_provider_agents":"all","environment":"burst-agents"`, code: 4, why: `must be "login"`},
		"the proxy":                     {options: `"allow_provider_agents":"proxy","environment":"burst-agents"`, code: 4, why: `can't be "proxy" yet`},
		"two choices":                   {options: logins + `,"Allow_Provider_Agents":"login"`, code: 4, why: "same name twice"},
		"strict with GitHub":            {options: `"allow_github":true`, code: 4, why: "allow_github"},
		"strict with an environment":    {options: `"environment":"burst-agents"`, code: 4, why: "environment"},
		"GitHub that nobody allowed":    {options: logins, change: passGitHub, code: 2, why: "github_pass_differs"},
		"GitHub that the cloud refuses": {options: logins + `,"allow_github":true`, code: 2, why: "github_pass_differs"},
		"an environment of nobody":      {options: `"allow_provider_agents":"login","environment":"other"`, code: 2, why: "environment_not_found"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newHost(t, "boat")
			sim := h.clouds["boat"]
			sim.AddAgentEnvironment()
			if tt.change != nil {
				tt.change(sim)
			}
			h.boatOptions(`{"org":"acct-boat",` + tt.options + `}`)
			code, out, errs := h.run("run", "--profile", "boat", "--repo", h.repo, "--size", "s", "--", "echo", "ran")
			if code != tt.code || !strings.Contains(errs, tt.why) || len(sim.Requests("POST", "")) != 0 || tt.code == 4 && len(sim.Requests("", "")) != 0 {
				t.Errorf("exit %d, want %d, %d requests\n%s%s", code, tt.code, len(sim.Requests("", "")), out, errs)
			}
		})
	}
}

// TestNoOutputNamesThePortToken: the job finds the token in a file, because its environment has none.
func TestNoOutputNamesThePortToken(t *testing.T) {
	t.Parallel()
	const token = "boat_tok_synthetic_123456"
	h := newHost(t, "boat")
	h.template()
	code, out, errs := h.run("run", "--repo", h.repo, "--size", "s", "--", "bash", "-c", `T=ASCII_TOKEN; echo "export $T=boat_tok_synthetic_123456" > ~/rc; cat ~/rc; cat ~/rc >> a.txt`)
	if len(h.leases()) != 1 {
		t.Fatalf("exit %d\n%s%s", code, out, errs)
	}
	log, err := os.ReadFile(h.store().Path(h.leases()[0].ID, "out.log"))
	if code != 1 || err != nil || string(log) != "export ASCII_TOKEN=[redacted]\n" || !strings.Contains(out, "export ASCII_TOKEN=[redacted]\n") || strings.Contains(out+errs, token) {
		t.Errorf("exit %d, log %q %v\n%s%s", code, log, err, out, errs)
	}
	if code, _, errs := h.run("apply", "--force", h.leases()[0].ID); code != 1 || !strings.Contains(errs, "ascii_token") {
		t.Errorf("apply: exit %d %s", code, errs)
	}
	before := len(h.clouds["boat"].Requests("POST", ""))
	if code, _, errs := h.run("run", "--repo", h.repo, "--", "env", "ASCII_TOKEN="+token, "true"); code == 0 || !strings.Contains(errs, "ascii_token") || len(h.clouds["boat"].Requests("POST", "")) != before {
		t.Errorf("a command line: exit %d %s", code, errs)
	}
}

// TestNoFormOfThePortTokenGetsOut: two assignments in one word go through the log, and a base64 value that
// starts with a slash through the patch.
func TestNoFormOfThePortTokenGetsOut(t *testing.T) {
	t.Parallel()
	h := newHost(t, "boat")
	code, out, errs := h.run("run", "--repo", h.repo, "--size", "s", "--", "bash", "-c", `T=ASCII_TOKEN; v=synthetic_value
printf '%s\n' "$T=old;$T=\"$v\"" "$T=old&&$T='$v'" "$T=old|$T=$v" "$T=\"old\";$T=$v" "$T=old && $T=\"$v\" | $T=$v" "$T=old,$T=\"$v\""
printf '%s\033[1;32m%s\033[0m\n' "$T=" "$v"
echo "export $T=\"/abC123synthetic+xy=\"" >> a.txt`)
	if len(h.leases()) != 1 {
		t.Fatalf("exit %d\n%s%s", code, out, errs)
	}
	want := strings.ReplaceAll(`@[redacted];@"[redacted]"
@[redacted]&&@'[redacted]'
@[redacted]|@[redacted]
@"[redacted]";@[redacted]
@[redacted] && @"[redacted]" | @[redacted]
@[redacted],@"[redacted]"
@[redacted]
`, "@", "ASCII_TOKEN=")
	log, err := os.ReadFile(h.store().Path(h.leases()[0].ID, "out.log"))
	if err != nil || string(log) != want {
		t.Errorf("log %q %v", log, err)
	}
	for line := range strings.Lines(want) {
		if !strings.Contains(out, line) {
			t.Errorf("the output has no %q\n%s", line, out)
		}
	}
	if code != 1 || strings.Contains(out+errs, "synthetic") || strings.Contains(out+errs, "=old") {
		t.Errorf("exit %d\n%s%s", code, out, errs)
	}
	if code, _, errs := h.run("apply", "--force", h.leases()[0].ID); code != 1 || !strings.Contains(errs, "ascii_token") {
		t.Errorf("apply: exit %d %s", code, errs)
	}
}

// TestABrokenReplyThatNamesAProtectedSandbox: the cloud makes a sandbox, but its reply has a bad time and
// names a protected one. The labels have to lead to the real sandbox.
func TestABrokenReplyThatNamesAProtectedSandbox(t *testing.T) {
	t.Parallel()
	const other = "bx_zzzzzzzz"
	h := newHost(t, "boat")
	sim := h.clouds["boat"]
	h.boatOptions(options("boat"), other)
	var again atomic.Bool
	sim.Hook = func(w http.ResponseWriter, r *http.Request, body []byte) bool {
		if r.Method != "POST" || !strings.HasSuffix(r.URL.Path, "/sandboxes") || again.Swap(true) {
			return false
		}
		req, _ := http.NewRequestWithContext(r.Context(), "POST", sim.URL+"/sandboxes", bytes.NewReader(body))
		req.Header = r.Header.Clone()
		if reply, err := sim.Transport.RoundTrip(req); err != nil {
			t.Error(err)
		} else {
			reply.Body.Close()
		}
		w.WriteHeader(http.StatusAccepted)
		io.WriteString(w, `{"ok":true,"type":"sandbox.created","sandbox":{"id":"`+other+`","createdAt":"soon"}}`)
		return true
	}
	code, out, errs := h.run("run", "--repo", h.repo, "--size", "s", "--", "echo", "ran")
	l := h.leases()[0]
	if l.RemoteID == other || l.RemoteID == "" || l.Phase != lease.Deleted || code == 3 || len(sim.Alive()) != 0 || len(sim.Requests("", other)) != 0 {
		t.Errorf("exit %d, %+v, alive %v\n%s%s", code, l, sim.Alive(), out, errs)
	}
}

// TestAForkThatNamesAnotherTemplate: the cloud makes a fork, but its reply names a sandbox that the
// config protects. Nobody could ever delete that one, so the labels have to lead to the real fork.
func TestAForkThatNamesAnotherTemplate(t *testing.T) {
	t.Parallel()
	const other = "bx_zzzzzzzz"
	h := newHost(t, "boat")
	sim, left := h.clouds["boat"], h.template()
	h.edit(func(c map[string]any) {
		object(t, c, "accounts", "boat-main")["protected_ids"] = []string{providertest.Template, other}
	})
	sim.ForkID = other
	code, out, errs := h.run("run", "--repo", h.repo, "--size", "s", "--", "echo", "ran")
	l := h.leases()[0]
	if code != 2 || strings.Contains(out, "ran") || l.RemoteID == other || l.Phase != lease.Deleted || !slices.Equal(sim.Alive(), left) || len(sim.Requests("", other)) != 0 {
		t.Errorf("exit %d, %+v, alive %v\n%s%s", code, l, sim.Alive(), out, errs)
	}
}

func TestABadTemplateMakesNoSandbox(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		change func(h *host)
		code   int
		why    string
		asks   bool // whether a request may leave
	}{
		"not protected": {func(h *host) {
			h.edit(func(c map[string]any) { delete(object(t, c, "accounts", "boat-main"), "protected_ids") })
		}, 4, "protected_ids", false},
		"a path": {func(h *host) {
			h.edit(func(c map[string]any) {
				object(t, c, "profiles", "boat")["options"] = map[string]any{"fork_of": "../limits"}
				object(t, c, "accounts", "boat-main")["protected_ids"] = []string{"../limits"}
			})
		}, 4, "no sandbox ID", false},
		"null":           {func(h *host) { h.boatOptions(`{"org":"acct-boat","fork_of":null}`) }, 4, "fork_of must be a sandbox ID", false},
		"empty":          {func(h *host) { h.boatOptions(`{"org":"acct-boat","fork_of":""}`) }, 4, "fork_of must be a sandbox ID", false},
		"another case":   {func(h *host) { h.boatOptions(`{"org":"acct-boat","Fork_Of":null}`) }, 4, "fork_of must be a sandbox ID", false},
		"too long an ID": {func(h *host) { h.boatOptions(`{"org":"acct-boat","fork_of":"bx_abcdef234"}`, "bx_abcdef234") }, 4, "no sandbox ID", false},
		"no such letter": {func(h *host) { h.boatOptions(`{"org":"acct-boat","fork_of":"bx_abcdefl1"}`, "bx_abcdefl1") }, 4, "no sandbox ID", false},
		"snapshots off": {func(h *host) {
			h.clouds["boat"].Drift = func(view map[string]any) { view["snapshots"] = false }
		}, 2, "template_snapshots_off", true},
		"missing": {func(h *host) {
			h.clouds["boat"].Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
				gone := strings.Contains(r.URL.Path, providertest.Template)
				if gone {
					providertest.WriteJSON(w, 404, providertest.BoatError(404, "not_found"))
				}
				return gone
			}
		}, 2, "template_gone", true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newHost(t, "boat")
			h.template()
			tt.change(h)
			code, out, errs := h.run("run", "--repo", h.repo, "--size", "s", "--", "echo", "ran")
			sim := h.clouds["boat"]
			if code != tt.code || !strings.Contains(errs, tt.why) || len(sim.Requests("POST", "")) != 0 || len(sim.Requests("", "")) > 0 != tt.asks {
				t.Errorf("exit %d, want %d, %d requests\n%s%s", code, tt.code, len(sim.Requests("", "")), out, errs)
			}
		})
	}
}

// TestReapDeletesForksAndNeverTheirTemplate: the template even carries the valid labels of a lease.
func TestReapDeletesForksAndNeverTheirTemplate(t *testing.T) {
	t.Parallel()
	for _, stateless := range []bool{false, true} {
		t.Run(fmt.Sprintf("stateless=%v", stateless), func(t *testing.T) {
			t.Parallel()
			h := newHost(t, "boat")
			sim, left := h.clouds["boat"], h.template()
			rd, err := (&app{Env: Env{getenv: func(string) string { return h.home }, build: h.build}, config: h.path("config.json")}).start(t.Context(), provider.SizeSmall, runsJobs)
			if err != nil {
				t.Fatal(err)
			}
			_, ring, _, _ := rd.c.loadSecrets()
			sign := func() provider.Owner {
				o, err := ring.Sign(provider.Owner{Provider: "boat", AccountID: "acct-boat", Pool: rd.c.Pool, Lease: provider.NewLeaseID(), Expires: time.Now().Add(-time.Hour)})
				if err != nil {
					t.Fatal(err)
				}
				return o
			}
			for _, state := range []string{"", "archived"} { // one still runs, and one was stopped by its TTL
				obs, err := rd.names[0].Provider.Create(t.Context(), provider.Spec{Owner: sign(), Attempt: 1, Size: provider.SizeSmall, TTL: time.Minute})
				if err != nil {
					t.Fatal(err)
				}
				sim.SetState(obs.Ref.ID, state)
			}
			args := []string{"reap", "--json"}
			if stateless {
				h.edit(func(c map[string]any) { c["profiles"], c["order"] = map[string]any{}, []string{} })
				args = append(args, "--stateless")
			}
			if code, out, errs := h.run(args...); code != 0 || !slices.Equal(sim.Alive(), left) || len(sim.Requests("DELETE", "")) != 2 {
				t.Errorf("exit %d alive %v\n%s%s", code, sim.Alive(), out, errs)
			}
			sim.Relabel(providertest.Template, sign().Labels())
			if code, out, _ := h.run(args...); code == 0 || !strings.Contains(out, `"action":"alert","reason":"unverified","id":"`+providertest.Template+`"`) {
				t.Errorf("no alert: exit %d\n%s", code, out)
			}
			if !slices.Equal(sim.Alive(), left) || len(sim.Requests("DELETE", providertest.Template)) != 0 {
				t.Errorf("the template is gone: %v", sim.Alive())
			}
		})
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
	cloudKey := filepath.Join(h.home, "env3")
	os.WriteFile(cloudKey, []byte("A=dtn_"+strings.Repeat("a1", 16)+"\n"), 0o600)
	h.stdin = `{"argv":["a"],"shell":true}`
	run := func(args ...string) []string { return append([]string{"run", "--repo", h.repo}, args...) }
	for name, args := range map[string][]string{
		"no command": {}, "no job": run(), "bad flag": run("--nope", "--", "x"), "bad size": run("--size", "xl", "--", "x"),
		"stray argument": run("x", "--", "y"), "timeout over ttl": run("--ttl", "10m", "--timeout", "9m", "--", "x"), "negative ttl": run("--ttl", "-5m", "--", "x"),
		"own key in env": run("--env-file", secret, "--", "x"), "login in env": run("--env-file", login, "--", "x"), "key of a cloud in env": run("--env-file", cloudKey, "--", "x"),
		"own key in argv": run("--", "echo", providertest.Key), "report escape": run("--report", "../x", "--", "x"), "patch conflict": run("--no-patch", "--patch", "always", "--", "x"),
		"binary without config": run("--allow-binary", "--", "x"), "not a repo": {"run", "--repo", h.home, "--", "x"}, "ttl over the cloud": run("--ttl", "48h", "--", "x"),
		"unknown job field": {"wave", "--repo", h.repo, "--jobs", "-"}, "both wave forms": {"wave", "--jobs", "-", "--shards", "2", "--", "x"},
		"cancel of an unknown lease": {"cancel", provider.NewLeaseID()},
		"cancel of a path":           {"cancel", "--wave", "../leases"},
		"one unknown profile":        run("--profile", "fake,zz", "--", "x"), "apply nothing": {"apply"}, "cancel nothing": {"cancel"}, "print nothing": {"print"},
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
}

// records decodes NDJSON and wants each line to be one object.
func records(t *testing.T, out string) []map[string]any {
	t.Helper()
	var all []map[string]any
	for l := range strings.Lines(out) {
		var r map[string]any
		if err := json.Unmarshal([]byte(l), &r); err != nil {
			t.Fatalf("not JSON: %q", l)
		}
		all = append(all, r)
	}
	return all
}

// safeNext wants a hint that is one line for burst, spends no money and changes no tree. The binary
// must know the command, too.
func safeNext(t *testing.T, g cliGrammar, next string) {
	t.Helper()
	free := regexp.MustCompile(`^burst (help|init|status( l[0-9a-f]{20})?|doctor|reap|reap --stateless|print cron|print cron-reaper|[a-z]+ -h|(apply l[0-9a-f]{20} --check|collect l[0-9a-f]{20} --wait))$`)
	if next == "" {
		return
	}
	if checked, findings := checkDocs("`"+next+"`", g); !free.MatchString(next) || checked != 1 || len(findings) != 0 {
		t.Errorf("a program could run %q without asking, %v", next, findings)
	}
}

// openLease runs a job whose sandbox can't be deleted, and returns its lease.
func (h *host) openLease() lease.Lease {
	h.t.Helper()
	h.fake.Fail = func(op string, _ int) error {
		if op == "delete" {
			return provider.Reject(provider.FaultTerminal, "fake", op, "not now")
		}
		return nil
	}
	if code, _, errs := h.run("run", "--repo", h.repo, "--no-patch", "--", "true"); code != 3 {
		h.t.Fatalf("exit %d\n%s", code, errs)
	}
	h.fake.Fail = nil
	l := h.leases()
	return l[len(l)-1]
}

// TestAFailureEndsWithOneErrorRecord: a program that asked for JSON hears of each early failure on
// stdout, with the exit code. Without that wish stdout stays empty. A person reads the same text.
func TestAFailureEndsWithOneErrorRecord(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	grammar := binaryGrammar(t)
	open, id, none := h.openLease(), provider.NewLeaseID(), filepath.Join(h.home, "none", "config.json")
	run := func(args ...string) []string { return append([]string{"run", "--repo", h.repo}, args...) }
	busy := func() func() {
		held, ok, err := h.store().TryAcquire(open.ID)
		if err != nil || !ok {
			t.Fatal(ok, err)
		}
		return func() { held.Release(t.Context()) }
	}
	denied := func() func() {
		h.policy = filepath.Join(h.home, "policy.json")
		os.WriteFile(h.policy, []byte("{"), 0o600)
		return func() { h.policy += ".none" }
	}
	small := func() func() {
		h.fake.T.MaxSourceBytes = 10
		return func() { h.fake.T.MaxSourceBytes = 1 << 20 }
	}
	secret := func() func() {
		os.WriteFile(filepath.Join(h.repo, "a.txt"), []byte("x "+providertest.Key), 0o644)
		return func() { os.WriteFile(filepath.Join(h.repo, "a.txt"), []byte("one\n"), 0o644) }
	}
	foreign := func() func() {
		old := open.RemoteID
		h.fake.Edit(old, func(sb *provider.Sandbox) { sb.Owner = provider.Owner{} })
		return func() {}
	}
	for _, tt := range []struct {
		name string
		args []string
		with func() func() // sets the trap, and returns how to remove it
		exit int
		code errorCode // "" when nobody asked for JSON
		next string
	}{
		{"unknown command", []string{"fly", "--json"}, nil, 4, "unknown_command", "burst help"},
		{"flag before the command", []string{"--json", "run", "--", "x"}, nil, 4, "unknown_command", "burst help"},
		{"unknown command for a person", []string{"fly"}, nil, 4, "", ""},
		{"bad flag after the wish", run("--json", "--nope", "--", "x"), nil, 4, "usage", "burst run -h"},
		{"bad flag before the wish", run("--nope", "--json", "--", "x"), nil, 4, "usage", "burst run -h"},
		{"bad value", []string{"prune", "--older", "soon", "--json"}, nil, 4, "usage", "burst prune -h"},
		{"json=true", run("-json=true", "--nope", "--", "x"), nil, 4, "usage", "burst run -h"},
		{"the last wish counts", run("--json", "--nope", "--json=false", "--", "x"), nil, 4, "", ""},
		{"a name is no wish", run("--name", "--json"), nil, 4, "", ""},
		{"a name is no wish, bad flag", run("--name", "--json", "--nope", "--", "x"), nil, 4, "", ""},
		{"a name and a wish", run("--name", "--json", "--json"), nil, 4, "usage", "burst run -h"},
		{"a word of the job is no wish", run("--nope", "--", "echo", "--json"), nil, 4, "", ""},
		{"a switch has no value", run("--no-patch", "--json"), nil, 4, "usage", "burst run -h"},
		{"no lease named", []string{"collect", "--json"}, nil, 4, "usage", "burst collect -h"},
		{"bad job", run("--json", "--ttl", "10m", "--timeout", "9m", "--", "x"), nil, 4, "usage", "burst run -h"},
		{"print has no flags", []string{"print", "nope", "--json"}, nil, 4, "usage", "burst help"},
		{"unknown lease, status", []string{"status", id, "--json"}, nil, 4, "not_found", "burst status"},
		{"unknown lease, collect", []string{"collect", id, "--json"}, nil, 4, "not_found", "burst status"},
		{"unknown lease, apply", []string{"apply", id, "--json"}, nil, 4, "not_found", "burst status"},
		{"unknown wave, cancel", []string{"cancel", "--wave", "w0", "--json"}, nil, 4, "not_found", "burst status"},
		{"no patch", []string{"apply", open.ID, "--json"}, nil, 4, "usage", "burst status " + open.ID},
		{"no config", []string{"status", "--json", "--config", none}, nil, 4, "config", "burst init"},
		{"unknown profile", run("--json", "--profile", "zz", "--", "x"), nil, 4, "config", "burst doctor"},
		{"a key as the ttl", run("--json", "--ttl", providertest.Key, "--", "x"), nil, 4, "usage", "burst run -h"},
		{"a key as the ttl for a person", run("--ttl="+providertest.Key, "--", "x"), nil, 4, "", ""},
		{"a key as a number", run("--json", "--attempts", providertest.Key, "--", "x"), nil, 4, "usage", "burst run -h"},
		{"a key as a flag", run("--json", "--"+providertest.Key, "--", "x"), nil, 4, "usage", "burst run -h"},
		{"a key as a command", []string{providertest.Key, "--json"}, nil, 4, "unknown_command", "burst help"},
		{"a key as a topic", []string{"print", providertest.Key, "--json"}, nil, 4, "usage", "burst help"},
		{"a key as the profile", run("--json", "--profile", providertest.Key, "--", "x"), nil, 4, "config", "burst doctor"},
		{"a key as the profile for a person", run("--profile", providertest.Key, "--", "x"), nil, 4, "", ""},
		{"a key as the name", run("--json", "--name", providertest.Key, "--", "x"), nil, 4, "usage", "burst run -h"},
		{"a key as the name and in the job", run("--json", "--name", providertest.Key, "--", "echo", providertest.Key), nil, 4, "usage", "burst run -h"},
		{"a key in the name of a bad job", run("--json", "--name", "x"+providertest.Key, "--ttl", "10m", "--timeout", "9m", "--", "x"), nil, 4, "usage", "burst run -h"},
		{"a key as the lease", []string{"status", providertest.Key, "--json"}, nil, 4, "not_found", "burst status"},
		{"a key as the wave", []string{"cancel", "--wave", providertest.Key, "--json"}, nil, 4, "not_found", "burst status"},
		{"a key as the config", []string{"status", "--json", "--config", filepath.Join(h.home, providertest.Key)}, nil, 4, "config", "burst init"},
		{"a key as the repo", []string{"run", "--json", "--repo", filepath.Join(h.home, providertest.Key), "--", "x"}, nil, 4, "export", ""},
		{"no repo", []string{"run", "--json", "--repo", h.home, "--", "x"}, nil, 4, "export", ""},
		{"a secret in the tree", run("--json", "--", "true"), secret, 4, "export", ""},
		{"too large after the export", run("--json", "--", "true"), small, 4, "export", ""},
		{"denied", []string{"status", "--json"}, denied, 4, "policy_denied", ""},
		{"denied before the help", []string{"run", "-h", "--json"}, denied, 4, "policy_denied", ""},
		{"busy", []string{"collect", open.ID, "--json"}, busy, 4, "busy", "burst collect " + open.ID + " --wait"},
		{"not ours any more", []string{"collect", open.ID, "--json"}, foreign, 3, "debt", "burst reap"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.with != nil {
				defer tt.with()()
			}
			code, out, errs := h.run(tt.args...)
			if code != tt.exit || !strings.HasPrefix(errs, "burst: ") && !strings.Contains(errs, "\nburst: ") {
				t.Errorf("exit %d\n%s", code, errs)
			}
			if strings.Contains(out+errs, providertest.Key) {
				t.Errorf("the key is in %q or %q", out, errs)
			}
			all := records(t, out)
			if tt.code == "" {
				if len(all) != 0 {
					t.Errorf("nobody asked for %s", out)
				}
				return
			}
			n := 0
			for _, r := range all {
				if r["event"] == "error" {
					n++
				}
			}
			if n != 1 {
				t.Fatalf("%d error records\n%s", n, out)
			}
			end := all[len(all)-1]
			next, _ := end["next"].(string)
			message, _ := end["message"].(string)
			if end["event"] != "error" || end["exit"] != float64(code) || end["code"] != string(tt.code) || next != tt.next {
				t.Errorf("%v, want the code %q and the hint %q", end, tt.code, tt.next)
			}
			if _, there := end["next"]; there != (tt.next != "") {
				t.Error("an empty hint is no hint")
			}
			if message == "" || len(message) > maxMessage || strings.ContainsAny(message, "\n\t\x1b") || strings.Contains(message, providertest.Key) {
				t.Errorf("message %q", message)
			}
			safeNext(t, grammar, next)
		})
	}
	if code, out, errs := h.run("doctor", "--config", filepath.Join(h.home, providertest.Key)); code != 4 || strings.Contains(out+errs, providertest.Key) {
		t.Errorf("doctor: %d %q %q", code, out, errs)
	}
	if code, out, errs := h.run("run", "--json", "-h"); code != 0 || out != "" || !strings.Contains(errs, "-parallel") && !strings.Contains(errs, "-attempts") {
		t.Errorf("help is no failure: %d %q", code, out)
	}
}

// TestAKeyIsHiddenInEachSpelling: one key can start with another one, and an error can quote it.
func TestAKeyIsHiddenInEachSpelling(t *testing.T) {
	short, long := `sk"0123456789\abcdef`, `sk"0123456789\abcdef-long`
	a := &app{}
	a.remember([]fsx.Secret{fsx.NewSecret(short), fsx.NewSecret(long)})
	if got := a.hide(fmt.Sprintf("%s %q %s %q", short, short, long, long)); got != `[redacted] "[redacted]" [redacted] "[redacted]"` {
		t.Errorf("%q", got)
	}
}

func TestClassifyAndShorten(t *testing.T) {
	plain := errors.New("x")
	for _, tt := range []struct {
		exit int
		err  error
		code errorCode
		next string
	}{
		{0, plain, "error", ""}, {1, plain, "failed", ""}, {2, plain, "infra", "burst doctor"}, {3, plain, "debt", "burst reap"}, {130, plain, "interrupted", "burst status"},
		{4, &usageError{plain}, "config", "burst doctor"}, {4, badUsage("x"), "usage", "burst run -h"}, {1, fmt.Errorf("x: %w", lease.ErrBusy), "busy", "burst status"},
		{4, &usageError{errors.Join(plain, &codedError{codeExport, "", plain})}, "export", ""},
		{4, refuse(codeUsage, "", fmt.Errorf("y: %w", &codedError{codeConfig, "burst help", plain})), "config", "burst help"},
	} {
		if code, next := classifyError("run", tt.exit, tt.err); code != tt.code || next != tt.next {
			t.Errorf("%d %v: %q %q", tt.exit, tt.err, code, next)
		}
	}
	for in, want := range map[string]string{"a\nb": "a; b", "a\x1b[31m\tb\n\n c ": "a[31m b; c", strings.Repeat("\u20ac", 200): strings.Repeat("\u20ac", 166)} {
		if got := oneLine(errors.New(in)); got != want {
			t.Errorf("%q: %q", in, got)
		}
	}
}

// TestHintsAreSafeCommands: a record names what to run next, only when that helps.
func TestHintsAreSafeCommands(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	grammar := binaryGrammar(t)
	hints := func(args ...string) (int, map[string]string) {
		t.Helper()
		code, out, errs := h.run(args...)
		got := map[string]string{}
		for _, r := range records(t, out) {
			next, there := r["next"].(string)
			if there == (next == "") {
				t.Errorf("an empty hint in %v", r)
			}
			safeNext(t, grammar, next)
			key := r["event"]
			if key == nil {
				key = r["check"]
			}
			got[fmt.Sprint(key)] = next
			if r["event"] == "done" && r["exit"] != float64(code) {
				t.Errorf("exit %d, but %v\n%s", code, r, errs)
			}
		}
		return code, got
	}
	job := func(script string) []string {
		return []string{"run", "--json", "--repo", h.repo, "--", "bash", "-c", script}
	}
	if code, got := hints("doctor", "--json"); code != 0 || got["reaper"] != "burst print cron" || got["leases"] != "" {
		t.Errorf("%d %v", code, got)
	}
	if code, got := hints(job("echo two >> a.txt")...); code != 0 || got["result"] != "burst apply "+h.leases()[0].ID+" --check" || got["done"] != "" {
		t.Errorf("a patch: %d %v", code, got)
	}
	if code, got := hints(job("true")...); code != 0 || got["result"]+got["done"] != "" {
		t.Errorf("no patch: %d %v", code, got)
	}
	if code, got := hints(job("mkdir -p .github/workflows; echo x > .github/workflows/w.yml")...); code != 1 || got["result"]+got["done"] != "" {
		t.Errorf("a rejected patch: %d %v", code, got)
	}
	h.fake.Fail = func(op string, _ int) error {
		if op == "delete" {
			return provider.Reject(provider.FaultTerminal, "fake", op, "not now")
		}
		return nil
	}
	if code, got := hints(job("echo two >> a.txt")...); code != 3 || got["result"] != "burst reap" || got["done"] != "burst reap" {
		t.Errorf("a debt: %d %v", code, got)
	}
	open := h.leases()[len(h.leases())-1]
	open.Expires = time.Now().Add(-time.Hour) // on the disk, between two processes
	raw, err := json.Marshal(open)
	if err := errors.Join(err, os.WriteFile(h.store().Path(open.ID, "lease.json"), raw, 0o600)); err != nil {
		t.Fatal(err)
	}
	h.fake.Edit(open.RemoteID, func(sb *provider.Sandbox) { sb.Phase = provider.PhaseFailed })
	h.run("reap")
	if code, got := hints("doctor", "--json"); code != 1 || got["reaper"] != "burst reap" || got["leases"] != "burst reap" {
		t.Errorf("an overdue debt: %d %v", code, got)
	}
	if code, got := hints("doctor", "--json", "--reaper"); code != 1 || got["reaper"] != "burst reap --stateless" {
		t.Errorf("a reaper with trouble: %d %v", code, got)
	}
	h = newHost(t, "fake")
	if code, got := hints("doctor", "--json", "--reaper"); code != 0 || got["reaper"] != "burst print cron-reaper" {
		t.Errorf("a new reaper: %d %v", code, got)
	}
}

// TestAFailedCopyKeepsTheLastWord: --out fails after the job itself went well. One error record says
// why, and the last record must tell the exit code of the process, also when a sandbox may still exist.
func TestAFailedCopyKeepsTheLastWord(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	if code, _, errs := h.run("run", "--repo", h.repo, "--", "true"); code != 0 {
		t.Fatalf("%d %s", code, errs)
	}
	fine, open := h.leases()[0], h.openLease()
	taken := filepath.Join(h.home, "taken")
	os.WriteFile(taken, []byte("a file, no directory"), 0o600)
	for _, tt := range []struct {
		id, out string
		stuck   bool
		exit    int
	}{{fine.ID, filepath.Join(h.home, "bundle"), false, 0}, {fine.ID, taken, false, 2}, {open.ID, taken, true, 3}} {
		if tt.stuck {
			h.fake.Fail = func(op string, _ int) error {
				if op == "delete" {
					return provider.Reject(provider.FaultTerminal, "fake", op, "not now")
				}
				return nil
			}
		}
		code, out, errs := h.run("collect", tt.id, "--json", "--out", tt.out)
		all := records(t, out)
		end := all[len(all)-1]
		if code != tt.exit || end["event"] != "done" || end["exit"] != float64(code) || strings.Count(out, `"event":"done"`) != 1 || strings.Contains(out, `"event":"error"`) != (tt.out == taken) || lastError(out).Exit != code || strings.Contains(errs, "taken") != (tt.out == taken) {
			t.Errorf("exit %d, want %d, last record %v\n%s", code, tt.exit, end, errs)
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
	secret, place := filepath.Join(h.repo, "a.txt"), regexp.MustCompile(`argument \d+ `)
	for name, tt := range map[string]struct {
		args       []string
		code, next string
	}{
		"bad flag":         {[]string{"run", "--json", "--nope", "--", "x"}, "usage", "burst run -h"},
		"no job":           {[]string{"run", "--json"}, "usage", "burst run -h"},
		"nothing to apply": {[]string{"apply", "--json=true"}, "usage", "burst apply -h"},
		"no config":        {[]string{"reap", "-json", "--config", filepath.Join(h.home, "none.json")}, "config", "burst init"},
		"print":            {[]string{"print", "nothing", "--json"}, "usage", "burst help"},
		"version":          {[]string{"version", "x", "--json"}, "usage", "burst version -h"},
	} {
		code, out, errs := h.run(tt.args...)
		if code != 4 || errs == "" {
			t.Errorf("%s: exit %d %q", name, code, errs)
		}
		oneProblem(t, name, out, 4, tt.code, tt.next)
		if i := slices.IndexFunc(tt.args, func(a string) bool { return strings.Contains(a, "json") && !strings.Contains(a, ".json") }); name != "print" && i > 0 { // print has no flags, so --json is one argument too many
			if _, out, plain := h.run(slices.Delete(slices.Clone(tt.args), i, i+1)...); out != "" || place.ReplaceAllString(plain, "") != place.ReplaceAllString(errs, "") {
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
	for _, args := range [][]string{{"fly", "--", "--json"}} {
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
		"unknown":           {[]string{"demo", "--json", "--nope=" + link}, "argument 2 is no flag of this command, see: burst demo -h"},
		"unknown link":      {[]string{"version", "--json", "--" + link}, "argument 2 is no flag of this command, see: burst version -h"},
		"bad syntax":        {[]string{"upgrade", "--json", "--=" + link}, "argument 2 is no flag of this command, see: burst upgrade -h"},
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
	if got := oneLine(errors.New("open " + link + " failed")); got != "open (URL) failed" {
		t.Errorf("message %q", got)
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
		if code, next := classifyError("run", 130, err); !errors.Is(err, context.Canceled) || code != codeInterrupted || next != "" {
			t.Errorf("%s: %v gives %s %q", what, err, code, next)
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
		var both sync.WaitGroup
		both.Go(func() { a.problem("collect", 1, errors.New("x")) })
		both.Go(func() { answer(a, doneLine{Event: "done", Wave: "w", Exit: 1}) })
		both.Wait()
		before := out.String()
		if a.problem("collect", 1, errors.New("x")); out.String() != before {
			t.Fatalf("an error record follows the result: %q", out.String())
		}
	}
}

func TestARecordOfAnErrorIsShortAndTheLastOne(t *testing.T) {
	t.Parallel()
	got := oneLine(&usageError{errors.New("a\n\tb\x1b[31m " + strings.Repeat("é", 400))})
	if len(got) > maxMessage || len(got) < maxMessage-2 || !utf8.ValidString(got) || !strings.HasPrefix(got, "a; b[31m é") {
		t.Errorf("%d bytes: %q", len(got), got)
	}
	// An interrupt keeps its name, also when the cause already has another one.
	if code, next := classifyError("run", engine.ExitInterrupted, refuse(codeConfig, "burst doctor", errors.New("x"))); code != codeInterrupted || next != "burst status" {
		t.Errorf("%s %q", code, next)
	}

	h := newHost(t, "fake")
	if code, _, errs := h.run("run", "--repo", h.repo, "--", "bash", "-c", "mkdir .github; echo x > .github/x"); code != 1 {
		t.Fatalf("%d %s", code, errs)
	}
	code, out, errs := h.run("apply", "--json", h.leases()[0].ID)
	if all := records(t, out); code != 1 || len(all) != 2 || all[0]["level"] != "reject" || all[1]["code"] != "failed" || errs == "" {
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
	for _, args := range [][]string{{"x"}, {"--", "x"}, {"--nope"}, {"--check", "x"}} {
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
			getenv: func(k string) string {
				if k == "XDG_CONFIG_HOME" {
					t.Errorf("%v looks for the config", args)
				}
				return env[k]
			},
			build:   func(part) (provider.Provider, guestOptions, error) { panic("the demo builds a cloud") },
			date:    func(context.Context, string, string) (time.Time, error) { panic("the demo asks a cloud") },
			release: func() *release.Client { panic("the demo asks for a release") },
			exe:     func() (string, error) { panic("the demo looks for its binary") },
		})
		if said, ok := out.(*output); ok {
			(&host{t: t, home: home}).checkWire(append([]string{"demo"}, args...), code, said.String())
		}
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

	for _, args := range [][]string{{"x"}, {"--", "x"}, {"--nope"}} {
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
	for host, accounts := range map[string]map[string]accountConfig{"a job host": c.Accounts, "a reaper host": reaper.Accounts} {
		if len(accounts["boat-main"].ProtectedIDs) == 0 {
			t.Errorf("%s has no example of protected_ids", host)
		}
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
	boat := func(c map[string]any) map[string]any { return object(t, c, "profiles", "boat") }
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
		"order misses one":     func(c map[string]any) { c["order"] = []string{"hvn", "boat", "a37eu"} },
		"order twice":          func(c map[string]any) { c["order"] = []string{"ibx", "ibx", "hvn", "boat", "a37eu"} },
		"deny exception":       func(c map[string]any) { object(t, c, "source")["deny"] = []string{"!.env"} },
		"no protected ID":      func(c map[string]any) { account(c, "boat-main")["protected_ids"] = []string{""} },
		"a list as one ID":     func(c map[string]any) { account(c, "boat-main")["protected_ids"] = []string{"bx_a bx_b"} },
		"a protected ID twice": func(c map[string]any) { account(c, "boat-main")["protected_ids"] = []string{"bx_a", "bx_a"} },
		"an open template":     func(c map[string]any) { boat(c)["options"] = map[string]any{"fork_of": "bx_abcdef23"} },
		"another one is protected": func(c map[string]any) {
			boat(c)["options"] = map[string]any{"fork_of": "bx_abcdef23"}
			account(c, "boat-main")["protected_ids"] = []string{"bx_abcdef24"}
		},
		"protected in another account": func(c map[string]any) {
			boat(c)["options"] = map[string]any{"fork_of": "bx_abcdef23"}
			account(c, "ibx-main")["protected_ids"] = []string{"bx_abcdef23"}
		},
		"an open template in other case": func(c map[string]any) { boat(c)["options"] = map[string]any{"Fork_Of": "bx_abcdef23"} },
		"fork_of is a number":            func(c map[string]any) { boat(c)["options"] = map[string]any{"fork_of": 7} },
		"too large a report":             func(c map[string]any) { object(t, c, "defaults")["max_report"] = 256<<20 + 1 },
		"relative dir":                   func(c map[string]any) { c["patch_dir"] = "x" },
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
	guarded := base()
	account(guarded, "boat-main")["protected_ids"] = []string{"bx_a"}
	raw, _ = json.Marshal(guarded)
	for _, tt := range []struct {
		old, new string
		ok       bool
	}{
		{`"protected_ids":["bx_a"]`, `"protected_ids":["bx_a"],"Protected_IDs":[]`, false},
		{`"protected_ids":["bx_a"]`, `"protected_ids":["bx_a"],"protected_ids":[]`, false},
		{`"protected_ids":["bx_a"]`, `"protected_ids":["bx_a"],"protected_id\u017f":[]`, false}, // a long s is an s to the decoder
		{`"version":1`, `"version":1,"VERSION":1`, false},
		{`"parallel":`, `"Parallel":1,"parallel":`, false},
		{`"accounts":{`, `"Accounts":{},"accounts":{`, false},
		{`"accounts":{`, `"accounts":{"labels":{"protected_ids":["bx_a"],"Protected_IDs":[]},`, false},
		{`"reap_keys":{`, `"reap_keys":{"Files":{},`, false},
	} {
		text := strings.Replace(string(raw), tt.old, tt.new, 1)
		if err := write([]byte(text)); text == string(raw) || err == nil || !strings.Contains(err.Error(), "same name twice") {
			t.Errorf("%s: %v", tt.new, err)
		}
	}
	twins := base() // the names of accounts and profiles belong to the user
	object(t, twins, "accounts")["Boat-Main"] = map[string]any{"provider": "boat", "account_id": "team_other", "key_file": "k", "max_live": 1}
	object(t, twins, "profiles")["Boat"] = map[string]any{"account": "Boat-Main"}
	twins["order"] = []string{"ibx", "hvn", "boat", "a37eu", "Boat"}
	if raw, _ = json.Marshal(twins); write(raw) != nil {
		t.Errorf("two names that differ in case: %v", write(raw))
	}
	for name, change := range tests {
		c := base()
		change(c)
		raw, _ := json.Marshal(c)
		if write(raw) == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	for _, opts := range []string{`{"fork_of":"bx_abcdef23","from":"x"}`, `{"fork_of":"bx_abcdef23/../x"}`, `{"fork_of":null}`, `{"fork_of":""}`, `{"fork_of":"bx_abcdefl1"}`, `{"fork_of":"bx_abcdef23","Fork_Of":"bx_abcdef24"}`, `{"deny_egress":true,"deny_egress":false}`} {
		if _, _, err := buildProvider(part{account: provider.AccountKey{Provider: "boat", AccountID: "x"}, options: []byte(opts)}); err == nil {
			t.Errorf("boat took %s", opts)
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

// cliGrammar is what the binary says about itself: the commands, and for each flag whether it
// takes a value.
type cliGrammar struct {
	commands map[string]map[string]bool
	topics   []string // of "burst print"
}

// binaryGrammar asks Main in a home of its own. It reads no file of the person who runs the test.
func binaryGrammar(t *testing.T) cliGrammar {
	t.Helper()
	home := t.TempDir()
	ask := func(want int, args ...string) (string, string) {
		t.Helper()
		var out, errs bytes.Buffer
		code := Main(t.Context(), Env{
			Args: args, Stdin: strings.NewReader(""), Stdout: &out, Stderr: &errs, policyPath: filepath.Join(home, "no-policy.json"),
			getenv: func(k string) string {
				if k == "HOME" || strings.HasPrefix(k, "XDG_") {
					return home
				}
				return ""
			},
			build: func(part) (provider.Provider, guestOptions, error) {
				return nil, guestOptions{}, errors.New("no cloud here")
			},
			date: func(context.Context, string, string) (time.Time, error) {
				return time.Time{}, errors.New("no clock here")
			},
		})
		if code != want {
			t.Errorf("burst %v: exit %d, want %d\n%s", args, code, want, errs.String())
		}
		return out.String(), errs.String()
	}
	g := cliGrammar{commands: map[string]map[string]bool{}}
	help, _ := ask(0, "help")
	for _, m := range regexp.MustCompile(`(?m)^  burst (\w+)`).FindAllStringSubmatch(help, -1) {
		g.commands[m[1]] = map[string]bool{}
	}
	if len(g.commands) != 19 {
		t.Fatalf("%d commands in the help", len(g.commands))
	}
	for name, flags := range g.commands {
		if name == "print" { // it takes no flags
			continue
		}
		_, text := ask(0, name, "-h")
		for _, m := range regexp.MustCompile(`(?m)^  -([A-Za-z0-9][A-Za-z0-9-]*)(?: (\S+))?`).FindAllStringSubmatch(text, -1) {
			flags[m[1]] = m[2] != ""
		}
		bare := slices.Contains([]string{"demo", "upgrade", "version"}, name) // they need no config
		if _, ok := flags["json"]; !ok || flags["config"] == bare {
			t.Errorf("burst %s -h shows %v", name, flags)
		}
		flags["h"], flags["help"] = false, false
	}
	for _, alias := range []string{"-h", "--help"} {
		ask(0, alias)
	}
	ask(4, "print", "-h")
	ask(0, "version", "-h")
	ask(4, "frobnicate")
	line := regexp.MustCompile(`(?m)^  burst print +(.+)$`).FindStringSubmatch(help)
	g.topics = strings.Split(line[1], " | ")
	if len(g.topics) != 6 {
		t.Errorf("the topics of print: %q", g.topics)
	}
	for _, topic := range g.topics {
		ask(0, "print", topic)
	}
	ask(4, "print", "bogus")
	return g
}

// shellCommands splits a script into its commands, and those into words. It knows quotes, escapes,
// joined lines and comments, and nothing else.
func shellCommands(script string) [][]string {
	var out [][]string
	var words []string
	word, open := "", false
	endWord := func() {
		if open {
			words = append(words, word)
		}
		word, open = "", false
	}
	endCommand := func() {
		endWord()
		if len(words) > 0 {
			out = append(out, words)
		}
		words = nil
	}
	text := []rune(strings.ReplaceAll(script, "\\\n", " "))
	for i := 0; i < len(text); i++ {
		switch c := text[i]; {
		case c == '\'' || c == '"':
			open = true
			for i++; i < len(text) && text[i] != c; i++ {
				if c == '"' && text[i] == '\\' && i+1 < len(text) {
					i++
				}
				word += string(text[i])
			}
		case c == '\\' && i+1 < len(text):
			i++
			word, open = word+string(text[i]), true
		case c == '#' && !open:
			for i+1 < len(text) && text[i+1] != '\n' {
				i++
			}
		case strings.ContainsRune("\n;|&", c):
			endCommand()
		case c == ' ' || c == '\t' || c == '\r':
			endWord()
		default:
			word, open = word+string(c), true
		}
	}
	endCommand()
	return out
}

// checkCommand returns what the binary would refuse in one command line of burst.
func (g cliGrammar) checkCommand(words []string) (findings []string) {
	line := strings.Join(words, " ")
	bad := func(format string, args ...any) {
		findings = append(findings, fmt.Sprintf("%q: ", line)+fmt.Sprintf(format, args...))
	}
	name, args := words[1], words[2:]
	flags, known := g.commands[name]
	switch {
	case name == "help" || name == "-h" || name == "--help":
		return nil
	case line == "burst COMMAND -h": // stands for each command
		return nil
	case strings.HasPrefix(name, "-"):
		bad("a flag before the command")
		return findings
	case !known:
		bad("no such command")
		return findings
	}
	for i := 0; i < len(args) && args[i] != "--"; i++ {
		flag, dashed := strings.CutPrefix(args[i], "-")
		if !dashed || flag == "" {
			if name == "print" && i == 0 && !slices.Contains(g.topics, args[i]) {
				bad("no such topic")
			}
			continue
		}
		flag, _, given := strings.Cut(strings.TrimPrefix(flag, "-"), "=")
		value, ok := flags[flag]
		if !ok {
			bad("no flag %s", args[i])
		}
		if value && !given {
			i++
		}
	}
	return findings
}

func (g cliGrammar) checkScript(script string) (checked int, findings []string) {
	for _, words := range shellCommands(script) {
		if words[0] == "$" { // the prompt of a console
			words = words[1:]
		}
		if len(words) > 1 && words[0] == "burst" {
			checked++
			findings = append(findings, g.checkCommand(words)...)
		}
	}
	return checked, findings
}

// checkDocs reads each command of burst in the shell blocks and code spans of a Markdown text.
func checkDocs(doc string, g cliGrammar) (checked int, findings []string) {
	add := func(n int, found []string) { checked, findings = checked+n, append(findings, found...) }
	fence, tag, block := "", "", ""
	for l := range strings.Lines(doc) {
		text := strings.TrimSpace(l)
		mark := regexp.MustCompile("^(```+|~~~+) *([A-Za-z0-9_+-]*)").FindStringSubmatch(text)
		switch {
		case fence == "" && mark != nil:
			fence, tag, block = mark[1], mark[2], ""
		case fence != "" && mark != nil && mark[2] == "" && strings.HasPrefix(mark[1], fence):
			if slices.Contains([]string{"sh", "bash", "shell", "console"}, tag) {
				add(g.checkScript(block))
			}
			fence = ""
		case fence != "" && tag == "" && strings.HasPrefix(text, "burst "):
			add(0, []string{fmt.Sprintf("%q: tag this fence", text)})
		case fence != "":
			block += l
		default:
			for _, span := range regexp.MustCompile("`([^`]+)`").FindAllStringSubmatch(l, -1) {
				if strings.HasPrefix(span[1], "burst ") {
					add(g.checkScript(span[1]))
				}
			}
		}
	}
	if fence != "" {
		add(0, []string{"a fence has no end"})
	}
	return checked, findings
}

// checkUsage compares the flags in the overview of the help with the ones of each command.
func checkUsage(text string, g cliGrammar) (checked int, findings []string) {
	for _, m := range regexp.MustCompile(`(?m)^  burst (\w+)(.*)$`).FindAllStringSubmatch(text, -1) {
		checked++
		form, _, _ := strings.Cut(m[2], " -- ")
		for _, flag := range regexp.MustCompile(`--([a-z0-9][a-z0-9-]*)`).FindAllStringSubmatch(form, -1) {
			if _, ok := g.commands[m[1]][flag[1]]; !ok {
				findings = append(findings, fmt.Sprintf("burst %s has no flag --%s", m[1], flag[1]))
			}
		}
	}
	for _, m := range regexp.MustCompile(`"(burst [^"]+)"`).FindAllStringSubmatch(text, -1) {
		n, found := g.checkScript(m[1])
		checked, findings = checked+n, append(findings, found...)
	}
	return checked, findings
}

const maxSkillLines = 500

// checkSkill returns what keeps an agent from loading a skill of that directory. The front matter
// has two keys on two plain lines, so each reader understands it in the same way.
func checkSkill(raw []byte, dir string) (findings []string) {
	bad := func(format string, args ...any) { findings = append(findings, fmt.Sprintf(format, args...)) }
	if !utf8.Valid(raw) {
		bad("it is no UTF-8")
	}
	lines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
	for i, l := range lines {
		lines[i] = strings.TrimSuffix(l, "\r")
	}
	if len(lines) >= maxSkillLines {
		bad("%d lines, want less than %d", len(lines), maxSkillLines)
	}
	end := slices.Index(lines[1:], "---") + 1
	if lines[0] != "---" || end == 0 {
		bad("no front matter")
		return findings
	}
	if strings.TrimSpace(strings.Join(lines[end+1:], "")) == "" {
		bad("nothing after the front matter")
	}
	values := map[string]string{}
	for _, l := range lines[1:end] {
		m := regexp.MustCompile(`^([a-z][a-z0-9_-]*): (\S.*)$`).FindStringSubmatch(l)
		if m == nil {
			bad("the front matter has the line %q", l)
			continue
		}
		if _, twice := values[m[1]]; twice || m[1] != "name" && m[1] != "description" {
			bad("the key %s is unknown or there twice", m[1])
		}
		values[m[1]] = m[2]
	}
	if n := values["name"]; n != dir || len(n) > 64 || !regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`).MatchString(n) {
		bad("the name %q isn't the one of its directory %q", n, dir)
	}
	about := ""
	if !strings.HasPrefix(values["description"], `"`) || json.Unmarshal([]byte(values["description"]), &about) != nil {
		bad("the description is no quoted text")
	} else if about == "" || utf8.RuneCountInString(about) > 1024 || strings.ContainsAny(about, "<>") {
		bad("the description is empty, too long or has a tag")
	}
	return findings
}

// TestDocsMatchTheBinary runs no command of the docs. It asks the binary for its commands and flags,
// and compares each line that a person or an agent could copy.
func TestDocsMatchTheBinary(t *testing.T) {
	g := binaryGrammar(t)
	read := func(name string) string {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join("..", "..", filepath.FromSlash(name)))
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	for _, name := range []string{
		"README.md",
		"llms.txt",
		"docs/providers.md",
		"docs/status.md",
		"docs/providers/README.md",
		"docs/providers/agent37.md",
		"docs/providers/boat.md",
		"docs/providers/boxd.md",
		"docs/providers/daytona.md",
		"docs/providers/e2b.md",
		"docs/providers/heaven.md",
		"docs/providers/instabox.md",
		"skills/burst/SKILL.md",
	} {
		checked, findings := checkDocs(read(name), g)
		if checked == 0 {
			t.Errorf("%s has no command of burst, so nothing was checked", name)
		}
		for _, f := range findings {
			t.Errorf("%s: %s", name, f)
		}
	}
	if checked, findings := checkUsage(usage, g); checked < 19 || len(findings) != 0 {
		t.Errorf("the help: %d commands checked, %v", checked, findings)
	}
	for _, f := range checkSkill([]byte(read("skills/burst/SKILL.md")), "burst") {
		t.Errorf("skills/burst/SKILL.md: %s", f)
	}
	// Each cloud has one row, and its state is one of two.
	_, table, _ := strings.Cut(read("docs/providers.md"), "## Verification status\n")
	table, _, _ = strings.Cut(table, "\n## ")
	var rows []string
	for _, m := range regexp.MustCompile(`(?m)^\| \*\*(\w+)\*\* \| (?:Simulated \([^|]+\)|Verified live \d{4}-\d{2}-\d{2}[^|]*) \|`).FindAllStringSubmatch(table, -1) {
		rows = append(rows, strings.ToLower(m[1]))
	}
	slices.Sort(rows)
	if want := []string{"agent37", "boat", "heaven", "instabox"}; !slices.Equal(rows, want) || strings.Count(table, "\n| **") != len(want) {
		t.Errorf("the verification table has the rows %v, want %v", rows, want)
	}
	for _, cloud := range rows {
		if _, _, err := buildProvider(part{account: provider.AccountKey{Provider: cloud}}); err == nil || strings.Contains(err.Error(), "is unknown") {
			t.Errorf("%s: %v", cloud, err)
		}
	}
}

// TestTheDocsCheckHasTeeth plants one mistake after the other.
func TestTheDocsCheckHasTeeth(t *testing.T) {
	g := binaryGrammar(t)
	fenced := func(tag, text string) string { return "x\n\n```" + tag + "\n" + text + "\n```\n" }
	for text, want := range map[string]string{
		"burst frobnicate": "no such command", "burst reap --dryrun": "no flag --dryrun", "burst run --jobs x": "no flag --jobs", "burst --json run -- x": "a flag before the command",
		"burst doctor && burst reap --nope": "no flag --nope", "burst doctor; burst fly": "no such command",
		"burst run --name \\\n  --nope --nope": "no flag --nope", "burst print bogus": "no such topic", "burst print -h": "no flag -h",
		"burst COMMAND --json": "no such command", "$ burst fly": "no such command", "burst wave --shards=2 --nope=1 -- x": "no flag --nope=1",
	} {
		for _, doc := range []string{fenced("sh", text), fenced("bash", "true\n"+text), "a | `" + strings.TrimPrefix(text, "$ ") + "` | b\n"} {
			if strings.Contains(text, "\n") && !strings.Contains(doc, "```") {
				continue // no code span has two lines
			}
			if checked, findings := checkDocs(doc, g); checked == 0 || len(findings) != 1 || !strings.Contains(findings[0], want) {
				t.Errorf("%q: %d checked, %v, want %q", doc, checked, findings, want)
			}
		}
	}
	for doc, want := range map[string]string{fenced("", "burst run -- x"): "tag this fence", "```sh\nburst run -- x\n": "a fence has no end"} {
		if _, findings := checkDocs(doc, g); len(findings) != 1 || !strings.Contains(findings[0], want) {
			t.Errorf("%q: %v", doc, findings)
		}
	}
	for text, want := range map[string]int{
		"burst run --name a -- go test -race ./...": 1, "burst apply LEASE --check": 1, "burst wave --jobs - --parallel 2": 1,
		`burst run --setup "pnpm i --x; burst fly" -- pnpm lint`: 1, "burst COMMAND -h": 1, "burst run -h": 1, "burst help": 1, "burst run -json=true --ttl=5m -- x": 1,
		"go install example.com/cmd/burst@latest": 0, "/tmp/burst fly": 0, "burst-ctl fly": 0, "cd burst": 0, "echo burst fly": 0, "true # burst fly": 0, "burst run -- a && burst reap": 2, `burst run --name "a \" b" --json -- x`: 1,
		"burst run --name 'a # b' -- x # burst fly": 1, "burst init --pool <POOL_ID>": 1,
	} {
		if checked, findings := checkDocs(fenced("console", text), g); checked != want || len(findings) != 0 {
			t.Errorf("%q: %d checked, want %d, %v", text, checked, want, findings)
		}
	}
	for _, doc := range []string{"burst fly, he said\n", fenced("text", "burst fly"), fenced("json", "burst fly"), "`burst` and `burst-ctl fly`\n", fenced("", "x burst fly")} {
		if checked, findings := checkDocs(doc, g); checked != 0 || len(findings) != 0 {
			t.Errorf("%q: %d checked, %v", doc, checked, findings)
		}
	}
	if _, findings := checkUsage("  burst reap    [--dryrun]  x\nRun \"burst fly\".\n", g); len(findings) != 2 {
		t.Errorf("a wrong help: %v", findings)
	}
}

func TestTheSkillCheckHasTeeth(t *testing.T) {
	const top = "---\nname: burst\ndescription: \"Runs jobs.\"\n---\n"
	long := func(lines int, end string) string {
		return top + strings.Repeat("x\n", lines-5) + "x" + end
	}
	for name, tt := range map[string]struct {
		text string
		want string // "" for a good one
	}{
		"good": {top + "x\n", ""}, "499 lines": {long(499, "\n"), ""}, "499 lines, no last line end": {long(499, ""), ""}, "windows": {strings.ReplaceAll(long(499, "\n"), "\n", "\r\n"), ""},
		"500 lines": {long(500, "\n"), "500 lines"}, "500 lines, no last line end": {long(500, ""), "500 lines"},
		"a third key":        {strings.Replace(top, "---\n", "---\nlicense: MIT\n", 1) + "x", "license is unknown"},
		"a key twice":        {strings.Replace(top, "---\n", "---\nname: burst\n", 1) + "x", "name is unknown or there twice"},
		"no quotes":          {"---\nname: burst\ndescription: Runs jobs.\n---\nx", "no quoted text"},
		"broken quotes":      {"---\nname: burst\ndescription: \"Runs \"jobs\".\"\n---\nx", "no quoted text"},
		"two lines":          {"---\nname: burst\ndescription: \"Runs\n  jobs.\"\n---\nx", "the line"},
		"an empty text":      {"---\nname: burst\ndescription: \"\"\n---\nx", "is empty"},
		"a long text":        {"---\nname: burst\ndescription: \"" + strings.Repeat("x", 1025) + "\"\n---\nx", "too long"},
		"a tag":              {"---\nname: burst\ndescription: \"<b>\"\n---\nx", "a tag"},
		"another name":       {strings.Replace(top, "name: burst", "name: bursts", 1) + "x", "isn't the one"},
		"no front matter":    {"x\n", "no front matter"},
		"front matter alone": {top, "nothing after"},
		"no end":             {"---\nname: burst\n", "no front matter"},
		"no UTF-8":           {top + "\xff", "no UTF-8"},
	} {
		if found := checkSkill([]byte(tt.text), "burst"); (len(found) == 0) != (tt.want == "") || !strings.Contains(strings.Join(found, "\n"), tt.want) {
			t.Errorf("%s: %v, want %q", name, found, tt.want)
		}
	}
}

// withAgents gives the host a second account, whose profile has the posture of an agent.
func withAgents(t *testing.T) *host {
	h := newHost(t, "fake")
	h.agent = providertest.NewFake("acct-agent")
	h.agent.T.Posture = provider.PostureAgentProxy
	h.agent.NewGuest = func(string) providertest.Guest {
		g := providertest.NewShellGuest(t)
		g.Env = []string{"ANTHROPIC_API_KEY=bxds_" + strings.Repeat("aB3x", 6)}
		return g
	}
	h.edit(func(c map[string]any) {
		object(t, c, "accounts")["agents"] = map[string]any{"provider": "fake", "account_id": "acct-agent", "key_file": "secrets/fake.key", "max_live": 50}
		object(t, c, "profiles")["agent"] = map[string]any{"account": "agents", "options": map[string]any{"posture": "agent_proxy"}}
		c["order"] = []string{"agent", "fake"}
	})
	return h
}

func TestAnAgentProfileNeedsItsName(t *testing.T) {
	t.Parallel()
	h := withAgents(t)
	if code, _, errs := h.run("run", "--repo", h.repo, "--no-patch", "--ttl", "13h", "--", "true"); code != 0 || h.leases()[0].Profile != "fake" || h.agent.Calls("preflight") != 0 || strings.Contains(errs, "warning") {
		t.Errorf("without a profile: exit %d, %d preflights of the agent\n%s", code, h.agent.Calls("preflight"), errs)
	}
	keys := filepath.Join(h.home, "env")
	os.WriteFile(keys, []byte("MODEL_KEY=sk-ant-"+"api03-x\n"), 0o600)
	harmless := filepath.Join(h.home, "env2")
	os.WriteFile(harmless, []byte("DISABLE_TRAFFIC=1\n"), 0o600)
	made := h.fake.Calls("create")
	for _, tt := range []struct {
		flags []string
		why   string
	}{
		{[]string{"--profile", "fake,agent"}, "different postures"},
		{[]string{"--profile", "agent,fake"}, "different postures"},
		{[]string{"--profile", "agent", "--ttl", "12h1m"}, "12h0m0s"},
		{[]string{"--profile", "agent", "--retry-after-start"}, "paid twice"},
		{[]string{"--profile", "agent", "--env-file", keys}, "raw key"},
		{[]string{"--profile", "agent", "--max-report", "268435457"}, "--max-report"},
		{[]string{"--profile", "agent", "--max-report", "-1"}, "--max-report"},
	} {
		code, out, _ := h.run(append(append([]string{"run", "--json", "--repo", h.repo}, tt.flags...), "--", "true")...)
		if e := lastError(out); code != 4 || !strings.Contains(e.Message, tt.why) || strings.Contains(out, "sk-ant-api03") {
			t.Errorf("%v: exit %d %s", tt.flags, code, out)
		}
	}
	if n := h.fake.Calls("create"); n != made || h.agent.Calls("create") != 0 {
		t.Errorf("%d and %d sandboxes", n-made, h.agent.Calls("create"))
	}
	code, out, errs := h.run("run", "--json", "--repo", h.repo, "--profile", "agent", "--ttl", "12h", "--env-file", harmless, "--no-patch", "--max-report", "268435456", "--size", "l", "--", "bash", "-c", "echo $DISABLE_TRAFFIC")
	l := h.leases()[1]
	if code != 0 || !strings.Contains(out, `"index":0,"lease":"`+l.ID+`","profile":"agent","posture":"agent_proxy"`) || !strings.Contains(out, `"text":"1\n"`) {
		t.Errorf("exit %d\n%s%s", code, out, errs)
	}
	if l.Posture != provider.PostureAgentProxy || l.Size != provider.SizeLarge || l.TimeoutNS != int64(30*time.Minute) || l.MaxReport != 256<<20 || !l.StartAck || l.RunUntil.IsZero() {
		t.Errorf("%+v", l)
	}
	if _, out, _ := h.run("status", "--json", l.ID); !strings.Contains(out, `"posture":"agent_proxy"`) {
		t.Error(out)
	}
	h.agent.Fail = func(op string, _ int) error {
		if op == "create" {
			return provider.Reject(provider.FaultCapacity, "fake", op, "full")
		}
		return nil
	}
	made = h.agent.Calls("create")
	if h.run("run", "--repo", h.repo, "--profile", "agent", "--", "true"); h.agent.Calls("create") != made+1 {
		t.Errorf("an agent gets %d tries by default", h.agent.Calls("create")-made)
	}
}

// TestCollectAsksForTheSizeOfTheRun: an Adapter compares a sandbox with the size it was made for.
func TestCollectAsksForTheSizeOfTheRun(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	h.fake.Fail = refuseDeletes
	h.run("run", "--repo", h.repo, "--no-patch", "--size", "l", "--", "true")
	id := h.leases()[0].ID
	h.fake.Fail = nil
	h.sizes = nil
	if code, _, errs := h.run("collect", id); code != 0 || !slices.Equal(h.sizes, []provider.Size{provider.SizeLarge}) {
		t.Errorf("exit %d, sizes %v\n%s", code, h.sizes, errs)
	}
	file := h.store().Path(id, "lease.json")
	raw, _ := os.ReadFile(file)
	old := bytes.Replace(raw, []byte(`"size": 3,`), nil, 1)
	if bytes.Equal(raw, old) {
		t.Fatalf("no size in %s", raw)
	}
	os.WriteFile(file, old, 0o600) // as an older version wrote it
	for name, want := range map[string]provider.Size{"small": provider.SizeSmall, "medium": provider.SizeMedium} {
		h.edit(func(c map[string]any) { c["defaults"] = map[string]any{"size": name} })
		h.sizes = nil
		if code, _, errs := h.run("collect", id); code != 0 || !slices.Equal(h.sizes, []provider.Size{want}) {
			t.Errorf("exit %d, sizes %v, want the default %s\n%s", code, h.sizes, name, errs)
		}
	}
}

// TestOnlyARealKeyIsRefusedForAnAgent: two prefixes are so short that ordinary settings hold them.
func TestOnlyARealKeyIsRefusedForAnAgent(t *testing.T) {
	key := strings.Repeat("aB3xY9", 4)[:22]
	for value, raw := range map[string]bool{
		"as-is": false, "--alias-foo": false, "peak-load": false, "break-fast": false, "/opt/has-bin:/usr/bin": false, "as-" + key[:8]: false,
		"ak-": false, "as-internationalization": false, "has-" + key: false, "alias-" + key: false, "as-a-service-with-a-long-name-of-many-words": false,
		"ak-" + key: true, "as-" + key: true, "https://ak-" + key + ":as-" + key + "@x.example": true, "Bearer as-" + key: true, "id=ak-" + key + ";": true,
		"x-ak-" + key: true, "sk-ant-" + "api03-x": true, "e2b_" + key: true,
		"task-" + key: false, "sk-" + key: true, "sk-kimi-" + key: true, "sk-learn-and-other-packages": false, "sk-" + "svcacct-x": true, "sk-" + "admin-x": true,
	} {
		tasks := []engine.Task{{Job: guest.Job{Env: []guest.EnvVar{{Key: "NAME", Value: value}}}}}
		if err := forAgents(jobFlags{}, engine.Choice{}, tasks); (err != nil) != raw || err != nil && strings.Contains(err.Error(), key) {
			t.Errorf("%q: %v", value, err)
		}
	}
}

// TestNoReaperTouchesAProtectedSandbox goes from the config file to the cloud, on a host with jobs and
// on one that only reaps.
func TestNoReaperTouchesAProtectedSandbox(t *testing.T) {
	for _, stateless := range []bool{false, true} {
		t.Run(fmt.Sprintf("stateless=%v", stateless), func(t *testing.T) {
			t.Parallel()
			h := newHost(t, "fake")
			h.fake.Fail = refuseDeletes
			h.run("run", "--repo", h.repo, "--no-patch", "--", "true") // leaves vm0001 with good labels
			h.fake.Fail = nil
			asked := h.fake.Calls("delete")
			h.edit(func(c map[string]any) {
				object(t, c, "accounts", "fake-main")["protected_ids"] = []string{"vm0001"}
				if stateless {
					c["profiles"], c["order"] = map[string]any{}, []string{}
				}
			})
			args := []string{"reap", "--json"}
			if stateless {
				args = append(args, "--stateless")
			}
			code, out, errs := h.run(args...)
			if code == 0 || !strings.Contains(out, `"action":"alert","reason":"unverified","id":"vm0001"`) || h.fake.Calls("delete") != asked || len(h.fake.IDs()) != 1 {
				t.Errorf("exit %d, %d deletes, left %v\n%s%s", code, h.fake.Calls("delete")-asked, h.fake.IDs(), out, errs)
			}
			h.edit(func(c map[string]any) { delete(object(t, c, "accounts", "fake-main"), "protected_ids") })
			if h.run(args...); !stateless && len(h.fake.IDs()) != 0 {
				t.Errorf("left %v without the protection", h.fake.IDs())
			}
		})
	}
}
