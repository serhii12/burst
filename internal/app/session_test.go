package app

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/engine"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func sessionIn(t *testing.T, out string) sessionLine {
	t.Helper()
	var s sessionLine
	first, _, _ := strings.Cut(out, "\n")
	if err := json.Unmarshal([]byte(first), &s); err != nil || s.Event != "session" {
		t.Fatalf("no session in %q: %v", out, err)
	}
	return s
}

func (h *host) up(args ...string) sessionLine {
	h.t.Helper()
	code, out, errs := h.run(append([]string{"up", "--json", "--profile", "fake"}, args...)...)
	if code != 0 || strings.Count(out, "\n") != 1 {
		h.t.Fatalf("up: exit %d\n%s%s", code, out, errs)
	}
	return sessionIn(h.t, out)
}

func (h *host) hooks(raw string) {
	h.t.Helper()
	h.edit(func(c map[string]any) { c["hooks"] = json.RawMessage(raw) })
}

func (h *host) hookFile(name, text string) {
	h.t.Helper()
	if err := os.MkdirAll(h.path("hooks"), 0o700); err != nil {
		h.t.Fatal(err)
	}
	if err := os.WriteFile(h.path("hooks", name), []byte(text), 0o600); err != nil {
		h.t.Fatal(err)
	}
}

func (h *host) cloudCalls() int {
	n := 0
	for _, op := range []string{"preflight", "create", "inspect", "list", "exec", "put", "get", "delete"} {
		n += h.fake.Calls(op)
	}
	return n
}

func TestASessionFromUpToDown(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	s := h.up("--name", "dev", "--ttl", "1h")
	if !s.Managed || s.Debt || s.Name != "dev" || s.Phase != lease.Ready || s.RemoteID == "" || s.OpenedAt.IsZero() || s.Next != "burst down "+s.Lease || time.Until(s.Expires) > time.Hour || h.fake.Calls("put") != 0 {
		t.Errorf("%+v", s)
	}
	os.Rename(h.path("secrets"), h.path("moved")) // ls needs no key
	calls := h.cloudCalls()
	code, out, errs := h.run("ls")
	row := regexp.MustCompile(`(?m)^` + s.Lease + ` +dev +fake +strict +ready +59m +` + s.RemoteID + `$`)
	if code != 0 || errs != "" || !row.MatchString(out) || h.cloudCalls() != calls {
		t.Errorf("ls: %d\n%s%s", code, out, errs)
	}
	os.Rename(h.path("moved"), h.path("secrets"))
	if code, out, _ := h.run("status", s.Lease, "--json"); code != 0 || !strings.Contains(out, `"kind":"session"`) || !strings.Contains(out, `"opened_at":"`) || !strings.Contains(out, `"debt":false`) {
		t.Errorf("status: %d %s", code, out)
	}
	if code, out, _ := h.run("status", s.Lease); code != 0 || !strings.Contains(out, "dev: ready on fake") {
		t.Errorf("status: %d %s", code, out)
	}
	if code, out, errs := h.run("up", "--json", "--profile", "fake", "--name", "dev"); code != 4 || lastError(out).Next != "burst ls" || strings.Count(out, "\n") != 1 || len(h.fake.IDs()) != 1 {
		t.Errorf("the same name: %d %s%s", code, out, errs)
	}
	code, out, _ = h.run("down", "dev", "--json")
	if got := sessionIn(t, out); code != 0 || strings.Count(out, "\n") != 1 || got.Phase != lease.Deleted || got.Managed || got.Debt || got.Next != "" || len(h.fake.IDs()) != 0 {
		t.Errorf("down: %d %s", code, out)
	}
	calls = h.cloudCalls()
	if code, out, _ := h.run("down", s.Lease, "--json"); code != 0 || sessionIn(t, out).Phase != lease.Deleted || h.cloudCalls() != calls {
		t.Errorf("down once more: %d %s", code, out)
	}
	if code, out, _ := h.run("down", "dev", "--json"); code != 4 || lastError(out).Code != codeNotFound || lastError(out).Next != "burst ls" {
		t.Errorf("down of a name that has gone: %d %s", code, out)
	}
	if code, out, _ := h.run("ls", "--json"); code != 0 || out != "" {
		t.Errorf("ls: %d %s", code, out)
	}
	if code, out, _ := h.run("ls", "--json", "--all"); code != 0 || sessionIn(t, out).Lease != s.Lease {
		t.Errorf("ls --all: %d %s", code, out)
	}
	if left, _ := filepath.Glob(filepath.Join(h.home, ".local/state/burst/waves/*")); len(left) != 0 {
		t.Errorf("a session made a wave: %v", left)
	}
}

func TestLsNeedsNoState(t *testing.T) {
	t.Parallel()
	h := newHost(t)
	os.RemoveAll(filepath.Join(h.home, ".local"))
	if code, out, errs := h.run("ls", "--json"); code != 0 || out != "" || errs != "" {
		t.Errorf("%d %s%s", code, out, errs)
	}
	if _, err := os.Stat(filepath.Join(h.home, ".local")); err == nil {
		t.Error("ls made the state directory")
	}
}

// TestUpRefusesBeforeTheCloud: wrong usage, a cloud without an end, and each way to put a secret into a
// hook cost no request and no lease.
func TestUpRefusesBeforeTheCloud(t *testing.T) {
	t.Parallel()
	h := withAgents(t)
	h.hookFile("good.env", "BURST_HOOK_A=b\n")
	h.hookFile("own.env", "BURST_HOOK_A="+providertest.Key+"\n")
	h.hookFile("note.env", "# "+"ghp_"+strings.Repeat("a1B2", 9)+"\nBURST_HOOK_A=b\n")
	h.hookFile("login.env", "BURST_HOOK_A=sk-ant-"+"oat01-x\n")
	h.hookFile("raw.env", "BURST_HOOK_A=sk-ant-"+"x\n")
	h.hookFile("name.env", "PATH=/tmp\n")
	h.hookFile("big.env", "BURST_HOOK_A="+strings.Repeat("x", maxHookEnv)+"\n")
	h.hookFile("open.env", "BURST_HOOK_A=b\n")
	os.Chmod(h.path("hooks", "open.env"), 0o644)
	os.Symlink("good.env", h.path("hooks", "link.env"))
	os.WriteFile(h.path("outside.env"), []byte("BURST_HOOK_A=b\n"), 0o600)
	half := len(providertest.Key) / 2
	split, _ := json.Marshal("echo " + providertest.Key[:half] + "\x01" + providertest.Key[half:])
	h.hooks(`{
		"good": {"command": "true", "env_file": "hooks/good.env"}, "raw": {"command": "true", "env_file": "hooks/raw.env"}, "rawcmd": {"command": "x sk-ant-` + `x"},
		"own": {"command": "true", "env_file": "hooks/own.env"}, "owncmd": {"command": "echo ` + providertest.Key + `"}, "split": {"command": ` + string(split) + `},
		"note": {"command": "true", "env_file": "hooks/note.env"}, "login": {"command": "true", "env_file": "hooks/login.env"}, "name": {"command": "true", "env_file": "hooks/name.env"},
		"big": {"command": "true", "env_file": "hooks/big.env"}, "open": {"command": "true", "env_file": "hooks/open.env"}, "link": {"command": "true", "env_file": "hooks/link.env"},
		"outside": {"command": "true", "env_file": "outside.env"}, "dots": {"command": "true", "env_file": "hooks/../outside.env"}, "absolute": {"command": "true", "env_file": "` + h.path("hooks", "good.env") + `"},
		"gone": {"command": "true", "env_file": "hooks/gone.env"}, "empty": {}, "null": null, "extra": {"command": "true", "shell": "sh"}, "nul": {"command": "a\u0000b"}, "cut": {"command": "a\ud800b"},
		"long": {"command": "` + strings.Repeat("x", 16<<10+1) + `"}, "zero": {"command": "true", "timeout": "0s"}, "slow": {"command": "true", "timeout": "76s"}
	}`)
	up := func(args ...string) []string { return append([]string{"--profile", "fake"}, args...) }
	hook := func(name string) []string { return up("--hook", name) }
	agent := func(name string) []string { return []string{"--profile", "agent", "--hook", name} }
	for name, args := range map[string][]string{
		"no profile": {}, "two profiles": {"--profile", "fake,agent"}, "an unknown profile": {"--profile", "nope"}, "a word": up("now"), "a command": up("--", "true"),
		"ttl 0": up("--ttl", "0"), "ttl 4m": up("--ttl", "4m"), "ttl 25h": up("--ttl", "25h"), "a negative ttl": up("--ttl=-1h"), "an agent for 13h": {"--profile", "agent", "--ttl", "13h"},
		"an empty name": up("--name", ""), "a capital": up("--name", "Dev"), "a digit first": up("--name", "1dev"), "a long name": up("--name", strings.Repeat("a", 49)), "a lease for a name": up("--name", provider.NewLeaseID()),
		"a key for a name": up("--name", providertest.Key), "a size": up("--size", "xl"), "repo without upload": up("--repo", h.repo), "include without upload": up("--include", "x"),
		"an empty hook": up("--hook", ""), "an unknown hook": hook("nope"), "own": hook("own"), "owncmd": hook("owncmd"), "split": hook("split"), "note": hook("note"), "login": hook("login"), "name": hook("name"),
		"big": hook("big"), "open": hook("open"), "link": hook("link"), "outside": hook("outside"), "dots": hook("dots"), "absolute": hook("absolute"), "gone": hook("gone"), "empty": hook("empty"), "null": hook("null"),
		"extra": hook("extra"), "nul": hook("nul"), "cut": hook("cut"), "long": hook("long"), "zero": hook("zero"), "slow": hook("slow"), "raw for an agent": agent("raw"), "a raw command for an agent": agent("rawcmd"),
	} {
		code, out, errs := h.run(append([]string{"up", "--json"}, args...)...)
		if code != 4 || strings.Count(out, "\n") != 1 || lastError(out).Message == "" || strings.Contains(out+errs, providertest.Key) || strings.Contains(out+errs, "ghp_") {
			t.Errorf("%s: exit %d\n%s%s", name, code, out, errs)
		}
	}
	for name, change := range map[string]func(*provider.Traits){
		"no backstop": func(x *provider.Traits) { x.Backstop = provider.BackstopNone },
		"an idle one": func(x *provider.Traits) { x.Backstop = provider.BackstopIdleOnly },
	} {
		whole := h.fake.T
		change(&h.fake.T)
		if code, out, _ := h.run("up", "--json", "--profile", "fake"); code != 4 {
			t.Errorf("%s: %d %s", name, code, out)
		}
		h.fake.T = whole
	}
	if n := h.cloudCalls() + h.agent.Calls("preflight") + h.agent.Calls("create"); n != 0 || len(h.leases()) != 0 {
		t.Errorf("%d cloud calls, %d leases", n, len(h.leases()))
	}
	raw, _ := os.ReadFile(h.path("config.json"))
	os.WriteFile(h.path("config.json"), []byte(strings.Replace(string(raw), `"hooks":{`, `"hooks":{"good":{"command":"false"},`, 1)), 0o600)
	if code, _, errs := h.run("up", "--profile", "fake", "--hook", "good"); code != 4 || !strings.Contains(errs, "the same name twice") {
		t.Errorf("a hook that comes twice: %d %s", code, errs)
	}
}

func TestUpRunsItsHook(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	bin := providertest.HookTimeoutBin(t)
	guest := providertest.NewShellGuest(t)
	guest.Bin = bin
	h.fake.NewGuest = func(string) providertest.Guest { return guest }
	h.hookFile("dev.env", "BURST_HOOK_WORD=hello\n")
	h.hooks(`{"dev": {"command": "echo loud-words; echo loud-words >&2; printf %s \"$BURST_HOOK_WORD $(cat a.txt)\" > ../said", "env_file": "hooks/dev.env"},
		"bad": {"command": "echo loud-words; exit 7"}, "broken": {"command": 7, "env_file": "hooks/none"}}`)
	code, out, errs := h.run("up", "--profile", "fake", "--hook", "dev", "--upload", "--repo", h.repo)
	said, _ := os.ReadFile(filepath.Join(guest.WorkDir(), "said"))
	if code != 0 || string(said) != "hello one" || strings.Contains(out+errs, "loud-words") || !strings.Contains(errs, "End it with: burst down "+h.leases()[0].ID) {
		t.Errorf("%d %q\n%s%s", code, said, out, errs)
	}
	if left, _ := filepath.Glob(filepath.Join(h.home, ".local/state/burst/waves/*")); len(left) != 0 {
		t.Errorf("the source is still here: %v", left)
	}
	if code, _, errs := h.run("down", "--all"); code != 0 || len(h.fake.IDs()) != 0 {
		t.Fatalf("%d %s", code, errs)
	}
	h.fake.NewGuest = func(string) providertest.Guest {
		g := providertest.NewShellGuest(t)
		g.Bin = bin
		return g
	}
	code, out, errs = h.run("up", "--json", "--profile", "fake", "--hook", "bad")
	if e := lastError(out); code != 1 || sessionIn(t, out).Phase != lease.Deleted || e.Code != codeFailed || !strings.Contains(e.Message, "exit 7") || strings.Contains(out+errs, "loud-words") || len(h.fake.IDs()) != 0 {
		t.Errorf("%d\n%s%s", code, out, errs)
	}
	// No other command looks at a hook, so a mistake in one can't stop the reaper.
	for _, args := range [][]string{{"run", "--repo", h.repo, "--no-patch", "--", "true"}, {"wave", "--repo", h.repo, "--no-patch", "--shards", "1", "--", "true"}, {"reap"}, {"ls"}, {"down", "--all"}} {
		if code, _, errs := h.run(args...); code != 0 {
			t.Errorf("%v: %d %s", args, code, errs)
		}
	}
}

func TestOldCommandsLeaveASessionAlone(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	s := h.up("--name", "dev")
	calls := h.cloudCalls()
	for _, args := range [][]string{{"collect", s.Lease}, {"collect", "--wait", s.Lease}, {"apply", s.Lease}, {"apply", "--check", s.Lease}, {"cancel", s.Lease}} {
		code, out, _ := h.run(append(args, "--json")...)
		if e := lastError(out); code != 4 || e.Code != codeUsage || e.Next != "burst down "+s.Lease || strings.Count(out, "\n") != 1 {
			t.Errorf("%v: %d %s", args, code, out)
		}
	}
	if code, _, errs := h.run("cancel", "--all"); code != 0 || strings.Contains(errs, s.Lease) || h.store().CancelRequested(s.Lease) {
		t.Errorf("cancel --all: %d %s", code, errs)
	}
	if code, out, _ := h.run("cancel", "--json", "--wave", "u"+s.Lease[1:]); code != 4 || lastError(out).Code != codeNotFound {
		t.Errorf("cancel --wave: %d %s", code, out)
	}
	if h.cloudCalls() != calls {
		t.Errorf("%d cloud calls", h.cloudCalls()-calls)
	}
	if code, out, _ := h.run("reap", "--json"); code != 0 || !strings.Contains(out, `"reason":"open_session"`) || len(h.fake.IDs()) != 1 {
		t.Errorf("reap: %d %s", code, out)
	}
}

func TestACancelStopsAStart(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	h.fake.BootPolls = 1 << 20
	h.fake.OnCall = func(op string, _ provider.Ref) {
		if op != "inspect" || h.fake.Calls("inspect") != 2 {
			return
		}
		id := h.leases()[0].ID
		if code, out, _ := h.run("down", id, "--json"); code != 4 || lastError(out).Code != codeBusy || lastError(out).Next != "burst cancel "+id {
			t.Errorf("down while it starts: %d %s", code, out)
		}
		if code, _, errs := h.run("cancel", id); code != 0 || !strings.Contains(errs, "cancel requested") {
			t.Errorf("cancel: %d %s", code, errs)
		}
	}
	if code, out, errs := h.run("up", "--json", "--profile", "fake"); code != 2 || sessionIn(t, out).Phase != lease.Deleted || len(h.fake.IDs()) != 0 {
		t.Errorf("%d %s%s", code, out, errs)
	}
}

// TestALostRecordOfASessionIsADebt: nobody knows of the sandbox then, and it goes on costing money.
func TestALostRecordOfASessionIsADebt(t *testing.T) {
	t.Parallel()
	for _, mode := range [][]string{{"--json"}, nil} {
		h := newHost(t, "fake")
		var errs output
		code := Main(t.Context(), h.env(append([]string{"up", "--profile", "fake"}, mode...), &brokenPipe{0}, &errs))
		if code != engine.ExitDebt || !strings.Contains(errs.String(), "burst ls") || strings.Contains(errs.String(), "burst reap") || len(h.fake.IDs()) != 1 || !h.leases()[0].Managed(time.Now()) {
			t.Errorf("%v: exit %d, left %v\n%s", mode, code, h.fake.IDs(), &errs)
		}
	}
}

func TestDownWithoutItsProfile(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake", "heaven")
	s := h.up()
	h.edit(func(c map[string]any) {
		delete(object(t, c, "profiles"), "fake")
		c["order"] = []string{"heaven"}
	})
	if code, _, _ := h.run("status"); code != 4 {
		t.Errorf("the config is fine for jobs: %d", code)
	}
	if code, out, errs := h.run("ls"); code != 0 || !strings.Contains(out, s.Lease) {
		t.Errorf("ls: %d %s%s", code, out, errs)
	}
	os.Remove(h.path("secrets", "heaven.key")) // the key of another account is no reason to stop
	if code, out, errs := h.run("down", s.Lease, "--json"); code != 0 || len(h.fake.IDs()) != 0 {
		t.Errorf("down: %d %s%s", code, out, errs)
	}
}

func TestDownOfAll(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	if code, out, _ := h.run("down", "--all", "--json"); code != 0 || out != "" {
		t.Errorf("without a session: %d %s", code, out)
	}
	h.run("run", "--repo", h.repo, "--no-patch", "--", "true")
	job := h.leases()[0].ID
	a, b, c := h.up("--name", "a"), h.up("--name", "b"), h.up("--name", "c")
	for _, args := range [][]string{{"down"}, {"down", "a", "b"}, {"down", "a", "--all"}, {"down", ""}, {"down", "--all", "--", "a"}, {"down", a.RemoteID}, {"down", providertest.Key}, {"down", job}, {"down", provider.NewLeaseID()}} {
		if code, out, errs := h.run(append(slices.Clone(args[:1]), append([]string{"--json"}, args[1:]...)...)...); code != 4 || strings.Contains(out+errs, providertest.Key) || len(h.fake.IDs()) != 3 {
			t.Errorf("%q: %d %s", args, code, out)
		}
	}
	h.fake.Edit(b.RemoteID, func(sb *provider.Sandbox) { sb.Owner.Sig = strings.Repeat("x", 43) })
	code, out, _ := h.run("down", "--all", "--json")
	if e := lastError(out); code != 3 || strings.Count(out, `"event":"session"`) != 3 || e.Code != codeDebt || e.Next != "burst down --all" || !strings.Contains(e.Message, b.Lease) || strings.Contains(e.Message, c.Lease) || !slices.Equal(h.fake.IDs(), []string{b.RemoteID}) {
		t.Errorf("%d, left %v\n%s", code, h.fake.IDs(), out)
	}
	calls := h.cloudCalls()
	h.edit(func(x map[string]any) { object(t, x, "accounts", "fake-main")["protected_ids"] = []string{b.RemoteID} })
	if code, out, _ := h.run("down", "b", "--json"); code != 3 || h.cloudCalls() != calls || lastError(out).Next != "burst down "+b.Lease {
		t.Errorf("a protected one: %d, %d cloud calls\n%s", code, h.cloudCalls()-calls, out)
	}
	os.WriteFile(h.store().Path(b.Lease, "lease.json"), []byte("{"), 0o600)
	for _, args := range [][]string{{"down", "--all", "--json"}, {"down", "b", "--json"}, {"down", b.Lease, "--json"}} {
		if code, out, _ := h.run(args...); code != 3 || !strings.Contains(lastError(out).Message, "damaged") {
			t.Errorf("%v with a damaged lease: %d %s", args, code, out)
		}
	}
	if code, out, _ := h.run("ls", "--json"); code != 1 || !strings.Contains(lastError(out).Message, b.Lease) {
		t.Errorf("ls with a damaged lease: %d %s", code, out)
	}
	if code, out, _ := h.run("doctor"); code != 1 || !strings.Contains(out, "fail  leases") {
		t.Errorf("doctor with a damaged lease: %d %s", code, out)
	}
}

func TestTheDoctorKnowsSessions(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	s := h.up()
	if code, out, _ := h.run("doctor"); code != 0 || !strings.Contains(out, "none is overdue") || strings.Contains(out, "sessions:") {
		t.Errorf("an open one: %d\n%s", code, out)
	}
	rewrite := func(change func(*lease.Lease)) {
		t.Helper()
		l, err := h.store().Get(s.Lease)
		if err != nil {
			t.Fatal(err)
		}
		change(&l)
		raw, _ := json.Marshal(l)
		os.WriteFile(h.store().Path(l.ID, "lease.json"), raw, 0o600)
	}
	opened := s.OpenedAt
	rewrite(func(l *lease.Lease) { l.OpenedAt = time.Time{} })
	if code, out, _ := h.run("doctor"); code != 0 || !strings.Contains(out, "warn  sessions: 1 never got ready") {
		t.Errorf("a crashed start: %d\n%s", code, out)
	}
	if _, out, _ := h.run("ls"); !strings.Contains(out, "preparing") {
		t.Errorf("ls: %s", out)
	}
	rewrite(func(l *lease.Lease) {
		l.OpenedAt, l.Created, l.Expires = opened.Add(-2*time.Hour), l.Created.Add(-2*time.Hour), opened.Add(-time.Hour)
	})
	if code, out, _ := h.run("doctor"); code != 1 || !strings.Contains(out, "1 are past their expiry") {
		t.Errorf("an overdue one: %d\n%s", code, out)
	}
	if _, out, _ := h.run("ls"); !strings.Contains(out, "overdue") {
		t.Errorf("ls: %s", out)
	}
	if code, out, _ := h.run("status", "--json"); code != 0 || !strings.Contains(out, `"debt":true`) {
		t.Errorf("status: %d %s", code, out)
	}
}

func TestAJobNextToSessionsHearsWhy(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	h.edit(func(c map[string]any) { object(t, c, "accounts", "fake-main")["max_live"] = 1 })
	s := h.up()
	code, out, errs := h.run("run", "--json", "--repo", h.repo, "--no-patch", "--", "true")
	if code != 2 || !strings.Contains(out, `"next":"burst ls"`) || strings.Contains(out, "burst reap") {
		t.Errorf("run: %d\n%s%s", code, out, errs)
	}
	if code, _, errs := h.run("run", "--repo", h.repo, "--no-patch", "--", "true"); code != 2 || !strings.Contains(errs, "burst ls") || strings.Contains(errs, "burst reap") {
		t.Errorf("run: %d\n%s", code, errs)
	}
	if code, out, _ := h.run("up", "--json", "--profile", "fake"); code != 2 || lastError(out).Next != "burst ls" || strings.Count(out, "\n") != 1 {
		t.Errorf("up: %d %s", code, out)
	}
	if code, _, errs := h.run("down", s.Lease); code != 0 {
		t.Fatalf("%d %s", code, errs)
	}
	if code, _, errs := h.run("run", "--repo", h.repo, "--no-patch", "--", "true"); code != 0 {
		t.Errorf("run with a free slot: %d %s", code, errs)
	}
}

func TestAnInterruptedUpLeavesNothing(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	h.fake.OnCall = func(op string, _ provider.Ref) {
		if op == "exec" {
			stop()
		}
	}
	if code, out, _ := h.runCtx(ctx, nil, "up", "--json", "--profile", "fake"); code != 130 || sessionIn(t, out).Phase != lease.Deleted || len(h.fake.IDs()) != 0 {
		t.Errorf("%d %s", code, out)
	}
	ctx, stop = context.WithCancel(t.Context())
	defer stop()
	h.fake.Fail = refuseDeletes
	if code, out, _ := h.runCtx(ctx, nil, "up", "--json", "--profile", "fake"); code != 3 || !sessionIn(t, out).Debt || lastError(out).Next != "burst reap" {
		t.Errorf("without a deletion: %d %s", code, out)
	}
}

// TestSessionsOnEveryCloud: the simulated clouds name their own cutoff, in their own way.
func TestSessionsOnEveryCloud(t *testing.T) {
	t.Parallel()
	for cloud, ok := range map[string]bool{"heaven": true, "boat": true, "instabox": true, "agent37": false} {
		t.Run(cloud, func(t *testing.T) {
			t.Parallel()
			h := newHost(t, cloud)
			sim := h.clouds[cloud]
			sim.BootPolls, sim.DeletePolls = 1, 1
			code, out, errs := h.run("up", "--json", "--profile", cloud, "--size", "s", "--ttl", "1h")
			if !ok {
				if code != 4 || !strings.Contains(errs, "idle_only") || len(sim.Requests("", "")) != 0 {
					t.Errorf("%d %s%s", code, out, errs)
				}
				return
			}
			if code != 0 || len(sim.Alive()) != 1 {
				t.Fatalf("up: %d %s%s", code, out, errs)
			}
			if code, _, errs := h.run("reap"); code != 0 || !strings.Contains(errs, "open_session") || len(sim.Alive()) != 1 {
				t.Errorf("reap: %d %s", code, errs)
			}
			h.edit(func(c map[string]any) { c["profiles"], c["order"] = map[string]any{}, []string{} })
			if code, out, errs := h.run("down", "--all", "--json"); code != 0 || len(sim.Alive()) != 0 {
				t.Errorf("down: %d %s%s", code, out, errs)
			}
		})
	}
	if code := Main(t.Context(), newHost(t, "fake").env([]string{"up", "-h"}, io.Discard, io.Discard)); code != 0 {
		t.Errorf("help: %d", code)
	}
}

func (h *host) damage(id, text string) {
	h.t.Helper()
	if err := os.WriteFile(h.store().Path(id, "lease.json"), []byte(text), 0o600); err != nil {
		h.t.Fatal(err)
	}
}

// TestADebtBeatsEveryUsageError: the code 4 says that nothing happened, and here a sandbox goes on costing money.
func TestADebtBeatsEveryUsageError(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	h.up("--name", "a")
	broken := h.up("--name", "b")
	os.Remove(h.path("secrets", "reap-k1.key"))
	check := func(name string) {
		t.Helper()
		code, out, errs := h.run("down", "--all", "--json")
		if e := lastError(out); code != 3 || e.Exit != 3 || e.Code != codeDebt || e.Next != "burst down --all" || !strings.Contains(e.Message, "reap-k1.key") || len(h.fake.IDs()) != 2 {
			t.Errorf("%s: %d, left %v\n%s%s", name, code, h.fake.IDs(), out, errs)
		}
		if code, _, _ := h.run("down", "--all"); code != 3 {
			t.Errorf("%s, for people: %d", name, code)
		}
	}
	check("no reap key")
	h.damage(broken.Lease, "{")
	check("no reap key and a damaged lease")
	a := &app{Env: h.env(nil, io.Discard, io.Discard), json: true}
	if code := a.conclude(t.Context(), "down", engine.ExitDebt, badUsage("x")); code != engine.ExitDebt {
		t.Errorf("conclude: %d", code)
	}
	if code := a.conclude(t.Context(), "down", engine.ExitInfra, badUsage("x")); code != engine.ExitUsage {
		t.Errorf("conclude without a debt: %d", code)
	}
}

// TestABrokenHookStopsOnlyItself: no other command may fail for a hook that it never runs, above all no reaper.
func TestABrokenHookStopsOnlyItself(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	if bin := providertest.HookTimeoutBin(t); bin != "" {
		h.fake.NewGuest = func(string) providertest.Guest {
			g := providertest.NewShellGuest(t)
			g.Bin = bin
			return g
		}
	}
	base, err := os.ReadFile(h.path("config.json"))
	if err != nil {
		t.Fatal(err)
	}
	write := func(hooks string) {
		t.Helper()
		text := strings.Replace(string(base), `{`, `{`+hooks+`,`, 1)
		if err := os.WriteFile(h.path("config.json"), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, broken := range []string{`{"command":"true","command":"false"}`, `{"command":"true","Command":"false"}`, `{"command":"true","env":{"a":1,"a":2}}`} {
		for _, key := range []string{"hooks", "Hooks"} {
			write(`"` + key + `":{"ok":{"command":"true"},"broken":` + broken + `}`)
			for _, args := range [][]string{{"reap"}, {"run", "--repo", h.repo, "--no-patch", "--", "true"}, {"up", "--profile", "fake", "--hook", "ok"}, {"down", "--all"}} {
				if code, _, errs := h.run(args...); code != 0 {
					t.Errorf("%s, %v: %d %s", broken, args, code, errs)
				}
			}
			calls := h.cloudCalls()
			if code, out, _ := h.run("up", "--json", "--profile", "fake", "--hook", "broken"); code != 4 || lastError(out).Code != codeConfig || h.cloudCalls() != calls {
				t.Errorf("%s: %d, %d cloud calls\n%s", broken, code, h.cloudCalls()-calls, out)
			}
		}
	}
	for _, hooks := range []string{
		`"hooks":{"ok":{"command":"true"},"ok":{"command":"true"}}`, `"hooks":{"ok":{"command":"true"},"OK":{"command":"true"}}`,
		`"hooks":{},"hooks":{}`, `"hooks":{},"Hooks":{}`, `"hooks":{},"policy":{"require_native_delete":true,"Require_Native_Delete":false}`,
	} {
		write(hooks)
		for _, args := range [][]string{{"reap"}, {"up", "--profile", "fake", "--hook", "ok"}} {
			if code, _, errs := h.run(args...); code != 4 || !strings.Contains(errs, "the same name twice") {
				t.Errorf("%s, %v: %d %s", hooks, args, code, errs)
			}
		}
	}
}

func TestUpTakesOneProfile(t *testing.T) {
	t.Parallel()
	h := withAgents(t)
	for _, tt := range []struct {
		blame string
		args  []string
	}{
		{"--profile has", []string{"--profile", "agent", "--profile=fake"}},
		{"--profile has", []string{"--profile", "fake", "--profile", "fake"}},
		{"--profile has", []string{"--profile=", "--profile", "fake"}},
		{"--profile has", []string{"--profile", "fake", "--name", "a", "-profile", "agent"}},
		{"argument 4 is", []string{"--profile", "fake", "--nope"}},
		{"--ttl has", []string{"--profile", "fake", "--ttl", "soon"}},
		{"--name needs", []string{"--profile", "fake", "--name"}},
	} {
		code, out, _ := h.run(append([]string{"up", "--json"}, tt.args...)...)
		if code != 4 || lastError(out).Code != codeUsage || !strings.Contains(lastError(out).Message, tt.blame) {
			t.Errorf("%v: %d %s", tt.args, code, out)
		}
	}
	if n := h.cloudCalls() + h.agent.Calls("preflight") + h.agent.Calls("create"); n != 0 || len(h.leases()) != 0 {
		t.Errorf("%d cloud calls, %d leases", n, len(h.leases()))
	}
}

func TestUpLooksForItsNameBeforeTheCloud(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	s := h.up("--name", "dev")
	calls := h.cloudCalls()
	code, out, _ := h.run("up", "--json", "--profile", "fake", "--name", "dev")
	if e := lastError(out); code != 4 || e.Code != codeUsage || e.Next != "burst ls" || !strings.Contains(e.Message, s.Lease) || h.cloudCalls() != calls {
		t.Errorf("a name that is taken: %d, %d cloud calls\n%s", code, h.cloudCalls()-calls, out)
	}
	h.damage(s.Lease, "{")
	code, out, _ = h.run("up", "--json", "--profile", "fake", "--name", "other")
	if e := lastError(out); code != 4 || e.Code != codeConfig || e.Next != "burst doctor" || !strings.Contains(e.Message, s.Lease) || h.cloudCalls() != calls {
		t.Errorf("next to a damaged lease: %d, %d cloud calls\n%s", code, h.cloudCalls()-calls, out)
	}
}

// TestLsReadsNoKey: hidden has each key that the process has read.
func TestLsReadsNoKey(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	s := h.up("--name", "dev")
	ls := func(args ...string) (int, string) {
		t.Helper()
		var out, errs output
		a := &app{Env: h.env(append([]string{"ls"}, args...), &out, &errs)}
		code, err := a.ls(t.Context(), args)
		code = a.conclude(t.Context(), "ls", code, err)
		if len(a.hidden) != 0 {
			t.Errorf("ls %v has read %d keys", args, len(a.hidden))
		}
		if all := out.String() + errs.String(); strings.Contains(all, providertest.Key) {
			t.Errorf("ls %v printed a key: %s", args, all)
		}
		return code, out.String() + errs.String()
	}
	if code, text := ls("--bad"); code != 4 || !strings.Contains(text, "argument 1") {
		t.Errorf("%d %s", code, text)
	}
	other := h.up("--name", "other")
	good, _ := os.ReadFile(h.store().Path(s.Lease, "lease.json"))
	for _, text := range []string{
		"{", strings.Replace(string(good), `"ready"`, `"`+providertest.Key+`"`, 1), strings.Replace(string(good), `"created": "`, `"created": "`+providertest.Key, 1),
		strings.Replace(string(good), s.Lease, providertest.Key, 1),
	} {
		h.damage(s.Lease, text)
		h.damage(other.Lease, text)
		for _, args := range [][]string{nil, {"--json"}, {"--all"}} {
			if code, got := ls(args...); code != 1 || !strings.Contains(got, s.Lease) || !strings.Contains(got, other.Lease) || !strings.Contains(got, "damaged") {
				t.Errorf("ls %v: %d %s", args, code, got)
			}
		}
	}
	h.edit(func(c map[string]any) { c[providertest.Key] = 1 })
	if code, text := ls("--json"); code != 4 || !strings.Contains(text, "burst doctor") {
		t.Errorf("a broken config: %d %s", code, text)
	}
	os.Remove(h.path("config.json"))
	if code, text := ls("--json"); code != 4 || !strings.Contains(text, "burst init") {
		t.Errorf("no config: %d %s", code, text)
	}
}

func TestDownOfAnEndedSessionNeedsNoKey(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	s, open := h.up("--name", "dev"), h.up("--name", "open")
	if code, _, errs := h.run("down", "dev"); code != 0 {
		t.Fatal(code, errs)
	}
	calls := h.cloudCalls()
	os.Remove(h.path("secrets", "reap-k1.key"))
	os.Remove(h.path("secrets", "fake.key"))
	code, out, errs := h.run("down", s.Lease, "--json")
	if got := sessionIn(t, out); code != 0 || errs != "" || strings.Count(out, "\n") != 1 || got.Lease != s.Lease || got.Phase != lease.Deleted || got.Debt || h.cloudCalls() != calls {
		t.Errorf("%d, %d cloud calls\n%s%s", code, h.cloudCalls()-calls, out, errs)
	}
	if code, out, errs := h.run("down", s.Lease); code != 0 || !strings.Contains(out, "deleted") {
		t.Errorf("for people: %d %s%s", code, out, errs)
	}
	if code, out, _ := h.run("down", open.Lease, "--json"); code == 0 || len(h.fake.IDs()) != 1 {
		t.Errorf("an open one: %d %s", code, out)
	}
}
