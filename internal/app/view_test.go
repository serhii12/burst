package app

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/engine"
	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

// liveWave is a wave of this process with one running job and one that waits.
func (h *host) liveWave(names ...string) (string, lease.Lease, *fsx.FileLock) {
	h.t.Helper()
	s := h.store()
	id := "w" + provider.NewLeaseID()[1:]
	lock, err := s.NewWave(h.t.Context(), id)
	if err != nil {
		h.t.Fatal(err)
	}
	r := lease.Roster{Wave: id, Parallel: 1, Profiles: []string{"fake"}}
	for i, name := range names {
		r.Jobs = append(r.Jobs, lease.Job{Index: i, Name: name})
	}
	if err := s.PostJobs(r); err != nil {
		h.t.Fatal(err)
	}
	l := lease.Lease{ID: provider.NewLeaseID(), Wave: id, Name: names[0], Index: new(0), Pool: "p0123456789abcdef", Account: provider.AccountKey{Provider: "fake", AccountID: "a"}, Profile: "fake", Expires: time.Now().Add(time.Hour).UTC().Round(0)}
	held, denied, err := s.Reserve(h.t.Context(), l, lease.Limits{})
	if err != nil || denied != nil {
		h.t.Fatal(denied, err)
	}
	for _, ev := range []lease.Event{lease.CreateBegins{Attempt: 1}, lease.RemoteNamed{ID: "vm"}, lease.BootEnds{WorkDir: "/w"}, lease.JobBegins{Until: l.Expires}} {
		if err := held.Apply(ev); err != nil {
			h.t.Fatal(err)
		}
	}
	h.t.Cleanup(func() { held.Release(context.Background()); lock.Unlock() })
	return id, held.Lease(), lock
}

func TestWatchAWaveToItsEnd(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	if code, _, errs := h.run("watch"); code != 4 || !strings.Contains(errs, "no wave") && !strings.Contains(errs, "no job") {
		t.Errorf("before the first wave: %d %s", code, errs)
	}
	if code, _, errs := h.run("wave", "--repo", h.repo, "--shards", "3", "--parallel", "1", "--no-patch", "--", "echo", "hi"); code != 0 {
		t.Fatalf("%d %s", code, errs)
	}
	state := filepath.Join(h.home, ".local/state/burst")
	before, calls := tree(t, state), h.fake.Calls("")
	code, out, errs := h.run("watch")
	if code != 0 || errs != "" || strings.Contains(out, "\x1b") || strings.Count(out, "shard-") != 6 || !strings.HasSuffix(out, "3 jobs: 3 ok\n") {
		t.Errorf("%d %s\n%s", code, out, errs)
	}
	id := h.leases()[0].Wave
	if code, again, _ := h.run("watch", id, "--plain", "--interval", "200ms"); code != 0 || !strings.Contains(again, "wave "+id+" on fake") {
		t.Errorf("by its ID: %d %s", code, again)
	}
	if tree(t, state) != before || h.fake.Calls("") != calls {
		t.Error("watch changed the state or called the cloud")
	}
}

func TestWatchFollowsALiveWave(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	id, l, lock := h.liveWave("one", "two")
	state := filepath.Join(h.home, ".local/state/burst")
	before := tree(t, state)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	code, out, _ := h.runCtx(ctx, nil, "watch", "--interval", "200ms")
	if code != 130 || strings.Count(out, "\n") != 2 || !strings.Contains(out, "2 jobs: 1 queued, 1 running") || !strings.Contains(out, " one running\n") {
		t.Errorf("an interrupt: %d %q", code, out)
	}
	if tree(t, state) != before {
		t.Error("watch changed the state")
	}
	seen := &snitch{word: "one running", stop: func() { lock.Unlock() }}
	errs := &output{}
	if code = Main(t.Context(), h.env([]string{"watch", id, "--interval", "200ms"}, seen, errs)); code != 1 || !strings.Contains(seen.String(), "one running -> stalled") || !strings.Contains(seen.String(), "two queued -> unplaced") || !strings.Contains(errs.String(), "burst collect") {
		t.Errorf("a wave whose process died: %d %s%s", code, seen, errs)
	}
	gone := &snitch{word: l.Name, stop: func() { os.RemoveAll(h.store().WaveDir(id)) }}
	other, _, _ := h.liveWave("x")
	h.store().Disk().RemoveAll(h.store().WaveDir(other))
	id, _, _ = h.liveWave("one")
	if code = Main(t.Context(), h.env([]string{"watch", id, "--interval", "200ms"}, gone, errs)); code != 1 || !strings.Contains(errs.String(), "was removed") {
		t.Errorf("a wave that vanished: %d %s", code, errs)
	}
}

func TestTheScreenIsGivenBack(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	id, _, _ := h.liveWave("one")
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	out := &output{}
	a := &app{Env: h.env(nil, out, io.Discard), stdout: newOutlet(out, ctx.Done(), nil)}
	a.Stdout, a.config = a.stdout, h.path("config.json")
	r, wave, err := a.viewer(ctx, waveFlag{id, true})
	if err != nil {
		t.Fatal(err)
	}
	if code, err := a.follow(ctx, r, wave, true, 200*time.Millisecond); code != 130 || err != nil {
		t.Errorf("%d %v", code, err)
	}
	if text := out.String(); !strings.HasPrefix(text, "\x1b[?1049h") || !strings.HasSuffix(text, "\x1b[?25h\x1b[?7h\x1b[?1049l") || strings.Contains(text, "\n") || strings.Count(text, "TASK") < 2 {
		t.Errorf("%q", text)
	}
	null, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer null.Close()
	file, err := os.Create(filepath.Join(h.home, "out"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	a.getenv = func(string) string { return "xterm" }
	for name, to := range map[string]io.Writer{"/dev/null": null, "a file": file, "a buffer": out} {
		a.stdout = newOutlet(to, nil, nil)
		if a.onTerminal(t.Context()) {
			t.Errorf("%s passes for a terminal", name)
		}
	}
}

func TestViewersChooseOneWave(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	one, _, _ := h.liveWave("a")
	two, _, lock := h.liveWave("b")
	code, _, errs := h.run("watch")
	if code != 4 || !strings.Contains(errs, "2 waves are running") || !strings.Contains(errs, one) || !strings.Contains(errs, two) {
		t.Errorf("two live waves: %d %s", code, errs)
	}
	lock.Unlock()
	if got, err := chosenWave(t.Context(), h.store(), ""); err != nil || got != one {
		t.Errorf("chose %s (%v), want the live one %s", got, err, one)
	}
	for _, args := range [][]string{{"watch", "w1"}, {"watch", "../x"}, {"ui", "--wave", "w" + provider.NewLeaseID()[1:]}, {"watch", providertest.Key}} {
		if code, out, errs := h.run(args...); code != 4 || out != "" || strings.Contains(errs, providertest.Key) {
			t.Errorf("%v: %d %s%s", args[0], code, out, errs)
		}
	}
}

func TestViewersRefuseWrongUse(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	id, _, _ := h.liveWave("a")
	for _, args := range [][]string{{"watch", "--json"}, {"watch", id, "--json"}, {"watch", "--wave", id, "--json"}, {"ui", "--json"}, {"ui", "--wave=", "--json"}, {"watch", "--wave=", "--json"}, {"ui", "--wave", id, "--json"}} {
		code, out, _ := h.run(args...)
		next := "burst status --json"
		if strings.Contains(strings.Join(args, " "), id) {
			next = "burst status --wave " + id + " --json"
		}
		if e := lastError(out); code != 4 || strings.Count(out, "\n") != 1 || e.Code != codeUsage || e.Next != next {
			t.Errorf("%v: %d %s", args, code, out)
		}
	}
	for _, args := range [][]string{{"watch", id, id}, {"watch", "--interval", "1ms"}, {"watch", "--interval", "2h"}, {"watch", "--", "x"}, {"ui", "x"}, {"ui", "--", "x"}, {"ui", "--nope"}} {
		if code, out, errs := h.run(args...); code != 4 || out != "" || errs == "" {
			t.Errorf("%v: %d %s%s", args, code, out, errs)
		}
	}
	for _, addr := range []string{"0.0.0.0:0", "[::]:0", "192.168.1.5:0", "10.0.0.1:80", "localhost:0", "example.com:0", "[fe80::1%en0]:0", "[::1%lo0]:0", "[::ffff:127.0.0.1]:0", "127.0.0.2:0", "127.1:0", "127.0.0.1:00", "127.0.0.1", "127.0.0.1:", ":0", ":8080", "", "127.0.0.1:99999", "127.0.0.1:-1", "2130706433:0", "http://127.0.0.1:0", providertest.Key} {
		if code, out, errs := h.run("ui", "--addr", addr); code != 4 || out != "" || !strings.Contains(errs, "nobody else") || strings.Contains(errs, providertest.Key) {
			t.Errorf("--addr %q: %d %s%s", addr, code, out, errs)
		}
		if _, ok := ownAddress(addr); ok {
			t.Errorf("%q passes", addr)
		}
	}
	for _, addr := range []string{"127.0.0.1:0", "127.0.0.1:65535", "[::1]:0"} {
		if _, ok := ownAddress(addr); !ok {
			t.Errorf("%q is refused", addr)
		}
	}
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	if code, out, errs := h.run("ui", "--addr", taken.Addr().String()); code != 2 || out != "" || errs == "" {
		t.Errorf("a port in use: %d %s%s", code, out, errs)
	}
}

func TestWatchTakesTheWaveAsAFlag(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	if code, _, errs := h.run("wave", "--repo", h.repo, "--shards", "1", "--no-patch", "--", "echo", "hi"); code != 0 {
		t.Fatalf("%d %s", code, errs)
	}
	id := h.leases()[0].Wave
	if code, out, errs := h.run("watch", "--wave", id); code != 0 || !strings.Contains(out, "wave "+id) {
		t.Errorf("%d %s%s", code, out, errs)
	}
	for _, args := range [][]string{{"watch", id, "--wave", id}, {"watch", "--wave=", id}} {
		if code, out, errs := h.run(args...); code != 4 || out != "" || !strings.Contains(errs, "name the wave once") {
			t.Errorf("%v: %d %s%s", args, code, out, errs)
		}
	}
}

func TestAnEmptyWaveIsNotTheNewestOne(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	h.liveWave("a")
	tries := func(args ...string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		if code, out, errs := h.runCtx(ctx, nil, args...); code != 4 || out != "" || !strings.Contains(errs, "no wave ID") {
			t.Errorf("%q: %d %s%s", args, code, out, errs)
		}
	}
	all := [][]string{{"ui", "--wave="}, {"ui", "--wave", ""}, {"ui", "--wave", "w1"}, {"watch", "--wave="}, {"watch", "--wave", "../x"}, {"watch", ""}}
	for _, args := range all {
		tries(args...)
	}
	// A config that nobody can read proves that the ID is checked before the config and the state.
	os.WriteFile(h.path("config.json"), []byte("{"), 0o600)
	for _, args := range all {
		tries(args...)
	}
}

func TestTheWaveIsNamedOnlyOnce(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	id, _, _ := h.liveWave("a")
	other := "w" + provider.NewLeaseID()[1:]
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	tries := func(want string, args ...string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		if code, out, errs := h.runCtx(ctx, nil, args...); code != 4 || out != "" || !strings.Contains(errs, want) {
			t.Errorf("%q: %d %s%s", args, code, out, errs)
		}
	}
	all := func() {
		t.Helper()
		for _, cmd := range [][]string{{"watch"}, {"ui"}, {"ui", "--addr", taken.Addr().String()}} { // a bind to the taken port ends with 2
			tries("--wave has a bad value", append(cmd, "--wave", other, "--wave", id)...)
			tries("--wave has a bad value", append(cmd, "--wave=", "--wave", id)...)
			tries("--wave has a bad value", append(cmd, "--wave", id, "--wave=")...)
		}
		tries("a flag is wrong", "watch", "--wave", id, "x", "--wave", id)
		tries("argument 3 is no flag", "watch", "--wave", id, "--nope")
		tries("--interval has a bad value", "watch", "--wave", id, "--interval", "x")
	}
	all()
	os.WriteFile(h.path("config.json"), []byte("{"), 0o600)
	all()
}

func TestWatchReadsALargeWaveBeforeItJudges(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	const many = 300
	_, l, lock := h.liveWave(make([]string, many)...)
	l.Phase, l.Cleanup, l.Evidence, l.Outcome = lease.Deleted, lease.CleanupConfirmed, lease.EvidenceProvider, lease.OutcomeOK
	for i := range many {
		if l.Index = &i; i > 0 {
			l.ID = provider.NewLeaseID()
		}
		raw, err := json.Marshal(l)
		if err != nil {
			t.Fatal(err)
		}
		os.MkdirAll(h.store().Path(l.ID), 0o700)
		if err := os.WriteFile(h.store().Path(l.ID, "lease.json"), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	lock.Unlock()
	if code, out, errs := h.run("watch"); code != 0 || strings.Contains(out, "unplaced") || strings.Contains(out, "not read yet") || !strings.HasSuffix(out, "300 jobs: 300 ok\n") {
		t.Errorf("%d %.300s%s", code, out, errs)
	}
}

func TestViewersObeyTheHostPolicy(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	h.liveWave("a")
	state := filepath.Join(h.home, ".local/state/burst")
	h.policy = filepath.Join(h.home, "policy.json")
	for name, text := range map[string]string{
		"a broken policy": "{", "this user": fmt.Sprintf(`{"forbid_users":["%d"]}`, os.Geteuid()),
		"the state": fmt.Sprintf(`{"forbid_roots":[%q]}`, state), "the config": fmt.Sprintf(`{"forbid_roots":[%q]}`, h.path()),
	} {
		os.WriteFile(h.policy, []byte(text), 0o644)
		for _, cmd := range []string{"watch", "ui"} {
			if code, out, errs := h.run(cmd); code != 4 || out != "" || !strings.Contains(errs, "host policy") {
				t.Errorf("%s with %s forbidden: %d %s%s", cmd, name, code, out, errs)
			}
		}
	}
}

func TestUIShowsNoSecret(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	reap, err := os.ReadFile(h.path("secrets", "reap-k1.key"))
	if err != nil {
		t.Fatal(err)
	}
	pool := strings.Repeat("aB3dE6gH", 6)
	planted := []string{providertest.Key, strings.TrimSpace(string(reap)), "sk-ant-api03-" + pool, "ghp_" + pool, "MIIEvQIBADANBgkq" + pool, "\x1b", "\u202e"}
	split := providertest.Key[:4] + "\x1b" + providertest.Key[4:]
	id, l, lock := h.liveWave("job "+providertest.Key, "next ghp_"+pool, "esc\x1b]52;c;aGk=\x07\u202e")
	log := "fine\n" + strings.Join(planted[:4], " tail-of-line\nx ") + " tail-of-line\n" + split + "\n-----BEGIN PRIVATE KEY-----\n" + planted[4] + "\n-----END PRIVATE KEY-----\nafter \x1b]52;c;aGk=\x07\u202e\n"
	// One of them lies across the border between two chunks.
	fill := strings.Repeat("0123456789abcde\n", 4095)
	log += fill + "y " + planted[2] + "\nlast\n"
	if err := os.WriteFile(h.store().Path(l.ID, "out.log"), []byte(log), 0o600); err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(h.home, ".local/state/burst")
	before, calls := tree(t, state), h.fake.Calls("")

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	out, errs, ended := &output{}, &output{}, make(chan int, 1)
	go func() { ended <- Main(ctx, h.env([]string{"ui", "--wave", id}, out, errs)) }()
	for deadline := time.Now().Add(10 * time.Second); !strings.Contains(out.String(), "\n"); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("no address: %s", errs)
		}
	}
	link := regexp.MustCompile(`^http://(127\.0\.0\.1:\d+)/#([A-Za-z0-9_-]{43})\n$`).FindStringSubmatch(out.String())
	if link == nil {
		t.Fatalf("stdout: %q", out)
	}
	client := &http.Client{Transport: &http.Transport{}}
	defer client.CloseIdleConnections()
	var all strings.Builder
	get := func(path string) []byte {
		t.Helper()
		r, err := http.NewRequestWithContext(t.Context(), "GET", "http://"+link[1]+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Authorization", "Bearer "+link[2])
		res, err := client.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		raw, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != 200 {
			t.Fatalf("%s: %d %v", path, res.StatusCode, err)
		}
		var decoded json.RawMessage
		if strings.HasPrefix(path, "/api/") && json.Unmarshal(raw, &decoded) != nil {
			t.Fatalf("%s: %q", path, raw)
		}
		all.Write(raw)
		return raw
	}
	for _, path := range []string{"/", "/app.js", "/app.css", "/api/snapshot", "/api/log?lease=" + l.ID} {
		get(path)
	}
	text := ""
	for from := int64(0); from < int64(len(log)); {
		var c struct {
			Next int64
			Text string
		}
		if err := json.Unmarshal(get(fmt.Sprintf("/api/log?lease=%s&from=%d", l.ID, from)), &c); err != nil || c.Next <= from {
			t.Fatalf("stuck at %d: %v", from, err)
		}
		from, text = c.Next, text+c.Text
	}
	if !strings.HasPrefix(text, "fine\n") || !strings.HasSuffix(text, "\nlast\n") || strings.Count(text, "[redacted") < 7 || !strings.Contains(text, "\nafter ]52;c;aGk=\n") {
		t.Errorf("too much is hidden: %.900s", text)
	}
	if tree(t, state) != before || h.fake.Calls("") != calls {
		t.Error("ui changed the state or called the cloud")
	}
	head, _, _ := strings.Cut(log, fill)
	if err := os.WriteFile(h.store().Path(l.ID, "out.log"), []byte(head), 0o600); err != nil {
		t.Fatal(err)
	}
	for i := range len(head) { // as somebody who wants to cut a key in two
		get(fmt.Sprintf("/api/log?lease=%s&from=%d", l.ID, i))
	}
	all.WriteString(text)
	for _, word := range append(planted, `\u001b`, pool[:20]) {
		if strings.Contains(all.String(), word) {
			t.Errorf("the page shows %q", word)
		}
	}
	watched, stop := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer stop()
	_, plain, _ := h.runCtx(watched, nil, "watch", id)
	for _, word := range append(planted, pool[:20]) {
		if strings.Contains(plain, word) {
			t.Errorf("watch shows %q in %q", word, plain)
		}
	}
	cancel()
	select {
	case code := <-ended:
		if code != engine.ExitInterrupted || strings.Count(out.String(), "\n") != 1 || strings.Contains(errs.String(), link[2]) {
			t.Errorf("%d %s%s", code, out, errs)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ui goes on after the signal")
	}
	// Check the authenticated endpoint rather than raw Dial, so a parallel test reusing the freed ephemeral port cannot false-fail.
	probe, _ := http.NewRequestWithContext(t.Context(), "GET", "http://"+link[1]+"/api/snapshot", nil)
	probe.Header.Set("Authorization", "Bearer "+link[2])
	after := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	if res, err := after.Do(probe); err == nil {
		raw, _ := io.ReadAll(res.Body)
		res.Body.Close()
		if res.StatusCode == 200 && strings.Contains(string(raw), id) {
			t.Error("the ui still answers after shutdown")
		}
	}
	lock.Unlock()
}

func TestInterruptNotice(t *testing.T) {
	const deletes = "sandboxes are being deleted"
	for args, want := range map[string]string{
		"watch": "the wave goes on", "ui --wave x": "the wave goes on", "status": "stopping", "doctor": "stopping", "print cron": "stopping", "version": "stopping", "ls": "stopping", "ls --all": "stopping",
		"": deletes, "run": deletes, "wave --jobs watch": deletes, "collect x": deletes, "reap": deletes, "up --profile ls": deletes, "down --all": deletes, "--json watch": deletes, "frobnicate": deletes,
	} {
		got := InterruptNotice(strings.Fields(args))
		if !strings.Contains(got, want) || want != deletes && strings.Contains(got, "sandbox") || !strings.HasPrefix(got, "burst: ") || strings.Count(got, "\n") != 1 || !strings.HasSuffix(got, "\n") {
			t.Errorf("%q: %q", args, got)
		}
	}
}

func TestScrub(t *testing.T) {
	a := &app{}
	a.remember([]fsx.Secret{fsx.NewSecret("own-key-of-this-host")})
	token := "sk-ant-api03-" + strings.Repeat("aB3dE6gH", 6)
	block := "-----BEGIN RSA PRIVATE KEY-----\nbody\n-----END RSA PRIVATE KEY-----"
	for text, want := range map[string]string{
		"a\tb\n": "a\tb\n", "\x1b[31mred\x1b[0m": "[31mred[0m", "x own-key-of-this-host y": "x [redacted] y",
		"a\nx " + token + " y\nb\n":     "a\n[redacted: anthropic_key]\nb\n",
		"sk-\x1bant-" + token[7:]:       "[redacted: anthropic_key]",
		"own-key-\x1bof-this-host\nz":   "[redacted]\nz",
		"a\n" + block + "\nb":           "a\n[redacted: private_key]\n[redacted: private_key]\n[redacted: private_key]\nb",
		"-----BEGIN PRIVATE KEY-----\n": "[redacted: private_key]\n",
	} {
		if got := a.scrub(text); got != want {
			t.Errorf("%q gave %q, want %q", text, got, want)
		}
	}
}
