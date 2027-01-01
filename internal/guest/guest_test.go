package guest

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func TestMain(m *testing.M) { providertest.Main(m) }

func shells() map[string][]string {
	all := map[string][]string{"bash": {"bash", "--noprofile", "--norc", "-c"}, "sh": {"sh", "-c"}}
	if _, err := exec.LookPath("dash"); err == nil {
		all["dash"] = []string{"dash", "-c"} // sh on Debian and Ubuntu
	}
	return all
}

// rig is a guest with an unpacked repo.
type rig struct {
	*Guest
	vm    *providertest.ShellGuest
	probe ProbeResult
	base  string
}

func execOn(vm *providertest.ShellGuest) ExecFunc {
	n := 0
	return func(ctx context.Context, script string, limit time.Duration) (provider.ExecResult, error) {
		n++
		return vm.Exec(ctx, provider.Command{CallID: fmt.Sprintf("l-%d", n), Script: script, Timeout: limit})
	}
}

func (r *rig) put(t *testing.T, name string, data []byte) {
	t.Helper()
	if err := r.vm.Put(filepath.Join(r.WorkDir(), name), bytes.NewReader(data), int64(len(data))); err != nil {
		t.Fatal(err)
	}
}

func (r *rig) read(name string) string {
	b, _ := os.ReadFile(filepath.Join(r.WorkDir(), name))
	return string(b)
}

func git(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=/dev/null", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1"}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func setup(t *testing.T, shell []string, format string, files map[string]string) *rig {
	t.Helper()
	vm := providertest.NewShellGuest(t)
	vm.Shell = shell
	g := New(execOn(vm), "", "")
	p, err := g.Probe(t.Context(), ProbeOptions{Tools: []string{"cat"}})
	if err != nil {
		t.Fatal(err)
	}
	return setupOn(t, vm, g, p, format, files)
}

func setupOn(t *testing.T, vm *providertest.ShellGuest, g *Guest, probe ProbeResult, format string, files map[string]string) *rig {
	t.Helper()
	dir := t.TempDir()
	git(t, dir, "init", "-q", "--object-format="+format)
	var tgz bytes.Buffer
	zw := gzip.NewWriter(&tgz)
	tw := tar.NewWriter(zw)
	for _, name := range slices.Sorted(func(yield func(string) bool) {
		for k := range files {
			if !yield(k) {
				return
			}
		}
	}) {
		mode := int64(0o644)
		if strings.HasSuffix(name, ".sh") {
			mode = 0o755
		}
		p := filepath.Join(dir, name)
		os.MkdirAll(filepath.Dir(p), 0o755)
		os.WriteFile(p, []byte(files[name]), os.FileMode(mode))
		tw.WriteHeader(&tar.Header{Name: name, Mode: mode, Size: int64(len(files[name])), Typeflag: tar.TypeReg, Format: tar.FormatPAX})
		tw.Write([]byte(files[name]))
	}
	tw.Close()
	zw.Close()
	git(t, dir, "add", "-A", "-f")
	r := &rig{vm: vm, Guest: g, probe: probe, base: git(t, dir, "write-tree")}
	r.put(t, SourceFile, tgz.Bytes())
	sum := sha256.Sum256(tgz.Bytes())
	for range 2 { // a repeated call must succeed too
		if err := r.Unpack(t.Context(), hex.EncodeToString(sum[:]), r.base, format); err != nil {
			t.Fatal(err)
		}
	}
	return r
}

func (r *rig) start(t *testing.T, j Job, hasTimeout bool) {
	t.Helper()
	if j.Timeout == 0 {
		j.Timeout = 30 * time.Second
	}
	if j.MaxLog == 0 {
		j.MaxLog = 1 << 20
	}
	f, err := r.JobFiles(j, hasTimeout)
	if err != nil {
		t.Fatal(err)
	}
	r.put(t, ScriptFile, f.Script)
	if f.Env != nil {
		r.put(t, EnvFile, f.Env)
	}
	if err := r.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func (r *rig) wait(t *testing.T) (int, string) {
	t.Helper()
	var log bytes.Buffer
	for deadline := time.Now().Add(40 * time.Second); time.Now().Before(deadline); {
		p, err := r.Poll(t.Context(), int64(log.Len()))
		if err != nil {
			t.Fatal(err)
		}
		if p.Lost {
			t.Fatal("job lost")
		}
		log.Write(p.Output)
		if p.Done && int64(log.Len()) == p.Size {
			return p.Exit, log.String()
		}
		if len(p.Output) < PollChunk {
			time.Sleep(50 * time.Millisecond)
		}
	}
	t.Fatal("job did not end")
	return 0, ""
}

func TestJobRoundTrip(t *testing.T) {
	for name, shell := range shells() {
		for _, format := range []string{"sha1", "sha256"} {
			t.Run(name+"/"+format, func(t *testing.T) {
				t.Parallel()
				r := setup(t, shell, format, map[string]string{"a.txt": "one\n", "run.sh": "#!/bin/sh\necho hi\n", "ünï/ a b.txt": "x\r\n", ".gitignore": "ignored\n"})
				r.start(t, Job{
					Setup: "echo setup; echo made > made.txt",
					Argv:  []string{"bash", "-c", `printf '%s|' "$@"; echo; echo "$TOKEN"; echo two >> a.txt; echo x > ignored; pwd; ./run.sh`, "arg0", "a b", "", "$HOME `id`", "it's\nnew"},
					Env:   []EnvVar{{"TOKEN", `it's "$HOME"`}},
				}, r.probe.HasTimeout)
				code, log := r.wait(t)
				want := "setup\na b||$HOME `id`|it's\nnew|\nit's \"$HOME\"\n" + r.WorkDir() + "/src\nhi\n"
				if code != 0 || log != want {
					t.Fatalf("exit %d log %q\nwant %q", code, log, want)
				}
				ex, err := r.Export(t.Context(), ExportOptions{BaseTree: r.base, Patch: true, MaxPatch: 1 << 20, MaxReport: 1 << 20, Reports: []string{"made.txt", "none.xml"}})
				if err != nil {
					t.Fatal(err)
				}
				patch := r.read(PatchFile)
				sum := sha256.Sum256([]byte(patch))
				if hex.EncodeToString(sum[:]) != ex.SHA256 || int64(len(patch)) != ex.PatchBytes || ex.Overflow {
					t.Errorf("export %+v for %d bytes", ex, len(patch))
				}
				if !strings.Contains(patch, "+two\n") || !strings.Contains(patch, "b/made.txt") || strings.Contains(patch, "ignored") {
					t.Errorf("patch:\n%s", patch)
				}
				if ex.ReportSize == 0 || !slices.Equal(ex.Skipped, []string{"missing:none.xml"}) {
					t.Errorf("report %d skipped %q", ex.ReportSize, ex.Skipped)
				}
			})
		}
	}
}

func TestStartRunsOnceAndClosesDescriptors(t *testing.T) {
	for name, shell := range shells() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := setup(t, shell, "sha1", map[string]string{"a": "a"})
			r.start(t, Job{Command: `echo run >> "$TMPDIR/../count"; for f in /dev/fd/*; do [ "${f##*/}" -lt 10 ] && [ "${f##*/}" -gt 3 ] && echo "open $f"; done; until [ -f "$TMPDIR/../go" ]; do sleep 0.05; done; echo done`}, r.probe.HasTimeout)
			// The job waits for a file that isn't there yet, so the exec call can't have waited for the job.
			if exit := r.read("exit"); exit != "" {
				t.Fatalf("the job ended before it was let go: exit %s", exit)
			}
			for range 3 {
				if err := r.Start(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			r.put(t, "go", nil)
			code, log := r.wait(t)
			if code != 0 || log != "done\n" || r.read("count") != "run\n" {
				t.Fatalf("exit %d log %q count %q", code, log, r.read("count"))
			}
		})
	}
}

func TestExitCodesAndTimeout(t *testing.T) {
	tests := []struct {
		name string
		job  Job
		code int
		log  string
	}{
		{"exit 7", Job{Command: "echo x; exit 7"}, 7, "x\n"},
		{"setup fails", Job{Setup: "echo no; exit 3", Command: "echo never"}, 3, "no\n"},
		{"not found", Job{Argv: []string{"/no/such/program"}}, 127, ""},
		{"timeout", Job{Command: "echo a; sleep 30 & sleep 30", Timeout: time.Second}, 124, "a\n"},
		{"daemon holds the log", Job{Command: "sleep 30 & echo b"}, 0, "b\n"},
		{"killed child", Job{Command: "kill -KILL $$"}, 137, ""},
	}
	for _, tt := range tests {
		for _, has := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/timeout=%v", tt.name, has), func(t *testing.T) {
				t.Parallel()
				r := setup(t, nil, "sha1", map[string]string{"a": "a"})
				if has && !r.probe.HasTimeout {
					t.Skip("no timeout program")
				}
				began := time.Now()
				r.start(t, tt.job, has)
				code, log := r.wait(t)
				if code != tt.code || !strings.HasPrefix(log, tt.log) || time.Since(began) > 20*time.Second {
					t.Fatalf("exit %d log %q after %s", code, log, time.Since(began))
				}
			})
		}
	}
}

// TestLogLimitIsExact covers a job that prints just its limit, one byte more, and
// far more, with a limit that is and one that isn't a multiple of 1 KiB.
func TestLogLimitIsExact(t *testing.T) {
	for _, limit := range []int64{1, 1024, 5000, 600000} {
		for _, extra := range []int64{-1, 0, 1, 2000000} {
			if limit+extra <= 0 {
				continue
			}
			t.Run(fmt.Sprintf("%d%+d", limit, extra), func(t *testing.T) {
				t.Parallel()
				r := setup(t, nil, "sha1", map[string]string{"a": "a"})
				r.start(t, Job{Command: fmt.Sprintf("head -c %d /dev/zero | tr '\\0' x; echo ${PIPESTATUS[*]} > ../code; sleep 0.3", limit+extra), MaxLog: limit}, r.probe.HasTimeout)
				code, log := r.wait(t)
				if want := min(limit, limit+extra); code != 0 || int64(len(log)) != want || strings.Trim(log, "x") != "" || r.read("code") != "0 0\n" {
					t.Fatalf("exit %d, %d bytes, want %d, job saw %q", code, len(log), want, r.read("code"))
				}
				p, err := r.Poll(t.Context(), 0)
				if err != nil || p.Dropped != max(extra, 0) || p.Size > limit {
					t.Errorf("dropped %d of %d extra bytes, size %d (%v)", p.Dropped, extra, p.Size, err)
				}
			})
		}
	}
}

// TestOverflowShowsWhileTheJobRuns polls a job that keeps running. The visible
// log must only grow, and the overflow must not wait for the end.
func TestOverflowShowsWhileTheJobRuns(t *testing.T) {
	for _, extra := range []int{0, 1} {
		t.Run(fmt.Sprint(extra), func(t *testing.T) {
			t.Parallel()
			r := setup(t, nil, "sha1", map[string]string{"a": "a"})
			r.start(t, Job{Command: fmt.Sprintf("head -c %d /dev/zero | tr '\\0' x; sleep 60", 2048+extra), MaxLog: 2048}, r.probe.HasTimeout)
			defer r.Stop(context.WithoutCancel(t.Context()))
			full, last := 0, int64(0)
			for deadline := time.Now().Add(15 * time.Second); full < 5 && time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
				p, err := r.Poll(t.Context(), 0)
				if err != nil || p.Done || p.Size < last || p.Size > 2048 {
					t.Fatalf("%+v %v after size %d", p, err, last)
				}
				if last = p.Size; p.Size == 2048 {
					full++
				}
				if extra == 0 && p.Dropped != 0 || extra == 1 && full == 5 && p.Dropped != 1 {
					t.Fatalf("dropped %d", p.Dropped)
				}
			}
			if full < 5 {
				t.Fatal("the log never got full")
			}
		})
	}
}

func TestStartNeedsALivingWrapper(t *testing.T) {
	// quick makes the wait for the wrapper three looks long.
	quick := func(vm *providertest.ShellGuest) ExecFunc {
		run := execOn(vm)
		return func(ctx context.Context, script string, limit time.Duration) (provider.ExecResult, error) {
			return run(ctx, strings.Replace(script, "ACK='100'", "ACK='3'", 1), limit)
		}
	}
	job := Job{Command: "echo ran", Timeout: 30 * time.Second, MaxLog: 1 << 10}
	fresh := func(t *testing.T) *rig {
		t.Helper()
		r := setup(t, nil, "sha1", map[string]string{"a": "a"})
		f, err := r.JobFiles(job, r.probe.HasTimeout)
		if err != nil {
			t.Fatal(err)
		}
		r.put(t, ScriptFile, f.Script)
		r.Guest = New(quick(r.vm), r.WorkDir(), "")
		return r
	}
	refused := func(t *testing.T, r *rig, want string) {
		t.Helper()
		if err := r.Start(t.Context()); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("err = %v, want %s", err, want)
		}
	}
	t.Run("lock without a wrapper", func(t *testing.T) {
		r := fresh(t)
		os.Mkdir(filepath.Join(r.WorkDir(), "started.lock"), 0o700)
		refused(t, r, "the_job_wrapper_never_started")
		refused(t, r, "the_job_wrapper_never_started")
	})
	t.Run("wrapper dies at once", func(t *testing.T) {
		r := fresh(t)
		r.put(t, ScriptFile, []byte("exit 1\n"))
		refused(t, r, "the_job_wrapper_never_started")
	})
	t.Run("setup fails, then works", func(t *testing.T) {
		r := fresh(t)
		os.Remove(filepath.Join(r.WorkDir(), "tmp"))
		r.put(t, "tmp", nil) // a file where the directory must go
		refused(t, r, "setup_failed")
		os.Remove(filepath.Join(r.WorkDir(), "tmp"))
		if err := New(execOn(r.vm), r.WorkDir(), "").Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		if code, log := r.wait(t); code != 0 || log != "ran\n" {
			t.Errorf("exit %d log %q", code, log)
		}
	})
	t.Run("no lock possible", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root writes everywhere")
		}
		r := fresh(t)
		os.Chmod(r.WorkDir(), 0o500)
		defer os.Chmod(r.WorkDir(), 0o700)
		refused(t, r, "cannot_create_lock")
	})
}

func TestStop(t *testing.T) {
	for _, cmd := range []string{"sleep 60", "trap '' TERM; while :; do sleep 0.2; done"} {
		t.Run(cmd, func(t *testing.T) {
			t.Parallel()
			r := setup(t, nil, "sha1", map[string]string{"a": "a"})
			r.start(t, Job{Command: "echo up; " + cmd, Timeout: 50 * time.Second}, r.probe.HasTimeout)
			for !strings.Contains(r.read("out.log"), "up") && r.read("cpid") == "" {
				time.Sleep(20 * time.Millisecond)
			}
			time.Sleep(200 * time.Millisecond)
			if err := r.Stop(t.Context()); err != nil {
				t.Fatal(err)
			}
			if code, _ := r.wait(t); code == 0 {
				t.Error("a stopped job reported success")
			}
			if err := r.Stop(t.Context()); err != nil {
				t.Error("second stop:", err)
			}
		})
	}
}

func TestPollNoticesADeadWrapper(t *testing.T) {
	r := setup(t, nil, "sha1", map[string]string{"a": "a"})
	r.start(t, Job{Command: "sleep 60", Timeout: 50 * time.Second}, r.probe.HasTimeout)
	for r.read("cpid") == "" {
		time.Sleep(20 * time.Millisecond)
	}
	if err := exec.Command("kill", "-KILL", r.read("pid")).Run(); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		p, err := r.Poll(t.Context(), 0)
		if err != nil {
			t.Fatal(err)
		}
		if p.Lost {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the wrapper is dead, but the job doesn't count as lost: %+v", p)
		}
	}
}

func TestPollOffsets(t *testing.T) {
	r := setup(t, nil, "sha1", map[string]string{"a": "a"})
	want := strings.Repeat("0123456789abcdef", 40000) // 640000 bytes: three chunks
	r.put(t, "out.log", []byte(want))
	r.put(t, "exit", []byte("0"))
	var got []byte
	for calls := 0; calls < 5; calls++ {
		p, err := r.Poll(t.Context(), int64(len(got)))
		if err != nil || !p.Done || p.Size != int64(len(want)) {
			t.Fatalf("%+v %v", p, err)
		}
		if got = append(got, p.Output...); len(p.Output) == 0 {
			break
		}
	}
	if string(got) != want {
		t.Fatalf("got %d bytes, want %d", len(got), len(want))
	}
}

func TestExportOfAHostileOrMessyTree(t *testing.T) {
	for name, shell := range shells() {
		t.Run(name, func(t *testing.T) { t.Parallel(); messyTree(t, shell) })
	}
}

func messyTree(t *testing.T, shell []string) {
	r := setup(t, shell, "sha1", map[string]string{
		"keep.txt": "k\n", "gone.txt": "g\n", "img.bin": "a\x00b", "lock.yaml": "l\n", ".gitattributes": "*.yaml -diff\n*.txt binary\n",
		"sub/f.txt": "f\n", ".gitignore": "*.log\n",
	})
	r.start(t, Job{Command: `rm gone.txt; echo more >> keep.txt; echo more >> lock.yaml
printf 'a\0c' > img.bin; printf 'x\0y' > new.bin
git init -q nested && echo n > nested/n.txt
git init -q sub && echo changed > sub/f.txt
echo forced > forced.log; git add -f forced.log
echo "job commit" > c.txt; git add c.txt; git commit -qm work || exit 9
ln -s /etc etc-link; mkdir out; ln -s "$W/job.env" out/leak; echo r > out/r.xml
git config core.quotePath false; git config diff.noprefix true`}, r.probe.HasTimeout)
	if code, log := r.wait(t); code != 0 {
		t.Fatalf("exit %d: %s", code, log)
	}
	ex, err := r.Export(t.Context(), ExportOptions{BaseTree: r.base, Patch: true, MaxPatch: 1 << 20, MaxReport: 1 << 20, Reports: []string{"out", "etc-link/passwd", "etc-link"}})
	if err != nil {
		t.Fatal(err)
	}
	patch := r.read(PatchFile)
	for _, want := range []string{"diff --git a/gone.txt b/gone.txt", "+more", "a/lock.yaml", "b/forced.log", "b/c.txt", "new file mode 120000"} {
		if !strings.Contains(patch, want) {
			t.Errorf("patch misses %q", want)
		}
	}
	for _, bad := range []string{"Binary files", "GIT binary", "160000", "nested/", "sub/f.txt"} {
		if strings.Contains(patch, bad) {
			t.Errorf("patch has %q", bad)
		}
	}
	slices.Sort(ex.Skipped)
	want := []string{"binary:img.bin", "binary:new.bin", "nested:nested", "nested:sub", "symlink:etc-link", "symlink:etc-link/passwd"}
	if !slices.Equal(ex.Skipped, want) && !slices.Equal(ex.Skipped, append(want, "unreadable:")) {
		t.Errorf("skipped %q", ex.Skipped)
	}
	list, _ := exec.Command("tar", "-tf", filepath.Join(r.WorkDir(), ReportFile)).CombinedOutput()
	if string(list) != "./out/r.xml\n" {
		t.Errorf("report holds %q", list)
	}
	// With binaries allowed they are part of the patch.
	ex, err = r.Export(t.Context(), ExportOptions{BaseTree: r.base, Patch: true, AllowBinary: true, MaxPatch: 1 << 20, MaxReport: 1})
	if err != nil || !strings.Contains(r.read(PatchFile), "GIT binary patch") {
		t.Errorf("binary export: %+v %v", ex, err)
	}
	ex, err = r.Export(t.Context(), ExportOptions{BaseTree: r.base, Patch: true, MaxPatch: 10, MaxReport: 1, Reports: []string{"out/r.xml"}})
	if err != nil || !ex.Overflow || ex.ReportSize != -1 || r.read(PatchFile) != "" {
		t.Errorf("limits: %+v %v", ex, err)
	}
	ex, err = r.Export(t.Context(), ExportOptions{BaseTree: r.base, MaxPatch: 10, MaxReport: 1 << 20, Reports: []string{"out/r.xml"}})
	if err != nil || ex.SHA256 != "" || ex.ReportSize <= 0 {
		t.Errorf("report only: %+v %v", ex, err)
	}
	os.RemoveAll(filepath.Join(r.WorkDir(), "src", ".git"))
	if _, err := r.Export(t.Context(), ExportOptions{BaseTree: r.base, Patch: true, MaxPatch: 10, MaxReport: 1}); err == nil {
		t.Error("exported without a repo")
	}
}

func TestProbe(t *testing.T) {
	t.Run("taint", func(t *testing.T) {
		for _, f := range []string{".netrc", ".aws/credentials", ".config/ascii/boat/config.json", ".git-credentials", ".ssh/id_ed25519"} {
			vm := providertest.NewShellGuest(t)
			p := filepath.Join(vm.Root, "home", f)
			os.MkdirAll(filepath.Dir(p), 0o700)
			os.WriteFile(p, nil, 0o600)
			_, err := New(execOn(vm), "", "").Probe(t.Context(), ProbeOptions{})
			if f2 := provider.AsFault(err); f2 == nil || f2.Kind != provider.FaultIsolation {
				t.Errorf("%s: %v", f, err)
			}
		}
		vm := providertest.NewShellGuest(t)
		p := filepath.Join(vm.Root, "home", ".config/ascii/boat/config.json")
		os.MkdirAll(filepath.Dir(p), 0o700)
		os.WriteFile(p, []byte(`{"api_url":"https://boat.dev","channel":"prod","token":"boat_secret"}`), 0o600)
		if _, err := New(execOn(vm), "", "").Probe(t.Context(), ProbeOptions{}); provider.AsFault(err) == nil || provider.AsFault(err).Kind != provider.FaultIsolation {
			t.Errorf("boat config with token accepted: %v", err)
		}
		os.WriteFile(p, []byte(`{"api_url":"https://boat.dev","channel":"prod"}`), 0o644)
		if _, err := New(execOn(vm), "", "").Probe(t.Context(), ProbeOptions{}); err != nil {
			t.Errorf("tokenless boat config rejected: %v", err)
		}
	})
	t.Run("missing tool", func(t *testing.T) {
		_, err := New(execOn(providertest.NewShellGuest(t)), "", "").Probe(t.Context(), ProbeOptions{Tools: []string{"no-such-tool"}})
		if f := provider.AsFault(err); f == nil || f.Kind != provider.FaultConfig || !strings.Contains(err.Error(), "no-such-tool") {
			t.Error(err)
		}
	})
	t.Run("disk", func(t *testing.T) {
		_, err := New(execOn(providertest.NewShellGuest(t)), "", "").Probe(t.Context(), ProbeOptions{MinFreeKiB: 1 << 50})
		if err == nil || !strings.Contains(err.Error(), "disk_full") {
			t.Error(err)
		}
	})
	t.Run("injection", func(t *testing.T) {
		if _, err := New(nil, "", "").Probe(t.Context(), ProbeOptions{User: "a;b"}); err == nil {
			t.Error("bad user accepted")
		}
	})
}

// TestTheProbeStaysAsItIs pins the script, because strict profiles rely on exactly this one.
func TestTheProbeStaysAsItIs(t *testing.T) {
	if got := fmt.Sprintf("%x", sha256.Sum256([]byte(probeScript))); got != "73e77b3c80198b74610c7bc186ccbe88d96656ab054810bfd34567a15358cd81" {
		t.Errorf("the probe has the digest %s now", got)
	}
}

func TestAgentScan(t *testing.T) {
	const proxy, login = provider.PostureAgentProxy, provider.PostureAgentLogin
	long := strings.Repeat("a1", 12)
	placeholder, subscription := "ANTHROPIC_API_KEY=bxds_"+long, "CLAUDE_CODE_OAUTH_TOKEN=sk-ant-"+"oat01-"+long
	for name, tt := range map[string]struct {
		file, text   string
		proxy, login bool // whether it is a taint
	}{
		"nothing":               {"", "", false, false},
		"another placeholder":   {"env", "OPENAI_API_KEY=bxds_" + long, false, true},
		"a GitHub login":        {".config/gh/hosts.yml", "github.com:\n", true, true},
		"an npm token":          {".npmrc", "//registry.npmjs.org/:_authToken=x\n", true, true},
		"an npm registry":       {".npmrc", "registry=https://r.example\n", false, false},
		"a registry login":      {".docker/config.json", `{"auths": {"r": {"auth": "eA=="}}}`, true, true},
		"no registry login":     {".docker/config.json", `{"auths": {}}`, false, false},
		"a cluster login":       {".kube/config", "users:\n- name: u\n  user:\n    token: x\n", true, true},
		"no cluster login":      {".kube/config", "users: null\n", false, false},
		"a real model login":    {".claude/.credentials.json", `{"accessToken":"sk-ant-` + `oat01-x"}`, true, false},
		"a refresh token":       {".codex/auth.json", `{"tokens": {"refresh_token": "x"}}`, true, false},
		"a placeholder":         {".codex/auth.json", `{"OPENAI_API_KEY":"placeholder","refresh_token":""}`, false, true},
		"a model key in env":    {"env", "ANTHROPIC_API_KEY=sk-ant-" + "api03-x", true, true},
		"a cloud key in env":    {"env", "X=npm_" + long, true, true},
		"harmless words in env": {"env", "npm_config_user_agent=npm", false, false},
	} {
		for posture, taint := range map[provider.Posture]bool{proxy: tt.proxy, login: tt.login} {
			for shell, argv := range shells() {
				t.Run(fmt.Sprintf("%s/%s/%s", name, posture, shell), func(t *testing.T) {
					t.Parallel()
					vm := providertest.NewShellGuest(t)
					vm.Shell = argv
					vm.Env = []string{placeholder}
					if posture == login {
						vm.Env = []string{subscription}
					}
					exec := execOn(vm)
					if tt.file == "env" {
						exec = func(ctx context.Context, script string, limit time.Duration) (provider.ExecResult, error) {
							return execOn(vm)(ctx, "export '"+tt.text+"'\n"+script, limit)
						}
					} else if tt.file != "" {
						file := filepath.Join(vm.Root, "home", tt.file)
						os.MkdirAll(filepath.Dir(file), 0o700)
						os.WriteFile(file, []byte(tt.text), 0o600)
					}
					err := New(exec, vm.WorkDir(), "").AgentScan(t.Context(), posture, nil)
					if (err != nil) != taint || taint && provider.AsFault(err).Kind != provider.FaultIsolation || taint && strings.Contains(err.Error(), long) {
						t.Errorf("%v", err)
					}
				})
			}
		}
	}
}

// TestAnAgentNeedsAProvenLogin: a clean sandbox isn't enough for the proxy. Without a placeholder the
// agent has no login, and what only resembles one is no proof.
func TestAnAgentNeedsAProvenLogin(t *testing.T) {
	long := strings.Repeat("a1", 12)
	model, both := []string{"ANTHROPIC_API_KEY"}, []string{"ANTHROPIC_API_KEY", "GH_TOKEN"}
	for name, tt := range map[string]struct {
		env     []string
		want    string
		secrets []string
	}{
		"nothing":                      {nil, "agent_auth_missing", nil},
		"an empty key":                 {[]string{"ANTHROPIC_API_KEY="}, "agent_auth_missing", nil},
		"only the prefix":              {[]string{"ANTHROPIC_API_KEY=bxds_"}, "agent_auth_missing", nil},
		"a placeholder inside a value": {[]string{"NOTE=see bxds_" + long}, "agent_auth_missing", nil},
		"a placeholder in a note":      {[]string{"NOTE=bxds_" + long}, "agent_auth_missing", nil},
		"a name that only ends in key": {[]string{"MONKEY=bxds_" + long}, "agent_auth_missing", nil},
		"a short placeholder":          {[]string{"ANTHROPIC_API_KEY=bxds_abc"}, "agent_auth_missing", nil},
		"one character too few":        {[]string{"ANTHROPIC_API_KEY=bxds_1234567"}, "agent_auth_missing", nil},
		"the shortest placeholder":     {[]string{"ANTHROPIC_API_KEY=bxds_12345678"}, "", nil},
		"a token":                      {[]string{"ANTHROPIC_AUTH_TOKEN=bxds_" + long}, "", nil},
		"a secret":                     {[]string{"PROXY_SECRET=bxds_" + long}, "", nil},
		"a placeholder":                {[]string{"ANTHROPIC_API_KEY=bxds_" + long}, "", nil},
		"a placeholder and a raw key":  {[]string{"ANTHROPIC_API_KEY=bxds_" + long, "OTHER=sk-ant-" + "api03-x"}, "raw_agent_secret", nil},
		"another name than declared":   {[]string{"OTHER_KEY=bxds_" + long}, "agent_auth_missing", model},
		"one of two":                   {[]string{"ANTHROPIC_API_KEY=bxds_" + long}, "agent_auth_missing", both},
		"the other of two":             {[]string{"GH_TOKEN=bxds_" + long}, "agent_auth_missing", both},
		"both":                         {[]string{"ANTHROPIC_API_KEY=bxds_" + long, "GH_TOKEN=bxds_--__5678"}, "", both},
		"both, one of them empty":      {[]string{"ANTHROPIC_API_KEY=bxds_" + long, "GH_TOKEN="}, "agent_auth_missing", both},
		"both, one of them too short":  {[]string{"ANTHROPIC_API_KEY=bxds_" + long, "GH_TOKEN=bxds_1234567"}, "agent_auth_missing", both},
		"both, one goes on":            {[]string{"ANTHROPIC_API_KEY=bxds_" + long, "GH_TOKEN=bxds_12345678.x"}, "agent_auth_missing", both},
		"both, one has a second line":  {[]string{"ANTHROPIC_API_KEY=bxds_" + long, "GH_TOKEN=bxds_12345678\nx"}, "agent_auth_missing", both},
		"both, one of them unknown":    {[]string{"ANTHROPIC_API_KEY=bxds_" + long, "GH_TOKEN=" + long}, "agent_auth_missing", both},
		"both, one of them raw":        {[]string{"ANTHROPIC_API_KEY=bxds_" + long, "GH_TOKEN=ghp_" + long}, "cloud_token_in_env", both},
		"both and a raw key":           {[]string{"ANTHROPIC_API_KEY=bxds_" + long, "GH_TOKEN=bxds_" + long, "OTHER=sk-ant-" + "api03-x"}, "raw_agent_secret", both},
		"the name in another value":    {[]string{"NOTE=x\nANTHROPIC_API_KEY=bxds_" + long}, "agent_auth_missing", model},
	} {
		for shell, argv := range shells() {
			t.Run(name+"/"+shell, func(t *testing.T) {
				t.Parallel()
				vm := providertest.NewShellGuest(t)
				vm.Shell, vm.Env = argv, tt.env
				g := New(execOn(vm), vm.WorkDir(), "")
				err := g.AgentScan(t.Context(), provider.PostureAgentProxy, tt.secrets)
				if (err == nil) != (tt.want == "") || err != nil && !strings.Contains(err.Error(), tt.want) {
					t.Errorf("%v, want %q", err, tt.want)
				}
				if missing := tt.want == "agent_auth_missing"; missing && err != nil && provider.AsFault(err).Kind != provider.FaultConfig {
					t.Errorf("%+v", err)
				}
			})
		}
	}
}

// TestASubscriptionIsProvenAndNeverReplaced: a paid key next to the login would get the bill, and without
// a login the agent can't work at all.
func TestASubscriptionIsProvenAndNeverReplaced(t *testing.T) {
	long := strings.Repeat("a1", 12)
	claude, jwt, refresh, github := "sk-ant-"+"oat01-"+long, "eyJ0eXAiOiJKV1QifQ."+long+"."+long, "rt_"+long, []string{provider.SecretGitHub}
	codex := `{"OPENAI_API_KEY":null,"tokens":{"access_token":"` + jwt + `"}}`
	claudeFile, codexFile, kimiFile := ".claude/.credentials.json", ".codex/auth.json", ".kimi-code/credentials/kimi.json"
	type files map[string]string
	for name, tt := range map[string]struct {
		env     []string
		files   files
		secrets []string
		want    string
	}{
		"nothing":                {want: "agent_auth_missing"},
		"Claude Code":            {files: files{".claude/.credentials.json": `{"claudeAiOauth": {"accessToken": "` + claude + `"}}`}},
		"Claude Code, in lines":  {files: files{".claude/.credentials.json": "{\n  \"claudeAiOauth\": {\n    \"accessToken\": \"" + claude + "\"\n  }\n}\n"}},
		"Claude Code, in env":    {env: []string{"CLAUDE_CODE_OAUTH_TOKEN=" + claude}},
		"Codex":                  {files: files{".codex/auth.json": codex}},
		"Kimi Code":              {files: files{".kimi-code/credentials/kimi.json": `{"access_token":"` + jwt + `","expires_at":1.5e9,"scope":"a\u0020b"}`}},
		"Kimi Code, in env":      {env: []string{"KIMI_CODE_ACCESS_TOKEN=" + long}},
		"Codex, only to refresh": {files: files{codexFile: `{"tokens":{"refresh_token":"` + refresh + `"}}`}},
		"Codex, in lines":        {files: files{codexFile: "{\r\n\t\"tokens\" : {\n\"id_token\": [],\n\"access_token\": \"" + jwt + "\"}\n}\n"}},

		"broken Codex":                     {files: files{codexFile: codex[:len(codex)-1]}, want: "agent_auth_missing"},
		"Codex and more":                   {files: files{codexFile: codex + "x"}, want: "agent_auth_missing"},
		"Codex with a comma too many":      {files: files{codexFile: `{"tokens":{"access_token":"` + jwt + `",}}`}, want: "agent_auth_missing"},
		"Codex with a bad escape":          {files: files{codexFile: `{"a":"\q","tokens":{"access_token":"` + jwt + `"}}`}, want: "agent_auth_missing"},
		"Codex with a short token":         {files: files{codexFile: `{"tokens":{"access_token":"x","refresh_token":"rt_x"}}`}, want: "agent_auth_missing"},
		"a token of Codex elsewhere":       {files: files{codexFile: `{"access_token":"` + jwt + `"}`}, want: "agent_auth_missing"},
		"a token of Codex in a text":       {files: files{codexFile: `{"note":"\"tokens\":{\"access_token\":\"` + jwt + `\"}"}`}, want: "agent_auth_missing"},
		"a name that holds a path":         {files: files{codexFile: `{"tokens/access_token":"` + jwt + `"}`}, want: "agent_auth_missing"},
		"another token in Claude Code":     {files: files{claudeFile: `{"mcpOAuth":{"x":{"accessToken":"y"}}}`}, want: "agent_auth_missing"},
		"a long other token there":         {files: files{claudeFile: `{"mcpOAuth":{"x":{"accessToken":"` + claude + `"}}}`}, want: "agent_auth_missing"},
		"Claude Code with a short token":   {files: files{claudeFile: `{"claudeAiOauth":{"accessToken":"sk-ant-` + `oat01-x"}}`}, want: "agent_auth_missing"},
		"Claude Code with a foreign token": {files: files{claudeFile: `{"claudeAiOauth":{"accessToken":"` + long + `"}}`}, want: "agent_auth_missing"},
		"Claude Code in env, too short":    {env: []string{"CLAUDE_CODE_OAUTH_TOKEN=sk-ant-" + "oat01-x"}, want: "agent_auth_missing"},
		"Claude Code in env, two lines":    {env: []string{"CLAUDE_CODE_OAUTH_TOKEN=" + claude + "\nx"}, want: "agent_auth_missing"},
		"Kimi Code in env, one character":  {env: []string{"KIMI_CODE_ACCESS_TOKEN=x"}, want: "agent_auth_missing"},
		"Kimi Code, one character":         {files: files{kimiFile: `{"access_token":"x"}`}, want: "agent_auth_missing"},
		"broken Kimi Code":                 {files: files{kimiFile: `{"access_token":"` + jwt + `"`}, want: "agent_auth_missing"},
		"a paid key as Kimi Code":          {files: files{kimiFile: `{"access_token":"sk-` + long + `"}`}, want: "raw_api_key"},
		"a short paid key as Kimi Code":    {files: files{kimiFile: `{"access_token":"sk-x"}`}, want: "raw_api_key"},
		"a paid key next to Kimi Code":     {files: files{kimiFile: `{"access_token":"` + jwt + `","k":"sk-svcacct-` + long + `"}`}, want: "raw_api_key"},
		"a paid key as Kimi Code in env":   {env: []string{"KIMI_CODE_ACCESS_TOKEN=sk-" + long}, want: "raw_api_key"},
		"a short one in env":               {env: []string{"KIMI_CODE_ACCESS_TOKEN=sk-x"}, files: files{codexFile: codex}, want: "raw_api_key"},
		"a paid key as Codex":              {files: files{codexFile: `{"tokens":{"access_token":"` + jwt + `","id_token":"sk-proj-` + long + `"}}`}, want: "raw_api_key"},
		"a paid key as Claude Code":        {files: files{codexFile: codex, claudeFile: `{"claudeAiOauth":{"accessToken":"sk-ant-` + `api03-` + long + `"}}`}, want: "raw_api_key"},
		"a paid key for Kimi":              {env: []string{"KIMI_API_KEY=x"}, files: files{codexFile: codex}, want: "raw_api_key"},
		"a paid key for Codex":             {env: []string{"CODEX_API_KEY=x"}, files: files{codexFile: codex}, want: "raw_api_key"},
		"a word that ends like a key":      {env: []string{"NOTE=task-" + long}, files: files{codexFile: codex}},
		"a directory of Kimi Code":         {files: files{codexFile: codex, ".kimi-code/credentials/mcp/x.json": "{}"}},

		"an empty login":               {env: []string{"CLAUDE_CODE_OAUTH_TOKEN="}, files: files{".claude/.credentials.json": `{"claudeAiOauth":{"accessToken":""}}`, ".codex/auth.json": `{"tokens":null}`}, want: "agent_auth_missing"},
		"a login that is none":         {env: []string{"CLAUDE_CODE_OAUTH_TOKEN=x"}, want: "agent_auth_missing"},
		"a login in another value":     {env: []string{"NOTE=x\nCLAUDE_CODE_OAUTH_TOKEN=" + claude}, want: "agent_auth_missing"},
		"a paid key":                   {env: []string{"ANTHROPIC_API_KEY=sk-ant-" + "api03-" + long}, files: files{".codex/auth.json": codex}, want: "raw_api_key"},
		"a paid key of an old form":    {env: []string{"OPENAI_API_KEY=sk-" + long}, files: files{".codex/auth.json": codex}, want: "raw_api_key"},
		"another endpoint":             {env: []string{"ANTHROPIC_AUTH_TOKEN=x"}, files: files{".codex/auth.json": codex}, want: "raw_api_key"},
		"a paid key of another name":   {env: []string{"MY_KEY=sk-proj-" + long}, files: files{".codex/auth.json": codex}, want: "raw_api_key"},
		"Codex in the mode for keys":   {files: files{".codex/auth.json": `{"OPENAI_API_KEY": "sk-` + long + `", "tokens": {"access_token": "x"}}`}, want: "raw_api_key"},
		"a paid key in the settings":   {files: files{".codex/auth.json": codex, ".claude/settings.json": `{"env": {"ANTHROPIC_API_KEY": "x"}}`}, want: "raw_api_key"},
		"a paid key that Claude keeps": {files: files{".codex/auth.json": codex, ".claude.json": `{"primaryApiKey": "x"}`}, want: "raw_api_key"},
		"the defaults of Boat":         {files: files{".codex/auth.json": codex, ".claude.json": `{"mcpServers":{}}`, ".claude/settings.json": `{"model":"opus"}`}},
		"empty keys":                   {env: []string{"ANTHROPIC_API_KEY=", "OPENAI_API_KEY="}, files: files{".codex/auth.json": codex}},
		"GitHub":                       {files: files{".codex/auth.json": codex, ".config/gh/hosts.yml": "github.com:\n"}, want: "config_gh_hosts.yml"},
		"GitHub in env":                {env: []string{"GH_TOKEN=ghu_" + long}, files: files{".codex/auth.json": codex}, want: "cloud_token_in_env"},
		"GitHub, allowed":              {env: []string{"GH_TOKEN=ghu_" + long, "GITHUB_TOKEN=github_pat_" + long}, files: files{".codex/auth.json": codex, ".config/gh/hosts.yml": "github.com:\n"}, secrets: github},
		"GitHub and no agent":          {files: files{".config/gh/hosts.yml": "github.com:\n"}, secrets: github, want: "agent_auth_missing"},
		"GitHub allows no npm":         {env: []string{"T=npm_" + long}, files: files{".codex/auth.json": codex}, secrets: github, want: "cloud_token_in_env"},
		"GitHub allows no boat key":    {env: []string{"T=boat_" + long}, files: files{".codex/auth.json": codex}, secrets: github, want: "cloud_token_in_env"},
		"another secret allows none":   {files: files{".codex/auth.json": codex, ".config/gh/hosts.yml": "github.com:\n"}, secrets: []string{"MY_GH_TOKEN"}, want: "config_gh_hosts.yml"},
	} {
		for shell, argv := range shells() {
			t.Run(name+"/"+shell, func(t *testing.T) {
				t.Parallel()
				vm := providertest.NewShellGuest(t)
				vm.Shell, vm.Env = argv, tt.env
				for file, text := range tt.files {
					file = filepath.Join(vm.Root, "home", file)
					os.MkdirAll(filepath.Dir(file), 0o700)
					os.WriteFile(file, []byte(text), 0o600)
				}
				err := New(impatient(vm), vm.WorkDir(), "").AgentScan(t.Context(), provider.PostureAgentLogin, tt.secrets)
				if (err == nil) != (tt.want == "") || err != nil && (!strings.Contains(err.Error(), tt.want) || strings.Contains(err.Error(), long)) {
					t.Errorf("%v, want %q", err, tt.want)
				}
			})
		}
	}
	t.Run("late", func(t *testing.T) { // Boat can write a login only after the sandbox is ready
		t.Parallel()
		vm := providertest.NewShellGuest(t)
		late := func(ctx context.Context, script string, limit time.Duration) (provider.ExecResult, error) {
			return execOn(vm)(ctx, `(sleep 1; mkdir "$HOME/.codex"; echo '`+codex+`' > "$HOME/.codex/auth.json") >/dev/null 2>&1 &`+"\n"+script, limit)
		}
		if err := New(late, vm.WorkDir(), "").AgentScan(t.Context(), provider.PostureAgentLogin, nil); err != nil {
			t.Error(err)
		}
	})
}

// impatient doesn't wait for a login that never comes.
func impatient(vm *providertest.ShellGuest) ExecFunc {
	return func(ctx context.Context, script string, limit time.Duration) (provider.ExecResult, error) {
		return execOn(vm)(ctx, strings.Replace(script, "WAIT='"+strconv.Itoa(loginWait)+"'", "WAIT='0'", 1), limit)
	}
}

func TestAgentScanTakesOnlyNames(t *testing.T) {
	sent := 0
	g := New(func(context.Context, string, time.Duration) (provider.ExecResult, error) {
		sent++
		return provider.ExecResult{Completed: true, Stdout: []byte("A1 ok\n")}, nil
	}, "/work/burst", "")
	for _, bad := range []string{"", "a_KEY", "1_KEY", "A-KEY", "A KEY", "A_KEY\n", "X}$(id)", "X;id", "É_KEY", strings.Repeat("A", 65)} {
		err := g.AgentScan(t.Context(), provider.PostureAgentProxy, []string{"A_KEY", bad})
		if f := provider.AsFault(err); f == nil || f.Kind != provider.FaultConfig || !strings.HasSuffix(f.Error(), "secret 2 has no valid name") || sent != 0 {
			t.Errorf("%q: %v after %d commands", bad, err, sent)
		}
	}
	if err := g.AgentScan(t.Context(), provider.PostureAgentProxy, []string{"_", strings.Repeat("A", 64)}); err != nil || sent != 1 {
		t.Errorf("%v after %d commands", err, sent)
	}
}

func TestUnpackRefusesOtherContent(t *testing.T) {
	r := setup(t, nil, "sha1", map[string]string{"a": "a"})
	if err := r.Unpack(t.Context(), strings.Repeat("0", 64), r.base, "sha1"); err == nil || !strings.Contains(err.Error(), "digest") {
		t.Error(err)
	}
	sum := sha256.Sum256([]byte(r.read(SourceFile)))
	if err := r.Unpack(t.Context(), hex.EncodeToString(sum[:]), strings.Repeat("0", 40), "sha1"); err == nil || !strings.Contains(err.Error(), "tree_mismatch") {
		t.Error(err)
	}
}

func TestMalformedReplies(t *testing.T) {
	reply := func(s string) *Guest {
		return New(func(context.Context, string, time.Duration) (provider.ExecResult, error) {
			return provider.ExecResult{Completed: true, Stdout: []byte(s)}, nil
		}, "/w/b", "")
	}
	ctx, base := t.Context(), strings.Repeat("a", 40)
	for _, s := range []string{"", "P1", "P1 /w/b - x86 a 1 1", "P1 /other - x86 1 1 1", "P1 /w/b a;b x86 1 1 1", "P1 /w/b - x86 1 1 1 1"} {
		if _, err := reply(s).Probe(ctx, ProbeOptions{}); err == nil {
			t.Errorf("probe took %q", s)
		}
	}
	for _, s := range []string{"", "B1 1 - 0", "B1 1 - 0 0 0", "B1 -1 - 0 0", "B1 1 256 0 0", "B1 1 x 0 0", "B1 3 - 3 0\nYQ==", "B1 1 - 1 0\n***", "B1 9 - 999999 0", "B1 1 - 0 -1", "B1 1 - 0 x"} {
		if _, err := reply(s).Poll(ctx, 0); err == nil {
			t.Errorf("poll took %q", s)
		}
	}
	sha := strings.Repeat("b", 64)
	for _, s := range []string{"", "E1 - 0 0 0 -", "E1 " + sha + " -1 0 0 -", "E1 " + sha + " 1 2 0 -", "E1 " + sha + " 1 0 0 ***", "E0 \x1b[31mbad"} {
		_, err := reply(s).Export(ctx, ExportOptions{BaseTree: base, Patch: true})
		if err == nil || strings.Contains(err.Error(), "\x1b") {
			t.Errorf("export of %q: %v", s, err)
		}
	}
	if reply("S1 maybe").Start(ctx) == nil || reply("K0").Stop(ctx) == nil {
		t.Error("start or stop took garbage")
	}
	partial := New(func(context.Context, string, time.Duration) (provider.ExecResult, error) {
		return provider.ExecResult{}, nil
	}, "/w/b", "")
	if _, err := partial.Poll(ctx, 0); err == nil {
		t.Error("an incomplete result counted as success")
	}
}

func TestJobValidationAndEnv(t *testing.T) {
	good := Job{Command: "x", Timeout: time.Second, MaxLog: 1}
	if good.Validate() != nil {
		t.Error("good job refused")
	}
	if j := (Job{Argv: []string{}, Command: "x", Timeout: time.Second, MaxLog: 1}); j.Validate() != nil {
		t.Error("an empty argv next to a command is no argv")
	}
	for _, change := range []func(*Job){
		func(j *Job) { j.Argv = []string{"a"} }, func(j *Job) { j.Command = "" }, func(j *Job) { j.Command = "a\x00" },
		func(j *Job) { j.Timeout = 0 }, func(j *Job) { j.Env = []EnvVar{{"A B", ""}} }, func(j *Job) { j.Env = []EnvVar{{"A", "\x00"}} },
		func(j *Job) { j.Argv = []string{""}; j.Command = "" }, func(j *Job) { j.Argv, j.Command = []string{}, "" },
	} {
		j := good
		change(&j)
		if j.Validate() == nil {
			t.Errorf("accepted %+v", j)
		}
	}
	got, err := ParseEnv("# c\n\nA=1\nexport B='x y'\nC=\"q\"\nD=a=b # not a comment\r\n")
	want := []EnvVar{{"A", "1"}, {"B", "x y"}, {"C", "q"}, {"D", "a=b # not a comment"}}
	if err != nil || !slices.Equal(got, want) {
		t.Errorf("%q %v", got, err)
	}
	for _, bad := range []string{"A", "1A=x", "A=1\nA=2", "A B=1"} {
		if _, err := ParseEnv(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	for p, ok := range map[string]bool{"a/b.xml": true, "": false, "/a": false, "../a": false, "a/../b": false, ".git/config": false, ".": false} {
		if (ValidReport(p) == nil) != ok {
			t.Errorf("ValidReport(%q)", p)
		}
	}
}

func TestScriptsFitTheCommandLimit(t *testing.T) {
	var biggest int
	g := New(func(_ context.Context, s string, _ time.Duration) (provider.ExecResult, error) {
		biggest = max(biggest, len(s))
		if out, err := exec.Command("sh", "-n", "-c", s).CombinedOutput(); err != nil {
			t.Errorf("syntax: %v %s", err, out)
		}
		return provider.ExecResult{}, nil
	}, "/w/burst", "user")
	id := strings.Repeat("a", 64)
	g.Probe(t.Context(), ProbeOptions{WaitDocker: true})
	g.Unpack(t.Context(), id, id, "sha256")
	g.Start(t.Context())
	g.Poll(t.Context(), 5)
	g.Stop(t.Context())
	g.RunHook(t.Context(), MaxHookTimeout)
	g.Export(t.Context(), ExportOptions{BaseTree: id, Patch: true, Reports: []string{"it's"}})
	if biggest == 0 || biggest > 32<<10 {
		t.Errorf("largest control script has %d bytes", biggest)
	}
}

// TestPrivilegeDrop runs the branch for a root shell with stand-ins for the tools
// that need root. It proves the order and the arguments, not the kernel side.
func TestPrivilegeDrop(t *testing.T) {
	if _, err := exec.LookPath("perl"); err != nil {
		t.Skip("no perl for the setsid stand-in")
	}
	for name, shell := range shells() {
		for _, tool := range []string{"runuser", "su"} {
			t.Run(name+"/"+tool, func(t *testing.T) {
				t.Parallel()
				bin := t.TempDir()
				calls := filepath.Join(bin, "calls")
				stub := func(name, body string) {
					if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
						t.Fatal(err)
					}
				}
				// Outside a drop the caller is root. Inside, it is the job user.
				stub("id", `case "$*" in "-u") if [ -n "$DROPPED" ]; then echo 1000; else echo 0; fi;; "-u user") echo 1000;; "-un") echo user;; *) exit 1;; esac`)
				stub("chown", `echo "chown $*" >> `+calls)
				stub("setsid", `exec perl -MPOSIX -e 'if (getpgrp() == $$) { fork and exit } POSIX::setsid(); exec @ARGV' -- "$@"`)
				if tool == "runuser" {
					stub("runuser", `echo "runuser $1 $2 $3" >> `+calls+`; shift 3; DROPPED=1 exec "$@"`)
				} else {
					// Hide a real runuser, so that the su branch runs.
					stub("runuser", "exit 127")
					os.Remove(filepath.Join(bin, "runuser"))
					if _, err := exec.LookPath("runuser"); err == nil {
						t.Skip("this machine has a real runuser")
					}
					stub("su", `echo "su $1 $2 $3 $4" >> `+calls+`; DROPPED=1 exec "$2" -c "$5"`)
				}
				vm := providertest.NewShellGuest(t)
				vm.Shell, vm.Bin = shell, bin
				// Without a work directory it must be the home of the job user, which
				// this machine doesn't have. The home of root is no way out.
				if _, err := exec.Command("id", "user").Output(); err != nil {
					if p, err := New(execOn(vm), "", "").Probe(t.Context(), ProbeOptions{}); err == nil || !strings.Contains(err.Error(), "no_home") {
						t.Errorf("work dir %q (%v)", p.WorkDir, err)
					}
					if _, err := os.Stat(vm.WorkDir()); err == nil {
						t.Error("made a work directory in the home of root")
					}
				}
				g := New(execOn(vm), vm.WorkDir(), "")
				p, err := g.Probe(t.Context(), ProbeOptions{})
				if err != nil || p.User != "user" {
					t.Fatalf("%+v %v", p, err)
				}
				if _, err := New(execOn(vm), "", "").Probe(t.Context(), ProbeOptions{User: "nobody-here"}); err == nil || !strings.Contains(err.Error(), "no_unprivileged_user") {
					t.Errorf("a missing user: %v", err)
				}
				r := setupOn(t, vm, g, p, "sha1", map[string]string{"a.txt": "a\n"})
				r.start(t, Job{Command: "echo b >> a.txt; echo ran as $(id -u)"}, p.HasTimeout)
				if code, log := r.wait(t); code != 0 || log != "ran as 1000\n" {
					t.Fatalf("exit %d log %q", code, log)
				}
				if err := r.Stop(t.Context()); err != nil {
					t.Error(err)
				}
				ex, err := r.Export(t.Context(), ExportOptions{BaseTree: r.base, Patch: true, MaxPatch: 1 << 20, MaxReport: 1})
				if err != nil || ex.PatchBytes == 0 {
					t.Errorf("%+v %v", ex, err)
				}
				text, _ := os.ReadFile(calls)
				for _, want := range []string{"chown user " + g.WorkDir(), "chown user job.sh tmp out", "chown user source.tar.gz", tool + " "} {
					if !strings.Contains(string(text), want) {
						t.Errorf("no call %q in\n%s", want, text)
					}
				}
			})
		}
	}
}

// TestProbeNeverOpensAPrivateHome gives root a work directory below its own
// closed home. The probe must refuse it and leave every mode alone.
func TestProbeNeverOpensAPrivateHome(t *testing.T) {
	bin := t.TempDir()
	stub := func(name, body string) {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	stub("id", `case "$*" in "-u") echo 0;; "-u user") echo 1000;; *) exit 1;; esac`)
	stub("chown", "exit 0")
	stub("chmod", `echo "$*" >> `+filepath.Join(bin, "modes")+`; exec /bin/chmod "$@"`)
	stub("runuser", "exit 1") // the job user can't write there
	vm := providertest.NewShellGuest(t)
	vm.Bin = bin
	_, err := New(execOn(vm), vm.WorkDir(), "").Probe(t.Context(), ProbeOptions{})
	if err == nil || !strings.Contains(err.Error(), "work_dir_in_a_private_home") {
		t.Errorf("err = %v", err)
	}
	if modes, _ := os.ReadFile(filepath.Join(bin, "modes")); strings.Contains(string(modes), "o+x") {
		t.Errorf("opened a directory: %s", modes)
	}
}
