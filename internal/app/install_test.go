package app

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/provider/providertest"
)

// repoRoot is the top of the checkout. Tests run in the directory of their package.
func repoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	return root
}

// sums writes a SHA256SUMS whose digests are easy to tell apart.
func sums(tag string) string {
	var b strings.Builder
	for i, p := range providertest.Targets() {
		fmt.Fprintf(&b, "%s  %s\n", strings.Repeat(string("abcd"[i]), 64), providertest.AssetName(tag, p))
	}
	return b.String()
}

// hostileTags holds what must never reach a path, a URL or a shell.
func hostileTags() []string {
	return []string{"1.2.3", "v1", "v1.2", "v1.2.3.4", "v1.2.3-rc1", "v1.2.3+x", "v01.2.3", "v1.02.3", "v1.2.03", "../x", "v1.2.3;id", "v1.2.3\n", "v1.2.3\nv1.2.4", "\nv1.2.3",
		" v1.2.3", "v1.2.3 ", "v1.2.3/..", "v1.2.1234567890", "v-1.2.3", "V1.2.3", "v1.2.٣", "v1..3", "v1.2.", "$(id)", "v1.2.3\r"}
}

func TestFormulaScript(t *testing.T) {
	t.Parallel()
	script := filepath.Join(repoRoot(t), ".github/release/formula.sh")
	temp := t.TempDir()
	render := func(tag, input string) (string, string, error) {
		cmd := exec.Command("sh", script, tag)
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "TMPDIR=" + temp}
		var out, errs bytes.Buffer
		cmd.Stdin, cmd.Stdout, cmd.Stderr = strings.NewReader(input), &out, &errs
		err := cmd.Run()
		return out.String(), errs.String(), err
	}
	const tag = "v1.20.3"
	good := sums(tag)
	out, errs, err := render(tag, good)
	if err != nil {
		t.Fatalf("%v %s", err, errs)
	}
	for i, p := range providertest.Targets() {
		want := fmt.Sprintf("url \"https://github.com/serhii12/burst/releases/download/%s/burst_%s_%s.tar.gz\"\n      sha256 \"%s\"\n", tag, tag, p, strings.Repeat(string("abcd"[i]), 64))
		if strings.Count(out, want) != 1 {
			t.Errorf("no block for %s in\n%s", p, out)
		}
	}
	for _, want := range []string{"class Burst < Formula\n", `version "1.20.3"`, `license "Apache-2.0"`, `bin.install "burst"`, "on_macos do", "on_linux do", `assert_match "burst #{version}", shell_output("#{bin}/burst version")`} {
		if !strings.Contains(out, want) {
			t.Errorf("the formula has no %q", want)
		}
	}
	if strings.Contains(out, "depends_on") {
		t.Error("a dependency makes the install slow")
	}
	if ruby, err := exec.LookPath("ruby"); err == nil {
		file := filepath.Join(t.TempDir(), "burst.rb")
		os.WriteFile(file, []byte(out), 0o600)
		if text, err := exec.Command(ruby, "-c", file).CombinedOutput(); err != nil {
			t.Errorf("ruby -c: %v %s", err, text)
		}
	}

	rows := strings.SplitAfter(good, "\n")[:4]
	for name, input := range map[string]string{
		"empty": "", "missing row": strings.Join(rows[:3], ""), "extra row": good + rows[0], "blank row": good + "\n",
		"doubled row": rows[0] + rows[0] + rows[2] + rows[3], "other order": rows[1] + rows[0] + rows[2] + rows[3],
		"other tag": sums("v1.20.4"), "upper case": strings.ToUpper(good[:64]) + good[64:], "63 digits": good[1:], "65 digits": "a" + good,
		"CR": strings.ReplaceAll(good, "\n", "\r\n"), "NUL": good[:64] + "\x00" + good[64:], "NUL in the digest": good[:9] + "\x00" + good[9:],
		"no last newline": strings.TrimSuffix(good, "\n"), "one space": strings.Replace(good, "  ", " ", 1), "path": strings.Replace(good, "  burst", "  ./burst", 1),
		"too large": good + strings.Repeat("x", 5000), "ruby": strings.Replace(good, "burst_", "\"#{`id`}\"_", 1),
	} {
		if out, _, err := render(tag, input); err == nil || out != "" {
			t.Errorf("%s: took it and printed %q", name, out)
		}
	}
	for _, bad := range hostileTags() {
		if out, _, err := render(bad, sums(bad)); err == nil || out != "" {
			t.Errorf("tag %q: took it and printed %q", bad, out)
		}
	}
	if left, _ := os.ReadDir(temp); len(left) != 0 {
		t.Errorf("left %v", left)
	}
}

// TestPackageScript packs files that end exactly at a block of the tar, so nothing is filled up.
func TestPackageScript(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	repo, tools, out := filepath.Join(dir, "repo"), filepath.Join(dir, "tools"), filepath.Join(dir, "out")
	script := filepath.Join(repo, ".github/release/package.sh")
	os.MkdirAll(filepath.Dir(script), 0o755)
	os.Mkdir(tools, 0o755)
	os.WriteFile(script, []byte(content(t, filepath.Join(repoRoot(t), ".github/release/package.sh"))), 0o755)
	want := map[string]string{"burst": strings.Repeat("b", 1024), "LICENSE": strings.Repeat("l", 512), "README.md": strings.Repeat("r", 513)}
	os.WriteFile(filepath.Join(repo, "LICENSE"), []byte(want["LICENSE"]), 0o644)
	os.WriteFile(filepath.Join(repo, "README.md"), []byte(want["README.md"]), 0o644)
	tool(t, tools, "go", `while [ "$1" != -o ]; do shift; done; printf '%s' '`+want["burst"]+`' >"$2"`)
	real, err := exec.LookPath("head")
	if err != nil {
		t.Fatal(err)
	}
	// Linux allows what macOS refuses.
	tool(t, tools, "head", `[ "$1 $2" != "-c 0" ] || { echo "head: illegal byte count -- 0" >&2; exit 1; }; exec '`+real+`' "$@"`)
	cmd := exec.Command("sh", script, "v1.2.3", out)
	cmd.Env = []string{"PATH=" + tools + ":" + os.Getenv("PATH"), "TMPDIR=" + dir}
	if text, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, text)
	}
	for _, target := range providertest.Targets() {
		zr, err := gzip.NewReader(strings.NewReader(content(t, filepath.Join(out, providertest.AssetName("v1.2.3", target)))))
		if err != nil {
			t.Fatal(err)
		}
		tr := tar.NewReader(zr)
		for _, name := range []string{"burst", "LICENSE", "README.md"} {
			h, err := tr.Next()
			if err != nil {
				t.Fatalf("%s: %s: %v", target, name, err)
			}
			if raw, err := io.ReadAll(tr); err != nil || h.Name != name || h.Format != tar.FormatUSTAR || string(raw) != want[name] {
				t.Errorf("%s: %s has %d bytes as %v (%v), want %d of %s", target, h.Name, len(raw), h.Format, err, len(want[name]), name)
			}
		}
		if _, err := tr.Next(); err != io.EOF {
			t.Errorf("%s: %v after the last file", target, err)
		}
	}
}

// TestReleaseTarget runs "make release" in a throwaway repo. Its origin is a directory of
// the test, so nothing here can reach GitHub.
func TestReleaseTarget(t *testing.T) {
	t.Parallel()
	const signer = "#!/bin/sh\ncat >/dev/null\necho '[GNUPG:] SIG_CREATED ' >&2\nprintf -- '-----BEGIN PGP SIGNATURE-----\\nx\\n-----END PGP SIGNATURE-----\\n'\n"
	type rig struct{ repo, origin, tools string }
	checks := func(r rig, body string) {
		os.WriteFile(filepath.Join(r.tools, "gh"), []byte("#!/bin/sh\n"+body+"\n"), 0o755)
	}
	setup := func() rig {
		dir := t.TempDir()
		r := rig{filepath.Join(dir, "repo"), filepath.Join(dir, "origin.git"), filepath.Join(dir, "tools")}
		os.Mkdir(r.repo, 0o755)
		os.Mkdir(r.tools, 0o755)
		git(t, dir, "init", "-q", "--bare", "-b", "main", r.origin)
		git(t, r.repo, "init", "-q", "-b", "main")
		for k, v := range map[string]string{"remote.origin.url": r.origin, "user.name": "t", "user.email": "t@t", "gpg.program": filepath.Join(r.tools, "gpg")} {
			git(t, r.repo, "config", k, v)
		}
		os.WriteFile(filepath.Join(r.tools, "gpg"), []byte(signer), 0o755)
		checks(r, "case $2 in */commits/$(git rev-parse HEAD)/check-runs*) echo success ;; esac")
		os.WriteFile(filepath.Join(r.repo, "a"), []byte("a\n"), 0o644)
		git(t, r.repo, "add", "-A")
		git(t, r.repo, "commit", "-qm", "x")
		git(t, r.repo, "push", "-q", "origin", "main", "HEAD:refs/tags/v0.9.0", "HEAD:refs/tags/v0.10.0")
		return r
	}
	run := func(r rig, version string) (string, error) {
		cmd := exec.Command("make", "-f", filepath.Join(repoRoot(t), "Makefile"), "release", "VERSION="+version)
		cmd.Dir = r.repo
		cmd.Env = []string{"PATH=" + r.tools + ":" + os.Getenv("PATH"), "HOME=" + r.tools, "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1"}
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	const next = "v0.11.0"
	r := setup()
	before := git(t, r.origin, "for-each-ref")
	refused := func(name string, r rig, version string) {
		t.Helper()
		if out, err := run(r, version); err == nil || git(t, r.origin, "for-each-ref") != before {
			t.Errorf("%s: %v %s", name, err, out)
		}
	}
	for _, version := range []string{"", "0.11.0", "v0.11", "v0.11.0-rc1", "v00.11.0", "v0.11.0 v0.12.0", "v0.9.0", "v0.10.0", "v0.9.1"} {
		refused(fmt.Sprintf("version %q", version), r, version)
	}
	for _, body := range []string{"echo failure", "echo null", "exit 1", ":"} {
		checks(r, body)
		refused("gh with "+body, r, next)
	}
	checks(r, "echo success")
	os.WriteFile(filepath.Join(r.repo, "b"), nil, 0o644)
	refused("dirty tree", r, next)
	os.Remove(filepath.Join(r.repo, "b"))
	git(t, r.repo, "commit", "-q", "--allow-empty", "-m", "y")
	refused("ahead of main", r, next)
	git(t, r.repo, "reset", "-q", "--hard", "HEAD~1")
	git(t, r.repo, "tag", next)
	refused("local tag", r, next)
	git(t, r.repo, "tag", "-d", next)

	git(t, r.repo, "tag", "stray")
	if out, err := run(r, next); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	if got := git(t, r.origin, "tag", "-l", "--format=%(refname:short) %(objecttype)"); got != "v0.10.0 commit\n"+next+" tag\nv0.9.0 commit\n" {
		t.Errorf("the origin has %q, want one new annotated tag", got)
	}
}

// shells returns each POSIX shell of this machine once.
func shells(t *testing.T) []string {
	t.Helper()
	found := map[string]string{}
	for _, name := range []string{"sh", "dash", "bash"} {
		if bin, err := exec.LookPath(name); err == nil {
			real, _ := filepath.EvalSymlinks(bin)
			found[real] = bin
		}
	}
	if len(found) == 0 {
		t.Fatal("no shell")
	}
	return slices.Sorted(maps.Values(found))
}

// kit holds the tools that every laptop shares. They are written once, because macOS looks
// at each new program for a while before it runs the first time.
type kit struct{ base, curl, hash, shasum string }

func newKit(t *testing.T) kit {
	t.Helper()
	dir := t.TempDir()
	k := kit{filepath.Join(dir, "base"), filepath.Join(dir, "curl"), filepath.Join(dir, "hash"), filepath.Join(dir, "shasum")}
	for _, d := range []string{k.base, k.curl, k.hash, k.shasum} {
		os.Mkdir(d, 0o755)
	}
	for _, name := range []string{"gzip", "mktemp", "awk", "grep", "find", "head", "tail", "dd", "od", "ls", "chmod", "mkdir", "mv", "rm", "tr", "wc", "readlink"} {
		wrap(t, k.base, name)
	}
	tool(t, k.base, "id", `[ "$1" = -u ] && echo "$FAKE_UID"`)
	tool(t, k.base, "uname", `case $1 in -s) echo "$FAKE_OS" ;; -m) echo "$FAKE_ARCH" ;; esac`)
	tool(t, k.base, "sysctl", `[ "$*" = "-n sysctl.proc_translated" ] && [ -n "$FAKE_ROSETTA" ] && echo "$FAKE_ROSETTA"`)
	tool(t, k.base, "sudo", `echo sudo >>"$HOME/sudo"; exit 1`)
	_, noSum := exec.LookPath("sha256sum")
	_, noPerl := exec.LookPath("shasum")
	switch {
	case noSum != nil:
		wrap(t, k.hash, "shasum")
		wrap(t, k.shasum, "shasum")
	case noPerl != nil: // a small Linux has only sha256sum
		wrap(t, k.hash, "sha256sum")
		tool(t, k.shasum, "shasum", `[ "$*" = "-a 256" ] && PATH='`+os.Getenv("PATH")+`' exec sha256sum`)
	default:
		wrap(t, k.hash, "sha256sum")
		wrap(t, k.shasum, "shasum")
	}
	real, err := exec.LookPath("curl")
	if err != nil {
		t.Fatal("the installer needs curl, and so does its test")
	}
	tool(t, k.curl, "curl", fmt.Sprintf(`[ "$1" = -q ] || { echo "curl reads the config of the user" >&2; exit 99; }
shift
for arg in "$@"; do
	case $arg in
	-L | --location | --location-trusted | -k | --insecure) echo "curl got $arg" >&2; exit 99 ;;
	https://github.com/serhii12/burst/* | %s*) ;;
	*://*) echo "curl may not open $arg" >&2; exit 99 ;;
	esac
done
echo call >>"$SITE_LOG"
exec '%s' -q --noproxy '*' --cacert "$SITE_CA" --connect-to "github.com:443:$SITE" --connect-to "release-assets.githubusercontent.com:443:$SITE" "$@"`, providertest.AssetURL, real))
	return k
}

func tool(t *testing.T, dir, name, body string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
}

// wrap offers a tool of this machine in dir. The tool itself still gets the PATH of the
// machine, because it can be a wrapper that looks for the next one.
func wrap(t *testing.T, dir, name string) {
	t.Helper()
	bin, err := exec.LookPath(name)
	if err != nil {
		t.Fatal(err)
	}
	tool(t, dir, name, "PATH='"+os.Getenv("PATH")+"' exec '"+bin+`' "$@"`)
}

// laptop is one user without burst. Its PATH holds only the tools that a test allows.
type laptop struct {
	t               *testing.T
	kit             kit
	site            *providertest.Releases
	shell           string
	home, own, temp string // own holds tools that replace those of the kit
	path            []string
	env             map[string]string
}

const (
	oldBurst = "#!/bin/sh\necho 'burst 0.0.9'\n"
	otherUID = 65534 // stands in for root, so that no test looks at /usr/local/bin
)

// newBurst is a release that runs on every machine and names its target.
func newBurst(target string) []byte {
	return []byte("#!/bin/sh\n# " + target + "\necho 'burst 9.9.9'\n")
}

func newLaptop(t *testing.T, k kit, shell string) *laptop {
	t.Helper()
	dir, _ := filepath.EvalSymlinks(t.TempDir())
	l := &laptop{t: t, kit: k, site: providertest.NewReleases(t), shell: shell, home: filepath.Join(dir, "my home"), own: filepath.Join(dir, "own"), temp: filepath.Join(dir, "tmp")}
	l.site.Publish("v9.9.9", newBurst)
	for _, d := range []string{l.home, l.own, l.temp} {
		os.Mkdir(d, 0o755)
	}
	uid := os.Geteuid()
	if uid == 0 {
		uid = otherUID
		os.MkdirAll(l.bin(), 0o755)
		os.Chown(l.bin(), uid, uid)
	}
	l.path = []string{l.own, k.base, k.curl, k.hash}
	l.env = map[string]string{"HOME": l.home, "TMPDIR": l.temp, "SITE": l.site.Addr, "SITE_CA": l.site.CertFile, "SITE_LOG": l.log(),
		"FAKE_UID": fmt.Sprint(uid), "FAKE_OS": "Linux", "FAKE_ARCH": "x86_64", "FAKE_ROSETTA": ""}
	return l
}

func (l *laptop) log() string { return filepath.Join(filepath.Dir(l.temp), "curl.log") }

// without takes one directory of the kit off the PATH.
func (l *laptop) without(dir string) {
	l.path = slices.DeleteFunc(l.path, func(d string) bool { return d == dir })
}

func (l *laptop) bin() string { return filepath.Join(l.home, ".local/bin") }

func (l *laptop) tool(name, body string) { tool(l.t, l.own, name, body) }

// old puts an earlier burst in place.
func (l *laptop) old() string {
	os.MkdirAll(l.bin(), 0o755)
	file := filepath.Join(l.bin(), "burst")
	os.WriteFile(file, []byte(oldBurst), 0o755)
	l.chown(file)
	return file
}

// chown gives a file to the user of the laptop, who is not root even when the test is.
func (l *laptop) chown(file string) {
	if os.Geteuid() == 0 {
		os.Lchown(file, otherUID, otherUID)
	}
}

func (l *laptop) command(script string) *exec.Cmd {
	cmd := exec.CommandContext(l.t.Context(), l.shell)
	cmd.Stdin, cmd.Dir = strings.NewReader(script), l.temp
	cmd.Env = []string{"PATH=" + strings.Join(l.path, ":")}
	for k, v := range l.env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	return cmd
}

// install pipes the script into the shell, as the README says. It returns all output.
func (l *laptop) install() (string, error) {
	out, err := l.command(installer(l.t)).CombinedOutput()
	return string(out), err
}

func (l *laptop) calls() int {
	raw, _ := os.ReadFile(l.log())
	return bytes.Count(raw, []byte("\n"))
}

// files lists everything below the home and the temporary directory of the laptop.
func (l *laptop) files() []string {
	var out []string
	for _, root := range []string{l.home, l.temp} {
		filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if rel, _ := filepath.Rel(root, p); rel != "." {
				out = append(out, rel)
			}
			return err
		})
	}
	return out
}

func installer(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), "install.sh"))
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func content(t *testing.T, file string) string {
	t.Helper()
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestInstallScript(t *testing.T) {
	t.Parallel()
	k := newKit(t)
	for _, shell := range shells(t) {
		t.Run(filepath.Base(shell), func(t *testing.T) {
			t.Parallel()
			t.Run("good", func(t *testing.T) { t.Parallel(); goodInstalls(t, k, shell) })
			t.Run("bad", func(t *testing.T) { t.Parallel(); badInstalls(t, k, shell) })
			t.Run("cut off", func(t *testing.T) { t.Parallel(); cutInstalls(t, k, shell) })
			t.Run("stopped", func(t *testing.T) { t.Parallel(); stoppedInstall(t, k, shell) })
		})
	}
	if dist := os.Getenv("BURST_DIST"); dist != "" {
		t.Run("real", func(t *testing.T) { t.Parallel(); realInstall(t, k, dist, os.Getenv("BURST_TAG")) })
	}
}

func goodInstalls(t *testing.T, k kit, shell string) {
	for _, tt := range []struct{ name, os, arch, rosetta, want string }{
		{"mac arm64", "Darwin", "arm64", "", "darwin_arm64"},
		{"mac amd64", "Darwin", "x86_64", "0", "darwin_amd64"},
		{"rosetta", "Darwin", "x86_64", "1", "darwin_arm64"},
		{"linux amd64", "Linux", "x86_64", "", "linux_amd64"},
		{"linux amd64 with a mac answer", "Linux", "amd64", "1", "linux_amd64"},
		{"linux arm64", "Linux", "aarch64", "", "linux_arm64"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			l := newLaptop(t, k, shell)
			l.env["FAKE_OS"], l.env["FAKE_ARCH"], l.env["FAKE_ROSETTA"] = tt.os, tt.arch, tt.rosetta
			rc := []string{".zshrc", ".bashrc", ".profile"}
			for _, name := range rc {
				os.WriteFile(filepath.Join(l.home, name), []byte("mine\n"), 0o644)
			}
			out, err := l.install()
			if err != nil {
				t.Fatalf("%v %s", err, out)
			}
			file := filepath.Join(l.bin(), "burst")
			info, _ := os.Stat(file)
			if content(t, file) != string(newBurst(tt.want)) || info.Mode().Perm() != 0o755 {
				t.Errorf("installed %v %q", info.Mode(), content(t, file))
			}
			for _, want := range []string{"installed burst 9.9.9 at " + file + "\n", `  export PATH="$HOME/.local/bin:$PATH"` + "\n"} {
				if !strings.Contains(out, want) {
					t.Errorf("no %q in %s", want, out)
				}
			}
			if !strings.HasSuffix(out, "\nnext: burst demo\n") {
				t.Errorf("the last line of %s", out)
			}
			for _, name := range rc {
				if content(t, filepath.Join(l.home, name)) != "mine\n" {
					t.Errorf("%s has changed", name)
				}
			}
			if got := l.files(); len(got) != 6 { // three rc files, .local, .local/bin and burst
				t.Errorf("left %v", got)
			}
			name := "burst_v9.9.9_" + tt.want + ".tar.gz"
			want := []string{"github.com/serhii12/burst/releases/latest"}
			for _, f := range []string{"SHA256SUMS", name} {
				want = append(want, "github.com/serhii12/burst/releases/download/v9.9.9/"+f, "release-assets.githubusercontent.com/github-production-release-asset/1/"+f)
			}
			if got := l.site.Requests(); !slices.Equal(got, want) {
				t.Errorf("requests %v", got)
			}
		})
	}
	t.Run("pinned version", func(t *testing.T) {
		t.Parallel()
		l := newLaptop(t, k, shell)
		l.site.Publish("v9.9.8", newBurst)
		l.site.Latest = "v9.9.9"
		l.env["BURST_VERSION"] = "v9.9.8"
		if out, err := l.install(); err != nil {
			t.Fatalf("%v %s", err, out)
		}
		for _, r := range l.site.Requests() {
			if strings.HasSuffix(r, "/latest") {
				t.Error("asked for the latest release")
			}
		}
	})
	t.Run("answer without a redirect", func(t *testing.T) {
		t.Parallel()
		l := newLaptop(t, k, shell)
		l.site.Hook = func(w http.ResponseWriter, r *http.Request) bool {
			body := l.site.Files[filepath.Base(r.URL.Path)]
			if body != nil {
				w.Write(body)
			}
			return body != nil
		}
		if out, err := l.install(); err != nil {
			t.Fatalf("%v %s", err, out)
		}
	})
	t.Run("replaces an old one on the PATH", func(t *testing.T) {
		t.Parallel()
		l := newLaptop(t, k, shell)
		file := l.old()
		l.path = append(l.path, l.bin())
		out, err := l.install()
		if err != nil || content(t, file) != string(newBurst("linux_amd64")) || strings.Contains(out, "export PATH") || strings.Contains(out, "careful") {
			t.Errorf("%v %s", err, out)
		}
	})
	t.Run("another one comes first", func(t *testing.T) {
		t.Parallel()
		l := newLaptop(t, k, shell)
		l.old()
		l.tool("burst", "echo other")
		l.path = append(l.path, l.bin())
		if out, err := l.install(); err != nil || !strings.Contains(out, "careful: "+l.own+"/burst comes first") {
			t.Errorf("%v %s", err, out)
		}
	})
	t.Run("home behind a link of root", func(t *testing.T) {
		t.Parallel()
		l := newLaptop(t, k, shell)
		home, ok := strings.CutPrefix(l.home, "/private")
		if !ok {
			t.Skip("only macOS has /var as a link")
		}
		l.env["HOME"] = home
		if out, err := l.install(); err != nil {
			t.Fatalf("%v %s", err, out)
		}
	})
	t.Run("many gzip headers in the data", func(t *testing.T) {
		t.Parallel()
		l := newLaptop(t, k, shell)
		const header, asset = "\x1f\x8b\x08", "burst_v9.9.9_linux_amd64.tar.gz"
		binary := string(newBurst("linux_amd64")) + "exit 0\n" + strings.Repeat(header+" ", 200)
		var stored bytes.Buffer
		w, _ := gzip.NewWriterLevel(&stored, gzip.NoCompression)
		w.Write(providertest.Tar(providertest.ReleaseMembers([]byte(binary))...))
		w.Close()
		if n := bytes.Count(stored.Bytes(), []byte(header)); n != 201 {
			t.Fatalf("the archive holds %d headers, want 201", n)
		}
		l.site.Files[asset] = stored.Bytes()
		l.site.Sum("v9.9.9")
		log := filepath.Join(filepath.Dir(l.temp), "gzip.log")
		l.tool("gzip", fmt.Sprintf(`echo call >>'%s'; exec '%s/gzip' "$@"`, log, k.base))
		if out, err := l.install(); err != nil || content(t, filepath.Join(l.bin(), "burst")) != binary {
			t.Fatalf("%v %s", err, out)
		}
		if n := strings.Count(content(t, log), "\n"); n > 3 {
			t.Errorf("ran gzip %d times, want at most 3 for any archive", n)
		}
	})
	t.Run("only shasum", func(t *testing.T) {
		t.Parallel()
		l := newLaptop(t, k, shell)
		l.without(k.hash)
		l.path = append(l.path, k.shasum)
		if out, err := l.install(); err != nil {
			t.Fatalf("%v %s", err, out)
		}
	})
}

// badInstalls keeps an old burst in place each time. It must survive byte for byte.
func badInstalls(t *testing.T, k kit, shell string) {
	members := func() []providertest.Member { return providertest.ReleaseMembers(newBurst("linux_amd64")) }
	const asset = "burst_v9.9.9_linux_amd64.tar.gz"
	pack := func(change func([]providertest.Member) []providertest.Member) func(*laptop) {
		return func(l *laptop) {
			l.site.Files[asset] = providertest.Gzip(providertest.Tar(change(members())...))
			l.site.Sum("v9.9.9")
		}
	}
	regzip := func(change func([]byte) []byte) func(*laptop) {
		return func(l *laptop) {
			l.site.Files[asset] = change(bytes.Clone(l.site.Files[asset]))
			l.site.Sum("v9.9.9")
		}
	}
	retar := func(change func([]byte) []byte) func(*laptop) {
		return regzip(func([]byte) []byte { return providertest.Gzip(change(providertest.Tar(members()...))) })
	}
	grow := func(i, size int) func([]providertest.Member) []providertest.Member {
		return func(m []providertest.Member) []providertest.Member {
			m[i].Body, m[i].Size = strings.Repeat("x", size), int64(size)
			return m
		}
	}
	redirect := func(suffix string, to ...string) func(*laptop) {
		return func(l *laptop) {
			l.site.Hook = func(w http.ResponseWriter, r *http.Request) bool {
				if r.Host != "github.com" || !strings.HasSuffix(r.URL.Path, suffix) {
					return false
				}
				w.Header()["Location"] = to
				w.WriteHeader(302)
				return true
			}
		}
	}
	rewrite := func(change func(string) string) func(*laptop) {
		return func(l *laptop) {
			l.site.Files["SHA256SUMS"] = []byte(change(string(l.site.Files["SHA256SUMS"])))
		}
	}
	answer := func(suffix string, reply func(w http.ResponseWriter)) func(*laptop) {
		return func(l *laptop) {
			l.site.Hook = func(w http.ResponseWriter, r *http.Request) bool {
				if !strings.HasSuffix(r.URL.Path, suffix) {
					return false
				}
				reply(w)
				return true
			}
		}
	}
	endless := func(size int) func(w http.ResponseWriter) {
		return func(w http.ResponseWriter) {
			chunk := bytes.Repeat([]byte("x"), 64<<10)
			for sent := 0; sent <= size; sent += len(chunk) {
				w.Write(chunk)
				http.NewResponseController(w).Flush() // chunked, so without a length
			}
		}
	}
	const good, page = providertest.AssetURL + "1/x", "https://github.com/serhii12/burst/releases"
	type attempt struct {
		spoil    func(l *laptop)
		want     string // in the output
		requests int    // at most
	}
	cases := map[string]attempt{
		"no release":              {func(l *laptop) { l.site.Latest = "" }, "no release is published yet", 1},
		"no repo":                 {answer("/latest", func(w http.ResponseWriter) { w.WriteHeader(404) }), "no release is published yet", 1},
		"latest without redirect": {answer("/latest", func(w http.ResponseWriter) { w.WriteHeader(200) }), "HTTP 200", 1},
		"latest elsewhere":        {redirect("/latest", "https://evil.example/serhii12/burst/releases/tag/v9.9.9"), "unexpected", 1},
		"latest of another repo":  {redirect("/latest", "https://github.com/serhii12/burst2/releases/tag/v9.9.9"), "unexpected", 1},
		"latest is a prerelease":  {redirect("/latest", page+"/tag/v9.9.9-rc1"), "unexpected tag", 1},
		"latest is a path":        {redirect("/latest", page+"/tag/../../x"), "unexpected tag", 1},
		"latest twice":            {redirect("/latest", page+"/tag/v9.9.9", page+"/tag/v9.9.8"), "didn't say", 1},

		"redirect to http":         {redirect(asset, "http://release-assets.githubusercontent.com/github-production-release-asset/1/x"), "somewhere unexpected", 4},
		"redirect elsewhere":       {redirect(asset, "https://evil.example/github-production-release-asset/1/x"), "somewhere unexpected", 4},
		"redirect to raw":          {redirect(asset, "https://raw.githubusercontent.com/github-production-release-asset/1/x"), "somewhere unexpected", 4},
		"redirect with a port":     {redirect(asset, "https://release-assets.githubusercontent.com:444/github-production-release-asset/1/x"), "somewhere unexpected", 4},
		"redirect with a user":     {redirect(asset, "https://release-assets.githubusercontent.com@evil.example/github-production-release-asset/1/x"), "somewhere unexpected", 4},
		"redirect to a wrong path": {redirect(asset, "https://release-assets.githubusercontent.com/other/1/x"), "somewhere unexpected", 4},
		"redirect with dots":       {redirect(asset, providertest.AssetURL+"../other/x"), "somewhere unexpected", 4},
		"redirect with %2e":        {redirect(asset, providertest.AssetURL+"%2e%2e/other/x"), "somewhere unexpected", 4},
		"redirect with #":          {redirect(asset, good+"#x"), "somewhere unexpected", 4},
		"redirect with backslash":  {redirect(asset, good+`\x`), "somewhere unexpected", 4},
		"redirect with a space":    {redirect(asset, good+" x"), "somewhere unexpected", 4},
		"redirect twice":           {redirect(asset, good, good), "nowhere", 4},
		"redirect to nothing":      {redirect(asset), "nowhere", 4},
		"redirect again": {answer("/1/"+asset, func(w http.ResponseWriter) {
			w.Header().Set("Location", good)
			w.WriteHeader(302)
		}), "HTTP 302", 5},
		"part of a file":  {answer("/1/"+asset, func(w http.ResponseWriter) { w.WriteHeader(206) }), "HTTP 206", 5},
		"moved for ever":  {answer(asset, func(w http.ResponseWriter) { w.Header().Set("Location", good); w.WriteHeader(301) }), "HTTP 301", 4},
		"asset is gone":   {func(l *laptop) { delete(l.site.Files, asset) }, "HTTP 404", 4},
		"sums are gone":   {func(l *laptop) { delete(l.site.Files, "SHA256SUMS") }, "HTTP 404", 2},
		"sums too large":  {answer("/1/SHA256SUMS", endless(4096)), "", 3},
		"asset too large": {answer("/1/"+asset, endless(32<<20)), "", 5},
		"too large for an old curl": {func(l *laptop) {
			// Before 8.4, curl looked only at Content-Length.
			l.tool("curl", `for arg; do
	shift
	case $arg in
	--max-filesize) skip=1 ;;
	*) if [ -n "$skip" ]; then skip=; else set -- "$@" "$arg"; fi ;;
	esac
done
exec '`+l.kit.curl+`/curl' "$@"`)
			answer("/1/SHA256SUMS", endless(4096))(l)
		}, "is larger than 4096 bytes", 3},
		"cut in the middle": {answer("/1/"+asset, func(w http.ResponseWriter) {
			w.Header().Set("Content-Length", "1000")
			w.Write([]byte("half"))
			panic(http.ErrAbortHandler)
		}), "failed", 5},

		"wrong digest":   {rewrite(swapDigests), "checksum mismatch", 5},
		"sums lack one":  {rewrite(func(s string) string { return strings.Join(strings.SplitAfter(s, "\n")[:3], "") }), "not valid", 3},
		"sums with more": {rewrite(func(s string) string { return s + strings.SplitAfter(s, "\n")[0] }), "not valid", 3},
		"sums doubled": {rewrite(func(s string) string {
			r := strings.SplitAfter(s, "\n")
			return r[0] + r[1] + r[2] + r[2]
		}), "not valid", 3},
		"sums of another tag":  {rewrite(func(s string) string { return strings.ReplaceAll(s, "v9.9.9", "v9.9.8") }), "not valid", 3},
		"sums with 63 digits":  {rewrite(func(s string) string { return s[1:] }), "not valid", 3},
		"sums in upper case":   {rewrite(strings.ToUpper), "not valid", 3},
		"sums with CR":         {rewrite(func(s string) string { return strings.ReplaceAll(s, "\n", "\r\n") }), "not valid", 3},
		"sums with NUL":        {rewrite(func(s string) string { return s[:9] + "\x00" + s[9:] }), "not valid", 3},
		"sums without the end": {rewrite(func(s string) string { return strings.TrimSuffix(s, "\n") }), "not valid", 3},
		"sums are empty":       {rewrite(func(string) string { return " " }), "not valid", 3},

		"no gzip": {func(l *laptop) { l.site.Files[asset] = []byte("plain"); l.site.Sum("v9.9.9") }, "damaged", 5},
		"broken gzip": {func(l *laptop) {
			raw := l.site.Files[asset]
			raw[len(raw)-6] ^= 1
			l.site.Sum("v9.9.9")
		}, "damaged", 5},
		"text after the gzip": {func(l *laptop) { l.site.Files[asset] = append(l.site.Files[asset], "tail"...); l.site.Sum("v9.9.9") }, "damaged", 5},
		"one file more":       {pack(func(m []providertest.Member) []providertest.Member { x := m[2]; x.Name = "x"; return append(m, x) }), "unexpected files", 5},
		"one file less":       {pack(func(m []providertest.Member) []providertest.Member { return m[:2] }), "unexpected files", 5},
		"other order":         {pack(func(m []providertest.Member) []providertest.Member { m[0], m[1] = m[1], m[0]; return m }), "unexpected files", 5},
		"path escape":         {pack(func(m []providertest.Member) []providertest.Member { m[2].Name = "../README.md"; return m }), "unexpected files", 5},
		"symlink": {pack(func(m []providertest.Member) []providertest.Member {
			m[0].Header, m[0].Body = tar.Header{Name: "burst", Typeflag: tar.TypeSymlink, Linkname: "/bin/sh", Format: tar.FormatUSTAR}, ""
			return m
		}), "more than regular files", 5},
		"fifo": {pack(func(m []providertest.Member) []providertest.Member {
			m[1].Header, m[1].Body = tar.Header{Name: "LICENSE", Typeflag: tar.TypeFifo, Format: tar.FormatUSTAR}, ""
			return m
		}), "more than regular files", 5},
		"hard link": {pack(func(m []providertest.Member) []providertest.Member {
			m[2].Header, m[2].Body = tar.Header{Name: "README.md", Typeflag: tar.TypeLink, Linkname: "LICENSE", Format: tar.FormatUSTAR}, ""
			return m
		}), "more than regular files", 5},
		"second gzip":        {regzip(func(raw []byte) []byte { return append(raw, raw...) }), "damaged", 5},
		"empty gzip last":    {regzip(func(raw []byte) []byte { return append(raw, providertest.Gzip(nil)...) }), "damaged", 5},
		"empty gzip first":   {regzip(func(raw []byte) []byte { return append(providertest.Gzip(nil), raw...) }), "damaged", 5},
		"empty gzip between": {regzip(func(raw []byte) []byte { return slices.Concat(raw, providertest.Gzip(nil), raw) }), "damaged", 5},
		"empty gzips around": {regzip(func(raw []byte) []byte { return slices.Concat(providertest.Gzip(nil), raw, providertest.Gzip(nil)) }), "damaged", 5},
		"long empty gzip first": {regzip(func(raw []byte) []byte {
			var empty bytes.Buffer
			w := gzip.NewWriter(&empty)
			for range 1000 {
				w.Flush() // one more block without data
			}
			w.Close()
			return append(empty.Bytes(), raw...)
		}), "damaged", 5},
		"gzip with a file name": {regzip(func(raw []byte) []byte {
			raw[3] = 8
			return slices.Concat(raw[:10], []byte("burst.tar\x00"), raw[10:])
		}), "damaged", 5},
		"zero after the gzip": {regzip(func(raw []byte) []byte { return append(raw, 0) }), "damaged", 5},
		"PAX": {pack(func(m []providertest.Member) []providertest.Member {
			m[0].Format, m[0].PAXRecords = tar.FormatPAX, map[string]string{"comment": "x"}
			return m
		}), "unexpected files", 5},
		"GNU":                {pack(func(m []providertest.Member) []providertest.Member { m[1].Format = tar.FormatGNU; return m }), "not a plain USTAR", 5},
		"wrong header sum":   {retar(func(raw []byte) []byte { raw[265] ^= 1; return raw }), "not a plain USTAR", 5},
		"text in the header": {retar(func(raw []byte) []byte { raw[20] ^= 'x'; raw[148+5]++; return raw }), "not a plain USTAR", 5},
		"text after the tar": {retar(func(raw []byte) []byte { return append(raw, "x"...) }), "unexpected files", 5},
		"second tar":         {retar(func(raw []byte) []byte { return append(raw, raw...) }), "unexpected files", 5},
		"tar without an end": {retar(func(raw []byte) []byte { return raw[:len(raw)-1024] }), "damaged", 5},
		"cut tar":            {retar(func(raw []byte) []byte { return raw[:700] }), "", 5},
		"large licence":      {pack(grow(1, 1<<20+1)), "LICENSE in the archive has a wrong size", 5},
		"large readme":       {pack(grow(2, 1<<20+1)), "README.md in the archive has a wrong size", 5},
		"large binary":       {pack(grow(0, 64<<20+1)), "burst in the archive has a wrong size", 5},
		"empty binary":       {pack(func([]providertest.Member) []providertest.Member { return providertest.ReleaseMembers(nil) }), "wrong size", 5},
		"binary that can't run": {pack(func([]providertest.Member) []providertest.Member {
			return providertest.ReleaseMembers([]byte("#!/nonexistent/loader\n"))
		}), "doesn't run", 5},
		"binary that fails": {pack(func([]providertest.Member) []providertest.Member {
			return providertest.ReleaseMembers([]byte("#!/bin/sh\nexit 126\n"))
		}), "doesn't run", 5},

		"no hash tool":        {func(l *laptop) { l.without(k.hash) }, "neither sha256sum nor shasum", 0},
		"broken hash tool":    {func(l *laptop) { l.tool("sha256sum", "exit 1") }, "hash tool failed", 3},
		"silent hash tool":    {func(l *laptop) { l.tool("sha256sum", ":") }, "hash tool failed", 3},
		"no curl":             {func(l *laptop) { l.without(k.curl) }, "no curl", 0},
		"other system":        {func(l *laptop) { l.env["FAKE_OS"] = "FreeBSD" }, "macOS and Linux only", 0},
		"other processor":     {func(l *laptop) { l.env["FAKE_ARCH"] = "riscv64" }, "no build for this processor", 0},
		"empty HOME":          {func(l *laptop) { l.env["HOME"] = "" }, "absolute path", 0},
		"relative HOME":       {func(l *laptop) { l.env["HOME"] = "home" }, "absolute path", 0},
		"HOME with dots":      {func(l *laptop) { l.env["HOME"] = l.home + "/../x" }, "'..'", 0},
		"HOME with a line":    {func(l *laptop) { l.env["HOME"] = l.home + "\nx" }, "control character", 0},
		"open to a group":     {func(l *laptop) { os.Chmod(l.bin(), 0o775) }, "your own directory", 0},
		"open to all":         {func(l *laptop) { os.Chmod(l.bin(), 0o757) }, "your own directory", 0},
		"open above":          {func(l *laptop) { os.Chmod(filepath.Dir(l.bin()), 0o777) }, "no other user may write to it", 0},
		"group above":         {func(l *laptop) { os.Chmod(l.home, 0o775) }, "no other user may write to it", 0},
		"own sticky above":    {func(l *laptop) { os.Chmod(l.home, 0o777|os.ModeSticky); l.chown(l.home) }, "no other user may write to it", 0},
		"dir of another user": {func(l *laptop) { l.env["FAKE_UID"] = "4242" }, "your own directory", 0},
	}
	for i, name := range []string{"burst", "LICENSE", "README.md"} {
		for field, change := range map[string]func(*tar.Header){
			"mode 0600":     func(h *tar.Header) { h.Mode = 0o600 },
			"mode 0777":     func(h *tar.Header) { h.Mode = 0o777 },
			"setuid":        func(h *tar.Header) { h.Mode |= 0o4000 },
			"mode of other": func(h *tar.Header) { h.Mode ^= 0o755 ^ 0o644 },
			"uid 501":       func(h *tar.Header) { h.Uid = 501 },
			"gid 501":       func(h *tar.Header) { h.Gid = 501 },
			"a time":        func(h *tar.Header) { h.ModTime = time.Unix(1, 0) },
		} {
			cases[name+" with "+field] = attempt{pack(func(m []providertest.Member) []providertest.Member {
				change(&m[i].Header)
				return m
			}), name + " in the archive has a wrong mode, owner or time", 5}
		}
	}
	for _, tag := range append(hostileTags(), "") {
		cases[fmt.Sprintf("version %q", tag)] = attempt{func(l *laptop) { l.env["BURST_VERSION"] = tag }, "BURST_VERSION must look like", 0}
	}
	for name, tt := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			l := newLaptop(t, k, shell)
			file := l.old()
			tt.spoil(l)
			had := l.files()
			out, err := l.install()
			matched := strings.Contains(out, tt.want)
			if !matched && name == "latest twice" {
				matched = strings.Contains(out, "Multiple Location headers")
			}
			if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 1 || !matched {
				t.Errorf("%v, want exit 1 with %q\n%s", err, tt.want, out)
			}
			if n := l.calls(); n > tt.requests {
				t.Errorf("%d requests, want at most %d", n, tt.requests)
			}
			if content(t, file) != oldBurst {
				t.Error("the old burst has changed")
			}
			if got := l.files(); !slices.Equal(got, had) {
				t.Errorf("left %v, had %v", got, had)
			}
			if strings.Contains(out, "sig=secret") {
				t.Errorf("shows a signed URL: %s", out)
			}
		})
	}

	// These have something else than a regular file where burst goes.
	for name, tt := range map[string]struct {
		put  func(file string)
		want string
	}{
		"symlink":       {func(f string) { os.Symlink("/bin/sh", f) }, "is a symlink; refusing to replace"},
		"dangling link": {func(f string) { os.Symlink("/nowhere", f) }, "is a symlink; refusing to replace"},
		"homebrew":      {func(f string) { os.Symlink("../Cellar/burst/1.0.0/bin/burst", f) }, "run: brew upgrade burst"},
		"homebrew opt":  {func(f string) { os.Symlink("/opt/homebrew/opt/burst/bin/burst", f) }, "run: brew upgrade burst"},
		"own opt":       {func(f string) { os.Symlink("/opt/burst/bin/burst", f) }, "is a symlink; refusing to replace"},
		"directory":     {func(f string) { os.Mkdir(f, 0o755) }, "not a regular file"},
		"fifo":          {func(f string) { syscall.Mkfifo(f, 0o600) }, "not a regular file"},
	} {
		t.Run("target is a "+name, func(t *testing.T) {
			t.Parallel()
			l := newLaptop(t, k, shell)
			file := l.old()
			os.Remove(file)
			tt.put(file)
			before, _ := os.Lstat(file)
			out, err := l.install()
			after, _ := os.Lstat(file)
			if err == nil || !strings.Contains(out, tt.want) || l.calls() != 0 || !os.SameFile(before, after) || len(l.files()) != 3 {
				t.Errorf("%v %v %s", err, l.files(), out)
			}
		})
	}
	t.Run("symlink above", func(t *testing.T) {
		t.Parallel()
		l := newLaptop(t, k, shell)
		link := filepath.Join(l.home, ".local")
		os.RemoveAll(link)
		os.Symlink(l.temp, link)
		l.chown(link)
		out, err := l.install()
		if err == nil || !strings.Contains(out, link+" is a symlink") || l.calls() != 0 {
			t.Errorf("%v %s", err, out)
		}
		if left, _ := os.ReadDir(l.temp); len(left) != 0 {
			t.Errorf("wrote %v through the link", left)
		}
	})

	// These change the place while the archive is on its way.
	for name, tt := range map[string]struct {
		change func(l *laptop, file string)
		want   string
	}{
		"another burst": {func(l *laptop, file string) { os.Remove(file); l.old() }, "has changed during the download"},
		"no burst":      {func(_ *laptop, file string) { os.Remove(file) }, "has changed during the download"},
		"homebrew":      {func(_ *laptop, file string) { os.Remove(file); os.Symlink("../Cellar/burst/1.0.0/bin/burst", file) }, "run: brew upgrade burst"},
		"open above":    {func(l *laptop, _ string) { os.Chmod(filepath.Dir(l.bin()), 0o777) }, "no other user may write to it"},
		"a symlink": {func(l *laptop, _ string) {
			os.Rename(l.bin(), l.bin()+"2")
			os.Symlink(l.bin()+"2", l.bin())
			l.chown(l.bin())
		}, "is a symlink"},
		"another directory": {func(l *laptop, _ string) {
			os.Rename(l.bin(), l.bin()+"2")
			os.Mkdir(l.bin(), 0o755)
			l.chown(l.bin())
			held, _ := os.ReadDir(l.bin() + "2")
			for _, e := range held {
				os.Rename(filepath.Join(l.bin()+"2", e.Name()), filepath.Join(l.bin(), e.Name()))
			}
		}, "has changed during the download"},
	} {
		t.Run("meanwhile "+name, func(t *testing.T) {
			t.Parallel()
			l := newLaptop(t, k, shell)
			file := l.old()
			l.site.Hook = func(_ http.ResponseWriter, r *http.Request) bool {
				if strings.HasSuffix(r.URL.Path, "/1/"+asset) {
					tt.change(l, file)
				}
				return false
			}
			out, err := l.install()
			if err == nil || !strings.Contains(out, tt.want) || strings.Contains(out, "installed burst") {
				t.Errorf("%v, want %q in %s", err, tt.want, out)
			}
			if raw, _ := os.ReadFile(file); bytes.Equal(raw, newBurst("linux_amd64")) {
				t.Error("installed it all the same")
			}
			for _, f := range l.files() {
				if strings.Contains(f, "/.burst.") {
					t.Errorf("left %s", f)
				}
			}
		})
	}
	t.Run("gzip bomb", func(t *testing.T) {
		t.Parallel()
		l := newLaptop(t, k, shell)
		file := l.old()
		whole := filepath.Join(filepath.Dir(l.temp), "whole")
		l.tool("gzip", fmt.Sprintf(`dd if=/dev/zero bs=1048576 count=100 2>/dev/null && : >'%s'`, whole))
		if out, err := l.install(); err == nil || !strings.Contains(out, "too large") || content(t, file) != oldBurst {
			t.Errorf("%v %s", err, out)
		}
		if _, err := os.Stat(whole); err == nil {
			t.Error("unpacked all 100 MiB, want a stop at the limit")
		}
	})
	t.Run("directory is a symlink", func(t *testing.T) {
		t.Parallel()
		l := newLaptop(t, k, shell)
		os.RemoveAll(filepath.Join(l.home, ".local"))
		os.Mkdir(filepath.Join(l.home, ".local"), 0o755)
		os.Symlink(l.temp, l.bin())
		if out, err := l.install(); err == nil || !strings.Contains(out, "is a symlink") || l.calls() != 0 {
			t.Errorf("%v %s", err, out)
		}
	})
}

// swapDigests gives each archive the digest of another one.
func swapDigests(s string) string {
	rows := strings.SplitAfter(s, "\n")[:4]
	out := ""
	for i, row := range rows {
		out += rows[(i+1)%4][:64] + row[64:]
	}
	return out
}

// cutInstalls runs the first part of the script, as a broken download would.
func cutInstalls(t *testing.T, k kit, shell string) {
	l := newLaptop(t, k, shell)
	script := installer(t)
	const last = "main \"$@\"\n"
	if !strings.HasSuffix(script, "}\n\n"+last) || strings.Count(script, last) != 1 {
		t.Fatal("the last line must be the only one that starts anything")
	}
	had := l.files()
	body := len(script) - len(last)
	for i := 1; i <= 20; i++ {
		out, _ := l.command(script[:body*i/20]).CombinedOutput()
		if got := l.files(); !slices.Equal(got, had) || l.calls() != 0 {
			t.Fatalf("%d of %d bytes left %v after %d requests: %s", body*i/20, len(script), got, l.calls(), out)
		}
	}
}

// stoppedInstall sends the signal of Ctrl-C while the archive is on its way.
func stoppedInstall(t *testing.T, k kit, shell string) {
	l := newLaptop(t, k, shell)
	file := l.old()
	had := l.files()
	started := make(chan struct{})
	l.site.Hook = func(w http.ResponseWriter, r *http.Request) bool {
		if !strings.HasSuffix(r.URL.Path, "/1/burst_v9.9.9_linux_amd64.tar.gz") {
			return false
		}
		w.Header().Set("Content-Length", "1000")
		w.Write([]byte("half"))
		http.NewResponseController(w).Flush()
		close(started)
		<-r.Context().Done()
		return true
	}
	cmd := l.command(installer(t))
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(30 * time.Second):
		t.Error("no download has started")
	}
	syscall.Kill(-cmd.Process.Pid, syscall.SIGINT)
	err := cmd.Wait()
	if got := l.files(); err == nil || !slices.Equal(got, had) || content(t, file) != oldBurst {
		t.Errorf("%v left %v %s", err, got, out.String())
	}
}

// realInstall takes the archives that a release is about to publish, on the real platform.
func realInstall(t *testing.T, k kit, dist, tag string) {
	for _, shell := range shells(t) {
		l := newLaptop(t, k, shell)
		l.site.Latest = tag
		clear(l.site.Files)
		l.site.Files["SHA256SUMS"] = []byte(content(t, filepath.Join(dist, "SHA256SUMS")))
		for _, target := range providertest.Targets() {
			name := providertest.AssetName(tag, target)
			l.site.Files[name] = []byte(content(t, filepath.Join(dist, name)))
		}
		wrap(t, l.own, "uname")
		if _, err := exec.LookPath("sysctl"); err == nil {
			wrap(t, l.own, "sysctl")
		}
		out, err := l.install()
		if err != nil {
			t.Fatalf("%v %s", err, out)
		}
		got, err := exec.Command(filepath.Join(l.bin(), "burst"), "version").Output()
		if want := "burst " + strings.TrimPrefix(tag, "v") + "\n"; err != nil || string(got) != want {
			t.Errorf("%s: installed %q, want %q (%v)", shell, got, want, err)
		}
	}
}

// TestDocsMatchTheProgram keeps the README from promising what doesn't exist.
func TestDocsMatchTheProgram(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	readme := content(t, filepath.Join(root, "README.md"))
	commands := regexp.MustCompile(`(?m)(?:^|[`+"`"+`|] ?|&& )burst ([a-z]+)`).FindAllStringSubmatch(readme, -1)
	if len(commands) < 20 {
		t.Fatalf("found only %d commands", len(commands))
	}
	for _, c := range commands {
		if !strings.Contains(usage, "\n  burst "+c[1]) {
			t.Errorf("the README shows burst %s, and burst help doesn't", c[1])
		}
	}
	for _, name := range regexp.MustCompile(`(?m)^  burst ([a-z]+)`).FindAllStringSubmatch(usage, -1) {
		var out, errs bytes.Buffer
		Main(t.Context(), Env{Args: []string{name[1], "-h"}, Stdout: &out, Stderr: &errs, policyPath: "/nonexistent"})
		if strings.Contains(errs.String(), "unknown command") {
			t.Errorf("burst help shows burst %s, which doesn't exist", name[1])
		}
	}
	if regexp.MustCompile(`--check.*&&`).MatchString(readme) {
		t.Error("the README applies a patch that nobody has looked at")
	}
	for _, target := range regexp.MustCompile(`(?m)^make ([a-z-]+)`).FindAllStringSubmatch(readme, -1) {
		if !strings.Contains(content(t, filepath.Join(root, "Makefile")), "\n"+target[1]+":") {
			t.Errorf("the README shows make %s", target[1])
		}
	}
	lower := strings.ToLower(readme)
	for _, old := range []string{"not tested live", "called live yet", "## status", "(#status)"} {
		if strings.Contains(lower, old) {
			t.Errorf("the README still says %q", old)
		}
	}
	_, err := os.Stat(filepath.Join(root, "skills/burst/SKILL.md"))
	if shown := strings.Contains(readme, "npx skills add serhii12/burst"); shown != (err == nil) {
		t.Errorf("the README shows the skill: %v, and the skill is there: %v", shown, err == nil)
	}
	for _, want := range []string{"curl -fsSL https://raw.githubusercontent.com/serhii12/burst/main/install.sh | sh\n", "| BURST_VERSION=v1.2.3 sh\n", "gh attestation verify", "\n## Live checks (`make live`)\n", "](#live-checks-make-live)"} {
		if !strings.Contains(readme, want) {
			t.Errorf("the README has no %q", want)
		}
	}
}

// TestReleaseContract compares what the scripts, the workflow and the code each say about a
// release. The limits are checked next to their constants, in internal/release.
func TestReleaseContract(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	const number = `(0|[1-9][0-9]{0,8})`
	for file, wants := range map[string][]string{
		"install.sh":                    {"repo=https://github.com/serhii12/burst\n", "assets=" + providertest.AssetURL + "\n", "asset=burst_${tag}_${os}_${arch}.tar.gz", "/releases/download/$tag/SHA256SUMS"},
		".github/release/package.sh":    {"name=burst_${tag}_${os}_${arch}.tar.gz", "darwin/amd64 darwin/arm64 linux/amd64 linux/arm64"},
		".github/release/formula.sh":    {"url=https://github.com/serhii12/burst/releases/download/$tag/burst_$tag\n"},
		".github/workflows/release.yml": {"sh .github/release/package.sh \"$TAG\"", "sh .github/release/formula.sh \"$TAG\""},
		"internal/release/release.go":   {`"https://github.com"`, `"/serhii12/burst/releases"`, `"` + providertest.AssetURL + `"`},
		"Makefile":                      {"darwin/arm64 darwin/amd64 linux/amd64 linux/arm64"},
	} {
		text := content(t, filepath.Join(root, file))
		if !strings.HasSuffix(file, ".go") {
			wants = append(wants, "v"+number+`\.`+number+`\.`+number)
		}
		for _, want := range wants {
			if !strings.Contains(text, want) {
				t.Errorf("%s has no %q", file, want)
			}
		}
	}
}

// TestReleaseWorkflow checks what keeps a stolen step from publishing a release.
func TestReleaseWorkflow(t *testing.T) {
	t.Parallel()
	text := content(t, filepath.Join(repoRoot(t), ".github/workflows/release.yml"))
	_, body, _ := strings.Cut(text, "\njobs:\n")
	parts := regexp.MustCompile(`(?m)^  ([a-z]+):\n`).Split(body, -1)[1:]
	names := regexp.MustCompile(`(?m)^  ([a-z]+):\n`).FindAllStringSubmatch(body, -1)
	if len(names) != 5 || !strings.Contains(text, "\non:\n  push:\n    tags: [\"v*\"]\n\npermissions:\n  contents: read\n") {
		t.Fatalf("%d jobs, or another trigger", len(names))
	}
	allowed := map[string]string{"build": "contents: read", "attest": "contents: read,id-token: write,attestations: write", "publish": "contents: write", "tap": "", "smoke": "contents: read"}
	for i, job := range parts {
		name := names[i][1]
		if !strings.Contains(job, "    if: github.repository == 'serhii12/burst'\n") {
			t.Errorf("%s runs in a fork", name)
		}
		var got []string
		if _, block, ok := strings.Cut(job, "\n    permissions:\n"); ok {
			for line := range strings.Lines(block) {
				if !strings.HasPrefix(line, "      ") {
					break
				}
				got = append(got, strings.TrimSpace(line))
			}
		} else if !strings.Contains(job, "\n    permissions: {}\n") {
			t.Errorf("%s has no permissions of its own", name)
		}
		if strings.Join(got, ",") != allowed[name] {
			t.Errorf("%s may %v, want %q", name, got, allowed[name])
		}
		if checkout := strings.Count(job, "actions/checkout@"); checkout != strings.Count(job, "persist-credentials: false") || checkout > 0 && !slices.Contains(got, "contents: read") {
			t.Errorf("%s has %d checkouts", name, checkout)
		}
		if (name == "attest" || name == "publish" || name == "tap") && (strings.Contains(job, "actions/checkout@") || !regexp.MustCompile(`(?s)actions/download-artifact@.*sha256sum --check --strict`).MatchString(job)) {
			t.Errorf("%s takes something else than the checked files of the build", name)
		}
		if name != "tap" && strings.Contains(job, "secrets.") {
			t.Errorf("%s holds a secret", name)
		}
	}
	for _, uses := range regexp.MustCompile(`uses: (.*)`).FindAllStringSubmatch(text, -1) {
		if !regexp.MustCompile(`^[\w./-]+@[0-9a-f]{40} # v\d+\.\d+\.\d+$`).MatchString(uses[1]) {
			t.Errorf("%s is not pinned", uses[1])
		}
	}
	for _, run := range regexp.MustCompile(`(?m)^( +)run:(?: [|>])?(.*\n(?:\s*\n|(?: {10,}).*\n)*)`).FindAllStringSubmatch(text, -1) {
		if strings.Contains(run[2], "${{") {
			t.Errorf("a script holds an expression:\n%s", run[2])
		}
	}
	if ci := content(t, filepath.Join(repoRoot(t), ".github/workflows/ci.yml")); !strings.Contains(ci, "needs: [test, sdk, shell, secrets]") {
		t.Error("CI passes without the check of the shell scripts or of the SDKs")
	}
}
