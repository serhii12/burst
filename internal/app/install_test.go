package app

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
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

// platforms lists the release targets in the order of SHA256SUMS.
func platforms() []string {
	return []string{"darwin_amd64", "darwin_arm64", "linux_amd64", "linux_arm64"}
}

// sums writes a SHA256SUMS whose digests are easy to tell apart.
func sums(tag string) string {
	var b strings.Builder
	for i, p := range platforms() {
		fmt.Fprintf(&b, "%s  burst_%s_%s.tar.gz\n", strings.Repeat(string("abcd"[i]), 64), tag, p)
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
	for i, p := range platforms() {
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
