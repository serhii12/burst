package source

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func TestMain(m *testing.M) { providertest.Main(m) }

type repo struct {
	t   *testing.T
	dir string
}

func (r repo) git(args ...string) string {
	r.t.Helper()
	cmd := exec.Command("git", append([]string{"-c", "protocol.file.allow=always"}, args...)...)
	cmd.Dir = r.dir
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=/dev/null", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1",
		"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@t", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@t"}
	out, err := cmd.CombinedOutput()
	if err != nil {
		r.t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func (r repo) write(name, data string) {
	r.t.Helper()
	p := filepath.Join(r.dir, name)
	os.MkdirAll(filepath.Dir(p), 0o755)
	if err := os.WriteFile(p, []byte(data), 0o644); err != nil {
		r.t.Fatal(err)
	}
}

func newRepo(t *testing.T, args ...string) repo {
	dir, _ := filepath.EvalSymlinks(t.TempDir())
	r := repo{t, dir}
	r.git(append([]string{"init", "-q", "-b", "main"}, args...)...)
	return r
}

func (r repo) commit() { r.git("add", "-A", "-f"); r.git("commit", "-q", "-m", "c") }

func options(t *testing.T, r repo) Options {
	return Options{Repo: r.dir, Dir: t.TempDir(), MaxFile: 64 << 20, MaxBytes: 512 << 20}
}

// untar returns the content of each file, with "x:" in front of executables.
func untar(t *testing.T, m Manifest, dir string) map[string]string {
	t.Helper()
	raw, err := os.ReadFile(m.TarPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	if sum := sha256.Sum256(raw); hex.EncodeToString(sum[:]) != m.SHA256 || int64(len(raw)) != m.Bytes {
		t.Error("manifest doesn't describe the archive")
	}
	zr, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for tr := tar.NewReader(zr); ; {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		if h.Uid != 0 || h.Gid != 0 || h.Uname != "" || h.ModTime.Unix() != 0 {
			t.Errorf("%s leaks metadata: %+v", h.Name, h)
		}
		b, _ := io.ReadAll(tr)
		v := string(b)
		if h.Mode == 0o755 {
			v = "x:" + v
		}
		if h.Typeflag == tar.TypeSymlink {
			v = "link:" + h.Linkname
		}
		out[h.Name] = v
	}
}

// snapshot digests every file below .git, with its time. Git refreshes the time
// of an object that it finds again, so there only the bytes count.
func snapshot(t *testing.T, dir string) map[string]string {
	out := map[string]string{}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(p)
		info, _ := d.Info()
		out[p] = fmt.Sprintf("%x", sha256.Sum256(b))
		if !strings.Contains(p, "/objects/") {
			out[p] += " " + info.ModTime().String()
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestExportDirtyTree(t *testing.T) {
	long := strings.Repeat("deep/", 30) + "ünïcode name.txt"
	for _, format := range []string{"sha1", "sha256"} {
		t.Run(format, func(t *testing.T) {
			sub := newRepo(t, "--object-format="+format)
			sub.write("s.txt", "s")
			sub.commit()
			r := newRepo(t, "--object-format="+format)
			r.write("clean.txt", "clean\n")
			r.write("staged.txt", "old\n")
			r.write("edited.txt", "old\n")
			r.write("deleted.txt", "x\n")
			r.write("crlf.txt", "a\r\nb\r\n")
			r.write(long, "far\n")
			r.write(".env", "TOKEN=x\n")
			r.write("a/.env.example", "TOKEN=\n")
			r.write("certs/server.PEM", "x\n")
			r.write("private.cfg", "x\n")
			r.write("big.bin", strings.Repeat("b", 2000))
			r.write("tool", "#!/bin/sh\n")
			os.Chmod(filepath.Join(r.dir, "tool"), 0o755)
			os.Symlink("clean.txt", filepath.Join(r.dir, "good-link"))
			os.Symlink("/etc/passwd", filepath.Join(r.dir, "bad-link"))
			r.git("submodule", "--quiet", "add", sub.dir, "vendor/sub")
			r.commit()
			r.write("staged.txt", "staged\n")
			r.git("add", "staged.txt")
			r.write("edited.txt", "edited\n")
			os.Remove(filepath.Join(r.dir, "deleted.txt"))
			r.write("untracked.txt", "secret plans\n")
			r.write("new/wanted.txt", "wanted\n")
			before := snapshot(t, filepath.Join(r.dir, ".git"))

			o := options(t, r)
			o.MaxFile, o.Deny, o.Include = 1000, []string{"private.*"}, []string{"new/wanted.txt"}
			m, err := Export(t.Context(), o)
			if err != nil {
				t.Fatal(err)
			}
			want := map[string]string{
				"clean.txt": "clean\n", "staged.txt": "staged\n", "edited.txt": "edited\n", "crlf.txt": "a\r\nb\r\n", long: "far\n",
				"a/.env.example": "TOKEN=\n", "tool": "x:#!/bin/sh\n", "new/wanted.txt": "wanted\n",
				".gitmodules": "[submodule \"vendor/sub\"]\n\tpath = vendor/sub\n\turl = " + sub.dir + "\n",
			}
			if got := untar(t, m, o.Dir); !maps.Equal(got, want) {
				t.Errorf("got  %q\nwant %q", got, want)
			}
			var dropped []string
			for _, d := range m.Dropped {
				dropped = append(dropped, d.Path+"="+d.Reason)
			}
			if wantDrop := []string{".env=denied", "bad-link=symlink", "big.bin=too_large", "certs/server.PEM=denied", "good-link=symlink", "private.cfg=denied", "vendor/sub=submodule"}; !slices.Equal(dropped, wantDrop) {
				t.Errorf("dropped %q", dropped)
			}
			after := snapshot(t, filepath.Join(r.dir, ".git"))
			for p := range after {
				if before[p] != after[p] {
					t.Errorf("%s changed: %q to %q", p, before[p], after[p])
				}
			}
			if len(before) != len(after) {
				t.Error("a file in .git is gone")
			}
			if m.ObjectFormat != format || m.Files != len(want) {
				t.Errorf("%+v", m)
			}
			if back, err := Load(t.Context(), o.Dir); err != nil || back.BaseTree != m.BaseTree {
				t.Errorf("Load: %+v %v", back, err)
			}
			if _, err := os.Stat(filepath.Join(o.Dir, "tmp")); err == nil {
				t.Error("tmp is left")
			}
			// Deterministic, and symlinks on request.
			o2 := o
			o2.Dir, o2.AllowSymlinks = t.TempDir(), true
			m2, err := Export(t.Context(), o2)
			if err != nil {
				t.Fatal(err)
			}
			got := untar(t, m2, o2.Dir)
			if got["good-link"] != "link:clean.txt" || got["bad-link"] != "" {
				t.Errorf("links: %q %q", got["good-link"], got["bad-link"])
			}
			o3 := o
			o3.Dir = t.TempDir()
			if m3, err := Export(t.Context(), o3); err != nil || m3.SHA256 != m.SHA256 {
				t.Errorf("not deterministic: %v", err)
			}
			o3.Dir, o3.Strict = t.TempDir(), true
			if _, err := Export(t.Context(), o3); err == nil {
				t.Error("--strict let a submodule pass")
			}
		})
	}
}

func TestEditInTheSameTickIsSeen(t *testing.T) {
	r := newRepo(t)
	r.write("a.txt", "one\n")
	r.commit()
	// Same size and same mtime as the index file: only the racy check of Git,
	// which needs the real index time, can notice this edit.
	idx, _ := os.Stat(filepath.Join(r.dir, ".git", "index"))
	p := filepath.Join(r.dir, "a.txt")
	os.Chtimes(p, idx.ModTime(), idx.ModTime())
	r.git("update-index", "--refresh")
	os.Chtimes(filepath.Join(r.dir, ".git", "index"), idx.ModTime(), idx.ModTime())
	f, _ := os.OpenFile(p, os.O_WRONLY, 0)
	f.WriteString("two\n")
	f.Close()
	os.Chtimes(p, idx.ModTime(), idx.ModTime())
	o := options(t, r)
	m, err := Export(t.Context(), o)
	if err != nil {
		t.Fatal(err)
	}
	if got := untar(t, m, o.Dir)["a.txt"]; got != "two\n" {
		t.Fatalf("exported stale content %q", got)
	}
}

func TestLinkedWorktreeAndUnbornBranch(t *testing.T) {
	r := newRepo(t)
	r.write("a.txt", "main\n")
	r.commit()
	wt := filepath.Join(filepath.Dir(r.dir), "wt-"+filepath.Base(r.dir))
	r.git("worktree", "add", "-q", "-b", "feat", wt)
	w := repo{t, wt}
	w.write("a.txt", "feature\n")
	o := options(t, w)
	m, err := Export(t.Context(), o)
	if err != nil || untar(t, m, o.Dir)["a.txt"] != "feature\n" {
		t.Fatalf("%+v %v", m, err)
	}
	empty := newRepo(t)
	o = options(t, empty)
	if m, err = Export(t.Context(), o); err != nil || m.Files != 0 {
		t.Fatalf("unborn: %+v %v", m, err)
	}
}

func TestRefusedRepos(t *testing.T) {
	base := func(t *testing.T) repo {
		r := newRepo(t)
		r.write("d/a.txt", "a\n")
		r.commit()
		return r
	}
	tests := []struct {
		name string
		make func(t *testing.T, r repo, o *Options)
		want string
	}{
		{"conflict", func(_ *testing.T, r repo, _ *Options) {
			oid := r.git("rev-parse", "HEAD:d/a.txt")
			cmd := exec.Command("git", "update-index", "--index-info")
			cmd.Dir, cmd.Stdin = r.dir, strings.NewReader(fmt.Sprintf("100644 %s 1\tc\n100644 %s 2\tc\n", oid, oid))
			cmd.Run()
		}, "merge conflicts"},
		{"sparse", func(_ *testing.T, r repo, _ *Options) { r.git("config", "core.sparseCheckout", "true") }, "sparse"},
		{"split index", func(_ *testing.T, r repo, _ *Options) { r.git("update-index", "--split-index") }, "split"},
		{"subdirectory", func(_ *testing.T, r repo, o *Options) { o.Repo = filepath.Join(r.dir, "d") }, "not the top"},
		{"bare", func(t *testing.T, _ repo, o *Options) { o.Repo = newRepo(t, "--bare").dir }, "working tree"},
		{"no repo", func(t *testing.T, _ repo, o *Options) { o.Repo = t.TempDir() }, "not inside"},
		{"too large", func(_ *testing.T, _ repo, o *Options) { o.MaxBytes = 20 }, "larger than 20"},
		{"include escape", func(_ *testing.T, _ repo, o *Options) { o.Include = []string{"../x"} }, "clean path"},
		{"include denied", func(_ *testing.T, r repo, o *Options) { r.write(".env", ""); o.Include = []string{".env"} }, "deny rule"},
		{"include symlink", func(_ *testing.T, r repo, o *Options) {
			os.Symlink("/etc", filepath.Join(r.dir, "l"))
			o.Include = []string{"l/hosts"}
		}, "symlink"},
		{"include nested repo", func(_ *testing.T, r repo, o *Options) {
			r.write("n/x", "x")
			repo{r.t, filepath.Join(r.dir, "n")}.git("init", "-q")
			o.Include = []string{"n"}
		}, "nested repo"},
		{"include ignored", func(_ *testing.T, r repo, o *Options) {
			r.write(".gitignore", "*.log\n")
			r.write("a.log", "x")
			o.Include = []string{"a.log"}
		}, "--include-ignored"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := base(t)
			o := options(t, r)
			tt.make(t, r, &o)
			_, err := Export(t.Context(), o)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
			if left, _ := filepath.Glob(filepath.Join(o.Dir, "*.tar.gz")); len(left) != 0 {
				t.Error("a refused export left an archive")
			}
		})
	}
}

func TestSecretsStopTheExport(t *testing.T) {
	own := []fsx.Secret{fsx.NewSecret("provider-key-0123456789")}
	tests := []struct {
		name, path, data, rule string
		line                   int
	}{
		{"pem", "a.txt", "x\ny\n-----BEGIN RSA PRIVATE KEY-----\n", "private_key", 3},
		{"github", "a.txt", "t=" + "ghp_" + strings.Repeat("a1", 18), "github_token", 1},
		{"aws", "a.txt", "\nAKIA" + "ABCDEFGH12345678\n", "aws_key", 2},
		{"boat", "a.txt", "boat_" + strings.Repeat("a1", 12), "boat_key", 1},
		{"instabox access", "a.txt", "iba_" + strings.Repeat("a1", 12), "instabox_key", 1},
		{"instabox ssh", "a.txt", "ibssh_" + strings.Repeat("a1", 12), "instabox_key", 1},
		{"heaven cli", "a.txt", "hcli_" + strings.Repeat("a1", 12), "heaven_key", 1},
		{"heaven project", "a.txt", "hprj_" + strings.Repeat("a1_B", 10), "heaven_key", 1},
		{"boxd key", "a.txt", "key: bxd_" + strings.Repeat("Ab", 16), "boxd_key", 1}, // a real one may have no digit
		{"boxd token", "a.txt", "\nbxdm_" + strings.Repeat("Ab", 16), "boxd_token", 2},
		{"daytona", "a.txt", "\n\nDAYTONA_API_KEY=dtn_" + strings.Repeat("a1", 10), "daytona_key", 3},
		{"own key in text", "a.txt", "provider-key-0123456789", ownKeyRule, 1},
		{"own key in a binary", "a.bin", "\x00\x01provider-key-0123456789\x00", ownKeyRule, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newRepo(t)
			r.write(tt.path, tt.data)
			r.commit()
			o := options(t, r)
			o.OwnKeys = own
			_, err := Export(t.Context(), o)
			se, ok := errors.AsType[*SecretError](err)
			if !ok || len(se.Findings) != 1 || se.Findings[0] != (Finding{tt.path, tt.line, tt.rule}) {
				t.Fatalf("%v", err)
			}
			if strings.Contains(err.Error(), "0123456789") {
				t.Error("the error shows the secret")
			}
			// An allow rule helps, but never for the user's own key.
			o.Dir, o.AllowSecret = t.TempDir(), []string{"a.*"}
			if _, err = Export(t.Context(), o); (err == nil) != (tt.rule != ownKeyRule) {
				t.Errorf("with allow: %v", err)
			}
			o.Dir, o.AllowSecret = t.TempDir(), []string{"a.*:other_rule"}
			if _, err = Export(t.Context(), o); err == nil {
				t.Error("an allow rule for another rule matched")
			}
		})
	}
}

func TestScannerIsPrecise(t *testing.T) {
	s := newScanner(nil, nil)
	for _, clean := range []string{
		"integrity sha512-" + strings.Repeat("AKIAabc123+/", 20), "box_sizing: border_box_model_with_a_long_name", "boat_nameoftheverylongvariablewithoutdigits",
		"ghp_short", "xAKIAABCDEFGH12345678", "AKIAABCDEFGH123456789", "-----BEGIN CERTIFICATE-----", "npm_config_registry_and_other_long_variable_names_here", "sk_live_",
		"-----BEGIN PUBLIC KEY-----\nPRIVATE KEY-----", "bxd_" + strings.Repeat("a", 31), "abxd_" + strings.Repeat("a", 40), "bxd_a_long_name_with_many_words_in_it", "bxdx_" + strings.Repeat("a", 40),
		"dtn_" + strings.Repeat("a1", 9) + "a", "dtn_" + strings.Repeat("a", 40), "dtn_" + strings.Repeat("1", 40), "xdtn_" + strings.Repeat("a1", 20), "dtn-" + strings.Repeat("a1", 20), "dtn_sandbox_key_1_of_a_long_name_2", "DTN_" + strings.Repeat("a1", 20),
	} {
		if n, _ := s.scan("f", strings.NewReader(clean)); n != 0 {
			t.Errorf("false positive in %q: %v", clean, s.found)
			s.found = nil
		}
	}
}

func TestScannerAcrossWindows(t *testing.T) {
	key := strings.Repeat("k", 600) + "END" // longer than the default overlap
	s := newScanner([]fsx.Secret{fsx.NewSecret(key)}, nil)
	token, boxd, daytona := "ghp_"+strings.Repeat("Ab1", 12), "bxdm_"+strings.Repeat("Ab", 16), "dtn_"+strings.Repeat("a1", 10)
	for _, at := range []int{0, windowSize - 300, windowSize - 20, windowSize - 1, windowSize, windowSize + 1, windowSize + 590, 2*windowSize - 7} {
		for _, secret := range []string{token, boxd, daytona, key} {
			s.found = nil
			data := strings.Repeat("\n", at) + secret + strings.Repeat("\n", 100)
			for _, r := range []io.Reader{strings.NewReader(data), iotest.HalfReader(strings.NewReader(data))} {
				if n, err := s.scan("f", r); n != 1 || err != nil {
					t.Fatalf("at %d: %d hits (%v)", at, n, err)
				}
			}
			if s.found[0].Line != at+1 {
				t.Errorf("at %d: line %d", at, s.found[0].Line)
			}
		}
	}
}

func TestCacheDiesWithAKeyRotation(t *testing.T) {
	r := newRepo(t)
	r.write("a.txt", "the-new-key-abcdef\n")
	r.commit()
	o := options(t, r)
	o.CacheDir = filepath.Join(t.TempDir(), "scan")
	o.OwnKeys = []fsx.Secret{fsx.NewSecret("the-old-key-abcdef")}
	for range 2 {
		if _, err := Export(t.Context(), o); err != nil {
			t.Fatal(err)
		}
		o.Dir = t.TempDir()
	}
	c := loadCache(t.Context(), o.CacheDir, newScanner(o.OwnKeys, nil))
	if !c.clean(r.git("rev-parse", "HEAD:a.txt")) {
		t.Error("the cache is empty")
	}
	o.OwnKeys = []fsx.Secret{fsx.NewSecret("the-new-key-abcdef")}
	if _, err := Export(t.Context(), o); err == nil {
		t.Fatal("a rotated key was not searched again")
	}
	if rule, ok := HoldsToken("x the-new-key-abcdef", o.OwnKeys); !ok || rule != ownKeyRule {
		t.Error("HoldsToken")
	}
}

// TestCacheDiesWithTheRuleset: an older burst has called each of these files clean, because it didn't
// know this form of a token yet.
func TestCacheDiesWithTheRuleset(t *testing.T) {
	for version, text := range map[string]string{"4": portToken + `"/abC123synthetic+xy="`, "7": "dtn_" + strings.Repeat("a1", 16)} {
		t.Run(version, func(t *testing.T) {
			r := newRepo(t)
			r.write("a.txt", text+"\n")
			r.commit()
			o := options(t, r)
			o.CacheDir = filepath.Join(t.TempDir(), "scan")
			old := loadCache(t.Context(), o.CacheDir, newScanner(nil, nil))
			old.salt = []byte(version + "||")
			old.add(r.git("rev-parse", "HEAD:a.txt"))
			old.save(t.Context())
			if info, err := os.Stat(filepath.Join(o.CacheDir, "clean.bin")); err != nil || info.Size() != 32 {
				t.Fatalf("no old cache: %v", err)
			}
			if _, err := Export(t.Context(), o); err == nil {
				t.Error("the old cache hides a key")
			}
		})
	}
}

// TestAPortTokenIsFound: code and documents may name the variable, and only a value is a secret.
func TestAPortTokenIsFound(t *testing.T) {
	const token = "boat_tok_synthetic_123456"
	for text, want := range map[string]bool{
		"@" + token: true, "+export @" + token + "\n": true, "export @\"" + token + "\"": true,
		"@'" + token + "'": true, "@$'" + token + "'": true, `"x":"a\n@\"` + token + `\""`: true,
		"declare -x @\"" + token + "\"": true, "@x": true, "@/+a=": true, "@-_a": true,
		`@"/abC123synthetic+xy="`: true, `+export @'/abC123synthetic+xy='`: true, "@/abC123synthetic+xy=": true, `"x":"@\"/abC123synthetic+xy=\""`: true,
		`@"+abC123synthetic/xy="`: true, `@$'+abC='`: true, "@+abC=": true, `@"=abC"`: true, "@=abC": true, `@"/abC`: true,
		`@"+` + strings.Repeat("aB3/", 90) + `"`: true, `@old;@"/abC="`: true,

		"unset BASH_ENV ENV ASCII_TOKEN": false, "@": false, "@\nA=b": false, "@\"\"": false, "@'' x": false,
		"@$ASCII_TOKEN": false, "@\"${T}\"": false, "@[redacted]": false, "@<value>": false,
		`"@" + token`: false, `'@'+token`: false, `f("@"+token, "x")`: false, `"@"+"x"`: false, `"@\n"`: false, "NON_@3": false,
	} {
		text = strings.ReplaceAll(text, "@", "ASCII_TOKEN=") // burst has to export this file
		rule, hit := HoldsToken(text, nil)
		if hit != want || hit && rule != "ascii_token" {
			t.Errorf("text %q: %q %v", text, rule, hit)
		}
		file := filepath.Join(t.TempDir(), "p.patch")
		os.WriteFile(file, []byte(strings.Repeat("x", windowSize-5)+" "+text), 0o600) // across the end of a window
		if rule, hit, err := FileHoldsToken(t.Context(), file); hit != want || hit && rule != "ascii_token" || err != nil {
			t.Errorf("file %q: %q %v %v", text, rule, hit, err)
		}
		if rule, hit, err := FileHoldsPortToken(t.Context(), file); hit != want || hit && rule != "ascii_token" || err != nil {
			t.Errorf("file %q, only the port token: %q %v %v", text, rule, hit, err)
		}
	}
}

func TestManyHitsStayLinear(t *testing.T) {
	line := "x -----BEGIN RSA PRIVATE KEY-----\n"
	n := 5 * windowSize / 2 / len(line)
	s := newScanner(nil, nil)
	start := time.Now()
	hits, err := s.scan("f", strings.NewReader(strings.Repeat(line, n)))
	if hits != n || err != nil || time.Since(start) > 5*time.Second {
		t.Errorf("%d of %d hits after %s (%v)", hits, n, time.Since(start), err)
	}
	for i, f := range s.found {
		if f.Line != i+1 {
			t.Fatalf("finding %d is on line %d", i, f.Line)
		}
	}
	// Two rules hit the same line. The report follows the text, not the rules.
	s = newScanner(nil, nil)
	s.scan("f", strings.NewReader("npm_"+strings.Repeat("a1", 18)+"\n\nghp_"+strings.Repeat("a1", 18)+"\n"))
	if len(s.found) != 2 || s.found[0] != (Finding{"f", 1, "npm_token"}) || s.found[1] != (Finding{"f", 3, "github_token"}) {
		t.Errorf("%+v", s.found)
	}
}

func TestCommandCheckNeedsNoReadBuffer(t *testing.T) {
	own := []fsx.Secret{fsx.NewSecret("provider-key-0123456789")}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range 200 {
		if _, hit := HoldsToken("pnpm test --filter web", own); hit {
			t.Fatal("false positive")
		}
	}
	runtime.ReadMemStats(&after)
	if each := (after.TotalAlloc - before.TotalAlloc) / 200; each > 64<<10 {
		t.Errorf("%d bytes for one command", each)
	}
}

// TestOnlyAPatchMayNameNoPlaceholder: in a tree the placeholder of a proxy is no secret, but one in the
// patch of an agent came out of its sandbox.
func TestOnlyAPatchMayNameNoPlaceholder(t *testing.T) {
	for text, want := range map[string]string{
		"+key = bxds_" + strings.Repeat("aB3x", 5) + "\n": "proxy_placeholder", "+bxds_abcdefgh": "proxy_placeholder",
		"+ghp_" + strings.Repeat("aB3x", 9): "github_token", "+the prefix bxds_ alone\n": "", "+a_bxds_abcdefgh": "",
	} {
		file := filepath.Join(t.TempDir(), "p.patch")
		os.WriteFile(file, []byte(text), 0o600)
		if rule, hit, err := FileHoldsToken(t.Context(), file); rule != want || hit != (want != "") || err != nil {
			t.Errorf("%q: %q %v", text, rule, err)
		}
	}
	if rule, hit := HoldsToken("bxds_"+strings.Repeat("aB3x", 5), nil); hit {
		t.Errorf("a command line: %s", rule)
	}
}
