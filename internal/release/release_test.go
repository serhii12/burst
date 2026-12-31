package release

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/serhii12/burst/internal/provider/providertest"
)

func TestMain(m *testing.M) { providertest.Main(m) }

const (
	oldBinary = "old binary"
	asset     = "burst_v1.3.0_linux_arm64.tar.gz"
	page      = "https://github.com/serhii12/burst/releases"
)

func newBinary(target string) []byte { return []byte("new binary for " + target) }

// machine is an installed burst 1.2.9 and a simulated GitHub with burst 1.3.0.
type machine struct {
	t    *testing.T
	site *providertest.Releases
	exe  string
	req  Request
}

func newMachine(t *testing.T) *machine {
	t.Helper()
	dir, _ := filepath.EvalSymlinks(t.TempDir())
	m := &machine{t: t, site: providertest.NewReleases(t), exe: filepath.Join(dir, "bin", "burst")}
	m.site.Publish("v1.3.0", newBinary)
	m.install(m.exe)
	m.req = Request{Exe: m.exe, Current: Version{1, 2, 9}, OfficialBuild: true, GOOS: "linux", GOARCH: "arm64"}
	return m
}

func (m *machine) install(file string) {
	os.MkdirAll(filepath.Dir(file), 0o755)
	if err := os.WriteFile(file, []byte(oldBinary), 0o755); err != nil {
		m.t.Fatal(err)
	}
}

func (m *machine) client() *Client {
	return New(Options{Transport: m.site.Transport, UserAgent: "burst/test"})
}

func (m *machine) upgrade(ctx context.Context) (Report, error) { return m.client().Upgrade(ctx, m.req) }

// refuses expects want and an old binary that is still byte for byte the same.
func (m *machine) refuses(want error, requests int) Report {
	m.t.Helper()
	before, _ := os.Lstat(m.exe)
	rep, err := m.upgrade(m.t.Context())
	if !errors.Is(err, want) || rep.Changed {
		m.t.Errorf("%+v %v, want %v", rep, err, want)
	}
	if got := m.site.Requests(); len(got) > requests {
		m.t.Errorf("%d requests, want at most %d: %v", len(got), requests, got)
	}
	after, _ := os.Lstat(m.exe)
	raw, _ := os.ReadFile(m.exe)
	if !os.SameFile(before, after) || string(raw) != oldBinary {
		m.t.Errorf("the old binary is now %q", raw)
	}
	if left, _ := filepath.Glob(filepath.Join(filepath.Dir(m.exe), ".burst.*")); len(left) != 0 {
		m.t.Errorf("left %v", left)
	}
	return rep
}

// reaches upgrades to tag on the platform of the test.
func (m *machine) reaches(tag string) {
	m.t.Helper()
	// Older than every valid tag, so that v0.0.0 is an upgrade too.
	m.req.Current, m.req.GOOS, m.req.GOARCH = Version{Major: -1}, runtime.GOOS, runtime.GOARCH
	rep, err := m.upgrade(m.t.Context())
	if err != nil || !rep.Changed || rep.To.Tag() != tag {
		m.t.Fatalf("%s: %+v %v", tag, rep, err)
	}
}

func TestVersion(t *testing.T) {
	for text, want := range map[string]Version{"v1.2.3": {1, 2, 3}, "0.0.0": {}, "v0.10.0": {0, 10, 0}, "999999999.0.1": {999999999, 0, 1}} {
		if v, ok := Parse(text); !ok || v != want || v.Tag() != "v"+strings.TrimPrefix(text, "v") {
			t.Errorf("%s: %v %v", text, v, ok)
		}
	}
	for _, text := range []string{"", "v", "1", "1.2", "1.2.3.4", "vv1.2.3", "v1.2.3-rc1", "1.2.3+x", "01.2.3", "1.02.3", "1.2.03", "1.2.1234567890", "-1.2.3", "+1.2.3", "1.2.٣", " 1.2.3", "1.2.3\n", "1..3", "../x", "0.0.0-dev"} {
		if v, ok := Parse(text); ok {
			t.Errorf("%q became %v", text, v)
		}
	}
	for _, tt := range []struct{ a, b string }{{"0.10.0", "0.9.9"}, {"1.0.0", "0.99.99"}, {"1.2.10", "1.2.9"}} {
		a, _ := Parse(tt.a)
		b, _ := Parse(tt.b)
		if !a.Newer(b) || b.Newer(a) || a.Newer(a) {
			t.Errorf("%s and %s", tt.a, tt.b)
		}
	}
}

func TestLatest(t *testing.T) {
	m := newMachine(t)
	if v, err := m.client().Latest(t.Context()); err != nil || v != (Version{1, 3, 0}) || len(m.site.Requests()) != 1 {
		t.Errorf("%v %v after %v", v, err, m.site.Requests())
	}
	reply := func(status int, where ...string) {
		m.site.Hook = func(w http.ResponseWriter, r *http.Request) bool {
			if r.Header.Get("Authorization") != "" || r.Header.Get("User-Agent") != "burst/test" || r.Header.Get("Accept-Encoding") != "identity" {
				t.Errorf("headers %v", r.Header)
			}
			w.Header()["Location"] = where
			w.WriteHeader(status)
			return true
		}
	}
	for name, tt := range map[string]struct {
		status int
		where  []string
		want   error
	}{
		"no repo":         {404, nil, ErrNoRelease},
		"empty list":      {302, []string{page}, ErrNoRelease},
		"no redirect":     {200, nil, ErrRedirect},
		"no target":       {302, nil, ErrRedirect},
		"two targets":     {302, []string{page + "/tag/v1.3.0", page + "/tag/v1.3.0"}, ErrRedirect},
		"other host":      {302, []string{"https://evil.example/serhii12/burst/releases/tag/v1.3.0"}, ErrRedirect},
		"plain http":      {302, []string{"http://github.com/serhii12/burst/releases/tag/v1.3.0"}, ErrRedirect},
		"other repo":      {302, []string{"https://github.com/serhii12/burst2/releases/tag/v1.3.0"}, ErrRedirect},
		"prerelease":      {302, []string{page + "/tag/v1.3.0-rc1"}, ErrRedirect},
		"no v":            {302, []string{page + "/tag/1.3.0"}, ErrRedirect},
		"more path":       {302, []string{page + "/tag/v1.3.0/x"}, ErrRedirect},
		"list with query": {302, []string{page + "?x"}, ErrRedirect},
	} {
		reply(tt.status, tt.where...)
		if v, err := m.client().Latest(t.Context()); !errors.Is(err, tt.want) || v != (Version{}) {
			t.Errorf("%s: %v %v", name, v, err)
		}
	}
	for _, status := range []int{301, 307, 403, 429, 500} {
		reply(status, page+"/tag/v1.3.0")
		_, err := m.client().Latest(t.Context())
		if err == nil || errors.Is(err, ErrNoRelease) {
			t.Errorf("HTTP %d: %v", status, err)
		}
	}
}

func TestUpgrade(t *testing.T) {
	for _, target := range providertest.Targets() {
		m := newMachine(t)
		m.req.GOOS, m.req.GOARCH, _ = strings.Cut(target, "_")
		rep, err := m.upgrade(t.Context())
		if want := (Report{From: Version{1, 2, 9}, To: Version{1, 3, 0}, Path: m.exe, Changed: true}); err != nil || rep != want {
			t.Fatalf("%s: %+v %v", target, rep, err)
		}
		info, _ := os.Stat(m.exe)
		if raw, _ := os.ReadFile(m.exe); !bytes.Equal(raw, newBinary(target)) || info.Mode() != 0o755 {
			t.Errorf("%s: %v %q", target, info.Mode(), raw)
		}
		if left, _ := os.ReadDir(filepath.Dir(m.exe)); len(left) != 1 || len(m.site.Requests()) != 5 {
			t.Errorf("%s: left %v after %v", target, left, m.site.Requests())
		}
	}
	for name, current := range map[string]Version{"same": {1, 3, 0}, "newer": {1, 10, 0}} {
		m := newMachine(t)
		m.req.Current = current
		if rep := m.refuses(nil, 1); rep.To != (Version{1, 3, 0}) || rep.From != current {
			t.Errorf("%s: %+v", name, rep)
		}
	}
	t.Run("no release", func(t *testing.T) {
		m := newMachine(t)
		m.site.Latest = ""
		m.refuses(ErrNoRelease, 1)
	})
	t.Run("canceled", func(t *testing.T) {
		m := newMachine(t)
		ctx, cancel := context.WithCancel(t.Context())
		m.site.Hook = func(_ http.ResponseWriter, r *http.Request) bool {
			if strings.HasSuffix(r.URL.Path, "/1/"+asset) {
				cancel()
				<-r.Context().Done()
			}
			return false
		}
		if _, err := m.upgrade(ctx); !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v", err)
		}
		m.site.Hook = nil
		if raw, _ := os.ReadFile(m.exe); string(raw) != oldBinary {
			t.Errorf("the old binary is now %q", raw)
		}
	})
	t.Run("swapped during the download", func(t *testing.T) {
		m := newMachine(t)
		const other = "from somebody else"
		m.site.Hook = func(_ http.ResponseWriter, r *http.Request) bool {
			if strings.HasSuffix(r.URL.Path, "/1/"+asset) {
				os.Remove(m.exe)
				os.WriteFile(m.exe, []byte(other), 0o755)
			}
			return false
		}
		rep, err := m.upgrade(t.Context())
		if raw, _ := os.ReadFile(m.exe); !errors.Is(err, ErrTarget) || rep.Changed || string(raw) != other {
			t.Errorf("%+v %v, and the binary is now %q", rep, err, raw)
		}
		if left, _ := os.ReadDir(filepath.Dir(m.exe)); len(left) != 1 {
			t.Errorf("left %v", left)
		}
	})
	t.Run("server of a test", func(t *testing.T) {
		m := newMachine(t)
		origin := "https://" + m.site.Addr
		m.site.Hook = func(w http.ResponseWriter, r *http.Request) bool {
			name := filepath.Base(r.URL.Path)
			switch {
			case name == "latest":
				w.Header().Set("Location", origin+"/serhii12/burst/releases/tag/v1.3.0")
				w.WriteHeader(302)
			case !strings.HasPrefix(r.URL.Path, "/files/"):
				w.Header().Set("Location", origin+"/files/"+name)
				w.WriteHeader(302)
			default:
				w.Write(m.site.Files[name])
			}
			return true
		}
		if rep, err := New(Options{Transport: m.site.Transport, Origin: origin}).Upgrade(t.Context(), m.req); err != nil || !rep.Changed {
			t.Errorf("%+v %v", rep, err)
		}
	})
}

func TestUpgradeRefusesRedirects(t *testing.T) {
	const good = providertest.AssetURL + "1/x"
	for name, where := range map[string][]string{
		"plain http":     {"http://release-assets.githubusercontent.com/github-production-release-asset/1/x"},
		"other host":     {"https://evil.example/github-production-release-asset/1/x"},
		"raw host":       {"https://raw.githubusercontent.com/github-production-release-asset/1/x"},
		"longer host":    {"https://release-assets.githubusercontent.com.evil.example/github-production-release-asset/1/x"},
		"port":           {"https://release-assets.githubusercontent.com:443/github-production-release-asset/1/x"},
		"user":           {"https://me@release-assets.githubusercontent.com/github-production-release-asset/1/x"},
		"other path":     {"https://release-assets.githubusercontent.com/other/1/x"},
		"only the store": {providertest.AssetURL + "?x"},
		"dots":           {providertest.AssetURL + "../other/x"}, "coded dots": {providertest.AssetURL + "%2e%2e/other/x"}, "coded slash": {providertest.AssetURL + "..%2fother"},
		"fragment": {good + "#x"}, "backslash": {good + `\x`}, "space": {good + " x"}, "tab": {good + "\tx"}, "not ASCII": {good + "é"},
		"relative": {"/github-production-release-asset/1/x"}, "no scheme": {"//release-assets.githubusercontent.com/github-production-release-asset/1/x"},
		"two": {good, good}, "none": {}, "back to GitHub": {page + "/download/v1.3.0/" + asset},
	} {
		t.Run(name, func(t *testing.T) {
			m := newMachine(t)
			m.site.Hook = func(w http.ResponseWriter, r *http.Request) bool {
				if r.Host != "github.com" || !strings.HasSuffix(r.URL.Path, asset) {
					return false
				}
				w.Header()["Location"] = where
				w.WriteHeader(302)
				return true
			}
			m.refuses(ErrRedirect, 4)
		})
	}
	for name, tt := range map[string]struct {
		host   string
		status int
		header string
	}{
		"second redirect": {"release-assets.githubusercontent.com", 302, "Location"}, "other redirect": {"github.com", 301, "Location"}, "part": {"release-assets.githubusercontent.com", 206, "X"},
		"part at once": {"github.com", 206, "X"}, "encoded": {"release-assets.githubusercontent.com", 200, "Content-Encoding"},
	} {
		t.Run(name, func(t *testing.T) {
			m := newMachine(t)
			m.site.Hook = func(w http.ResponseWriter, r *http.Request) bool {
				if r.Host != tt.host || !strings.HasSuffix(r.URL.Path, asset) {
					return false
				}
				w.Header().Set(tt.header, map[string]string{"Location": good, "Content-Encoding": "br"}[tt.header])
				w.WriteHeader(tt.status)
				w.Write(m.site.Files[asset])
				return true
			}
			m.refuses(ErrRedirect, 5)
		})
	}
}

func TestUpgradeChecksTheDigestFirst(t *testing.T) {
	rows := func(change func(string) string) func(*machine) {
		return func(m *machine) { m.site.Files["SHA256SUMS"] = []byte(change(string(m.site.Files["SHA256SUMS"]))) }
	}
	for name, spoil := range map[string]func(*machine){
		// No gzip error may show up here: nobody reads an archive with a wrong digest.
		"not even gzip":   func(m *machine) { m.site.Files[asset] = []byte("plain") },
		"other archive":   func(m *machine) { m.site.Files[asset] = m.site.Files["burst_v1.3.0_linux_amd64.tar.gz"] },
		"one row less":    rows(func(s string) string { return strings.Join(strings.SplitAfter(s, "\n")[1:], "") }),
		"one row more":    rows(func(s string) string { return s + strings.SplitAfter(s, "\n")[0] }),
		"blank row":       rows(func(s string) string { return s + "\n" }),
		"no last newline": rows(func(s string) string { return strings.TrimSuffix(s, "\n") }),
		"doubled row": rows(func(s string) string {
			r := strings.SplitAfter(s, "\n")
			return r[0] + r[0] + r[2] + r[3]
		}),
		"other order": rows(func(s string) string {
			r := strings.SplitAfter(s, "\n")
			return r[0] + r[1] + r[3] + r[2]
		}),
		"other tag":  rows(func(s string) string { return strings.ReplaceAll(s, "v1.3.0", "v1.3.1") }),
		"upper case": rows(strings.ToUpper), "63 digits": rows(func(s string) string { return s[1:] }), "one space": rows(func(s string) string { return strings.ReplaceAll(s, "  ", " ") }),
		"CR": rows(func(s string) string { return strings.ReplaceAll(s, "\n", "\r\n") }), "NUL": rows(func(s string) string { return "\x00" + s }), "path": rows(func(s string) string { return strings.ReplaceAll(s, "  ", "  ./") }),
		"empty": rows(func(string) string { return " " }), "too large": rows(func(s string) string { return s + strings.Repeat("x", 4096) }),
	} {
		t.Run(name, func(t *testing.T) {
			m := newMachine(t)
			spoil(m)
			m.refuses(ErrChecksum, 5)
		})
	}
}

func TestUpgradeReadsTheWholeArchive(t *testing.T) {
	good := func() []providertest.Member { return providertest.ReleaseMembers(newBinary("linux_arm64")) }
	pack := func(change func(m []providertest.Member) []providertest.Member) []byte {
		return providertest.Gzip(providertest.Tar(change(good())...))
	}
	whole := providertest.Gzip(providertest.Tar(good()...))
	flipped := bytes.Clone(whole)
	flipped[len(flipped)-6] ^= 1 // in the CRC
	size := bytes.Clone(whole)
	size[len(size)-1] ^= 1 // in the length
	for name, raw := range map[string][]byte{
		"not gzip": []byte("plain"), "empty": {0}, "cut": whole[:len(whole)-9], "no trailer": whole[:len(whole)-8], "wrong CRC": flipped, "wrong length": size,
		"text after gzip": append(bytes.Clone(whole), 'x'), "zero after gzip": append(bytes.Clone(whole), 0), "second gzip": append(bytes.Clone(whole), whole...), "empty second gzip": append(bytes.Clone(whole), providertest.Gzip(nil)...),
		"text after tar": providertest.Gzip(append(providertest.Tar(good()...), "x"...)), "second tar": providertest.Gzip(append(providertest.Tar(good()...), providertest.Tar(good()...)...)),
		"no files": pack(func([]providertest.Member) []providertest.Member { return nil }),
		"missing":  pack(func(m []providertest.Member) []providertest.Member { return m[:2] }),
		"extra":    pack(func(m []providertest.Member) []providertest.Member { return append(m, m[2]) }),
		"order":    pack(func(m []providertest.Member) []providertest.Member { return []providertest.Member{m[1], m[0], m[2]} }),
		"name":     pack(func(m []providertest.Member) []providertest.Member { m[0].Name = "./burst"; return m }),
		"escape":   pack(func(m []providertest.Member) []providertest.Member { m[2].Name = "../README.md"; return m }),
		"PAX": pack(func(m []providertest.Member) []providertest.Member {
			m[0].Format, m[0].PAXRecords = tar.FormatPAX, map[string]string{"comment": "x"}
			return m
		}),
		"PAX global": pack(func(m []providertest.Member) []providertest.Member {
			global := providertest.Member{Header: tar.Header{Typeflag: tar.TypeXGlobalHeader, Name: "burst", PAXRecords: map[string]string{"comment": "x"}}}
			return append([]providertest.Member{global}, m...)
		}),
		"GNU": pack(func(m []providertest.Member) []providertest.Member { m[1].Format = tar.FormatGNU; return m }),
		"symlink": pack(func(m []providertest.Member) []providertest.Member {
			m[0] = providertest.Member{Header: tar.Header{Name: "burst", Typeflag: tar.TypeSymlink, Linkname: "/bin/sh", Format: tar.FormatUSTAR}}
			return m
		}),
		"hard link": pack(func(m []providertest.Member) []providertest.Member {
			m[2] = providertest.Member{Header: tar.Header{Name: "README.md", Typeflag: tar.TypeLink, Linkname: "LICENSE", Format: tar.FormatUSTAR}}
			return m
		}),
		"directory": pack(func(m []providertest.Member) []providertest.Member {
			m[1] = providertest.Member{Header: tar.Header{Name: "LICENSE", Typeflag: tar.TypeDir, Format: tar.FormatUSTAR}}
			return m
		}),
		"empty binary": providertest.Gzip(providertest.Tar(providertest.ReleaseMembers(nil)...)),
		"large licence": pack(func(m []providertest.Member) []providertest.Member {
			m[1].Body = strings.Repeat("x", maxDocument+1)
			m[1].Size = maxDocument + 1
			return m
		}),
		"bomb":          providertest.Gzip(append(providertest.Tar(good()...), make([]byte, maxExpanded)...)),
		"large archive": make([]byte, maxArchive+1),
	} {
		t.Run(name, func(t *testing.T) {
			m := newMachine(t)
			m.site.Files[asset] = raw
			m.site.Sum("v1.3.0")
			m.refuses(ErrArchive, 5)
		})
	}
	t.Run("more padding", func(t *testing.T) { // GNU tar fills up to 10 KiB
		m := newMachine(t)
		m.site.Files[asset] = providertest.Gzip(append(providertest.Tar(good()...), make([]byte, 8192)...))
		m.site.Sum("v1.3.0")
		if rep, err := m.upgrade(t.Context()); err != nil || !rep.Changed {
			t.Errorf("%+v %v", rep, err)
		}
	})
}

func TestUpgradeLeavesOtherInstallsAlone(t *testing.T) {
	for name, tt := range map[string]struct {
		file, link, manager string // below a temporary directory
	}{
		"cellar":             {"Cellar/burst/1.2.9/bin/burst", "", Homebrew},
		"link into cellar":   {"Cellar/burst/1.2.9/bin/burst", "bin/burst", Homebrew},
		"linuxbrew":          {"home/linuxbrew/.linuxbrew/Cellar/burst/1.2.9/bin/burst", "home/linuxbrew/.linuxbrew/bin/burst", Homebrew},
		"opt":                {"opt/burst/bin/burst", "", Homebrew},
		"link named opt":     {"elsewhere/bin/burst", "opt/burst/bin/burst", Homebrew},
		"cellar of a friend": {"Cellar/other/burst", "", ""},
	} {
		t.Run(name, func(t *testing.T) {
			m := newMachine(t)
			root := filepath.Dir(filepath.Dir(m.exe))
			m.exe = filepath.Join(root, tt.file)
			m.install(m.exe)
			m.req.Exe = m.exe
			if tt.link != "" {
				m.req.Exe = filepath.Join(root, tt.link)
				os.MkdirAll(filepath.Dir(m.req.Exe), 0o755)
				os.Remove(m.req.Exe)
				if err := os.Symlink(m.exe, m.req.Exe); err != nil {
					t.Fatal(err)
				}
			}
			if tt.manager == "" {
				if rep, err := m.upgrade(t.Context()); err != nil || !rep.Changed {
					t.Errorf("%+v %v", rep, err)
				}
				return
			}
			if rep := m.refuses(ErrManaged, 0); rep.Manager != tt.manager {
				t.Errorf("manager %q", rep.Manager)
			}
		})
	}
	for path, want := range map[string]string{
		"/nix/store/abc-burst-1.0/bin/burst": Nix, "/opt/homebrew/bin/burst": "", "/opt/homebrew/Cellar/burst/1.0/bin/burst": Homebrew, "/usr/local/opt/burst/bin/burst": Homebrew,
		"/opt/burst/bin/burst": "", "/home/me/opt/burst": "", "/home/me/nix/store/burst": "", "/usr/local/bin/burst": "",
	} {
		if got := detectManager(path, "/x/burst"); got != want {
			t.Errorf("%s as called: %q", path, got)
		}
		if got := detectManager("/x/burst", path); got != want {
			t.Errorf("%s as resolved: %q", path, got)
		}
	}

	// Homebrew has removed the version that still runs.
	if got, err := Manager(t.Context(), "/nowhere/Cellar/burst/1.0/bin/burst"); got != Homebrew || err != nil {
		t.Errorf("a removed keg: %q %v", got, err)
	}

	for name, spoil := range map[string]func(m *machine){
		"symlink": func(m *machine) {
			link := filepath.Join(filepath.Dir(filepath.Dir(m.exe)), "own", "burst")
			os.Mkdir(filepath.Dir(link), 0o755)
			os.Symlink(m.exe, link)
			m.req.Exe = link
		},
		"hard link":       func(m *machine) { os.Link(m.exe, filepath.Dir(m.exe)+"-twin") },
		"setuid":          func(m *machine) { os.Chmod(m.exe, 0o755|os.ModeSetuid) },
		"open directory":  func(m *machine) { os.Chmod(filepath.Dir(m.exe), 0o777) },
		"no such program": func(m *machine) { m.req.Exe = filepath.Join(filepath.Dir(m.exe), "none", "burst") },
	} {
		t.Run(name, func(t *testing.T) {
			m := newMachine(t)
			spoil(m)
			m.refuses(ErrTarget, 0)
		})
	}
	t.Run("own build", func(t *testing.T) {
		m := newMachine(t)
		m.req.OfficialBuild = false
		m.refuses(ErrDevBuild, 0)
	})
	t.Run("another upgrade", func(t *testing.T) {
		m := newMachine(t)
		f, err := os.Open(m.exe)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			t.Fatal(err)
		}
		m.refuses(ErrBusy, 5)
	})
}

func TestStages(t *testing.T) {
	good := map[upgradeStage]map[upgradeEvent]upgradeStage{
		stageStart:      {eventAllowed: stageClassified},
		stageClassified: {eventNewer: stageLatest, eventCurrent: stageNoOp},
		stageLatest:     {eventVerified: stageVerified},
		stageVerified:   {eventStaged: stageStaged},
		stageStaged:     {eventRenamed: stageCommitted},
		stageCommitted:  {eventSynced: stageDurable},
	}
	for from := stageStart; from <= stageNoOp; from++ {
		for on := eventAllowed; on <= eventSynced; on++ {
			want, listed := good[from][on]
			got, ok := nextStage(from, on)
			if ok != listed || got != want {
				t.Errorf("stage %d on %d: %d %v", from, on, got, ok)
			}
			if to, err := from.after(on); (err == nil) != listed || err != nil && to != from {
				t.Errorf("stage %d on %d: %d %v", from, on, to, err)
			}
		}
		if from.changed() != slices.Contains([]upgradeStage{stageCommitted, stageDurable}, from) {
			t.Errorf("stage %d: changed is %v", from, from.changed())
		}
	}
}

func TestAnUnsyncedRenameIsStillAnUpgrade(t *testing.T) {
	broken := errors.New("disk says no")
	rep, err := settle(t.Context(), Report{}, stageVerified, true, broken, nil)
	if err != nil || !rep.Changed || !strings.Contains(rep.DurabilityWarning, "disk says no") {
		t.Errorf("%+v %v", rep, err)
	}
	if rep, err := settle(t.Context(), Report{}, stageLatest, true, nil, nil); err == nil || rep.Changed {
		t.Errorf("a rename without a verified archive: %+v %v", rep, err)
	}
}

// TestLimitsMatchTheScripts keeps one release format in three places.
func TestLimitsMatchTheScripts(t *testing.T) {
	for file, limits := range map[string][]int{
		"../../install.sh":                 {maxSums, maxArchive, maxBinary, maxExpanded, maxDocument},
		"../../.github/release/package.sh": {maxSums, maxArchive, maxBinary, maxExpanded, maxDocument},
	} {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, n := range limits {
			if !strings.Contains(string(raw), " "+strconv.Itoa(n)) {
				t.Errorf("%s has no limit of %d", file, n)
			}
		}
	}
}

// TestRealArchive reads the archives that a release is about to publish. Without them it packs
// its own, so that the path and the first tags are always covered.
func TestRealArchive(t *testing.T) {
	dist, tag := os.Getenv("BURST_DIST"), os.Getenv("BURST_TAG")
	if dist == "" {
		for _, tag := range []string{"v0.0.0", "v1.0.0", "v1.3.0"} {
			m := newMachine(t)
			m.site.Publish(tag, newBinary)
			m.reaches(tag)
		}
		return
	}
	m := newMachine(t)
	for name := range m.site.Files {
		name = strings.Replace(name, "v1.3.0", tag, 1)
		raw, err := os.ReadFile(filepath.Join(dist, name))
		if err != nil {
			t.Fatal(err)
		}
		m.site.Files[name] = raw
	}
	m.site.Latest = tag
	m.reaches(tag)
	got, _ := os.ReadFile(m.exe)
	want, err := os.ReadFile(filepath.Join(dist, "bin", "burst_"+runtime.GOOS+"_"+runtime.GOARCH))
	if err != nil || !bytes.Equal(got, want) {
		t.Errorf("installed %d bytes, want the %d of the build (%v)", len(got), len(want), err)
	}
}
