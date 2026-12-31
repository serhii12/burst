package patch

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/serhii12/burst/internal/provider/providertest"
)

func TestMain(m *testing.M) { providertest.Main(m) }

type world struct {
	t    testing.TB
	repo string
	dir  string // private directory for patches
	base Base
}

func (w *world) git(stdin string, args ...string) string {
	w.t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir, cmd.Stdin = w.repo, strings.NewReader(stdin)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=/dev/null", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1",
		"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@t", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@t"}
	out, err := cmd.Output()
	if err != nil {
		w.t.Fatalf("git %v: %v", args, err)
	}
	return string(out)
}

func (w *world) write(name, data string) {
	p := filepath.Join(w.repo, name)
	os.MkdirAll(filepath.Dir(p), 0o755)
	if err := os.WriteFile(p, []byte(data), 0o644); err != nil {
		w.t.Fatal(err)
	}
}

func newWorld(t testing.TB, format string) *world {
	w := &world{t: t, repo: t.TempDir(), dir: t.TempDir()}
	w.git("", "init", "-q", "-b", "main", "--object-format="+format)
	w.write("a.txt", "one\ntwo\nthree\n")
	w.write("run.sh", "#!/bin/sh\n")
	w.write("src/Main.go", "package main\n")
	w.write("bin.dat", strings.Repeat("\x00\x01\x02\x03", 500))
	w.git("", "add", "-A")
	w.git("", "commit", "-qm", "base")
	w.base = Base{Tree: strings.TrimSpace(w.git("", "rev-parse", "HEAD^{tree}")), ObjectFormat: format, Objects: filepath.Join(w.repo, ".git", "objects")}
	return w
}

func (w *world) save(patch string) string {
	sum := sha256.Sum256([]byte(patch))
	p := filepath.Join(w.dir, hex.EncodeToString(sum[:])+".patch")
	if err := os.WriteFile(p, []byte(patch), 0o600); err != nil {
		w.t.Fatal(err)
	}
	return p
}

func (w *world) inspect(patch string, pol Policy) Verdict {
	w.t.Helper()
	v, err := Inspect(w.t.Context(), w.save(patch), w.base, pol, nil)
	if err != nil {
		w.t.Fatal(err)
	}
	return v
}

func (w *world) oid(data string) string {
	return strings.TrimSpace(w.git(data, "hash-object", "-w", "--stdin"))
}

// addFile writes the patch that Git itself would write for a new file.
func (w *world) addFile(name, mode, data string) string {
	zero := strings.Repeat("0", len(w.base.Tree))
	lines := strings.SplitAfter(data, "\n")
	noEOL := ""
	if lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	} else {
		noEOL = "\n\\ No newline at end of file\n"
	}
	side := func(s string) string { // Git puts the quotes around the prefix too
		if rest, ok := strings.CutPrefix(name, `"`); ok {
			return `"` + s + rest
		}
		return s + name
	}
	return fmt.Sprintf("diff --git %[8]s %[1]s\nnew file mode %[2]s\nindex %[3]s..%[4]s\n--- /dev/null\n+++ %[1]s\n@@ -0,0 +1,%[5]d @@\n+%[6]s%[7]s",
		side("b/"), mode, zero, w.oid(data), len(lines), strings.Join(lines, "+"), noEOL, side("a/"))
}

func rules(v Verdict) []string {
	var out []string
	for _, f := range v.Findings {
		out = append(out, f.Rule)
	}
	return out
}

const editA = "diff --git a/a.txt b/a.txt\nindex 4cb29ea38f70d7c61b2a3a25b02e3bdf44905402..ab3a6a4a1a2f2d1a1a1a1a1a1a1a1a1a1a1a1a1a 100644\n--- a/a.txt\n+++ b/a.txt\n@@ -1,3 +1,3 @@\n one\n-two\n+TWO\n three\n"

func TestEvilCorpus(t *testing.T) {
	w := newWorld(t, "sha1")
	add := func(name string) string { return w.addFile(name, "100644", "x\n") }
	tests := []struct {
		name, patch, level, rule string
	}{
		{"harmless edit", editA, Clean, ""},
		{"harmless file", add("docs/new.md"), Clean, ""},
		{"empty", "", Clean, ""},
		{"traversal", add("../../etc/cron.d/x"), Reject, ""},
		{"absolute", strings.ReplaceAll(add("X"), "b/X", "//etc/x"), Reject, ""},
		{"git hook", add(".git/hooks/pre-commit"), Reject, ""},
		{"git dir in another case", add("sub/.GIT/config"), Reject, ""},
		{"git short name", add("GIT~1/config"), Reject, ""},
		{"git with a dot", add(".git./config"), Reject, ""},
		{"git with a hidden character", add(`".g\342\200\214it/config"`), Reject, ""},
		{"backslash", add(`"a\\b.txt"`), Reject, ""},
		{"control character", add(`"a\033[31m.txt"`), Reject, "control_character_path"},
		{"bidi in a name", add(`"a\342\200\256gpj.txt"`), Reject, "control_character_path"},
		{"newline in a name", add(`"a\nb.txt"`), Reject, "control_character_path"},
		{"symlink", w.addFile("link", "120000", "/etc/passwd"), Reject, "symlink"},
		{"gitlink", "diff --git a/sub b/sub\nnew file mode 160000\nindex 0000000000000000000000000000000000000000..1111111111111111111111111111111111111111\n--- /dev/null\n+++ b/sub\n@@ -0,0 +1 @@\n+Subproject commit 1111111111111111111111111111111111111111\n", Reject, "gitlink"},
		{"workflow", add(".github/workflows/ci.yml"), Reject, "protected_path:.github/**"},
		{"workflow in another case", add(".GitHub/workflows/ci.yml"), Reject, "protected_path:.github/**"},
		{"husky", add(".husky/pre-commit"), Reject, "protected_path:.husky/**"},
		{"claude settings", add(".claude/settings.json"), Reject, "protected_path:**/.claude/**"},
		{"nested claude settings", add("pkg/.claude/settings.json"), Reject, "protected_path:**/.claude/**"},
		{"codex", add(".codex/config.toml"), Reject, "protected_path:**/.codex/**"},
		{"mcp", add(".mcp.json"), Reject, "protected_path:.mcp.json"},
		{"env", add(".env"), Reject, "protected_path:.env"},
		{"key", add("tls/server.key"), Reject, "protected_path:*.key"},
		{"gitattributes", add(".gitattributes"), Reject, "protected_path:.gitattributes"},
		{"case collision", add("src/main.go"), Reject, "path_collision"},
		{"directory collision", add("SRC/other.go"), Reject, "path_collision"},
		{"normal form collision", add(`"caf\303\251.txt"`) + add(`"cafe\314\201.txt"`), Reject, "path_collision"},
		{"sharp s collision", add(`"stra\303\237e"`) + add("STRASSE"), Reject, "path_collision"},
		{"trojan source", w.addFile("x.go", "100644", "a\u202eb\n"), Warn, "bidi_text"},
		{"agents file", add("AGENTS.md"), Warn, "sensitive_path:agents.md"},
		{"script", add("deploy.sh"), Warn, "sensitive_path:*.sh"},
		{"new executable", w.addFile("tool", "100755", "x\n"), Warn, "executable"},
		{"mode flip", "diff --git a/a.txt b/a.txt\nold mode 100644\nnew mode 100755\n", Warn, "executable"},
		{"odd mode", strings.Replace(add("x"), "100644", "100777", 1), Warn, "executable"},
		{"binary", "diff --git a/b b/b\nnew file mode 100644\nindex 0000000000000000000000000000000000000000..1111111111111111111111111111111111111111\nGIT binary patch\nliteral 3\nKcmZQzU|?imU|;|M00aO5\n\n", Reject, "binary_patch"},
		{"binary without data", "diff --git a/b b/b\nBinary files a/b and b/b differ\n", Reject, "binary_patch"},
		{"NUL", w.addFile("n", "100644", "a\x00b\n"), Reject, "nul_byte"},
		{"long line", w.addFile("n", "100644", strings.Repeat("a", 200<<10)+"\n"), Reject, "line_too_long"},
		{"leading text", "hello\n" + editA, Reject, "malformed_patch"},
		{"trailing text", editA + "hello\n", Reject, "malformed_patch"},
		{"no final newline", editA + "x", Reject, "malformed_patch"},
		{"rename", "diff --git a/a.txt b/z.txt\nsimilarity index 100%\nrename from a.txt\nrename to z.txt\n", Reject, "malformed_patch"},
		{"short hunk", strings.Replace(editA, "+1,3", "+1,9", 1), Reject, "malformed_patch"},
		{"huge hunk", strings.Replace(editA, "-1,3", "-1,99999999999", 1), Reject, "malformed_patch"},
		{"wrong context", strings.Replace(editA, " one", " uno", 1), Reject, "does_not_apply"},
	}
	before := hashTree(t, w.repo)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := w.inspect(tt.patch, DefaultPolicy())
			if v.Level != tt.level || tt.rule != "" && !slices.Contains(rules(v), tt.rule) {
				t.Errorf("level %s rules %q, want %s %s", v.Level, rules(v), tt.level, tt.rule)
			}
		})
	}
	if !maps.Equal(before, hashTree(t, w.repo)) {
		t.Error("an inspection changed the repo")
	}
	if left, _ := filepath.Glob(filepath.Join(w.dir, ".*")); len(left) != 0 {
		t.Errorf("left behind: %v", left)
	}
}

// hashTree digests a repo. The object store may gain nothing here either.
func hashTree(t testing.TB, dir string) map[string]string {
	out := map[string]string{}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(p)
		out[p] = fmt.Sprintf("%x", sha256.Sum256(b))
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestLimits(t *testing.T) {
	w := newWorld(t, "sha1")
	many := ""
	for i := range 4 {
		many += w.addFile(fmt.Sprintf("f%d", i), "100644", strings.Repeat("x", 100)+"\n")
	}
	for rule, change := range map[string]func(*Policy){
		"too_many_files":  func(p *Policy) { p.MaxFiles = 3 },
		"blob_too_large":  func(p *Policy) { p.MaxBlob = 50 },
		"expands_too_far": func(p *Policy) { p.MaxExpanded = 250 },
		"patch_too_large": func(p *Policy) { p.MaxBytes = 100 },
	} {
		pol := DefaultPolicy()
		change(&pol)
		if v := w.inspect(many, pol); v.Level != Reject || !slices.Contains(rules(v), rule) {
			t.Errorf("%s: %s %v", rule, v.Level, rules(v))
		}
	}
	if _, err := Inspect(t.Context(), w.save(many), w.base, Policy{}, nil); err == nil {
		t.Error("the zero policy judged a patch")
	}
	if v, err := Inspect(t.Context(), w.save(editA), w.base, DefaultPolicy(), []string{"binary:logo.png"}); err != nil || v.Level != Warn || rules(v)[0] != "left_out_binary" {
		t.Errorf("an incomplete patch: %+v %v", v, err)
	}
}

func TestBinaryBombs(t *testing.T) {
	w := newWorld(t, "sha1")
	pol := DefaultPolicy()
	pol.AllowBinary, pol.MaxBlob = true, 1<<20
	// A real literal bomb: 8 MiB of zeros in a few KiB of patch.
	os.WriteFile(filepath.Join(w.repo, "bomb"), make([]byte, 8<<20), 0o644)
	w.git("", "add", "-A")
	bomb := w.git("", "diff", "--cached", "--binary", "--full-index", "--no-renames")
	if len(bomb) > 100<<10 {
		t.Fatalf("the bomb has %d bytes", len(bomb))
	}
	if v := w.inspect(bomb, pol); v.Level != Reject || rules(v)[0] != "blob_too_large" {
		t.Errorf("literal bomb: %s %v", v.Level, rules(v))
	}
	w.git("", "reset", "-q", "--hard")
	// A delta bomb: the header size is small, the target size is not.
	// Random bytes don't deflate, so Git prefers the delta over a literal.
	raw := make([]byte, 960000) // below the limit
	rand.NewChaCha8([32]byte{1}).Read(raw)
	w.write("grow.dat", string(raw))
	w.git("", "add", "-A")
	w.git("", "commit", "-qm", "grow")
	w.base.Tree = strings.TrimSpace(w.git("", "rev-parse", "HEAD^{tree}"))
	w.write("grow.dat", string(raw)+string(raw))
	delta := w.git("", "diff", "--binary", "--full-index", "--no-renames")
	if !strings.Contains(delta, "\ndelta ") {
		t.Fatalf("git wrote no delta in %d bytes", len(delta))
	}
	if v := w.inspect(delta, pol); v.Level != Reject || rules(v)[0] != "blob_too_large" {
		t.Errorf("delta bomb: %s %v", v.Level, rules(v))
	}
	pol.MaxBlob = 20 << 20
	if v := w.inspect(delta, pol); v.Level != Clean || len(v.Files) != 1 || v.Files[0].Size != 2*960000 {
		t.Errorf("honest delta: %+v", v)
	}
	pol.MaxExpanded = 2 << 20
	if v := w.inspect(delta, pol); v.Level != Reject {
		t.Errorf("sum of sizes: %+v", v)
	}
	for _, bad := range []string{"literal x\n", "zip 3\n", "literal 3\n!!\n\n", "literal 3\n", "delta 3\nKcmZQzU|?imU|;|M00aO5\n\n"} {
		p := "diff --git a/b b/b\nnew file mode 100644\nGIT binary patch\n" + bad
		if v := w.inspect(p, pol); v.Level != Reject || rules(v)[0] != "malformed_patch" {
			t.Errorf("%q: %s %v", bad, v.Level, rules(v))
		}
	}
}

// TestTheGrammarHoldsEachFileTogether puts lines that are fine alone into a wrong place.
func TestTheGrammarHoldsEachFileTogether(t *testing.T) {
	const (
		head   = "diff --git a/b b/b\n"
		mode   = "new file mode 100644\n"
		paths  = "--- /dev/null\n+++ b/b\n"
		hunk   = "@@ -0,0 +1 @@\n+x\n"
		binary = "GIT binary patch\nliteral 3\nC00000\n\nliteral 0\nHcmV?d00001\n\n"
	)
	pol := DefaultPolicy()
	pol.AllowBinary = true
	for name, tt := range map[string]struct {
		patch string
		rule  string // empty when stage 1 lets it through
	}{
		"nothing":                      {"", ""},
		"only a header":                {head + mode, ""},
		"text":                         {head + mode + paths + hunk, ""},
		"two hunks":                    {head + mode + paths + hunk + hunk, ""},
		"binary":                       {head + mode + binary, ""},
		"one file after each other":    {head + mode + binary + head + mode + paths + hunk + head + mode + head + mode, ""},
		"two binary bodies":            {head + mode + binary + binary, "malformed_patch"},
		"a hunk after a binary body":   {head + mode + binary + hunk, "malformed_patch"},
		"paths after a binary body":    {head + mode + binary + paths + hunk, "malformed_patch"},
		"a mode after a binary body":   {head + binary + mode, "malformed_patch"},
		"a binary body after a hunk":   {head + mode + paths + hunk + binary, "malformed_patch"},
		"a binary body after paths":    {head + mode + paths + binary, "malformed_patch"},
		"a hunk without paths":         {head + mode + hunk, "malformed_patch"},
		"a new path alone":             {head + mode + "+++ b/b\n" + hunk, "malformed_patch"},
		"an old path alone":            {head + mode + "--- /dev/null\n" + hunk, "malformed_patch"},
		"a mode after the paths":       {head + paths + mode + hunk, "malformed_patch"},
		"a mode between the paths":     {head + "--- /dev/null\n" + mode + "+++ b/b\n" + hunk, "malformed_patch"},
		"two pairs of paths":           {head + mode + paths + paths + hunk, "malformed_patch"},
		"the end after the old path":   {head + mode + "--- /dev/null\n", "malformed_patch"},
		"the end after the paths":      {head + mode + paths, "malformed_patch"},
		"a file after the paths":       {head + mode + paths + head + mode, "malformed_patch"},
		"a file after the old path":    {head + mode + "--- /dev/null\n" + head + mode, "malformed_patch"},
		"a summary":                    {head + "Binary files a/b and b/b differ\n", "binary_patch"},
		"a summary after binary data":  {head + mode + binary + "Binary files a/b and b/b differ\n", "malformed_patch"},
		"a header before the first":    {mode + head, "malformed_patch"},
		"something else in the header": {head + "rename from x\n", "malformed_patch"},
	} {
		err := validate(strings.NewReader(tt.patch), pol)
		if r, refused := errors.AsType[*refusal](err); refused != (tt.rule != "") || refused && r.rule != tt.rule || !refused && err != nil {
			t.Errorf("%s: %v, want %q", name, err, tt.rule)
		}
	}
}

// TestEachStateKnowsItsLines counts the grammar, so that no pair gets in unseen.
func TestEachStateKnowsItsLines(t *testing.T) {
	want := map[parseState]map[lineToken]parseState{
		parseStart:       {tokDiffGit: parseFileHeader, tokEnd: parseDone},
		parseFileHeader:  {tokDiffGit: parseFileHeader, tokExtHeader: parseFileHeader, tokOldPath: parseOldPath, tokBinaryPatch: parseAfterBinary, tokEnd: parseDone},
		parseOldPath:     {tokNewPath: parseTextHeaders},
		parseTextHeaders: {tokHunk: parseTextHunks},
		parseTextHunks:   {tokHunk: parseTextHunks, tokDiffGit: parseFileHeader, tokEnd: parseDone},
		parseAfterBinary: {tokDiffGit: parseFileHeader, tokEnd: parseDone},
		parseDone:        {},
	}
	for from := parseStart; from <= parseDone; from++ {
		for tok := tokOther; tok <= tokEnd; tok++ {
			next, ok := nextParse(from, tok)
			to, legal := want[from][tok]
			if ok != legal || ok && next != to || !ok && next != from {
				t.Errorf("state %d, token %d: %d %v", from, tok, next, ok)
			}
		}
	}
}

func TestSymlinkPolicy(t *testing.T) {
	w := newWorld(t, "sha256")
	pol := DefaultPolicy()
	pol.AllowSymlinks = true
	for target, level := range map[string]string{"a.txt": Clean, "src/../a.txt": Clean, "/etc/passwd": Reject, "../x": Reject, "src/../../x": Reject} {
		if v := w.inspect(w.addFile("link", "120000", target), pol); v.Level != level {
			t.Errorf("%s: %s %v", target, v.Level, rules(v))
		}
	}
}

func TestApply(t *testing.T) {
	for _, format := range []string{"sha1", "sha256"} {
		t.Run(format, func(t *testing.T) {
			w := newWorld(t, format)
			workflow := w.addFile(".github/workflows/ci.yml", "100644", "on: push\n")
			index, _ := os.ReadFile(filepath.Join(w.repo, ".git", "index"))
			apply := func(patch string, change func(*ApplyOptions)) error {
				t.Helper()
				f := w.save(patch)
				v, err := Inspect(t.Context(), f, w.base, DefaultPolicy(), nil)
				if err != nil {
					t.Fatal(err)
				}
				saved := filepath.Join(w.dir, "verdict.json")
				if err := v.Save(saved); err != nil {
					t.Fatal(err)
				}
				if v, err = LoadVerdict(t.Context(), saved); err != nil {
					t.Fatal(err)
				}
				o := ApplyOptions{Repo: w.repo, File: f, Verdict: v, Base: w.base, Policy: DefaultPolicy()}
				if change != nil {
					change(&o)
				}
				_, err = Apply(t.Context(), o)
				return err
			}
			read := func(name string) string {
				b, _ := os.ReadFile(filepath.Join(w.repo, name))
				return string(b)
			}
			before := read("a.txt")
			if err := apply(editA, func(o *ApplyOptions) { o.Check = true }); err != nil || !strings.Contains(read("a.txt"), "two") {
				t.Fatalf("--check: %v", err)
			}
			// Without a saved verdict the review runs again. It can still refuse.
			forget := func(o *ApplyOptions) { o.Verdict = Verdict{} }
			if err := apply(workflow, forget); !errors.Is(err, ErrRefused) {
				t.Errorf("no verdict opened a refusal: %v", err)
			}
			if err := apply(editA, func(o *ApplyOptions) {
				forget(o)
				os.WriteFile(o.File, []byte("changed"), 0o600)
			}); err == nil || strings.Contains(read("a.txt"), "TWO") {
				t.Error("applied a changed file without a verdict")
			}
			if err := apply(editA, forget); err != nil || !strings.Contains(read("a.txt"), "TWO") {
				t.Fatalf("apply without a verdict: %v", err)
			}
			w.write("a.txt", before)
			if err := apply(editA, nil); err != nil || !strings.Contains(read("a.txt"), "TWO") {
				t.Fatalf("apply: %v", err)
			}
			if err := apply(editA, nil); err == nil {
				t.Error("applied twice")
			}
			if err := apply(workflow, func(o *ApplyOptions) { o.Force = true }); !errors.Is(err, ErrRefused) {
				t.Errorf("--force opened a refusal: %v", err)
			}
			if err := apply(workflow, func(o *ApplyOptions) { o.Policy.AllowPath = []string{".github/workflows/other.yml"} }); !errors.Is(err, ErrRefused) {
				t.Errorf("another path opened it: %v", err)
			}
			if err := apply(workflow, func(o *ApplyOptions) { o.Policy.AllowPath = []string{".github/workflows/ci.yml"} }); err != nil || read(".github/workflows/ci.yml") == "" {
				t.Errorf("--allow-path: %v", err)
			}
			// --allow-path never opens a structural refusal.
			evil := w.addFile(".git./hooks/x", "100644", "x\n")
			if err := apply(evil, func(o *ApplyOptions) { o.Force, o.Policy.AllowPath = true, []string{".git./hooks/x"} }); !errors.Is(err, ErrRefused) {
				t.Errorf("structural: %v", err)
			}
			script := w.addFile("deploy.sh", "100644", "x\n")
			if err := apply(script, nil); !errors.Is(err, ErrNeedsForce) {
				t.Errorf("warning: %v", err)
			}
			if err := apply(script, func(o *ApplyOptions) { o.Force = true }); err != nil {
				t.Errorf("--force: %v", err)
			}
			// A stricter policy than at inspection time wins.
			if err := apply(w.addFile("docs/a.md", "100644", "x\n"), func(o *ApplyOptions) { o.Policy.Deny = []string{"docs/**"} }); !errors.Is(err, ErrRefused) {
				t.Errorf("old verdict beat the new policy: %v", err)
			}
			outside := t.TempDir()
			os.Symlink(outside, filepath.Join(w.repo, "escape"))
			if err := apply(w.addFile("escape/x.txt", "100644", "x\n"), nil); err == nil {
				t.Error("wrote through a symlink")
			}
			if err := apply(editA, func(o *ApplyOptions) { os.WriteFile(o.File, []byte("changed"), 0o600) }); err == nil {
				t.Error("applied a changed file")
			}
			if after, _ := os.ReadFile(filepath.Join(w.repo, ".git", "index")); !bytes.Equal(index, after) {
				t.Error("the index changed")
			}
		})
	}
}

func TestThreeWayDoesNotStage(t *testing.T) {
	w := newWorld(t, "sha1")
	w.write("a.txt", "one\nTWO\nthree\n")
	patch := w.git("", "diff", "--full-index")
	w.write("a.txt", "zero\none\ntwo\nthree\n")
	w.git("", "commit", "-qam", "moved on")
	before := w.git("", "ls-files", "-s")
	v := w.inspect(patch, DefaultPolicy())
	if _, err := Apply(t.Context(), ApplyOptions{Repo: w.repo, File: w.save(patch), Verdict: v, Base: w.base, Policy: DefaultPolicy(), ThreeWay: true}); err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(filepath.Join(w.repo, "a.txt"))
	if string(got) != "zero\none\nTWO\nthree\n" || w.git("", "ls-files", "-s") != before {
		t.Errorf("content %q", got)
	}
}

func TestReceive(t *testing.T) {
	dir := t.TempDir()
	data := []byte("patch data")
	sum := sha256.Sum256(data)
	sha := hex.EncodeToString(sum[:])
	from := func(b []byte) func(context.Context, io.Writer) (int64, error) {
		return func(_ context.Context, w io.Writer) (int64, error) { return io.Copy(w, bytes.NewReader(b)) }
	}
	if _, err := Receive(t.Context(), from(data), dir, 5, sha, int64(len(data))); err == nil {
		t.Error("announced size over the limit")
	}
	if _, err := Receive(t.Context(), from(bytes.Repeat(data, 100)), dir, 50, sha, int64(len(data))); err == nil {
		t.Error("the guest sent more than it announced")
	}
	if _, err := Receive(t.Context(), from([]byte("patch dataX")), dir, 50, sha, int64(len(data))); err == nil {
		t.Error("wrong content")
	}
	if _, err := Receive(t.Context(), from(data), dir, 50, "../../x", int64(len(data))); err == nil {
		t.Error("a digest that is a path")
	}
	for range 2 {
		p, err := Receive(t.Context(), from(data), dir, 50, sha, int64(len(data)))
		if err != nil || p != filepath.Join(dir, sha+".patch") {
			t.Fatal(p, err)
		}
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 1 {
		t.Errorf("left %d files", len(entries))
	}
}

func TestFolderKeys(t *testing.T) {
	f := newFolder()
	same := [][2]string{{"É", "e\u0301"}, {"ế", "E\u0302\u0301"}, {"각", "\u1100\u1161\u11a8"}, {"Straße", "STRASSE"}, {"ﬁle", "File"}, {"a\u200cb", "AB"}, {"\u212b", "å"}, {"K", "\u212a"}}
	for _, p := range same {
		if f.key(p[0]) != f.key(p[1]) {
			t.Errorf("%q and %q differ: %q %q", p[0], p[1], f.key(p[0]), f.key(p[1]))
		}
	}
	for _, p := range [][2]string{{"é", "e"}, {"é", "è"}, {"a", "b"}, {"ö", "o"}} {
		if f.key(p[0]) == f.key(p[1]) {
			t.Errorf("%q and %q are equal", p[0], p[1])
		}
	}
}

func TestPolicyHash(t *testing.T) {
	a, b := DefaultPolicy(), DefaultPolicy()
	a.Deny, b.Deny = []string{"x", "y"}, []string{"y", "x"}
	if a.Hash() != b.Hash() || a.Hash() == DefaultPolicy().Hash() || !slices.Equal(b.Deny, []string{"y", "x"}) {
		t.Error("the hash depends on order, misses a field, or changes the policy")
	}
}

// FuzzInspect wants no panic, no change outside the throwaway repo, and no
// clean verdict for a path that a structural rule refuses.
func FuzzInspect(f *testing.F) {
	w := newWorld(f, "sha1")
	for _, s := range []string{editA, w.addFile("x/y.txt", "100644", "a\nb"), w.addFile("../x", "100644", "a\n"), w.addFile(".git/config", "100644", "a\n"),
		"diff --git a/b b/b\nnew file mode 100644\nindex 0000000..1111111\nGIT binary patch\nliteral 3\nKcmZQzU|?imU|;|M00aO5\n\nliteral 0\nHcmV?d00001\n\n"} {
		f.Add([]byte(s), false)
		f.Add([]byte(s), true)
	}
	before := hashTree(f, w.repo)
	f.Fuzz(func(t *testing.T, data []byte, binary bool) {
		if len(data) > 64<<10 {
			return
		}
		pol := DefaultPolicy()
		pol.AllowBinary = binary
		dir := t.TempDir()
		sum := sha256.Sum256(data)
		p := filepath.Join(dir, hex.EncodeToString(sum[:])+".patch")
		os.WriteFile(p, data, 0o600)
		v, err := Inspect(t.Context(), p, w.base, pol, nil)
		if err == nil && v.Level != Reject {
			for _, file := range v.Files {
				if structural(file.Path) != "" {
					t.Errorf("%q passed", file.Path)
				}
			}
		}
		if entries, _ := os.ReadDir(dir); len(entries) != 1 {
			t.Errorf("%d entries left", len(entries))
		}
		if !maps.Equal(before, hashTree(t, w.repo)) {
			t.Error("the repo changed")
		}
	})
}
