// Package patch is the Module that treats a returned patch as hostile.
//
// Its Interface is Receive, Inspect and Apply. Its Implementation has two
// stages. Stage 1 reads the patch as a strict grammar before Git sees it.
// Stage 2 applies it to a throwaway index and judges the resulting tree, so
// Git itself says what the patch does. Apply is a separate step that a person
// or an agent asks for. Nothing here ever stages or commits.
package patch

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/gitx"
)

// Levels of a verdict, from good to bad.
const (
	Clean  = "clean"
	Warn   = "warn"
	Reject = "reject"
)

const (
	inspectTimeout = 60 * time.Second
	maxFindings    = 200
	maxTreeListing = 512 << 20
)

// Base is the tree that the guest started from.
type Base struct {
	Tree         string
	ObjectFormat string
	Objects      string // object directory of the wave
}

// Finding is one reason for a level.
type Finding struct {
	Level string `json:"level"`
	Rule  string `json:"rule"`
	Path  string `json:"path,omitempty"`
	// Override says that --allow-path can open this refusal.
	Override bool `json:"override,omitempty"`
}

// File is one changed path.
type File struct {
	Path   string `json:"path"`
	Status string `json:"status"` // A, M, D or T
	Old    string `json:"old_mode"`
	Mode   string `json:"mode"`
	Size   int64  `json:"size"`
}

// Verdict is the result of Inspect.
type Verdict struct {
	Version    int       `json:"version"`
	SHA256     string    `json:"sha256"`
	Bytes      int64     `json:"bytes"`
	PolicyHash string    `json:"policy_hash"`
	Files      []File    `json:"files"`
	Findings   []Finding `json:"findings"`
	Level      string    `json:"level"`
}

func (v *Verdict) add(level, rule, p string, override bool) {
	if level == Reject || v.Level == Clean {
		v.Level = level
	}
	if len(v.Findings) < maxFindings {
		v.Findings = append(v.Findings, Finding{Level: level, Rule: rule, Path: p, Override: override})
	}
}

// Receive streams one patch into dir and returns its path, "<sha256>.patch".
// It stops at max bytes and never replaces an existing file.
func Receive(ctx context.Context, get func(ctx context.Context, w io.Writer) (int64, error), dir string, max int64, wantSHA string, wantBytes int64) (string, error) {
	if wantBytes < 0 || wantBytes > max {
		return "", fmt.Errorf("patch has %d bytes, limit is %d", wantBytes, max)
	}
	if raw, err := hex.DecodeString(wantSHA); err != nil || len(raw) != sha256.Size {
		return "", errors.New("patch digest is not valid")
	}
	final := filepath.Join(dir, wantSHA+".patch")
	if err := verifyFile(ctx, final, wantSHA, wantBytes); err == nil {
		return final, nil // an earlier try already has it
	}
	tmp, err := os.CreateTemp(dir, ".patch-*")
	if err != nil {
		return "", fmt.Errorf("receive patch: %w", err)
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	sum := sha256.New()
	w := &capped{w: io.MultiWriter(tmp, sum), left: max}
	if _, err := get(ctx, w); err != nil {
		return "", err
	}
	if n := max - w.left; n != wantBytes || hex.EncodeToString(sum.Sum(nil)) != wantSHA {
		return "", fmt.Errorf("patch is damaged: got %d bytes, want %d", n, wantBytes)
	}
	if err := errors.Join(fsx.SyncFile(tmp), tmp.Close()); err != nil {
		return "", fmt.Errorf("receive patch: %w", err)
	}
	if err := os.Link(tmp.Name(), final); err != nil { // unlike rename, link never replaces
		return "", fmt.Errorf("receive patch: %w", err)
	}
	return final, fsx.SyncDir(dir)
}

func verifyFile(ctx context.Context, name, wantSHA string, wantBytes int64) error {
	info, err := os.Lstat(name)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || wantBytes >= 0 && info.Size() != wantBytes {
		return fmt.Errorf("%s is not the expected file", name)
	}
	f, err := os.Open(name)
	if err != nil {
		return err
	}
	defer f.Close()
	sum := sha256.New()
	if _, err := io.Copy(sum, fsx.Stoppable(ctx, f)); err != nil {
		return err
	}
	if hex.EncodeToString(sum.Sum(nil)) != wantSHA {
		return fmt.Errorf("%s doesn't match its digest", name)
	}
	return nil
}

type capped struct {
	w    io.Writer
	left int64
}

// Write implements io.Writer.
func (c *capped) Write(p []byte) (int, error) {
	if int64(len(p)) > c.left {
		return 0, errors.New("patch is larger than its limit")
	}
	n, err := c.w.Write(p)
	c.left -= int64(n)
	return n, err
}

// Inspect judges the patch file. skipped lists what the guest left out. An error
// means that no judgement was possible, so callers must treat it as a refusal.
func Inspect(ctx context.Context, file string, base Base, pol Policy, skipped []string) (Verdict, error) {
	ctx, cancel := context.WithTimeout(ctx, inspectTimeout)
	defer cancel()
	v := Verdict{Version: 1, PolicyHash: pol.Hash(), Level: Clean, Files: []File{}, Findings: []Finding{}}
	if err := pol.check(); err != nil {
		return v, err
	}
	v.SHA256 = strings.TrimSuffix(filepath.Base(file), ".patch")
	if err := verifyFile(ctx, file, v.SHA256, -1); err != nil {
		return v, err
	}
	f, err := os.Open(file)
	if err != nil {
		return v, fmt.Errorf("inspect: %w", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return v, fmt.Errorf("inspect: %w", err)
	}
	if v.Bytes = info.Size(); v.Bytes > pol.MaxBytes {
		v.add(Reject, "patch_too_large", "", false)
		return v, nil
	}
	for _, s := range skipped {
		kind, p, _ := strings.Cut(s, ":")
		v.add(Warn, "left_out_"+kind, p, false)
	}
	if v.Bytes == 0 {
		return v, nil
	}
	if err := validate(f, pol); err != nil {
		if r, ok := errors.AsType[*refusal](err); ok {
			v.add(Reject, r.rule, "", false)
			return v, nil
		}
		return v, fmt.Errorf("inspect: %w", err)
	}
	return v, inspectTree(ctx, file, base, pol, &v)
}

// quarantine makes an empty repo that borrows the objects of the wave.
func quarantine(ctx context.Context, dir string, base Base) (*gitx.Git, error) {
	g, err := gitx.New(ctx, dir)
	if err != nil {
		return nil, err
	}
	if err := g.Run(ctx, nil, nil, "init", "-q", "--template=", "--object-format="+base.ObjectFormat, "."); err != nil {
		return nil, err
	}
	info := filepath.Join(dir, ".git", "info")
	if err := os.MkdirAll(info, 0o700); err != nil {
		return nil, fmt.Errorf("inspect: %w", err)
	}
	if err := os.WriteFile(filepath.Join(info, "attributes"), []byte("* -text -filter -ident -working-tree-encoding -eol\n"), 0o600); err != nil {
		return nil, fmt.Errorf("inspect: %w", err)
	}
	return g.With("GIT_ALTERNATE_OBJECT_DIRECTORIES=" + strconv.Quote(base.Objects)), nil
}

func inspectTree(ctx context.Context, file string, base Base, pol Policy, v *Verdict) error {
	tmp, err := os.MkdirTemp(filepath.Dir(file), ".inspect-")
	if err != nil {
		return fmt.Errorf("inspect: %w", err)
	}
	defer os.RemoveAll(tmp)
	g, err := quarantine(ctx, tmp, base)
	if err != nil {
		return err
	}
	if err := g.Run(ctx, nil, nil, "read-tree", base.Tree); err != nil {
		return fmt.Errorf("inspect: the base tree is gone: %w", err)
	}
	args := []string{"apply", "--cached", "--whitespace=nowarn"}
	if pol.AllowBinary {
		args = append(args, "--binary")
	}
	for _, extra := range [][]string{{"--check", file}, {file}} {
		if err := g.Run(ctx, nil, nil, append(slices.Clone(args), extra...)...); err != nil {
			if ctx.Err() != nil {
				return err
			}
			v.add(Reject, "does_not_apply", "", false)
			return nil
		}
	}
	out, err := g.Output(ctx, 200, "write-tree")
	if err != nil {
		return err
	}
	tree := strings.TrimSpace(string(out))
	files, oids, err := changes(ctx, g, base.Tree, tree)
	if err != nil {
		return err
	}
	if len(files) > pol.MaxFiles {
		v.add(Reject, "too_many_files", "", false)
		files, oids = files[:pol.MaxFiles], oids[:pol.MaxFiles]
	}
	if err := judgeBlobs(ctx, g, files, oids, pol, v); err != nil {
		return err
	}
	judgePaths(files, pol, v)
	v.Files = files
	names, err := g.Output(ctx, maxTreeListing, "ls-tree", "-r", "-z", "--name-only", "--full-tree", tree)
	if err != nil {
		return err
	}
	judgeCollisions(strings.Split(strings.TrimSuffix(string(names), "\x00"), "\x00"), files, v)
	return nil
}

// changes asks Git for the real difference between the two trees.
func changes(ctx context.Context, g *gitx.Git, from, to string) ([]File, []string, error) {
	raw, err := g.Output(ctx, maxTreeListing, "diff-tree", "-r", "-z", "--no-renames", "--full-index", from, to)
	if err != nil {
		return nil, nil, err
	}
	var files []File
	var oids []string
	f := strings.Split(strings.TrimSuffix(string(raw), "\x00"), "\x00")
	for i := 0; i+1 < len(f); i += 2 {
		meta := strings.Fields(strings.TrimPrefix(f[i], ":"))
		if len(meta) != 5 {
			return nil, nil, fmt.Errorf("inspect: unexpected diff record %q", f[i])
		}
		files = append(files, File{Path: f[i+1], Status: meta[4], Old: meta[0], Mode: meta[1]})
		oids = append(oids, meta[3])
	}
	return files, oids, nil
}

func judgePaths(files []File, pol Policy, v *Verdict) {
	deny := gitx.NewRules(append(denyPaths(), pol.Deny...)...)
	warn := gitx.NewRules(append(warnPaths(), pol.Warn...)...)
	for _, f := range files {
		if rule := structural(f.Path); rule != "" {
			v.add(Reject, rule, f.Path, false)
			continue
		}
		switch f.Mode {
		case "100644", "000000":
		case "100755":
			if f.Old != "100755" {
				v.add(Warn, "executable", f.Path, false)
			}
		case "120000": // judgeBlobs has read the target
		case "160000":
			v.add(Reject, "gitlink", f.Path, false)
		default:
			v.add(Reject, "file_mode", f.Path, false)
		}
		if rule, hit := deny.Match(f.Path); hit && !slices.Contains(pol.AllowPath, f.Path) {
			v.add(Reject, "protected_path:"+rule, f.Path, true)
		} else if rule, hit := warn.Match(f.Path); hit {
			v.add(Warn, "sensitive_path:"+rule, f.Path, false)
		}
	}
}

// judgeBlobs measures the new blobs, then reads them to find symlink targets
// and characters that hide the meaning of a line.
func judgeBlobs(ctx context.Context, g *gitx.Git, files []File, oids []string, pol Policy, v *Verdict) error {
	var ask, read []string
	var at, readAt []int
	for i, f := range files {
		if f.Mode == "100644" || f.Mode == "100755" || f.Mode == "120000" {
			ask, at = append(ask, oids[i]), append(at, i)
		}
	}
	var sizes strings.Builder
	if len(ask) > 0 {
		if err := g.Run(ctx, strings.NewReader(strings.Join(ask, "\n")+"\n"), &sizes, "cat-file", "--batch-check=%(objecttype) %(objectsize)", "--buffer"); err != nil {
			return err
		}
	}
	total := int64(0)
	for n, line := range strings.Split(strings.TrimSuffix(sizes.String(), "\n"), "\n") {
		if len(ask) == 0 {
			break
		}
		f := &files[at[n]]
		kind, num, _ := strings.Cut(line, " ")
		size, err := strconv.ParseInt(num, 10, 64)
		if kind != "blob" || err != nil {
			return fmt.Errorf("inspect: new content of %q is missing", f.Path)
		}
		f.Size = size
		total += size
		switch {
		case size > pol.MaxBlob:
			v.add(Reject, "blob_too_large", f.Path, false)
		case total > pol.MaxExpanded:
			v.add(Reject, "expands_too_far", f.Path, false)
			return nil
		case f.Mode == "120000" && (!pol.AllowSymlinks || size > 4<<10):
			v.add(Reject, "symlink", f.Path, false)
		default:
			read, readAt = append(read, ask[n]), append(readAt, at[n])
		}
	}
	return g.EachBlob(ctx, read, func(i int, _ int64, r io.Reader) error {
		f := files[readAt[i]]
		if f.Mode == "120000" {
			raw, err := io.ReadAll(r)
			if t := string(raw); err == nil && (path.IsAbs(t) || strings.IndexByte(t, 0) >= 0 || !filepath.IsLocal(path.Join(path.Dir(f.Path), t))) {
				v.add(Reject, "symlink_escape", f.Path, false)
			}
			return err
		}
		in := bufio.NewReaderSize(r, 64<<10)
		// Git calls a blob binary by the same rule. Only text can mislead a reader.
		if head, _ := in.Peek(8000); bytes.IndexByte(head, 0) >= 0 {
			return nil
		}
		for {
			c, _, err := in.ReadRune()
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				return err
			}
			if bidi(c) {
				v.add(Warn, "bidi_text", f.Path, false)
				return nil
			}
		}
	})
}

// judgeCollisions finds a new path that some file system can't tell apart from
// another one, at any level. Collisions of the old tree don't count.
func judgeCollisions(tree []string, files []File, v *Verdict) {
	added := map[string]bool{}
	for _, f := range files {
		if f.Status == "A" {
			added[f.Path] = true
		}
	}
	if len(added) == 0 {
		return
	}
	fold := newFolder()
	names := map[string]string{} // folded prefix to real prefix
	each := func(p string, visit func(prefix string) bool) {
		for i := range len(p) + 1 {
			if (i == len(p) || p[i] == '/') && !visit(p[:i]) {
				return
			}
		}
	}
	for _, p := range tree {
		if !added[p] {
			each(p, func(prefix string) bool { names[fold.key(prefix)] = prefix; return true })
		}
	}
	for _, p := range tree {
		if added[p] {
			each(p, func(prefix string) bool {
				k := fold.key(prefix)
				if old, ok := names[k]; ok && old != prefix {
					v.add(Reject, "path_collision", p, false)
					return false
				}
				names[k] = prefix
				return true
			})
		}
	}
}

// Save writes v next to the patch.
func (v Verdict) Save(file string) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("save verdict: %w", err)
	}
	return fsx.WriteAtomic(file, append(raw, '\n'), 0o600, true)
}

// LoadVerdict reads a saved verdict.
func LoadVerdict(ctx context.Context, file string) (Verdict, error) {
	var v Verdict
	if err := ctx.Err(); err != nil {
		return v, err
	}
	raw, err := os.ReadFile(file)
	if err != nil {
		return v, fmt.Errorf("read verdict: %w", err)
	}
	if err := json.Unmarshal(raw, &v); err != nil || v.Version != 1 {
		return Verdict{}, fmt.Errorf("verdict %s is damaged: %v", file, err)
	}
	return v, nil
}

// ApplyOptions says how to apply a patch to a working tree.
type ApplyOptions struct {
	Repo     string // top directory of the working tree
	File     string // "<sha256>.patch"
	Verdict  Verdict
	Base     Base
	Policy   Policy // AllowPath comes from the command line
	Skipped  []string
	Force    bool // accept warnings
	Check    bool // change nothing
	ThreeWay bool
}

// Reasons why Apply leaves the working tree alone.
const (
	ErrRefused    = Error("patch refused")
	ErrNeedsForce = Error("patch has warnings, read them and use --force")
)

// Error is a constant error, so that nobody can replace it at run time.
type Error string

// Error implements error.
func (e Error) Error() string { return string(e) }

// Apply changes files in the working tree. It never stages and never commits.
// The returned verdict is the one that decided.
func Apply(ctx context.Context, o ApplyOptions) (Verdict, error) {
	v := o.Verdict
	// The digest in the name proves content and size, also without a verdict.
	if err := verifyFile(ctx, o.File, strings.TrimSuffix(filepath.Base(o.File), ".patch"), -1); err != nil {
		return v, err
	}
	if v.SHA256+".patch" != filepath.Base(o.File) || v.PolicyHash != o.Policy.Hash() || v.Level == "" {
		var err error
		if v, err = Inspect(ctx, o.File, o.Base, o.Policy, o.Skipped); err != nil {
			return v, err
		}
	}
	switch {
	case v.Level == Reject:
		return v, ErrRefused
	case v.Level == Warn && !o.Force:
		return v, ErrNeedsForce
	case v.Level != Clean && v.Level != Warn:
		return v, fmt.Errorf("verdict has the unknown level %q", v.Level)
	case len(v.Files) == 0:
		return v, nil
	}
	if err := checkParents(ctx, o.Repo, v.Files); err != nil {
		return v, err
	}
	g, err := gitx.New(ctx, o.Repo)
	if err != nil {
		return v, err
	}
	args := []string{"apply", "--whitespace=nowarn"}
	if o.Policy.AllowBinary {
		args = append(args, "--binary")
	}
	if o.ThreeWay {
		var done func()
		if g, done, err = threeWay(ctx, g, o); err != nil {
			return v, err
		}
		defer done()
		args = append(args, "--3way")
	}
	if err := g.Run(ctx, nil, nil, append(slices.Clone(args), "--check", o.File)...); err != nil {
		return v, fmt.Errorf("the patch doesn't fit this working tree: %w", err)
	}
	if o.Check {
		return v, nil
	}
	return v, g.Run(ctx, nil, nil, append(args, o.File)...)
}

// threeWay gives git a copy of the index and its own object directory, because
// --3way would stage its result otherwise.
func threeWay(ctx context.Context, g *gitx.Git, o ApplyOptions) (*gitx.Git, func(), error) {
	tmp, err := os.MkdirTemp(filepath.Dir(o.File), ".apply-")
	if err != nil {
		return nil, nil, fmt.Errorf("apply: %w", err)
	}
	done := func() { os.RemoveAll(tmp) }
	paths := [2]string{}
	for i, name := range []string{"index", "objects"} {
		out, err := g.Output(ctx, 64<<10, "rev-parse", "--path-format=absolute", "--git-path", name)
		if err != nil {
			done()
			return nil, nil, err
		}
		paths[i] = strings.TrimSuffix(string(out), "\n")
	}
	index := filepath.Join(tmp, "index")
	raw, err := os.ReadFile(paths[0])
	if err == nil {
		// Keep the time: Git needs it to notice an edit in the same clock tick.
		var info fs.FileInfo
		if info, err = os.Stat(paths[0]); err == nil {
			err = errors.Join(os.WriteFile(index, raw, 0o600), os.Chtimes(index, info.ModTime(), info.ModTime()), os.Mkdir(filepath.Join(tmp, "objects"), 0o700))
		}
	}
	if err != nil {
		done()
		return nil, nil, fmt.Errorf("apply: %w", err)
	}
	g = g.With("GIT_INDEX_FILE="+index, "GIT_OBJECT_DIRECTORY="+filepath.Join(tmp, "objects"),
		"GIT_ALTERNATE_OBJECT_DIRECTORIES="+strconv.Quote(paths[1])+":"+strconv.Quote(o.Base.Objects))
	if err := g.Run(ctx, nil, nil, "update-index", "-q", "--really-refresh"); err != nil && gitx.ExitCode(err) != 1 {
		done()
		return nil, nil, err
	}
	return g, done, nil
}

// checkParents refuses to write through a symlink in the user's own tree.
func checkParents(ctx context.Context, repo string, files []File) error {
	root, err := os.OpenRoot(repo)
	if err != nil {
		return fmt.Errorf("apply: %w", err)
	}
	defer root.Close()
	for _, f := range files {
		if err := ctx.Err(); err != nil {
			return err
		}
		for i := range len(f.Path) {
			if f.Path[i] != '/' {
				continue
			}
			info, err := root.Lstat(f.Path[:i])
			if errors.Is(err, fs.ErrNotExist) {
				break
			}
			if err != nil {
				return fmt.Errorf("apply: %w", err)
			}
			if info.Mode()&fs.ModeSymlink != 0 {
				return fmt.Errorf("apply: %q is a symlink in your working tree", f.Path[:i])
			}
		}
	}
	return nil
}
