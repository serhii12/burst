// Package source is the Module that turns a dirty Git working tree into one
// clean, deterministic archive.
//
// Its Interface is Export and Load. Its Implementation works on a copy of the
// index and on its own object directory, so the user's .git stays byte for byte
// the same. It drops submodules, symlinks, secret paths and huge files, streams
// every blob once through the secret scanner into a PAX tar.gz, and fails closed
// on a finding.
package source

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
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
	"strconv"
	"strings"
	"time"

	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/gitx"
)

const (
	manifestFile = "manifest.json"
	objectsDir   = "objects"
	maxListing   = 512 << 20
	maxLink      = 4 << 10
)

// Options says what to export and where to put it.
type Options struct {
	Repo           string // the top directory of a working tree
	Dir            string // an existing private wave directory
	CacheDir       string // scan cache, "" turns it off
	Include        []string
	IncludeIgnored bool
	Strict         bool // a dropped submodule is an error
	AllowSymlinks  bool
	MaxFile        int64
	MaxBytes       int64 // compressed
	Deny           []string
	AllowSecret    []string // "glob" or "glob:rule"
	OwnKeys        []fsx.Secret
}

// Dropped is a tracked path that did not go into the archive.
type Dropped struct {
	Path   string `json:"path"`
	Reason string `json:"reason"` // submodule, symlink, denied or too_large
}

// Manifest describes a finished export.
type Manifest struct {
	BaseTree     string    `json:"base_tree"`
	ObjectFormat string    `json:"object_format"`
	SHA256       string    `json:"sha256"`
	Bytes        int64     `json:"bytes"`
	Files        int       `json:"files"`
	Dropped      []Dropped `json:"dropped"`
}

// TarPath returns the archive inside the wave directory.
func (m Manifest) TarPath(dir string) string {
	return filepath.Join(dir, "source-"+m.SHA256+".tar.gz")
}

// ObjectsPath returns the object directory that holds the exported tree.
func ObjectsPath(dir string) string { return filepath.Join(dir, objectsDir) }

// Load reads the manifest of an earlier export.
func Load(ctx context.Context, dir string) (Manifest, error) {
	var m Manifest
	if err := ctx.Err(); err != nil {
		return m, err
	}
	raw, err := os.ReadFile(filepath.Join(dir, manifestFile))
	if err != nil {
		return m, fmt.Errorf("read source manifest: %w", err)
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return m, fmt.Errorf("read source manifest: %w", err)
	}
	return m, nil
}

type entry struct {
	mode, oid, path string
	size            int64
	link            string
}

type exporter struct {
	o    Options
	root string
	tmp  string
	git  *gitx.Git // isolated index and objects
	real *gitx.Git // read-only view of the user's repo
	m    Manifest
}

// Export writes the archive, the manifest and the objects into o.Dir.
func Export(ctx context.Context, o Options) (Manifest, error) {
	x := &exporter{o: o, tmp: filepath.Join(o.Dir, "tmp")}
	if err := x.open(ctx); err != nil {
		return Manifest{}, err
	}
	if err := os.Mkdir(x.tmp, 0o700); err != nil {
		return Manifest{}, fmt.Errorf("export: %w", err)
	}
	defer os.RemoveAll(x.tmp)
	if err := x.isolate(ctx); err != nil {
		return Manifest{}, err
	}
	if err := x.include(ctx); err != nil {
		return Manifest{}, err
	}
	keep, err := x.filter(ctx)
	if err != nil {
		return Manifest{}, err
	}
	if err := x.archive(ctx, keep); err != nil {
		return Manifest{}, err
	}
	raw, err := json.MarshalIndent(x.m, "", "  ")
	if err != nil {
		return Manifest{}, fmt.Errorf("export: %w", err)
	}
	return x.m, fsx.WriteAtomic(filepath.Join(o.Dir, manifestFile), append(raw, '\n'), 0o600, true)
}

// TopLevel returns the top directory of the working tree that holds dir.
func TopLevel(ctx context.Context, dir string) (string, error) {
	g, err := gitx.New(ctx, dir)
	if err != nil {
		return "", err
	}
	out, err := g.Output(ctx, 64<<10, "rev-parse", "--show-toplevel")
	if err != nil {
		return "", fmt.Errorf("%s is not inside a Git working tree: %w", dir, err)
	}
	return strings.TrimSuffix(string(out), "\n"), nil
}

// open checks that the repo is one that can be copied faithfully.
func (x *exporter) open(ctx context.Context) error {
	want, err := filepath.EvalSymlinks(x.o.Repo)
	if err != nil {
		return fmt.Errorf("export: %w", err)
	}
	if want, err = filepath.Abs(want); err != nil {
		return fmt.Errorf("export: %w", err)
	}
	if x.root, err = TopLevel(ctx, want); err != nil {
		return err
	}
	if real, err := filepath.EvalSymlinks(x.root); err != nil || real != want {
		return fmt.Errorf("export: %s is not the top of its working tree, use %s", want, x.root)
	}
	if x.real, err = gitx.New(ctx, x.root); err != nil {
		return err
	}
	format, err := x.ask(ctx, "rev-parse", "--show-object-format")
	if err != nil {
		return err
	}
	if format != "sha1" && format != "sha256" {
		return fmt.Errorf("export: object format %q is not supported", format)
	}
	x.m.ObjectFormat = format
	if out, err := x.ask(ctx, "ls-files", "-u"); err != nil || out != "" {
		return errors.Join(errors.New("export: the index has merge conflicts, resolve them first"), err)
	}
	if v, err := x.ask(ctx, "config", "--type=bool", "--get", "core.sparseCheckout"); err != nil && gitx.ExitCode(err) != 1 {
		return err
	} else if v == "true" {
		return errors.New("export: sparse checkouts are not supported, run: git sparse-checkout disable")
	}
	if v, err := x.ask(ctx, "rev-parse", "--shared-index-path"); err != nil || v != "" {
		return errors.Join(errors.New("export: split indexes are not supported, run: git update-index --no-split-index"), err)
	}
	return nil
}

func (x *exporter) ask(ctx context.Context, args ...string) (string, error) {
	out, err := x.real.Output(ctx, 1<<20, args...)
	return strings.TrimSuffix(string(out), "\n"), err
}

func (x *exporter) gitPath(ctx context.Context, name string) (string, error) {
	p, err := x.ask(ctx, "rev-parse", "--git-path", name)
	if err == nil && !filepath.IsAbs(p) {
		p = filepath.Join(x.root, p)
	}
	return p, err
}

// isolate copies the index, points Git at a private object directory, and
// stages the tracked edits there.
func (x *exporter) isolate(ctx context.Context) error {
	realObjects, err := x.gitPath(ctx, "objects")
	if err != nil {
		return err
	}
	realIndex, err := x.gitPath(ctx, "index")
	if err != nil {
		return err
	}
	if strings.ContainsAny(realObjects, "\n") {
		return errors.New("export: the repo path holds a newline")
	}
	objects := ObjectsPath(x.o.Dir)
	if err := os.MkdirAll(filepath.Join(objects, "info"), 0o700); err != nil {
		return fmt.Errorf("export: %w", err)
	}
	// The alternates file stays: a later review reads unchanged blobs from the
	// user's repo. A repo that moved away makes that review fail, not pass.
	if err := fsx.WriteAtomic(filepath.Join(objects, "info", "alternates"), []byte(realObjects+"\n"), 0o600, false); err != nil {
		return err
	}
	index := filepath.Join(x.tmp, "index")
	x.git = x.real.With("GIT_INDEX_FILE="+index, "GIT_OBJECT_DIRECTORY="+objects)
	switch err := copyIndex(ctx, realIndex, index); {
	case errors.Is(err, fs.ErrNotExist):
		if _, err := x.ask(ctx, "rev-parse", "--verify", "--quiet", "HEAD"); err == nil {
			if err := x.git.Run(ctx, nil, nil, "read-tree", "HEAD"); err != nil {
				return err
			}
		}
	case err != nil:
		return err
	}
	return x.git.Run(ctx, nil, nil, "add", "-u")
}

// copyIndex keeps the modification time. Git compares it with each file, and a
// newer copy would hide an edit within the same clock tick.
func copyIndex(ctx context.Context, from, to string) error {
	src, err := os.Open(from)
	if err != nil {
		return err
	}
	defer src.Close()
	info, err := src.Stat()
	if err != nil {
		return fmt.Errorf("copy index: %w", err)
	}
	dst, err := fsx.CreateExclusive(to, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(dst, fsx.Stoppable(ctx, src)); err != nil {
		dst.Close()
		return fmt.Errorf("copy index: %w", err)
	}
	if err := dst.Close(); err != nil {
		return fmt.Errorf("copy index: %w", err)
	}
	return os.Chtimes(to, info.ModTime(), info.ModTime())
}

// include stages untracked paths that the user named.
func (x *exporter) include(ctx context.Context) error {
	if len(x.o.Include) == 0 {
		return nil
	}
	root, err := os.OpenRoot(x.root)
	if err != nil {
		return fmt.Errorf("include: %w", err)
	}
	defer root.Close()
	deny := x.deny()
	for _, p := range x.o.Include {
		p = filepath.ToSlash(p)
		if !filepath.IsLocal(p) || path.Clean(p) != p || p == "." || strings.ContainsAny(p, "\\\x00\n") {
			return fmt.Errorf("include %q: want a clean path relative to the repo", p)
		}
		if rule, hit := deny.Match(p); hit {
			return fmt.Errorf("include %q: the deny rule %q covers it", p, rule)
		}
		for i := range len(p) + 1 {
			if i < len(p) && p[i] != '/' {
				continue
			}
			info, err := root.Lstat(p[:i])
			if err != nil {
				return fmt.Errorf("include %q: %w", p, err)
			}
			if info.Mode()&fs.ModeSymlink != 0 {
				return fmt.Errorf("include %q: %s is a symlink", p, p[:i])
			}
		}
		err := fs.WalkDir(root.FS(), p, func(name string, d fs.DirEntry, err error) error {
			if err == nil && gitx.FoldCase(d.Name()) == ".git" {
				return fmt.Errorf("%s is a nested repo", path.Dir(name))
			}
			return err
		})
		if err != nil {
			return fmt.Errorf("include %q: %w", p, err)
		}
		args := []string{"add"}
		if x.o.IncludeIgnored {
			args = append(args, "-f")
		}
		if err := x.git.Run(ctx, nil, nil, append(args, "--", p)...); err != nil {
			return fmt.Errorf("include %q: %w (use --include-ignored for an ignored path)", p, err)
		}
	}
	return nil
}

func (x *exporter) deny() gitx.Rules {
	return gitx.NewRules(append(gitx.SecretPaths(), x.o.Deny...)...)
}

// filter drops what must not travel and writes the tree of the rest.
func (x *exporter) filter(ctx context.Context) ([]entry, error) {
	list, err := x.git.Output(ctx, maxListing, "ls-files", "-s", "-z")
	if err != nil {
		return nil, err
	}
	var all []entry
	var ask strings.Builder
	for rec := range strings.SplitSeq(string(list), "\x00") {
		if rec == "" {
			continue
		}
		meta, name, ok := strings.Cut(rec, "\t")
		f := strings.Fields(meta)
		if !ok || len(f) != 3 || f[2] != "0" {
			return nil, fmt.Errorf("export: unexpected index entry %q", rec)
		}
		all = append(all, entry{mode: f[0], oid: f[1], path: name})
		if f[0] != "160000" {
			ask.WriteString(f[1] + "\n")
		}
	}
	var sizes bytes.Buffer
	if err := x.git.Run(ctx, strings.NewReader(ask.String()), &sizes, "cat-file", "--batch-check=%(objecttype) %(objectsize)", "--buffer"); err != nil {
		return nil, err
	}
	deny := x.deny()
	var keep []entry
	var remove bytes.Buffer
	for _, e := range all {
		reason := ""
		if e.mode == "160000" {
			reason = "submodule"
			if x.o.Strict {
				return nil, fmt.Errorf("export: %q is a submodule and --strict is set", e.path)
			}
		} else {
			line, err := sizes.ReadString('\n')
			kind, size, ok := strings.Cut(strings.TrimSpace(line), " ")
			if e.size, _ = strconv.ParseInt(size, 10, 64); err != nil || !ok || kind != "blob" {
				return nil, fmt.Errorf("export: the content of %q is not in the local repo", e.path)
			}
			if _, hit := deny.Match(e.path); hit {
				reason = "denied"
			} else if e.mode == "120000" {
				if e.link, err = x.link(ctx, e); err != nil {
					return nil, err
				}
				if e.link == "" {
					reason = "symlink"
				}
			} else if e.size > x.o.MaxFile {
				reason = "too_large"
			}
		}
		if reason == "" {
			keep = append(keep, e)
			continue
		}
		x.m.Dropped = append(x.m.Dropped, Dropped{Path: e.path, Reason: reason})
		remove.WriteString(e.path + "\x00")
	}
	if remove.Len() > 0 {
		if err := x.git.Run(ctx, &remove, nil, "update-index", "--force-remove", "-z", "--stdin"); err != nil {
			return nil, err
		}
	}
	tree, err := x.git.Output(ctx, 200, "write-tree")
	x.m.BaseTree, x.m.Files = strings.TrimSpace(string(tree)), len(keep)
	return keep, err
}

// link returns the target of a symlink that may travel, or "".
func (x *exporter) link(ctx context.Context, e entry) (string, error) {
	if !x.o.AllowSymlinks || e.size == 0 || e.size > maxLink {
		return "", nil
	}
	target, err := x.git.Output(ctx, maxLink, "cat-file", "blob", e.oid)
	if err != nil {
		return "", err
	}
	t := string(target)
	if path.IsAbs(t) || strings.IndexByte(t, 0) >= 0 || !filepath.IsLocal(path.Join(path.Dir(e.path), t)) {
		return "", nil
	}
	return t, nil
}

// archive streams every blob through one git process, the scanner and the tar
// writer.
func (x *exporter) archive(ctx context.Context, keep []entry) error {
	tmp := filepath.Join(x.tmp, "source.tar.gz")
	f, err := fsx.CreateExclusive(tmp, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	sum := sha256.New()
	out := &cappedWriter{w: io.MultiWriter(f, sum), left: x.o.MaxBytes}
	zw, err := gzip.NewWriterLevel(out, gzip.BestSpeed)
	if err != nil {
		return fmt.Errorf("export: %w", err)
	}
	tw := tar.NewWriter(zw)

	oids := make([]string, len(keep))
	for i, e := range keep {
		oids[i] = e.oid
	}
	sc := newScanner(x.o.OwnKeys, x.o.AllowSecret)
	cache := loadCache(ctx, x.o.CacheDir, sc)
	err = x.git.EachBlob(ctx, oids, func(i int, size int64, r io.Reader) error {
		if size != keep[i].size {
			return fmt.Errorf("%q changed its size", keep[i].path)
		}
		return x.one(r, tw, sc, cache, keep[i])
	})
	if err != nil {
		return x.explain(err)
	}
	if err := sc.result(); err != nil {
		return err
	}
	if err := errors.Join(tw.Close(), zw.Close(), f.Close()); err != nil {
		return x.explain(err)
	}
	x.m.SHA256, x.m.Bytes = hex.EncodeToString(sum.Sum(nil)), x.o.MaxBytes-out.left
	if err := os.Rename(tmp, x.m.TarPath(x.o.Dir)); err != nil {
		return fmt.Errorf("export: %w", err)
	}
	cache.save(ctx)
	return nil
}

func (x *exporter) one(r io.Reader, tw *tar.Writer, sc *scanner, cache *scanCache, e entry) error {
	h := &tar.Header{Name: e.path, Mode: 0o644, Size: e.size, Typeflag: tar.TypeReg, ModTime: time.Unix(0, 0), Format: tar.FormatPAX}
	var dst io.Writer = tw
	switch e.mode {
	case "100755":
		h.Mode = 0o755
	case "120000":
		h.Typeflag, h.Linkname, h.Size, dst = tar.TypeSymlink, e.link, 0, io.Discard
	}
	if err := tw.WriteHeader(h); err != nil {
		return err
	}
	if cache.clean(e.oid) {
		_, err := io.Copy(dst, r)
		return err
	}
	hits, err := sc.scan(e.path, io.TeeReader(r, dst))
	if hits == 0 && err == nil {
		cache.add(e.oid)
	}
	return err
}

func (x *exporter) explain(err error) error {
	if errors.Is(err, errTooLarge) {
		return fmt.Errorf("export: the archive is larger than %d bytes, drop files or raise source.max_bytes", x.o.MaxBytes)
	}
	return fmt.Errorf("export: %w", err)
}

const errTooLarge = constErr("archive is too large")

type constErr string

// Error implements error.
func (e constErr) Error() string { return string(e) }

type cappedWriter struct {
	w    io.Writer
	left int64
}

// Write implements io.Writer.
func (c *cappedWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > c.left {
		return 0, errTooLarge
	}
	n, err := c.w.Write(p)
	c.left -= int64(n)
	return n, err
}
