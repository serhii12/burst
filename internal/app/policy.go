package app

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/serhii12/burst/internal/httpx"
)

const (
	systemPolicyPath = "/etc/burst/policy.json"
	maxPolicy        = 64 << 10
)

// hostPolicy is the root-owned guard of a shared machine. It names the users
// that may not run burst and the directories that burst may not touch.
type hostPolicy struct {
	ForbidUsers []string `json:"forbid_users"`
	ForbidRoots []string `json:"forbid_roots"`
}

// loadPolicy reads the guard. Only a file that surely doesn't exist means "no
// guard". Every other problem stops burst.
func loadPolicy(ctx context.Context, path string, ownerUID uint32) (hostPolicy, error) {
	var p hostPolicy
	bad := func(err error) (hostPolicy, error) { return p, fmt.Errorf("host policy %s: %w", path, err) }
	if err := ctx.Err(); err != nil {
		return bad(err)
	}
	info, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return p, nil
	}
	if err != nil {
		return bad(err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	switch {
	case !ok:
		return bad(errors.New("no owner information"))
	case !info.Mode().IsRegular():
		return bad(errors.New("it is not a regular file"))
	case st.Uid != ownerUID:
		return bad(fmt.Errorf("it belongs to uid %d, want %d", st.Uid, ownerUID))
	case info.Mode().Perm()&0o022 != 0:
		return bad(fmt.Errorf("other users can write it (mode %04o)", info.Mode().Perm()))
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return bad(err)
	}
	defer f.Close()
	if opened, err := f.Stat(); err != nil || !os.SameFile(info, opened) {
		return bad(errors.New("it changed while it was opened"))
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxPolicy+1))
	switch {
	case err != nil:
		return bad(err)
	case len(raw) > maxPolicy:
		return bad(fmt.Errorf("it is larger than %d bytes", maxPolicy))
	case !bytes.HasPrefix(bytes.TrimSpace(raw), []byte("{")): // null would mean "no guard"
		return bad(errors.New("it is not a JSON object"))
	}
	// Of two equal names the decoder takes the last, which can empty the first.
	if err := httpx.Unambiguous(raw); err != nil {
		return bad(err)
	}
	if err := strict(raw, &p); err != nil {
		return bad(err)
	}
	for _, r := range p.ForbidRoots {
		if !filepath.IsAbs(r) || filepath.Clean(r) == "/" {
			return bad(fmt.Errorf("forbid_roots: %q must be an absolute directory", r))
		}
	}
	return p, nil
}

// checkUser refuses a forbidden account, by name and by uid.
func (p hostPolicy) checkUser(uid int) error {
	if len(p.ForbidUsers) == 0 {
		return nil
	}
	id := strconv.Itoa(uid)
	me, err := user.LookupId(id)
	if err != nil {
		return fmt.Errorf("host policy: who is uid %s: %w", id, err)
	}
	for _, name := range p.ForbidUsers {
		other, err := user.Lookup(name)
		if name == me.Username || name == id || err == nil && other.Uid == id {
			return fmt.Errorf("host policy: user %q may not run burst", me.Username)
		}
	}
	return nil
}

// checkPath refuses a path that is in a forbidden directory, before and after
// its symlinks are resolved. The path itself may not exist yet.
func (p hostPolicy) checkPath(ctx context.Context, what, path string) error {
	if len(p.ForbidRoots) == 0 || path == "" {
		return nil
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return fmt.Errorf("host policy: %s: %w", what, err)
	}
	real, err := realPath(ctx, abs)
	if err != nil {
		return fmt.Errorf("host policy: %s: %w", what, err)
	}
	for _, root := range p.ForbidRoots {
		realRoot, blind, err := resolveRoot(ctx, root)
		if err != nil {
			return fmt.Errorf("host policy: %s: %w", root, err)
		}
		for _, r := range []string{filepath.Clean(root), realRoot} {
			for _, x := range []string{abs, real} {
				if x == r || strings.HasPrefix(x, r+"/") {
					return fmt.Errorf("host policy: %s %s is inside %s", what, path, root)
				}
			}
		}
		if blind {
			// The root could be a link to anywhere. Our own directories are the
			// only ones that surely aren't its target.
			if err := ownedByMe(ctx, real); err != nil {
				return fmt.Errorf("host policy: %s %s: this user can't look into %s, and %w", what, path, realRoot, err)
			}
		}
	}
	return nil
}

// blindSpots lists the forbidden roots that this user can't resolve.
func (p hostPolicy) blindSpots(ctx context.Context) []string {
	var out []string
	for _, root := range p.ForbidRoots {
		if _, blind, err := resolveRoot(ctx, root); err == nil && blind {
			out = append(out, root)
		}
	}
	return out
}

// resolveRoot resolves a forbidden root. When a private directory hides it, the
// answer is that directory, so everything next to the root is forbidden too.
func resolveRoot(ctx context.Context, root string) (real string, blind bool, err error) {
	for cur := root; ; cur = filepath.Dir(cur) {
		real, err := realPath(ctx, cur)
		if err == nil || !errors.Is(err, fs.ErrPermission) || cur == "/" {
			return real, blind, err
		}
		blind = true
	}
}

// ownedByMe checks the owner of the part of path that exists.
func ownedByMe(ctx context.Context, path string) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		info, err := os.Lstat(path)
		if errors.Is(err, fs.ErrNotExist) && path != "/" {
			path = filepath.Dir(path)
			continue
		}
		if err != nil {
			return err
		}
		if st, ok := info.Sys().(*syscall.Stat_t); !ok || int(st.Uid) != os.Geteuid() {
			return fmt.Errorf("%s isn't its own", path)
		}
		return nil
	}
}

// realPath resolves symlinks in the part of path that exists.
func realPath(ctx context.Context, path string) (string, error) {
	rest := ""
	for cur := path; ; {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		real, err := filepath.EvalSymlinks(cur)
		if err == nil {
			return filepath.Join(real, rest), nil
		}
		// A dangling link must not count as a missing file.
		if _, lerr := os.Lstat(cur); !errors.Is(err, fs.ErrNotExist) || lerr == nil || cur == "/" {
			return "", err
		}
		rest = filepath.Join(filepath.Base(cur), rest)
		cur = filepath.Dir(cur)
	}
}
