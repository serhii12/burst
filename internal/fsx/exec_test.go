package fsx

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
)

const oldProgram = "old program"

// installed puts an executable into a directory such as ~/.local/bin.
func installed(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "bin")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "burst")
	if err := os.WriteFile(file, []byte(oldProgram), 0o755); err != nil {
		t.Fatal(err)
	}
	return file
}

// untouched checks that the old program is the only thing in its directory.
func untouched(t *testing.T, file string) {
	t.Helper()
	raw, err := os.ReadFile(file)
	if err != nil || string(raw) != oldProgram {
		t.Errorf("the old program is now %q (%v)", raw, err)
	}
	alone(t, file)
}

func alone(t *testing.T, file string) {
	t.Helper()
	if left, _ := os.ReadDir(filepath.Dir(file)); len(left) != 1 {
		t.Errorf("the directory holds %v", left)
	}
}

func TestExecutableTarget(t *testing.T) {
	for name, tt := range map[string]struct {
		spoil func(t *testing.T, file string) string // returns the path to check
		want  string                                 // "" means accepted
	}{
		"clean": {func(_ *testing.T, f string) string { return f }, ""},
		"only for its owner": {func(_ *testing.T, f string) string {
			os.Chmod(f, 0o700)
			os.Chmod(filepath.Dir(f), 0o700)
			return f
		}, ""},
		"other name": {func(_ *testing.T, f string) string { os.Rename(f, f+"2"); return f + "2" }, "not named burst"},
		"missing":    {func(_ *testing.T, f string) string { os.Remove(f); return f }, "no such file"},
		"symlink": {func(_ *testing.T, f string) string {
			os.Rename(f, f+".real")
			os.Symlink("burst.real", f)
			return f
		}, "is a symlink"},
		"symlink above": {func(_ *testing.T, f string) string {
			link := filepath.Dir(f) + "-link"
			os.Symlink(filepath.Dir(f), link)
			return filepath.Join(link, "burst")
		}, "is a symlink"},
		"directory": {func(_ *testing.T, f string) string { os.Remove(f); os.Mkdir(f, 0o755); return f }, "not a regular file"},
		"fifo":      {func(_ *testing.T, f string) string { os.Remove(f); syscall.Mkfifo(f, 0o600); return f }, "not a regular file"},
		"hard link": {func(_ *testing.T, f string) string { os.Link(f, filepath.Dir(f)+"-twin"); return f }, "hard links"},
		"setuid":    {func(_ *testing.T, f string) string { os.Chmod(f, 0o755|os.ModeSetuid); return f }, "setuid"},
		"setgid": {func(_ *testing.T, f string) string {
			os.Chown(f, -1, os.Getegid()) // the kernel drops the bit for a foreign group
			os.Chmod(f, 0o755|os.ModeSetgid)
			return f
		}, "setuid"},
		"open to a group":        {func(_ *testing.T, f string) string { os.Chmod(filepath.Dir(f), 0o775); return f }, "written by other users"},
		"open to all but sticky": {func(_ *testing.T, f string) string { os.Chmod(filepath.Dir(f), 0o777|os.ModeSticky); return f }, "written by other users"},
		"open above":             {func(_ *testing.T, f string) string { os.Chmod(filepath.Dir(filepath.Dir(f)), 0o777); return f }, "written by other users"},
		"acl": {func(t *testing.T, f string) string {
			cmd := exec.Command("/bin/chmod", "+a", "everyone allow write", f)
			if runtime.GOOS != "darwin" {
				cmd = exec.Command("setfacl", "-m", "u:nobody:rwx", f)
			}
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Skipf("no ACL tool: %v %s", err, out)
			}
			return f
		}, "ACL"},
	} {
		t.Run(name, func(t *testing.T) {
			file := tt.spoil(t, installed(t))
			got, err := OpenExecutable(file)
			if tt.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				defer got.Close()
				if real, _ := filepath.EvalSymlinks(file); got.Path != real {
					t.Errorf("path %s, want %s", got.Path, real)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("err = %v, want %q", err, tt.want)
			}
			if got != nil {
				t.Error("opened it all the same")
			}
		})
	}
	t.Run("closed directory", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root may write everywhere")
		}
		file := installed(t)
		os.Chmod(filepath.Dir(file), 0o555)
		defer os.Chmod(filepath.Dir(file), 0o755)
		if _, err := OpenExecutable(file); err == nil || !strings.Contains(err.Error(), "can't write") {
			t.Errorf("err = %v", err)
		}
	})
}

// replace opens and replaces in one go, as if the download took no time.
func replace(ctx context.Context, file string, r io.Reader, size int64) (bool, error, error) {
	e, err := OpenExecutable(file)
	if err != nil {
		return false, nil, err
	}
	defer e.Close()
	return e.Replace(ctx, r, size)
}

func TestReplaceExecutable(t *testing.T) {
	const fresh = "new program"
	file := installed(t)
	os.Chmod(file, 0o700)
	ok, unsynced, err := replace(t.Context(), file, strings.NewReader(fresh), int64(len(fresh)))
	info, _ := os.Stat(file)
	if raw, _ := os.ReadFile(file); !ok || unsynced != nil || err != nil || string(raw) != fresh || info.Mode() != 0o755 {
		t.Errorf("%v %v %v %v %q", ok, unsynced, err, info.Mode(), raw)
	}
	alone(t, file)

	// during runs act while the new program is on its way.
	during := func(act func()) io.Reader {
		return io.MultiReader(strings.NewReader(fresh[:3]), readFunc(func([]byte) (int, error) { act(); return 0, io.EOF }), strings.NewReader(fresh[3:]))
	}
	stopped, cancel := context.WithCancel(t.Context())
	defer cancel()
	size := int64(len(fresh))
	for name, tt := range map[string]struct {
		r    io.Reader
		size int64
		want string
	}{
		"too short":  {strings.NewReader(fresh[1:]), size, "want 11"},
		"too long":   {strings.NewReader(fresh + "x"), size, "want 11"},
		"breaks off": {io.MultiReader(strings.NewReader(fresh[:3]), readFunc(func([]byte) (int, error) { return 0, errors.New("line is dead") })), size, "line is dead"},
		"canceled":   {during(cancel), size, "canceled"},
	} {
		file, ctx := installed(t), t.Context()
		if name == "canceled" {
			ctx = stopped
		}
		if ok, _, err := replace(ctx, file, tt.r, tt.size); ok || err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: %v %v", name, ok, err)
		}
		untouched(t, file)
	}

	t.Run("swapped in the meantime", func(t *testing.T) {
		file := installed(t)
		other := func() {
			os.WriteFile(file+".other", []byte("from somebody else"), 0o755)
			os.Rename(file+".other", file)
		}
		ok, _, err := replace(t.Context(), file, during(other), size)
		if raw, _ := os.ReadFile(file); ok || err == nil || !strings.Contains(err.Error(), "somebody else") || string(raw) != "from somebody else" {
			t.Errorf("%v %v %q", ok, err, raw)
		}
		alone(t, file)
	})
	t.Run("swapped before the replacement starts", func(t *testing.T) {
		file := installed(t)
		e, err := OpenExecutable(file)
		if err != nil {
			t.Fatal(err)
		}
		defer e.Close()
		os.Remove(file) // the new file must not get the free inode number
		os.WriteFile(file, []byte("from somebody else"), 0o755)
		ok, _, err := e.Replace(t.Context(), strings.NewReader(fresh), size)
		if raw, _ := os.ReadFile(file); ok || err == nil || !strings.Contains(err.Error(), "somebody else") || string(raw) != "from somebody else" {
			t.Errorf("%v %v %q", ok, err, raw)
		}
		alone(t, file)
	})
	t.Run("link in the meantime", func(t *testing.T) {
		file := installed(t)
		ok, _, err := replace(t.Context(), file, during(func() { os.Remove(file); os.Symlink("/bin/sh", file) }), size)
		if to, _ := os.Readlink(file); ok || err == nil || to != "/bin/sh" {
			t.Errorf("%v %v %q", ok, err, to)
		}
		alone(t, file)
	})
	t.Run("two at once", func(t *testing.T) {
		file := installed(t)
		var second error
		ok, _, err := replace(t.Context(), file, during(func() {
			_, _, second = replace(t.Context(), file, strings.NewReader("x"), 1)
		}), size)
		if !ok || err != nil || !errors.Is(second, ErrBusy) {
			t.Errorf("%v %v, the second got %v", ok, err, second)
		}
		alone(t, file)
	})
	t.Run("no flush of the directory", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root may open every directory")
		}
		file := installed(t)
		dir := filepath.Dir(file)
		defer os.Chmod(dir, 0o755)
		// Without the read bit a rename still works, but nobody can open and flush it.
		ok, unsynced, err := replace(t.Context(), file, during(func() { os.Chmod(dir, 0o300) }), size)
		os.Chmod(dir, 0o755)
		if raw, _ := os.ReadFile(file); !ok || unsynced == nil || err != nil || string(raw) != fresh {
			t.Errorf("%v %v %v %q", ok, unsynced, err, raw)
		}
	})
}
