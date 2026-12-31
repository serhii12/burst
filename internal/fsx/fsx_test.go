package fsx

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/provider/providertest"
)

func TestMain(m *testing.M) {
	// The child half of TestLockAcrossProcesses: hold a lock until killed.
	if path := os.Getenv("BURST_TEST_HOLD_LOCK"); path != "" {
		if _, err := Lock(context.Background(), path); err != nil {
			fmt.Println(err)
			os.Exit(1)
		}
		fmt.Println("held")
		io.Copy(io.Discard, os.Stdin)
		os.Exit(0)
	}
	providertest.Main(m)
}

func TestSecretNeverPrints(t *testing.T) {
	s := NewSecret("hunter2")
	j, _ := json.Marshal(map[string]any{"k": s, "p": &s})
	for _, got := range []string{fmt.Sprint(s), fmt.Sprintf("%v %+v %#v %s %q", s, s, s, s, s), string(j), s.LogValue().String()} {
		if strings.Contains(got, "hunter2") {
			t.Errorf("secret leaked in %q", got)
		}
	}
	if s.Reveal() != "hunter2" {
		t.Error("Reveal lost the value")
	}
}

func TestWriteAtomic(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "x.json")
	for i, durable := range []bool{true, false, true} {
		want := fmt.Sprintf("v%d", i)
		if err := WriteAtomic(p, []byte(want), 0o600, durable); err != nil {
			t.Fatal(err)
		}
		got, _ := os.ReadFile(p)
		info, _ := os.Stat(p)
		if string(got) != want || info.Mode().Perm() != 0o600 {
			t.Errorf("got %q mode %o", got, info.Mode().Perm())
		}
	}
	// A symlink at the target is replaced, never followed.
	victim := filepath.Join(dir, "victim")
	os.WriteFile(victim, []byte("safe"), 0o600)
	link := filepath.Join(dir, "link")
	os.Symlink(victim, link)
	if err := WriteAtomic(link, []byte("new"), 0o600, false); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(victim); string(got) != "safe" {
		t.Error("write followed a symlink")
	}
	left, _ := filepath.Glob(filepath.Join(dir, ".*.tmp"))
	if len(left) != 0 {
		t.Errorf("temporary files left: %v", left)
	}
}

func TestPrivateMatrix(t *testing.T) {
	newDir := func(t *testing.T) string {
		d := filepath.Join(t.TempDir(), "secrets")
		if err := MakePrivateDir(d); err != nil {
			t.Fatal(err)
		}
		os.WriteFile(filepath.Join(d, "k"), []byte("value\n"), 0o600)
		return d
	}
	tests := []struct {
		name  string
		spoil func(t *testing.T, d string)
		want  string // "" means accepted
	}{
		{"clean", func(*testing.T, string) {}, ""},
		{"file mode", func(_ *testing.T, d string) { os.Chmod(filepath.Join(d, "k"), 0o640) }, "mode 0640"},
		{"dir mode", func(_ *testing.T, d string) { os.Chmod(d, 0o750) }, "mode 0750"},
		{"hard link", func(_ *testing.T, d string) { os.Link(filepath.Join(d, "k"), filepath.Join(d, "k2")) }, "hard links"},
		{"symlink", func(_ *testing.T, d string) {
			os.Rename(filepath.Join(d, "k"), filepath.Join(d, "real"))
			os.Symlink("real", filepath.Join(d, "k"))
		}, "it is a symlink"},
		{"fifo", func(_ *testing.T, d string) {
			os.Remove(filepath.Join(d, "k"))
			syscall.Mkfifo(filepath.Join(d, "k"), 0o600)
		}, "not a regular file"},
		{"empty", func(_ *testing.T, d string) { os.WriteFile(filepath.Join(d, "k"), []byte("\n"), 0o600) }, "1 to 4096"},
		{"two lines", func(_ *testing.T, d string) { os.WriteFile(filepath.Join(d, "k"), []byte("a\nb\n"), 0o600) }, "one line"},
		{"too long", func(_ *testing.T, d string) {
			os.WriteFile(filepath.Join(d, "k"), bytes.Repeat([]byte("a"), 5000), 0o600)
		}, "1 to 4096"},
		{"writable ancestor", func(_ *testing.T, d string) { os.Chmod(filepath.Dir(d), 0o777) }, "written by other users"},
		{"acl", func(t *testing.T, d string) {
			f := filepath.Join(d, "k")
			var cmd *exec.Cmd
			if runtime.GOOS == "darwin" {
				cmd = exec.Command("/bin/chmod", "+a", "everyone allow read", f)
			} else {
				cmd = exec.Command("setfacl", "-m", "u:nobody:r,m::-", f)
			}
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Skipf("no ACL tool: %v %s", err, out)
			}
		}, "ACL"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := newDir(t)
			tt.spoil(t, d)
			s, err := ReadSecret(d, "k")
			if tt.want == "" {
				if err != nil || s.Reveal() != "value" {
					t.Fatalf("got %q, %v", s.Reveal(), err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
		})
	}
	t.Run("symlinked ancestor", func(t *testing.T) {
		d := newDir(t)
		link := filepath.Join(t.TempDir(), "link")
		os.Symlink(filepath.Dir(d), link)
		if err := CheckPrivateDir(filepath.Join(link, "secrets")); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("escape", func(t *testing.T) {
		d := newDir(t)
		if _, err := ReadSecret(d, "../k"); err == nil {
			t.Fatal("read outside the secret dir")
		}
	})
}

func TestLockAcrossProcesses(t *testing.T) {
	p := filepath.Join(t.TempDir(), "lock")
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), "BURST_TEST_HOLD_LOCK="+p)
	in, _ := cmd.StdinPipe()
	defer in.Close()
	out, _ := cmd.StdoutPipe()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line := make([]byte, 5)
	if _, err := io.ReadFull(out, line); err != nil || string(line) != "held\n" {
		t.Fatalf("child said %q, %v", line, err)
	}
	if _, ok, err := TryLock(p); ok || err != nil {
		t.Fatalf("lock is free while the child holds it (%v)", err)
	}
	cmd.Process.Kill() // SIGKILL: the kernel must drop the lock
	cmd.Wait()
	l, ok, err := TryLock(p)
	if !ok || err != nil {
		t.Fatalf("lock still held after SIGKILL (%v)", err)
	}
	if _, ok, _ := TryLock(p); ok {
		t.Fatal("two holders in one process")
	}
	l.Unlock()
	l.Unlock()
}

func TestUnlockWhileOtherProcessesStart(t *testing.T) {
	p := filepath.Join(t.TempDir(), "lock")
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					exec.Command("true").Run()
				}
			}
		})
	}
	for i := range 3000 {
		l, ok, err := TryLock(p)
		if err != nil || !ok {
			t.Errorf("round %d: a released lock is still held (%v)", i, err)
			break
		}
		l.Unlock()
	}
	close(stop)
	wg.Wait()
}

func TestExtractTar(t *testing.T) {
	build := func(hs ...tar.Header) io.Reader {
		var b bytes.Buffer
		w := tar.NewWriter(&b)
		for _, h := range hs {
			h.Mode = 0o777
			w.WriteHeader(&h)
			w.Write(bytes.Repeat([]byte("x"), int(h.Size)))
		}
		w.Close()
		return &b
	}
	lim := ExtractLimits{MaxFiles: 2, MaxFileBytes: 10, MaxTotalBytes: 15}
	tests := []struct {
		name string
		in   io.Reader
		ok   bool
	}{
		{"files", build(tar.Header{Name: "a/b", Size: 10, Typeflag: tar.TypeReg}, tar.Header{Name: "c", Size: 5, Typeflag: tar.TypeReg}), true},
		{"traversal", build(tar.Header{Name: "../x", Typeflag: tar.TypeReg}), false},
		{"absolute", build(tar.Header{Name: "/x", Typeflag: tar.TypeReg}), false},
		{"symlink", build(tar.Header{Name: "l", Linkname: "/etc", Typeflag: tar.TypeSymlink}), false},
		{"hardlink", build(tar.Header{Name: "l", Linkname: "/etc/passwd", Typeflag: tar.TypeLink}), false},
		{"fifo", build(tar.Header{Name: "p", Typeflag: tar.TypeFifo}), false},
		{"big file", build(tar.Header{Name: "a", Size: 11, Typeflag: tar.TypeReg}), false},
		{"big total", build(tar.Header{Name: "a", Size: 10, Typeflag: tar.TypeReg}, tar.Header{Name: "b", Size: 6, Typeflag: tar.TypeReg}), false},
		{"many files", build(tar.Header{Name: "a", Typeflag: tar.TypeReg}, tar.Header{Name: "b", Typeflag: tar.TypeReg}, tar.Header{Name: "c", Typeflag: tar.TypeReg}), false},
		{"duplicate", build(tar.Header{Name: "a", Typeflag: tar.TypeReg}, tar.Header{Name: "a", Typeflag: tar.TypeReg}), false},
		{"garbage", strings.NewReader(strings.Repeat("junk", 300)), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			root, err := os.OpenRoot(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			st, err := ExtractTar(root, tt.in, lim)
			if (err == nil) != tt.ok {
				t.Fatalf("stats %+v err %v", st, err)
			}
			if tt.ok {
				info, err := os.Stat(filepath.Join(dir, "a/b"))
				if err != nil || info.Mode().Perm() != 0o600 || st.Bytes != 15 {
					t.Errorf("info %v err %v stats %+v", info, err, st)
				}
			}
		})
	}
}

func TestFileSystemIsLocal(t *testing.T) {
	name, local, err := FileSystem(t.TempDir())
	if err != nil || name == "" || !local {
		t.Fatalf("%q %v %v", name, local, err)
	}
}

func TestDisksBehaveTheSame(t *testing.T) {
	real, _ := filepath.EvalSymlinks(t.TempDir())
	for name, tt := range map[string]struct {
		d    Disk
		root string
	}{"machine": {Disk{}, filepath.Join(real, "s")}, "memory": {NewMemDisk(), "/s"}} {
		t.Run(name, func(t *testing.T) {
			d, a, file := tt.d, filepath.Join(tt.root, "a"), filepath.Join(tt.root, "a", "f")
			if err := d.WriteAtomic(file, nil, 0o600, false); err == nil {
				t.Error("wrote into a directory that doesn't exist")
			}
			if _, _, err := d.TryLock(filepath.Join(a, "lock")); err == nil {
				t.Error("locked in a directory that doesn't exist")
			}
			if err := errors.Join(d.MakePrivateDir(tt.root), d.AddDir(a), d.WriteAtomic(file, []byte("one"), 0o600, true)); err != nil {
				t.Fatal(err)
			}
			if err := d.AddDir(a); !errors.Is(err, os.ErrExist) {
				t.Errorf("second AddDir: %v", err)
			}
			log, size, err := d.Append(file)
			if err != nil || size != 3 {
				t.Fatal(size, err)
			}
			log.Write([]byte("two"))
			log.Close()
			raw, err := d.ReadFile(file)
			if string(raw) != "onetwo" || err != nil {
				t.Errorf("%q %v", raw, err)
			}
			in, err := d.Open(file)
			if err != nil {
				t.Fatal(err)
			}
			part := make([]byte, 4)
			if n, err := in.ReadAt(part, 4); n != 2 || err != io.EOF || string(part[:n]) != "wo" {
				t.Errorf("%d %v %q", n, err, part)
			}
			in.Close()
			list, err := d.Entries(tt.root)
			if err != nil || len(list) != 1 || list[0].Name != "a" || !list[0].Dir || time.Since(list[0].Changed).Abs() > time.Minute {
				t.Errorf("%+v %v", list, err)
			}
			l, err := d.Lock(t.Context(), filepath.Join(a, "lock"))
			if err != nil {
				t.Fatal(err)
			}
			if _, ok, err := d.TryLock(filepath.Join(a, "lock")); ok || err != nil {
				t.Errorf("two holders (%v)", err)
			}
			l.Unlock()
			if l, ok, err := d.TryLock(filepath.Join(a, "lock")); !ok || err != nil {
				t.Errorf("a released lock is held (%v)", err)
			} else {
				l.Unlock()
			}
			if err := d.RemoveAll(a); err != nil || d.Exists(file) || d.Exists(a) || !d.Exists(tt.root) {
				t.Errorf("remove: %v", err)
			}
			if _, err := d.ReadFile(file); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("%v", err)
			}
			if _, err := d.Entries(a); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("%v", err)
			}
		})
	}
}

func TestFlushIsKnownForTheStateDisk(t *testing.T) {
	if full, err := FlushesDrive(t.TempDir()); err != nil || !full {
		t.Errorf("%v %v", full, err)
	}
	if _, err := FlushesDrive("/no/such/dir"); err == nil {
		t.Error("a missing directory has a flush")
	}
}

func TestLockEndsWithItsContext(t *testing.T) {
	real, _ := filepath.EvalSymlinks(t.TempDir())
	for name, tt := range map[string]struct {
		d    Disk
		root string
	}{"machine": {Disk{}, filepath.Join(real, "s")}, "memory": {NewMemDisk(), "/s"}} {
		t.Run(name, func(t *testing.T) {
			if err := tt.d.MakePrivateDir(tt.root); err != nil {
				t.Fatal(err)
			}
			file := filepath.Join(tt.root, "lock")
			held, err := tt.d.Lock(t.Context(), file)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
			defer cancel()
			start := time.Now()
			if _, err := tt.d.Lock(ctx, file); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 5*time.Second {
				t.Errorf("%v after %s", err, time.Since(start))
			}
			time.AfterFunc(50*time.Millisecond, func() { held.Unlock() })
			next, err := tt.d.Lock(t.Context(), file)
			if err != nil {
				t.Fatalf("waiting for a release: %v", err)
			}
			next.Unlock()
			last, err := tt.d.Lock(ctx, file)
			if err != nil {
				t.Errorf("a cleanup after the deadline can't take a free lock: %v", err)
			}
			last.Unlock()
		})
	}
}
