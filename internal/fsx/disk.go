package fsx

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

type Disk struct{ mem *memory }

type Entry struct {
	Name    string
	Dir     bool
	Changed time.Time
}

type File struct {
	real *os.File
	mem  *memory
	path string
}

type memory struct {
	mu    sync.Mutex
	files map[string][]byte
	dirs  map[string]time.Time
	locks map[string]chan struct{}
	fail  map[string]error
}

func NewMemDisk() Disk {
	return Disk{&memory{files: map[string][]byte{}, dirs: map[string]time.Time{"/": time.Now()}, locks: map[string]chan struct{}{}, fail: map[string]error{}}}
}

func missing(path string) error {
	return &fs.PathError{Op: "open", Path: path, Err: fs.ErrNotExist}
}

func (m *memory) writable(dir string) error {
	if _, ok := m.dirs[dir]; !ok {
		return missing(dir)
	}
	return m.fail[dir]
}

func (d Disk) Spoil(dir string, err error) {
	d.mem.mu.Lock()
	defer d.mem.mu.Unlock()
	d.mem.fail[dir] = err
}

func (d Disk) MakePrivateDir(path string) error {
	if d.mem == nil {
		return MakePrivateDir(path)
	}
	d.mem.mu.Lock()
	defer d.mem.mu.Unlock()
	for p := path; p != "/"; p = filepath.Dir(p) {
		if _, ok := d.mem.dirs[p]; !ok {
			d.mem.dirs[p] = time.Now()
		}
	}
	return nil
}

// The parent is flushed too, or the name would not survive a power cut.
func (d Disk) AddDir(path string) error {
	if d.mem == nil {
		if err := os.Mkdir(path, 0o700); err != nil {
			return err
		}
		return SyncDir(filepath.Dir(path))
	}
	d.mem.mu.Lock()
	defer d.mem.mu.Unlock()
	if err := d.mem.writable(filepath.Dir(path)); err != nil {
		return err
	}
	if _, ok := d.mem.dirs[path]; ok {
		return &fs.PathError{Op: "mkdir", Path: path, Err: fs.ErrExist}
	}
	d.mem.dirs[path] = time.Now()
	return nil
}

func (d Disk) WriteAtomic(path string, data []byte, perm fs.FileMode, durable bool) error {
	if d.mem == nil {
		return WriteAtomic(path, data, perm, durable)
	}
	d.mem.mu.Lock()
	defer d.mem.mu.Unlock()
	if err := d.mem.writable(filepath.Dir(path)); err != nil {
		return fmt.Errorf("create %s: %w", path, err)
	}
	d.mem.files[path] = slices.Clone(data)
	return nil
}

func (d Disk) ReadFile(path string) ([]byte, error) {
	if d.mem == nil {
		return os.ReadFile(path)
	}
	d.mem.mu.Lock()
	defer d.mem.mu.Unlock()
	data, ok := d.mem.files[path]
	if !ok {
		return nil, missing(path)
	}
	return slices.Clone(data), nil
}

func (d Disk) Exists(path string) bool {
	if d.mem == nil {
		_, err := os.Lstat(path)
		return err == nil
	}
	d.mem.mu.Lock()
	defer d.mem.mu.Unlock()
	_, file := d.mem.files[path]
	_, dir := d.mem.dirs[path]
	return file || dir
}

func (d Disk) Entries(dir string) ([]Entry, error) {
	var out []Entry
	if d.mem == nil {
		list, err := os.ReadDir(dir)
		for _, e := range list {
			info, err := e.Info()
			if err != nil {
				continue // it vanished between the two calls
			}
			out = append(out, Entry{Name: e.Name(), Dir: e.IsDir(), Changed: info.ModTime()})
		}
		return out, err
	}
	d.mem.mu.Lock()
	defer d.mem.mu.Unlock()
	if _, ok := d.mem.dirs[dir]; !ok {
		return nil, missing(dir)
	}
	for p, at := range d.mem.dirs {
		if p != "/" && filepath.Dir(p) == dir {
			out = append(out, Entry{Name: filepath.Base(p), Dir: true, Changed: at})
		}
	}
	for p := range d.mem.files {
		if filepath.Dir(p) == dir {
			out = append(out, Entry{Name: filepath.Base(p)})
		}
	}
	slices.SortFunc(out, func(a, b Entry) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

func (d Disk) RemoveAll(path string) error {
	if d.mem == nil {
		return os.RemoveAll(path)
	}
	d.mem.mu.Lock()
	defer d.mem.mu.Unlock()
	gone := func(p string) bool { return p == path || strings.HasPrefix(p, path+"/") }
	for p := range d.mem.files {
		if gone(p) {
			delete(d.mem.files, p)
		}
	}
	for p := range d.mem.dirs {
		if gone(p) {
			delete(d.mem.dirs, p)
		}
	}
	for p := range d.mem.locks {
		if gone(p) {
			delete(d.mem.locks, p)
		}
	}
	return nil
}

func (m *memory) lane(path string) (chan struct{}, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if c, ok := m.locks[path]; ok {
		return c, nil
	}
	if err := m.writable(filepath.Dir(path)); err != nil {
		return nil, fmt.Errorf("open lock %s: %w", path, err)
	}
	m.locks[path] = make(chan struct{}, 1)
	return m.locks[path], nil
}

func (d Disk) Lock(ctx context.Context, path string) (*FileLock, error) {
	if d.mem == nil {
		return Lock(ctx, path)
	}
	if l, ok, err := d.TryLock(path); ok || err != nil {
		return l, err
	}
	c, err := d.mem.lane(path)
	if err != nil {
		return nil, err
	}
	select {
	case c <- struct{}{}:
		return &FileLock{release: func() error { <-c; return nil }}, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("lock %s: %w", path, ctx.Err())
	}
}

func (d Disk) TryLock(path string) (*FileLock, bool, error) {
	if d.mem == nil {
		return TryLock(path)
	}
	c, err := d.mem.lane(path)
	if err != nil {
		return nil, false, err
	}
	select {
	case c <- struct{}{}:
		return &FileLock{release: func() error { <-c; return nil }}, true, nil
	default:
		return nil, false, nil
	}
}

func (d Disk) Open(path string) (*File, error) {
	if d.mem == nil {
		f, err := os.Open(path)
		return &File{real: f}, err
	}
	if _, err := d.ReadFile(path); err != nil {
		return nil, err
	}
	return &File{mem: d.mem, path: path}, nil
}

func (d Disk) Append(path string) (*File, int64, error) {
	if d.mem == nil {
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND|syscall.O_NOFOLLOW, 0o600)
		if err != nil {
			return nil, 0, err
		}
		size, err := f.Seek(0, io.SeekEnd)
		if err != nil {
			return nil, 0, errors.Join(err, f.Close())
		}
		return &File{real: f}, size, nil
	}
	d.mem.mu.Lock()
	defer d.mem.mu.Unlock()
	if err := d.mem.writable(filepath.Dir(path)); err != nil {
		return nil, 0, err
	}
	d.mem.files[path] = append(d.mem.files[path], []byte{}...)
	return &File{mem: d.mem, path: path}, int64(len(d.mem.files[path])), nil
}

func (f *File) ReadAt(p []byte, off int64) (int, error) {
	if f.mem == nil {
		return f.real.ReadAt(p, off)
	}
	f.mem.mu.Lock()
	defer f.mem.mu.Unlock()
	data := f.mem.files[f.path]
	if off >= int64(len(data)) {
		return 0, io.EOF
	}
	n := copy(p, data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *File) Write(p []byte) (int, error) {
	if f.mem == nil {
		return f.real.Write(p)
	}
	f.mem.mu.Lock()
	defer f.mem.mu.Unlock()
	if err := f.mem.fail[filepath.Dir(f.path)]; err != nil {
		return 0, err
	}
	f.mem.files[f.path] = append(f.mem.files[f.path], p...)
	return len(p), nil
}

func (f *File) Close() error {
	if f.mem == nil {
		return f.real.Close()
	}
	return nil
}
