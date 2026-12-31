package fsx

import (
	"archive/tar"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
)

// ExtractLimits bounds ExtractTar. Every limit must be positive.
type ExtractLimits struct {
	MaxFiles      int
	MaxFileBytes  int64
	MaxTotalBytes int64
}

// ExtractStats reports what ExtractTar wrote.
type ExtractStats struct {
	Files int
	Bytes int64
}

// ExtractTar writes the regular files of an untrusted tar below root. Links,
// devices and FIFOs are refused. os.Root stops every escape from the directory.
func ExtractTar(root *os.Root, r io.Reader, lim ExtractLimits) (ExtractStats, error) {
	var st ExtractStats
	if lim.MaxFiles <= 0 || lim.MaxFileBytes <= 0 || lim.MaxTotalBytes <= 0 {
		return st, errors.New("extract: limits must be positive")
	}
	buf := make([]byte, 32<<10)
	tr := tar.NewReader(r)
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return st, nil
		}
		if err != nil {
			return st, fmt.Errorf("extract: %w", err)
		}
		name := path.Clean(h.Name)
		if !filepath.IsLocal(name) || strings.ContainsAny(h.Name, "\\\x00") {
			return st, fmt.Errorf("extract: unsafe path %q", h.Name)
		}
		switch h.Typeflag {
		case tar.TypeDir:
			continue // parents are created when a file needs them
		case tar.TypeReg:
		default:
			return st, fmt.Errorf("extract: %q is not a regular file", h.Name)
		}
		if st.Files++; st.Files > lim.MaxFiles {
			return st, fmt.Errorf("extract: more than %d files", lim.MaxFiles)
		}
		if h.Size > lim.MaxFileBytes || st.Bytes+h.Size > lim.MaxTotalBytes {
			return st, fmt.Errorf("extract: %q goes over the size limit", h.Name)
		}
		if err := extractFile(root, name, tr, buf); err != nil {
			return st, err
		}
		st.Bytes += h.Size
	}
}

func extractFile(root *os.Root, name string, r io.Reader, buf []byte) error {
	if dir := path.Dir(name); dir != "." {
		if err := root.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("extract: %w", err)
		}
	}
	f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("extract: %w", err)
	}
	// Hide ReadFrom so that the copy keeps the fixed 32 KiB buffer.
	if _, err := io.CopyBuffer(struct{ io.Writer }{f}, r, buf); err != nil {
		f.Close()
		return fmt.Errorf("extract %q: %w", name, err)
	}
	return f.Close()
}
