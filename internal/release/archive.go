package release

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/serhii12/burst/internal/fsx"
)

// The limits of the release format. install.sh and package.sh hold the same ones.
const (
	maxSums     = 4 << 10
	maxArchive  = 32 << 20
	maxBinary   = 64 << 20
	maxDocument = 1 << 20
	maxExpanded = 67 << 20
)

// targets lists the platforms of a release in the order of SHA256SUMS.
func targets() []string {
	return []string{"darwin_amd64", "darwin_arm64", "linux_amd64", "linux_arm64"}
}

func assetName(tag, target string) string { return "burst_" + tag + "_" + target + ".tar.gz" }

func digest(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// digestOf returns the digest of asset. It wants the exact 4 rows, so that a damaged or a foreign
// file can't pass because one row happens to fit.
func digestOf(sums []byte, tag, asset string) (string, error) {
	rest, want := string(sums), ""
	for _, target := range targets() {
		name := assetName(tag, target)
		row, tail, ended := strings.Cut(rest, "\n")
		sum, found := strings.CutSuffix(row, "  "+name)
		if !ended || !found || len(sum) != 2*sha256.Size || strings.Trim(sum, "0123456789abcdef") != "" {
			return "", fmt.Errorf("%w: SHA256SUMS has no valid row for %s", ErrChecksum, name)
		}
		if name == asset {
			want = sum
		}
		rest = tail
	}
	if rest != "" || want == "" {
		return "", fmt.Errorf("%w: SHA256SUMS has other rows than the 4 of this release", ErrChecksum)
	}
	return want, nil
}

// unpack returns the binary of an archive once all of it was read: each member, the padding,
// the checksum of gzip, and the end of the file.
func unpack(ctx context.Context, raw []byte) ([]byte, error) {
	binary, err := members(ctx, raw)
	if err == nil {
		return binary, nil
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return nil, fmt.Errorf("%w: %w", ErrArchive, err)
}

func members(ctx context.Context, raw []byte) ([]byte, error) {
	in := bytes.NewReader(raw) // gzip reads no byte too many from a ByteReader
	zr, err := gzip.NewReader(in)
	if err != nil {
		return nil, err
	}
	zr.Multistream(false)
	stream := &meter{r: fsx.Stoppable(ctx, zr), left: maxExpanded}
	tr := tar.NewReader(stream)
	binary, err := member(tr, "burst", 1, maxBinary)
	if err != nil {
		return nil, err
	}
	for _, name := range []string{"LICENSE", "README.md"} {
		if _, err := member(tr, name, 0, maxDocument); err != nil {
			return nil, err
		}
	}
	if _, err := tr.Next(); !errors.Is(err, io.EOF) {
		return nil, errors.New("something follows README.md")
	}
	padding, err := io.ReadAll(stream)
	if err != nil {
		return nil, err
	}
	if len(bytes.Trim(padding, "\x00")) != 0 {
		return nil, errors.New("something follows the end of the tar")
	}
	if err := zr.Close(); err != nil {
		return nil, err
	}
	if in.Len() != 0 {
		return nil, errors.New("something follows the end of the gzip")
	}
	return binary, nil
}

// member reads the next file, which must be a plain one with this name. Its mode, its owner and
// its times mean nothing here.
func member(tr *tar.Reader, name string, least, most int64) ([]byte, error) {
	h, err := tr.Next()
	switch {
	case err != nil:
		return nil, fmt.Errorf("%s: %w", name, err)
	case h.Name != name:
		return nil, fmt.Errorf("want %s next", name)
	case h.Typeflag != tar.TypeReg || h.Format != tar.FormatUSTAR || h.Linkname != "" || len(h.PAXRecords) != 0:
		return nil, fmt.Errorf("%s is not a plain USTAR file", name)
	case h.Size < least || h.Size > most:
		return nil, fmt.Errorf("%s has %d bytes, want %d to %d", name, h.Size, least, most)
	}
	raw, err := io.ReadAll(tr)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	if int64(len(raw)) != h.Size {
		return nil, fmt.Errorf("%s ends early", name)
	}
	return raw, nil
}

// meter fails when more comes out of an archive than any release holds.
type meter struct {
	r    io.Reader
	left int64
}

// Read implements io.Reader.
func (m *meter) Read(p []byte) (int, error) {
	n, err := m.r.Read(p)
	if m.left -= int64(n); m.left < 0 {
		return 0, fmt.Errorf("it unpacks to more than %d bytes", maxExpanded)
	}
	return n, err
}
