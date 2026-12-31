// Package execfs is the Module that moves files through a command channel.
//
// An Adapter uses it when its cloud has no file endpoint.
//
// Its Interface is Put and Get. Its Implementation splits a file into parts
// that fit the argument limit of Linux, uploads several parts at once, checks
// size and digest of each part and of the whole, and renames atomically. No
// step appends in place, so a repeated call can't duplicate a byte.
package execfs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

const (
	// PutChunk is the raw size of one uploaded part: 96 KiB as base64.
	PutChunk = 72 << 10
	// GetChunk is the raw size of one downloaded part: 256 KiB as base64.
	GetChunk = 192 << 10

	maxTries = 5
)

// ExecFunc runs one command in the sandbox.
type ExecFunc func(ctx context.Context, cmd provider.Command) (provider.ExecResult, error)

// FS moves files for one sandbox.
type FS struct {
	Exec     ExecFunc
	NewID    func() string // fresh call ID for each logical call
	Parallel int           // uploads at once, 1 to 8
}

const helpers = `set -u
LC_ALL=C; export LC_ALL
sum() { if command -v sha256sum >/dev/null 2>&1; then sha256sum; else shasum -a 256; fi; }
same() { [ -f "$1" ] && [ ! -L "$1" ] && [ "$(wc -c < "$1" | tr -d ' ')" = "$2" ] && s=$(sum < "$1") && [ "${s%% *}" = "$3" ]; }
`

const putPart = helpers + `mkdir -p "$D" || exit 90
if same "$D/$N" "$SIZE" "$SHA"; then printf 'W1\n'; exit 0; fi
if printf YQ== | base64 -d >/dev/null 2>&1; then d=-d; else d=-D; fi
printf %s "$B64" | base64 $d > "$D/$T" || exit 91
same "$D/$T" "$SIZE" "$SHA" || { rm -f "$D/$T"; exit 92; }
mv -f "$D/$T" "$D/$N" && printf 'W1\n'
`

const putJoin = helpers + `if same "$P" "$SIZE" "$SHA"; then rm -rf "$D"; printf 'W1\n'; exit 0; fi
mkdir -p "${P%/*}" && rm -f "$P.tmp" && : > "$P.tmp" && chmod 600 "$P.tmp" || exit 90
i=0
while [ "$i" -lt "$COUNT" ]; do
  cat "$D/$(printf 'part.%08d' "$i")" >> "$P.tmp" || exit 93
  i=$((i+1))
done
same "$P.tmp" "$SIZE" "$SHA" || { rm -f "$P.tmp"; exit 92; }
mv -f "$P.tmp" "$P" && rm -rf "$D" && printf 'W1\n'
`

const getStat = helpers + `[ -f "$P" ] && [ ! -L "$P" ] || exit 94
s=$(sum < "$P")
printf 'G1 %s %s\n' "$(wc -c < "$P" | tr -d ' ')" "${s%% *}"
`

const getPart = helpers + `[ -f "$P" ] && [ ! -L "$P" ] || exit 94
tail -c "+$((OFF+1))" "$P" | head -c "$LEN" | base64 | tr -d '\n'
`

func quote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

func assign(pairs ...string) string {
	var b strings.Builder
	for i := 0; i < len(pairs); i += 2 {
		b.WriteString(pairs[i] + "=" + quote(pairs[i+1]) + "\n")
	}
	return b.String()
}

// Put uploads size bytes of r to path.
func (f FS) Put(ctx context.Context, path string, r io.ReaderAt, size int64) error {
	h := sha256.New()
	if n, err := io.Copy(h, io.NewSectionReader(r, 0, size)); err != nil || n != size {
		return provider.Reject(provider.FaultTerminal, "", "put", "read upload: %d of %d bytes: %v", n, size, err)
	}
	digest := hex.EncodeToString(h.Sum(nil))
	dir := path + ".parts." + digest[:16]
	count := int((size + PutChunk - 1) / PutChunk)
	if err := f.putParts(ctx, dir, r, size, count); err != nil {
		return err
	}
	_, err := f.call(ctx, "put", 90*time.Second, assign("P", path, "D", dir, "COUNT", strconv.Itoa(count), "SIZE", strconv.FormatInt(size, 10), "SHA", digest)+putJoin, "W1\n")
	return err
}

// putParts runs a small worker pool. After a transient failure the part goes back
// to the queue and its worker leaves, unless it is the last, so pressure drops.
func (f FS) putParts(ctx context.Context, dir string, r io.ReaderAt, size int64, count int) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	type part struct{ index, tries int }
	queue := make(chan part, count)
	for i := range count {
		queue <- part{index: i}
	}
	var (
		wg     sync.WaitGroup
		mu     sync.Mutex
		left   = count
		active = min(max(f.Parallel, 1), 8, max(count, 1))
		quiet  time.Time // no worker sends before this, the cloud asked for it
	)
	if count == 0 {
		return nil
	}
	work := func() {
		buf := make([]byte, PutChunk)
		for {
			var p part
			select {
			case <-ctx.Done():
				return
			case next, open := <-queue:
				if !open {
					return
				}
				p = next
			}
			mu.Lock()
			hold := time.Until(quiet)
			mu.Unlock()
			if err := pause(ctx, hold); err != nil {
				cancel(err)
				return
			}
			err := f.putOne(ctx, dir, r, size, p.index, buf)
			if err == nil {
				mu.Lock()
				if left--; left == 0 {
					close(queue)
				}
				mu.Unlock()
				continue
			}
			p.tries++
			if !transient(err) || p.tries >= maxTries {
				cancel(err)
				return
			}
			mu.Lock()
			if until := time.Now().Add(delay(err, p.tries)); until.After(quiet) {
				quiet = until
			}
			leave := active > 1
			if leave {
				active--
			}
			mu.Unlock()
			queue <- p // never blocks: the queue has room for every part
			if leave {
				return
			}
		}
	}
	for range active {
		wg.Go(work)
	}
	wg.Wait()
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return nil
}

func (f FS) putOne(ctx context.Context, dir string, r io.ReaderAt, size int64, index int, buf []byte) error {
	off := int64(index) * PutChunk
	raw := buf[:min(PutChunk, size-off)]
	if n, err := r.ReadAt(raw, off); n != len(raw) {
		return provider.Reject(provider.FaultTerminal, "", "put", "read upload: %v", err)
	}
	sum := sha256.Sum256(raw)
	name, id := fmt.Sprintf("part.%08d", index), f.NewID()
	script := assign("D", dir, "N", name, "T", name+".tmp."+id, "SIZE", strconv.Itoa(len(raw)), "SHA", hex.EncodeToString(sum[:]),
		"B64", base64.StdEncoding.EncodeToString(raw)) + putPart
	_, err := f.once(ctx, "put", id, 60*time.Second, script, "W1\n")
	return err
}

// Get downloads path into w and returns its size. A file above limit is
// refused before the first byte.
func (f FS) Get(ctx context.Context, path string, w io.Writer, limit int64) (int64, error) {
	out, err := f.call(ctx, "get", 60*time.Second, assign("P", path)+getStat, "")
	if err != nil {
		return 0, err
	}
	var size int64
	var digest string
	if n, err := fmt.Sscanf(string(out), "G1 %d %64s\n", &size, &digest); n != 2 || err != nil || size < 0 {
		return 0, &provider.Fault{Kind: provider.FaultTerminal, Op: "get", Err: errors.New("the guest gave a malformed reply")}
	}
	if size > limit {
		return 0, &provider.Fault{Kind: provider.FaultTerminal, Op: "get", Code: "too_large", Err: fmt.Errorf("file has %d bytes, limit is %d", size, limit)}
	}
	h := sha256.New()
	for off := int64(0); off < size; off += GetChunk {
		want := min(GetChunk, size-off)
		out, err := f.call(ctx, "get", 60*time.Second, assign("P", path, "OFF", strconv.FormatInt(off, 10), "LEN", strconv.FormatInt(want, 10))+getPart, "")
		if err != nil {
			return off, err
		}
		raw, err := base64.StdEncoding.DecodeString(string(bytes.TrimSpace(out)))
		if err != nil || int64(len(raw)) != want {
			return off, &provider.Fault{Kind: provider.FaultTerminal, Op: "get", Code: "short_read", Err: fmt.Errorf("got %d bytes at offset %d, want %d", len(raw), off, want)}
		}
		h.Write(raw)
		if _, err := w.Write(raw); err != nil {
			return off, fmt.Errorf("write download: %w", err)
		}
	}
	if hex.EncodeToString(h.Sum(nil)) != digest {
		return size, &provider.Fault{Kind: provider.FaultTerminal, Op: "get", Code: "digest_mismatch", Err: errors.New("the file changed during the download")}
	}
	return size, nil
}

// call repeats a transient failure with a fresh call ID. Every script here is
// safe to run twice.
func (f FS) call(ctx context.Context, op string, limit time.Duration, script, want string) ([]byte, error) {
	for try := 1; ; try++ {
		out, err := f.once(ctx, op, f.NewID(), limit, script, want)
		if err == nil || !transient(err) || try >= maxTries {
			return out, err
		}
		if err := pause(ctx, delay(err, try)); err != nil {
			return nil, err
		}
	}
}

func (f FS) once(ctx context.Context, op, id string, limit time.Duration, script, want string) ([]byte, error) {
	res, err := f.Exec(ctx, provider.Command{CallID: id, Script: script, Timeout: limit})
	if err != nil {
		return nil, err
	}
	if !res.Completed || res.Exit != 0 || want != "" && string(res.Stdout) != want {
		return nil, &provider.Fault{Kind: provider.FaultTerminal, Op: op, Code: fmt.Sprintf("execfs_exit_%d", res.Exit), Err: errors.New("file step failed in the sandbox")}
	}
	return res.Stdout, nil
}

func transient(err error) bool {
	switch provider.AsFault(err).Kind {
	case provider.FaultRetryable, provider.FaultCapacity, provider.FaultRateLimited:
		return true
	}
	return false
}

// delay is the wait before another try. The deadline of the cloud is its floor.
func delay(err error, tries int) time.Duration {
	return max(provider.AsFault(err).Wait(time.Now()), time.Duration(tries)*300*time.Millisecond)
}

func pause(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	if end, ok := ctx.Deadline(); ok && time.Until(end) < d {
		return context.DeadlineExceeded // the wait alone would use up the time
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}
