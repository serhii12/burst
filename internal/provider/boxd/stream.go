package boxd

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/serhii12/burst/internal/provider"
)

const (
	pieceMax    = 1 << 20 // data bytes in one message of an upload
	maxFrames   = 1 << 16
	maxDropped  = 64 << 20 // stderr that nobody will see
	unreachable = "agent_unreachable"
)

// reach finds a machine for a command or a file. A collect comes here without a Preflight, so
// the question about variables is asked now when nobody has asked it yet.
func (a *Adapter) reach(ctx context.Context, e errand, ref string) (lane, string, error) {
	l, id, err := a.find(ctx, e, ref)
	if err == nil && !a.noVars.Load() {
		err = a.checkVars(ctx, e)
	}
	if err != nil {
		return lane{}, "", unsent(err)
	}
	return l, id, nil
}

// Exec implements provider.Provider. Only a command that surely never started is sent again.
func (a *Adapter) Exec(ctx context.Context, ref provider.Ref, cmd provider.Command) (provider.ExecResult, error) {
	var none provider.ExecResult
	e := errand{op: "exec", notAfter: ref.NotAfter}
	if err := provider.CheckCommand(cmd, provider.MaxCommandBytes); err != nil {
		return none, provider.Reject(provider.FaultTerminal, name, e.op, "%w", err)
	}
	if !utf8.ValidString(cmd.Script) {
		return none, provider.Reject(provider.FaultTerminal, name, e.op, "the script is not UTF-8")
	}
	l, id, err := a.reach(ctx, e, ref.ID)
	if err != nil {
		return none, err
	}
	limited, cancel := context.WithTimeout(ctx, cmd.Timeout)
	defer cancel()
	waits := []time.Duration{time.Second, 3 * time.Second}
	for try := 0; ; try++ {
		res, unstarted, f := a.run(limited, call{errand: e, method: execute, lane: l, message: encodeCommand(id, cmd.Script)})
		switch {
		case f == nil:
			return res, nil
		case f.Kind == provider.FaultCanceled && limited.Err() != nil && ctx.Err() == nil:
			f.Kind, f.Code, f.Err = provider.FaultRetryable, "timed_out", limited.Err()
			return none, f
		case !unstarted || try == len(waits):
			return none, f
		}
		if end, ok := limited.Deadline(); ok && time.Until(end) <= waits[try] {
			return none, f
		}
		if err := sleep(limited, waits[try]); err != nil {
			f.Kind, f.Code, f.Err = provider.FaultCanceled, "", err // and it never started
			return none, f
		}
	}
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// run sends a command once and reads its output. It has completed only after exactly one
// message about its exit and a good end. unstarted is true only for the refusal that proves it.
func (a *Adapter) run(ctx context.Context, c call) (res provider.ExecResult, unstarted bool, f *provider.Fault) {
	var none provider.ExecResult
	r, err := a.open(ctx, c, false)
	if err != nil {
		return none, false, provider.AsFault(err)
	}
	defer r.http.Body.Close()
	exited, dropped := false, 0
	for {
		message, err := r.next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return none, false, c.broken(ctx, err)
		}
		out, err := decodeOutput(message)
		if err != nil {
			return none, false, c.broken(ctx, err)
		}
		over := false
		switch end := len(message) == 0 || out.hasExit; {
		case exited:
			return none, false, c.broken(ctx, replyError("goes on after the exit of the command"))
		case end && len(out.data) > 0:
			return none, false, c.broken(ctx, replyError("mixes output with an exit"))
		case end:
			exited, res.Exit = true, int(out.exit)
		case out.stderr:
			res.Stderr = append(res.Stderr, out.data...)
			if extra := len(res.Stderr) - provider.MaxStderr; extra > provider.MaxStderr {
				dropped += extra
				res.Stderr = append(res.Stderr[:0], provider.Tail(res.Stderr)...)
			}
			over = dropped > maxDropped
		default:
			over = len(res.Stdout)+len(out.data) > provider.MaxExecOutput
			if !over {
				res.Stdout = append(res.Stdout, out.data...)
			}
		}
		if over || r.frames > maxFrames {
			return none, false, &provider.Fault{Kind: provider.FaultTerminal, Provider: name, Op: c.op, Status: http.StatusOK, Code: "truncated"}
		}
	}
	if r.end.code != 0 {
		f = c.refused(ctx, r)
		unstarted = r.end.code == statusUnavailable && r.frames == 0 && strings.HasPrefix(r.end.message, "cannot connect to VM agent")
		if unstarted {
			f.Effect, f.Code = provider.EffectRejected, unreachable
		}
		return none, unstarted, f
	}
	if !exited {
		f = c.broken(ctx, replyError("doesn't say how the command ended"))
		f.Code = "no_exit_code"
		return none, false, f
	}
	res.Completed, res.Stderr = true, provider.Tail(res.Stderr)
	return res, false, nil
}

// upload is the body of FsWrite: one message about the file, then its bytes in pieces. It
// reads each byte from the file only when the network wants it.
type upload struct {
	from  io.ReaderAt
	size  int64
	at    int64  // of the next byte in the file
	left  int64  // bytes that the current piece still needs
	head  []byte // to be sent before them
	short atomic.Bool
}

// newUpload also returns the exact length of the whole body.
func newUpload(about []byte, from io.ReaderAt, size int64) (*upload, int64) {
	length := frameHead + int64(len(about)) + size/pieceMax*(frameHead+sizeBytes(pieceMax))
	if rest := size % pieceMax; rest > 0 {
		length += frameHead + sizeBytes(rest)
	}
	return &upload{from: from, size: size, head: frame(about)}, length
}

// Read implements io.Reader.
func (u *upload) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if len(u.head) == 0 && u.left == 0 {
		if u.at == u.size {
			return 0, io.EOF
		}
		u.left = min(pieceMax, u.size-u.at)
		u.head = binary.BigEndian.AppendUint32([]byte{flagData}, uint32(sizeBytes(u.left)))
		u.head = binary.AppendUvarint(appendTag(u.head, 5, kindBytes), uint64(u.left))
	}
	if len(u.head) > 0 {
		n := copy(p, u.head)
		u.head = u.head[n:]
		return n, nil
	}
	n, err := u.from.ReadAt(p[:min(int64(len(p)), u.left)], u.at)
	u.at, u.left = u.at+int64(n), u.left-int64(n)
	if n > 0 {
		return n, nil
	}
	u.short.Store(true)
	if err == nil || errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	return 0, err
}

// Put implements provider.Provider. The cloud writes through a link that is in the way, so the
// reply must name the very file that burst meant.
func (a *Adapter) Put(ctx context.Context, ref provider.Ref, path string, r io.ReaderAt, size int64) error {
	e := errand{op: "put", notAfter: ref.NotAfter}
	if err := provider.JailPath(workDir, path); err != nil {
		return provider.Reject(provider.FaultTerminal, name, e.op, "%w", err)
	}
	if size < 0 || size > 1<<50 {
		return provider.Reject(provider.FaultTerminal, name, e.op, "a file can't have %d bytes", size)
	}
	l, id, err := a.reach(ctx, e, ref.ID)
	if err != nil {
		return err
	}
	c := call{errand: e, method: writeFile, lane: l}
	body, length := newUpload(encodeWriteHead(id, path, size), r, size)
	c.upload, c.size = body, length
	var out writeReply
	rep, err := a.open(ctx, c, true)
	if err == nil {
		defer rep.http.Body.Close()
		out, err = conclude(ctx, c, rep, decodeWritten)
	}
	switch {
	case body.short.Load():
		return &provider.Fault{Kind: provider.FaultTerminal, Provider: name, Op: e.op, Err: errors.New("the file for the upload ended early")}
	case err != nil:
		return err
	case out.written != uint64(size):
		f := e.broken(ctx, replyError("counts other bytes than were sent"))
		f.Code = "short_write"
		return f
	case out.entry == nil || out.entry.kind != plainFile || out.entry.size != uint64(size) || string(out.entry.path) != path:
		return e.broken(ctx, replyError("names another file"))
	}
	return nil
}

// Get implements provider.Provider. The first message names the file, so a link and a file
// over the limit are refused before a byte of them is written.
func (a *Adapter) Get(ctx context.Context, ref provider.Ref, path string, w io.Writer, limit int64) (int64, error) {
	e := errand{op: "get", notAfter: ref.NotAfter}
	if err := provider.JailPath(workDir, path); err != nil {
		return 0, provider.Reject(provider.FaultTerminal, name, e.op, "%w", err)
	}
	if limit < 0 {
		return 0, provider.Reject(provider.FaultTerminal, name, e.op, "the limit is negative")
	}
	l, id, err := a.reach(ctx, e, ref.ID)
	if err != nil {
		return 0, err
	}
	c := call{errand: e, method: readFile, lane: l, message: encodeReadRequest(id, path)}
	r, err := a.open(ctx, c, false)
	if err != nil {
		return 0, err
	}
	defer r.http.Body.Close()
	stop := func(code string) *provider.Fault {
		return &provider.Fault{Kind: provider.FaultTerminal, Provider: name, Op: e.op, Status: http.StatusOK, Code: code}
	}
	var written int64
	var size, total uint64
	ended := false
	for {
		message, err := r.next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return written, c.broken(ctx, err)
		}
		p, err := decodePiece(message)
		switch first := r.frames == 1; {
		case err != nil:
			return written, c.broken(ctx, err)
		case ended:
			return written, c.broken(ctx, replyError("goes on after the end of the file"))
		case first != (p.entry != nil):
			return written, c.broken(ctx, replyError("doesn't name the file once and first"))
		case first && p.entry.kind != plainFile:
			return 0, stop("not_a_file")
		case first && p.entry.size > uint64(limit):
			return 0, stop("too_large")
		case first:
			size = p.entry.size
		}
		if uint64(len(p.data)) > size-uint64(written) {
			return written, c.broken(ctx, replyError("holds more than the file"))
		}
		n, err := w.Write(p.data)
		if written += int64(n); err != nil {
			f := stop("")
			f.Err = err
			return written, f
		}
		ended, total = p.last, p.total
	}
	if r.end.code != 0 {
		return written, c.refused(ctx, r)
	}
	if !ended || total != uint64(written) || total != size {
		f := c.broken(ctx, replyError("holds less than the file"))
		f.Code = "short_read"
		return written, f
	}
	return written, nil
}
