package e2b

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
)

const (
	frameMax   = 1 << 20  // of one message, more than envd puts into one
	trailerMax = 64 << 10 // of the last frame
	streamMax  = 16 << 20 // of the whole reply
	maxFrames  = 65536    // with the ones that only keep the connection open

	headSize    = 5 // one byte of flags and the length
	flagMessage = 0x00
	flagTrailer = 0x02

	codeUnknown     = "unknown_connect_error" // for each code that the protocol doesn't have
	codeTimedOut    = "timed_out"
	codeUnavailable = "unavailable" // a word of the protocol, sent when the guest is out of reach
)

// execStage is how far the reply to one command has come.
type execStage uint8

const (
	stOpen     execStage = iota // nothing has started
	stRunning                   // the process has a number
	stEnded                     // it has ended, the trailer is missing
	stSealed                    // the trailer says that all is well, the end of the reply is missing
	stDone                      // the only stage with an exit code
	stFailed                    // the trailer has an error
	stOverflow                  // more output than a command may have
	stBroken                    // the reply broke off
	stBad                       // the reply breaks the protocol
)

// terminal is false for a number that is no stage, so that after can turn it into stBad.
func (s execStage) terminal() bool { return s >= stDone && s <= stBad }

// execEvent is what one frame, or the end of the reply, says.
type execEvent uint8

const (
	evStart execEvent = iota
	evData
	evKeepalive
	evEnd
	evTrailerOK
	evTrailerErr
	evOverflow
	evEOF
	evIOErr
	evMalformed
)

type execKey struct {
	stage execStage
	event execEvent
}

// after is the whole protocol. Only start, end, a good trailer and a clean end of the reply,
// in this order, lead to stDone. A pair that isn't here breaks the protocol.
func (s execStage) after(ev execEvent) execStage {
	if s.terminal() {
		return s
	}
	switch (execKey{s, ev}) {
	case execKey{stOpen, evStart},
		execKey{stRunning, evData},
		execKey{stRunning, evKeepalive}:
		return stRunning
	case execKey{stOpen, evKeepalive}:
		return stOpen
	case execKey{stRunning, evEnd},
		execKey{stEnded, evKeepalive}:
		return stEnded
	case execKey{stEnded, evTrailerOK}:
		return stSealed
	case execKey{stSealed, evEOF}:
		return stDone

	case execKey{stOpen, evTrailerErr},
		execKey{stRunning, evTrailerErr},
		execKey{stEnded, evTrailerErr}:
		return stFailed
	case execKey{stRunning, evOverflow}:
		return stOverflow
	case execKey{stOpen, evEOF},
		execKey{stRunning, evEOF},
		execKey{stEnded, evEOF},
		execKey{stOpen, evIOErr},
		execKey{stRunning, evIOErr},
		execKey{stEnded, evIOErr},
		execKey{stSealed, evIOErr}:
		return stBroken
	default:
		return stBad
	}
}

// execMachine is one reply with all that it has said so far.
type execMachine struct {
	stage  execStage
	stdout []byte
	stderr []byte // the tail alone
	exited bool   // false for a process that a signal ended
	code   int32
	failed string // the code in the trailer, one of knownCode
	early  bool   // the trailer came before any process
}

// readExecStream reads the reply to one command. size is its declared length, or -1.
func readExecStream(r io.Reader, size int64) (provider.ExecResult, error) {
	in, m := frames{r: r, size: size}, execMachine{}
	for !m.stage.terminal() {
		flags, payload, ev := in.next()
		if payload != nil {
			ev = m.read(flags, payload)
		}
		if ev == evTrailerErr && m.stage == stOpen { // it may prove that nothing ran
			ev = in.last(ev)
		}
		m.stage = m.stage.after(ev)
	}
	return m.verdict()
}

// frames cuts a reply into its frames and counts what it has cost.
type frames struct {
	r     io.Reader
	size  int64
	total int64
	count int
}

// next returns the payload of a frame, or nil and what came instead of one. It judges the
// head before it makes room for the rest.
func (f *frames) next() (flags byte, payload []byte, ev execEvent) {
	var head [headSize]byte
	switch n, err := fill(f.r, head[:]); {
	case n == 0 && errors.Is(err, io.EOF) && (f.size < 0 || f.size == f.total):
		return 0, nil, evEOF
	case err != nil:
		return 0, nil, evIOErr
	}
	flags = head[0]
	n := int64(binary.BigEndian.Uint32(head[1:]))
	limit := int64(frameMax)
	if flags == flagTrailer {
		limit = trailerMax
	}
	f.count++
	f.total += headSize + n
	if flags != flagMessage && flags != flagTrailer || n == 0 || n > limit || f.count > maxFrames || f.total > streamMax {
		return 0, nil, evMalformed
	}
	payload = make([]byte, n)
	if _, err := fill(f.r, payload); err != nil {
		return 0, nil, evIOErr
	}
	return flags, payload, 0
}

// last returns ev, the event of the frame before, when the reply ends cleanly right after it.
// Else it returns what broke the end.
func (f *frames) last(ev execEvent) execEvent {
	switch _, payload, rest := f.next(); {
	case payload != nil:
		return evMalformed
	case rest != evEOF:
		return rest
	}
	return ev
}

// fill is io.ReadFull that also reports an error next to the last bytes. Such a connection
// is broken, however good the bytes look.
func fill(r io.Reader, buf []byte) (n int, err error) {
	for n < len(buf) && err == nil {
		var got int
		got, err = r.Read(buf[n:])
		n += got
	}
	if n == len(buf) && errors.Is(err, io.EOF) {
		err = nil // the next read finds the end again
	}
	return n, err
}

// decode reads one JSON object that has no field but the ones of into.
func decode[T any](raw []byte, into *T) bool {
	if !bytes.HasPrefix(bytes.TrimLeft(raw, " \t\r\n"), []byte("{")) {
		return false
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	return dec.Decode(into) == nil
}

// sent tells a field that is there, also as null, from one that is missing.
func sent(raw json.RawMessage) bool { return len(raw) > 0 }

func null(raw json.RawMessage) bool { return string(raw) == "null" }

// read takes one frame and says what it was.
func (m *execMachine) read(flags byte, payload []byte) execEvent {
	if !utf8.Valid(payload) || httpx.Unambiguous(payload) != nil {
		return evMalformed
	}
	if flags == flagTrailer {
		return m.trailer(payload)
	}
	var msg struct {
		Event json.RawMessage `json:"event"`
	}
	var ev struct {
		Start     json.RawMessage `json:"start"`
		Data      json.RawMessage `json:"data"`
		End       json.RawMessage `json:"end"`
		Keepalive json.RawMessage `json:"keepalive"`
	}
	if !decode(payload, &msg) || !decode(msg.Event, &ev) {
		return evMalformed
	}
	cases := slices.DeleteFunc([]json.RawMessage{ev.Start, ev.Data, ev.End, ev.Keepalive}, func(raw json.RawMessage) bool { return !sent(raw) })
	switch {
	case len(cases) != 1:
		return evMalformed
	case sent(ev.Start):
		var start struct {
			PID *uint32 `json:"pid"`
		}
		if !decode(ev.Start, &start) || start.PID == nil || *start.PID == 0 {
			return evMalformed
		}
		return evStart
	case sent(ev.Data):
		return m.data(ev.Data)
	case sent(ev.End):
		return m.end(ev.End)
	}
	if !decode(ev.Keepalive, &struct{}{}) {
		return evMalformed
	}
	return evKeepalive
}

// data takes one piece of output. A terminal has a field of its own, which no command of
// burst can fill.
func (m *execMachine) data(raw json.RawMessage) execEvent {
	var d struct {
		Stdout json.RawMessage `json:"stdout"`
		Stderr json.RawMessage `json:"stderr"`
	}
	if !decode(raw, &d) || sent(d.Stdout) == sent(d.Stderr) {
		return evMalformed
	}
	var text *string
	if err := json.Unmarshal(slices.Concat(d.Stdout, d.Stderr), &text); err != nil || text == nil || strings.ContainsAny(*text, "\r\n") { // the decoder would skip a line break
		return evMalformed
	}
	b, err := base64.StdEncoding.Strict().DecodeString(*text)
	switch {
	case err != nil:
		return evMalformed
	case sent(d.Stderr):
		m.stderr = append(m.stderr[:0], provider.Tail(slices.Concat(m.stderr, provider.Tail(b)))...)
	case len(m.stdout)+len(b) > provider.MaxExecOutput:
		return evOverflow
	default:
		m.stdout = append(m.stdout, b...)
	}
	return evData
}

// end takes the exit code. The protocol leaves out a zero and a false, so a missing field has
// a meaning, and null has none. envd also names a plain exit code above zero as an error.
func (m *execMachine) end(raw json.RawMessage) execEvent {
	var e struct {
		ExitCode json.RawMessage `json:"exitCode"`
		Exited   json.RawMessage `json:"exited"`
		Status   *string         `json:"status"`
		Error    *string         `json:"error"`
	}
	if !decode(raw, &e) || null(e.ExitCode) || null(e.Exited) {
		return evMalformed
	}
	if sent(e.ExitCode) && json.Unmarshal(e.ExitCode, &m.code) != nil || sent(e.Exited) && json.Unmarshal(e.Exited, &m.exited) != nil {
		return evMalformed
	}
	if m.exited && (m.code < 0 || m.code > 255 || m.code == 0 && e.Error != nil && *e.Error != "") {
		return evMalformed
	}
	return evEnd
}

// trailer takes the last frame. The text of an error can quote anything, and so can a code
// that the protocol doesn't have. Only a known code is kept.
func (m *execMachine) trailer(payload []byte) execEvent {
	var t struct {
		Error    json.RawMessage `json:"error"`
		Metadata json.RawMessage `json:"metadata"`
	}
	if !decode(payload, &t) {
		return evMalformed
	}
	if !sent(t.Error) {
		return evTrailerOK
	}
	var e struct {
		Code    *string         `json:"code"`
		Message *string         `json:"message"`
		Details json.RawMessage `json:"details"`
	}
	if !decode(t.Error, &e) || e.Code == nil || *e.Code == "" {
		return evMalformed
	}
	m.failed, m.early = knownCode(*e.Code), m.stage == stOpen
	return evTrailerErr
}

// knownCode returns a code of the Connect protocol as it is, and one fixed word for the rest.
func knownCode(code string) string {
	switch code {
	case "canceled", "unknown", "invalid_argument", "deadline_exceeded", "not_found", "already_exists", "permission_denied", "resource_exhausted",
		"failed_precondition", "aborted", "out_of_range", "unimplemented", "internal", codeUnavailable, "data_loss", "unauthenticated":
		return code
	}
	return codeUnknown
}

// verdict turns the last stage into the result of the command. The cloud did answer, so its
// status stays in each fault, and none of them counts as an outage.
func (m *execMachine) verdict() (provider.ExecResult, error) {
	f := &provider.Fault{Kind: provider.FaultRetryable, Effect: provider.EffectUncertain, Provider: name, Op: "exec", Status: http.StatusOK}
	switch m.stage {
	case stDone:
		if m.exited {
			return provider.ExecResult{Completed: true, Exit: int(m.code), Stdout: m.stdout, Stderr: m.stderr}, nil
		}
		f.Code = "signaled"
	case stFailed:
		m.refused(f)
	case stOverflow:
		f.Kind, f.Code = provider.FaultTerminal, "truncated"
	case stBroken:
		f.Code = "stream_cut"
	default:
		f.Kind, f.Code = provider.FaultTerminal, "bad_stream"
	}
	return provider.ExecResult{}, f
}

// refused reads the code of a trailer. Before any process, some codes prove that none ran.
func (m *execMachine) refused(f *provider.Fault) {
	f.Code = m.failed
	switch {
	case m.failed == "deadline_exceeded":
		f.Code = codeTimedOut
	case m.failed == "resource_exhausted":
		f.Kind = provider.FaultRateLimited
		if m.early {
			f.Effect = provider.EffectRejected
		}
	case m.early && (m.failed == "unauthenticated" || m.failed == "permission_denied"):
		f.Effect, f.Code = provider.EffectRejected, "access_refused"
	case m.early && m.failed == "invalid_argument":
		f.Kind, f.Effect = provider.FaultTerminal, provider.EffectRejected
	}
}

// startFrame is the request for one command. It brings no variable and no input along.
func startFrame(script string) ([]byte, error) {
	type process struct {
		Cmd  string   `json:"cmd"`
		Args []string `json:"args"`
	}
	payload, err := json.Marshal(struct {
		Process process `json:"process"`
		Stdin   bool    `json:"stdin"`
	}{process{"/bin/sh", []string{"-c", script}}, false})
	if err != nil {
		return nil, err
	}
	return encodeFrame(flagMessage, payload), nil
}

func encodeFrame(flags byte, payload []byte) []byte {
	head := make([]byte, headSize, headSize+len(payload))
	head[0] = flags
	binary.BigEndian.PutUint32(head[1:], uint32(len(payload)))
	return append(head, payload...)
}
