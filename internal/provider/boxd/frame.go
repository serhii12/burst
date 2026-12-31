package boxd

import (
	"encoding/binary"
	"io"
	"maps"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

const (
	frameHead    = 5 // one byte of flags and four of length
	flagData     = 0x00
	flagTrailer  = 0x80
	maxTrailer   = 8 << 10
	maxLines     = 64
	maxStatus    = 16
	statusHeader = "Grpc-Status"
)

// replyState is how far one reply has come. Only a closed one that then ends says anything
// about a machine.
type replyState uint8

const (
	replyOpen replyState = iota
	replyData
	replyClosed
	replyBroken
)

// replyEvent is what the body of a reply shows.
type replyEvent uint8

const (
	seesData replyEvent = iota
	seesTrailer
	seesEnd    // a clean end of the body
	seesDamage // anything else: a cut, a wrong flag, a frame over its limit
)

// after is the whole grammar of a reply. single means that the call has one message at most.
func (s replyState) after(e replyEvent, single bool) replyState {
	switch {
	case s == replyOpen && e == seesData, s == replyData && e == seesData && !single:
		return replyData
	case s == replyOpen && e == seesTrailer, s == replyData && e == seesTrailer:
		return replyClosed
	case s == replyClosed && e == seesEnd:
		return replyClosed
	}
	return replyBroken
}

// replyError says why a reply can't be trusted. It never quotes the reply.
type replyError string

// Error implements error.
func (e replyError) Error() string { return "the reply " + string(e) }

// frame puts a message on the wire.
func frame(message []byte) []byte {
	b := make([]byte, frameHead, frameHead+len(message))
	binary.BigEndian.PutUint32(b[1:], uint32(len(message)))
	return append(b, message...)
}

// steady repeats the first error of a reader. io.ReadFull drops one that comes with the last
// byte it wants, and then a cut could pass for a clean end.
type steady struct {
	from io.Reader
	err  error
}

// Read implements io.Reader.
func (s *steady) Read(p []byte) (int, error) {
	if s.err != nil {
		return 0, s.err
	}
	n, err := s.from.Read(p)
	s.err = err
	return n, err
}

// reply reads the frames of one HTTP 200.
type reply struct {
	state  replyState
	single bool
	most   int64 // bytes of one message
	frames int   // of data
	end    trailer
	http   *http.Response
	body   *steady
	room   []byte // of the last message, used again for the next
}

// openReply checks the headers. Only a refusal may come in them, with nothing behind it.
func openReply(resp *http.Response, single bool, most int64) (*reply, error) {
	r := &reply{single: single, most: most, http: resp, body: &steady{from: resp.Body}}
	kind, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	switch {
	case resp.StatusCode != http.StatusOK:
		return nil, r.damage("is no HTTP 200")
	case err != nil || len(resp.Header.Values("Content-Type")) != 1 || kind != mediaType && kind != "application/grpc-web":
		return nil, r.damage("is no gRPC-Web")
	case resp.Uncompressed || slices.ContainsFunc(resp.Header.Values("Content-Encoding"), func(v string) bool { return v != "" && v != "identity" }):
		return nil, r.damage("is compressed")
	}
	if _, refused := resp.Header[statusHeader]; refused {
		kept := map[string]string{}
		for _, name := range slices.Sorted(maps.Keys(resp.Header)) {
			for _, value := range resp.Header[name] {
				if err := keep(kept, strings.ToLower(name), value); err != nil {
					return nil, r.damage(err.Error())
				}
			}
		}
		if r.end, err = settle(kept); err != nil || r.end.code == 0 {
			return nil, r.damage("has headers with a wrong status")
		}
		r.state = r.state.after(seesTrailer, single)
	}
	return r, nil
}

func (r *reply) damage(why string) error {
	r.state = r.state.after(seesDamage, r.single)
	return replyError(why)
}

// next returns the next message, which is good until the call after it. io.EOF means that the
// reply is complete, and then end holds its status.
func (r *reply) next() ([]byte, error) {
	switch r.state {
	case replyClosed:
		return nil, r.finish()
	case replyBroken:
		return nil, replyError("is broken")
	}
	var head [frameHead]byte
	if _, err := io.ReadFull(r.body, head[:]); err != nil {
		return nil, r.damage("ends without a trailer")
	}
	size, event, most := int64(binary.BigEndian.Uint32(head[1:])), seesData, r.most
	switch head[0] {
	case flagData:
	case flagTrailer:
		event, most = seesTrailer, maxTrailer
	default:
		return nil, r.damage("has a frame with unknown flags")
	}
	if size > most {
		return nil, r.damage("has a frame that is too large")
	}
	var payload []byte // of a trailer: apart, because the last message may still be in use
	if event == seesData {
		r.room = slices.Grow(r.room[:0], int(size))
		payload = r.room[:size]
	} else {
		payload = make([]byte, size)
	}
	if _, err := io.ReadFull(r.body, payload); err != nil {
		return nil, r.damage("ends inside of a frame")
	}
	if r.state = r.state.after(event, r.single); r.state == replyBroken {
		return nil, replyError("has more than one message")
	}
	if event == seesData {
		r.frames++
		return payload, nil
	}
	end, err := parseTrailer(string(payload))
	if err != nil {
		return nil, r.damage(err.Error())
	}
	r.end = end
	return nil, r.finish()
}

// finish wants the clean end of the body after the trailer.
func (r *reply) finish() error {
	var extra [1]byte
	n, err := io.ReadFull(r.body, extra[:])
	switch {
	case n > 0:
		return r.damage("goes on after its trailer")
	case err != io.EOF: // errors.Is would also take a cut that is joined with an EOF
		return r.damage("breaks off after its trailer")
	case len(r.http.Trailer) > 0:
		return r.damage("has a second trailer")
	case r.single && (r.end.code == 0) != (r.frames == 1):
		return r.damage("has a status that contradicts its message")
	}
	r.state = r.state.after(seesEnd, r.single)
	return io.EOF
}

// only returns the one message of a reply with status 0, or nil and a good end with another
// status.
func (r *reply) only() ([]byte, error) {
	message, err := r.next()
	if err == io.EOF {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if _, err := r.next(); err != io.EOF {
		return nil, err
	}
	return message, nil
}

// trailer is how the cloud says that a call ended.
type trailer struct {
	code    int
	message string // only compared with fixed texts, never shown
	reason  string
	wait    string
}

const (
	keyStatus  = "grpc-status"
	keyMessage = "grpc-message"
	keyReason  = "x-boxd-error-reason"
	keyWait    = "retry-after"
)

// keep notes the four fields that matter, each at most once.
func keep(kept map[string]string, name, value string) error {
	switch name {
	case keyStatus, keyMessage, keyReason, keyWait:
	default:
		return nil
	}
	if _, twice := kept[name]; twice {
		return replyError("has one trailer field twice")
	}
	kept[name] = value
	return nil
}

func settle(kept map[string]string) (trailer, error) {
	raw := kept[keyStatus]
	code, err := strconv.Atoi(raw)
	if err != nil || code < 0 || code > maxStatus || strconv.Itoa(code) != raw {
		return trailer{}, replyError("has a trailer without a clear status")
	}
	message, err := url.PathUnescape(kept[keyMessage]) // a plus stays a plus
	if err != nil {
		message = ""
	}
	return trailer{code: code, message: message, reason: kept[keyReason], wait: kept[keyWait]}, nil
}

func parseTrailer(text string) (trailer, error) {
	bad := replyError("has a broken trailer")
	lines := strings.Split(strings.TrimSuffix(text, "\r\n"), "\r\n")
	if len(lines) > maxLines {
		return trailer{}, bad
	}
	kept := map[string]string{}
	for _, line := range lines {
		name, value, found := strings.Cut(line, ":")
		if !found || !token(name) || strings.ContainsFunc(value, func(c rune) bool { return c < ' ' || c > '~' }) {
			return trailer{}, bad
		}
		if err := keep(kept, strings.ToLower(name), strings.TrimPrefix(value, " ")); err != nil {
			return trailer{}, err
		}
	}
	return settle(kept)
}

// token reports whether s can be the name of an HTTP header.
func token(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(c rune) bool {
		return (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && !strings.ContainsRune("!#$%&'*+-.^_`|~", c)
	})
}
