package boxd

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
)

// framed is a frame made without the code under test.
func framed(flag byte, payload string) string {
	return string([]byte{flag}) + string(binary.BigEndian.AppendUint32(nil, uint32(len(payload)))) + payload
}

const goodEnd = "grpc-status:0\r\n"

func httpReply(body io.Reader, header http.Header) *http.Response {
	h := http.Header{"Content-Type": {"application/grpc-web+proto"}}
	for k, v := range header {
		h[k] = v
	}
	return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(body)}
}

func TestReplyReducer(t *testing.T) {
	events := []replyEvent{seesData, seesTrailer, seesEnd, seesDamage}
	for state, want := range map[replyState]struct{ stream, single [4]replyState }{
		replyOpen:   {[4]replyState{replyData, replyClosed, replyBroken, replyBroken}, [4]replyState{replyData, replyClosed, replyBroken, replyBroken}},
		replyData:   {[4]replyState{replyData, replyClosed, replyBroken, replyBroken}, [4]replyState{replyBroken, replyClosed, replyBroken, replyBroken}},
		replyClosed: {[4]replyState{replyBroken, replyBroken, replyClosed, replyBroken}, [4]replyState{replyBroken, replyBroken, replyClosed, replyBroken}},
		replyBroken: {[4]replyState{replyBroken, replyBroken, replyBroken, replyBroken}, [4]replyState{replyBroken, replyBroken, replyBroken, replyBroken}},
	} {
		for i, e := range events {
			if got := state.after(e, false); got != want.stream[i] {
				t.Errorf("state %d, event %d: %d, want %d", state, e, got, want.stream[i])
			}
			if got := state.after(e, true); got != want.single[i] {
				t.Errorf("state %d, event %d of a single message: %d, want %d", state, e, got, want.single[i])
			}
		}
	}
}

// drain reads a whole stream.
func drain(resp *http.Response, most int64) (messages []string, code int, err error) {
	r, err := openReply(resp, false, most)
	if err != nil {
		return nil, 0, err
	}
	for {
		m, err := r.next()
		if errors.Is(err, io.EOF) {
			return messages, r.end.code, nil
		}
		if err != nil {
			return messages, 0, err
		}
		messages = append(messages, string(m))
	}
}

// one reads the reply to a call with a single message.
func one(resp *http.Response, most int64) (message string, code int, err error) {
	r, err := openReply(resp, true, most)
	if err != nil {
		return "", 0, err
	}
	m, err := r.only()
	return string(m), r.end.code, err
}

func TestReplyFraming(t *testing.T) {
	end, hi := framed(0x80, goodEnd), framed(0, "hi")
	for name, tt := range map[string]struct {
		body   string
		header http.Header
		single bool // the reply to a call with one message is good
		stream bool // the reply to a stream is good
		code   int
	}{
		"one message":                 {body: hi + end, single: true, stream: true},
		"an empty message":            {body: framed(0, "") + end, single: true, stream: true},
		"two messages":                {body: hi + hi + end, stream: true},
		"no message":                  {body: end, stream: true},
		"a refusal":                   {body: framed(0x80, "grpc-status:5\r\n"), single: true, stream: true, code: 5},
		"a refusal after a message":   {body: hi + framed(0x80, "grpc-status:5\r\n"), stream: true, code: 5},
		"a refusal in the headers":    {header: http.Header{"Grpc-Status": {"5"}}, single: true, stream: true, code: 5},
		"with parameters":             {body: hi + end, header: http.Header{"Content-Type": {"application/grpc-web; charset=x"}}, single: true, stream: true},
		"identity":                    {body: hi + end, header: http.Header{"Content-Encoding": {"identity"}}, single: true, stream: true},
		"nothing":                     {},
		"no trailer":                  {body: hi},
		"an empty trailer":            {body: hi + framed(0x80, "")},
		"two trailers":                {body: hi + end + end},
		"a message after the trailer": {body: hi + end + hi},
		"a byte after the trailer":    {body: hi + end + "\x00"},
		"a compressed message":        {body: framed(1, "hi") + end},
		"a compressed trailer":        {body: hi + framed(0x81, goodEnd)},
		"an unknown flag":             {body: framed(0x40, "hi") + end},
		"a frame of 4 GiB":            {body: "\x00\xff\xff\xff\xff" + "hi"},
		"a trailer of 4 GiB":          {body: hi + "\x80\xff\xff\xff\xff" + goodEnd},
		"a trailer above its limit":   {body: hi + framed(0x80, goodEnd+"x:"+strings.Repeat("y", maxTrailer))},
		"a message above its limit":   {body: framed(0, strings.Repeat("x", 101)) + end},
		"good status in the headers":  {header: http.Header{"Grpc-Status": {"0"}}},
		"headers and a body":          {body: "x", header: http.Header{"Grpc-Status": {"5"}}},
		"headers and a full body":     {body: hi + end, header: http.Header{"Grpc-Status": {"5"}}},
		"headers with status 0 too":   {body: hi + end, header: http.Header{"Grpc-Status": {"0"}}},
		"two statuses in the headers": {header: http.Header{"Grpc-Status": {"5", "5"}}},
		"two reasons in the headers":  {header: http.Header{"Grpc-Status": {"5"}, "X-Boxd-Error-Reason": {"a", "b"}}},
		"a joined status":             {header: http.Header{"Grpc-Status": {"5, 5"}}},
		"another type":                {body: hi + end, header: http.Header{"Content-Type": {"text/html"}}},
		"base64":                      {body: hi + end, header: http.Header{"Content-Type": {"application/grpc-web-text+proto"}}},
		"plain gRPC":                  {body: hi + end, header: http.Header{"Content-Type": {"application/grpc"}}},
		"two types":                   {body: hi + end, header: http.Header{"Content-Type": {"application/grpc-web+proto", "text/html"}}},
		"no type":                     {body: hi + end, header: http.Header{"Content-Type": nil}},
		"gzip":                        {body: hi + end, header: http.Header{"Content-Encoding": {"gzip"}}},
	} {
		if m, code, err := one(httpReply(strings.NewReader(tt.body), tt.header), 100); (err == nil) != tt.single || err == nil && (code != tt.code || code == 0 && m == "" && !strings.HasPrefix(tt.body, framed(0, ""))) {
			t.Errorf("%s, single: %q, status %d, %v", name, m, code, err)
		}
		messages, code, err := drain(httpReply(iotest.OneByteReader(strings.NewReader(tt.body)), tt.header), 100)
		if (err == nil) != tt.stream || err == nil && code != tt.code {
			t.Errorf("%s, stream: %q, status %d, %v", name, messages, code, err)
		}
		if _, known := errors.AsType[replyError](err); err != nil && !known {
			t.Errorf("%s: %v", name, err)
		}
	}
	// An error that also says EOF is no clean end, whether it comes behind the last byte or with it.
	for _, text := range []string{framed(0x80, "grpc-status:5\r\n"), hi + end} {
		cut := errors.Join(io.EOF, io.ErrUnexpectedEOF)
		for name, body := range map[string]io.Reader{"behind": io.MultiReader(strings.NewReader(text), iotest.ErrReader(cut)), "with": &lastWords{text: text, err: cut}} {
			if m, code, err := one(httpReply(body, nil), 100); err == nil {
				t.Errorf("a mixed error %s the last byte: %q, status %d", name, m, code)
			}
		}
	}
	created := httpReply(strings.NewReader(hi+end), nil)
	created.StatusCode = 201
	unzipped := httpReply(strings.NewReader(hi+end), nil)
	unzipped.Uncompressed = true
	second := httpReply(strings.NewReader(hi+end), nil)
	second.Trailer = http.Header{"Grpc-Status": {"5"}}
	for name, resp := range map[string]*http.Response{"HTTP 201": created, "unzipped by the transport": unzipped, "a trailer of HTTP": second} {
		if m, _, err := one(resp, 100); err == nil {
			t.Errorf("%s: %q passed", name, m)
		}
	}
}

// TestACutReplyIsBroken cuts a good reply at every byte, in the three ways a reader can end.
func TestACutReplyIsBroken(t *testing.T) {
	whole := framed(0, "hello") + framed(0x80, goodEnd)
	reset := errors.New("connection reset")
	for at := range len(whole) + 1 {
		for name, body := range map[string]io.Reader{
			"clean":          strings.NewReader(whole[:at]),
			"reset":          io.MultiReader(strings.NewReader(whole[:at]), iotest.ErrReader(reset)),
			"with the bytes": &lastWords{text: whole[:at], err: reset},
			"clean, at once": iotest.DataErrReader(strings.NewReader(whole[:at])),
		} {
			good := at == len(whole) && strings.HasPrefix(name, "clean")
			if m, _, err := one(httpReply(body, nil), 100); (err == nil) != good {
				t.Errorf("cut at %d, %s: %q %v", at, name, m, err)
			}
		}
	}
}

// lastWords gives its error together with its last bytes, and only once.
type lastWords struct {
	text string
	err  error
}

func (l *lastWords) Read(p []byte) (int, error) {
	n := copy(p, l.text)
	if l.text = l.text[n:]; l.text == "" {
		err := l.err
		l.err = io.EOF
		return n, err
	}
	return n, nil
}

func TestTrailerIsStrict(t *testing.T) {
	for text, want := range map[string]trailer{
		"grpc-status:0\r\n":  {},
		"grpc-status: 0\r\n": {},
		"grpc-status:0":      {},
		"Grpc-Status:16\r\n": {code: 16},
		"x-a:b\r\ngrpc-status:14\r\ngrpc-message:a%20b+c%0A\r\nx-boxd-error-reason:busy\r\nretry-after:7\r\n": {code: 14, message: "a b+c\n", reason: "busy", wait: "7"},
		"grpc-status:5\r\ngrpc-message:100%\r\n":           {code: 5}, // its text is broken, its status isn't
		"x-a:b\r\nx-a:c\r\ngrpc-status:1\r\n":              {code: 1},
		"grpc-status:1\r\n" + strings.Repeat("a:\r\n", 63): {code: 1},
	} {
		if got, err := parseTrailer(text); err != nil || got != want {
			t.Errorf("%q: %+v %v", text, got, err)
		}
	}
	for _, text := range []string{
		"", "\r\n", "grpc-message:x\r\n", "grpc-status:\r\n", "grpc-status\r\n", "grpc-status:00\r\n", "grpc-status:05\r\n", "grpc-status:+5\r\n", "grpc-status:-1\r\n", "grpc-status:17\r\n",
		"grpc-status:5 \r\n", "grpc-status:  5\r\n", "grpc-status:0x5\r\n", "grpc-status:5,5\r\n", "grpc-status:5\r\ngrpc-status:5\r\n", "grpc-status:0\r\nGRPC-STATUS:5\r\n",
		"grpc-status:5\n", "grpc-status:0\ngrpc-status:5\r\n", "grpc-status:0\rgrpc-status:5\r\n", "grpc-status:5\r\n\r\n", "\r\ngrpc-status:5\r\n", "grpc-status:5\r\n folded\r\n", "grpc-status:5\r\n\tfolded:1\r\n",
		"grpc-status :5\r\n", " grpc-status:5\r\n", ":5\r\ngrpc-status:5\r\n", "grpc-status:5\r\nx:\x00\r\n", "grpc-status:5\r\nx:\x1b[2J\r\n", "grpc-status:5\r\nx:\x7f\r\n", "grpc-status:5\r\nx:é\r\n",
		"grpc-status:5\r\ngrpc-message:a\r\ngrpc-message:b\r\n", "grpc-status:5\r\nx-boxd-error-reason:a\r\nx-boxd-error-reason:a\r\n", "grpc-status:5\r\nretry-after:1\r\nretry-after:2\r\n",
		"grpc-status:1\r\n" + strings.Repeat("a:\r\n", 64),
	} {
		if got, err := parseTrailer(text); err == nil {
			t.Errorf("%q passed as %+v", text, got)
		}
	}
}

func TestFrame(t *testing.T) {
	for _, n := range []int{0, 1, 255, 70000} {
		m := bytes.Repeat([]byte("x"), n)
		if got := frame(m); string(got) != framed(0, string(m)) {
			t.Errorf("%d bytes: %.20x", n, got)
		}
	}
}

// FuzzReply: a reply passes only when it is, byte for byte, some messages, one trailer with one
// clear status and nothing else.
func FuzzReply(f *testing.F) {
	for _, s := range []string{
		framed(0, "hello") + framed(0x80, goodEnd), framed(0, "") + framed(0, "x") + framed(0x80, goodEnd), framed(0x80, "grpc-status:5\r\ngrpc-message:a%20b\r\n"),
		framed(0, "x"), framed(1, "x") + framed(0x81, goodEnd), framed(0x80, goodEnd) + framed(0x80, goodEnd), framed(0x80, "grpc-status:0\r\ngrpc-status:5"), "\x00\xff\xff\xff\xff",
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		messages, code, err := drain(httpReply(bytes.NewReader(b), nil), 1<<16)
		m, singleCode, singleErr := one(httpReply(iotest.OneByteReader(bytes.NewReader(b)), nil), 1<<16)
		if singleErr == nil && (err != nil || code != singleCode || code == 0 && !slices.Equal(messages, []string{m}) || code != 0 && len(messages) != 0) {
			t.Fatalf("%x: one message %q, status %d, but %q, status %d, %v", b, m, singleCode, messages, code, err)
		}
		if err != nil {
			return
		}
		rest := string(b)
		for _, m := range messages {
			var ok bool
			if rest, ok = strings.CutPrefix(rest, framed(0, m)); !ok {
				t.Fatalf("%x gave %q", b, messages)
			}
		}
		if len(rest) < 5 || rest[0] != 0x80 || framed(0x80, rest[5:]) != rest {
			t.Fatalf("%x ends with %x", b, rest)
		}
		lines, statuses := strings.Split(strings.TrimSuffix(rest[5:], "\r\n"), "\r\n"), 0
		for _, l := range lines {
			if name, value, _ := strings.Cut(l, ":"); strings.EqualFold(name, "grpc-status") {
				if statuses++; strings.TrimPrefix(value, " ") != []string{"0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "16"}[code] {
					t.Fatalf("%q is not status %d", l, code)
				}
			}
		}
		if statuses != 1 {
			t.Fatalf("%q has %d statuses", rest, statuses)
		}
	})
}
