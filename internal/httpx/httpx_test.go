package httpx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func TestMain(m *testing.M) { providertest.Main(m) }

func client(t *testing.T, h http.HandlerFunc) *Client {
	srv := httptest.NewTLSServer(h)
	t.Cleanup(srv.Close)
	return New(Options{
		BaseURL: srv.URL, Transport: srv.Client().Transport, UserAgent: "burst/test",
		Auth: func(h http.Header) { h.Set("Authorization", "Bearer key") },
	})
}

func TestRedirectNeverLeaksCredentials(t *testing.T) {
	var leaked atomic.Bool
	evil := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { leaked.Store(true) }))
	defer evil.Close()
	for _, code := range []int{301, 302, 303, 307, 308} {
		c := client(t, func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, evil.URL, code) })
		_, err := c.JSON(t.Context(), Req{Method: "GET", Path: "/x", Replay: true}, nil, 100)
		if se, ok := errors.AsType[*StatusError](err); !ok || se.Status != code {
			t.Errorf("%d: err = %v", code, err)
		}
	}
	if leaked.Load() {
		t.Fatal("redirect was followed")
	}
}

func TestARefusalKeepsOnlySafeHeaders(t *testing.T) {
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		for _, name := range []string{"Location", "Www-Authenticate", "X-Request-Key", "Set-Cookie"} {
			w.Header()[name] = []string{"one", "two"}
		}
		w.Header()["Retry-After"], w.Header()["Date"] = []string{"5", "two"}, []string{"Thu, 31 Dec 2026 00:00:00 GMT", "two"}
		w.WriteHeader(302)
	})
	for noAuth, want := range map[bool][]string{false: {"Date", "Retry-After"}, true: {"Date", "Location", "Retry-After"}} {
		_, err := c.Stream(t.Context(), Req{Method: "GET", Path: "/x", NoAuth: noAuth})
		se, ok := errors.AsType[*StatusError](err)
		if !ok || !slices.Equal(slices.Sorted(maps.Keys(se.Header)), want) || len(se.Header["Location"]) != 2*len(want[2:]) {
			t.Errorf("no credential %v: %v", noAuth, err)
		}
	}
}

func TestReplyCapAndUserAgent(t *testing.T) {
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("User-Agent") != "burst/test" || r.Header.Get("Authorization") != "Bearer key" {
			w.WriteHeader(400)
			return
		}
		io.WriteString(w, `{"a":"`+strings.Repeat("x", 100)+`"}`)
	})
	var out struct{ A string }
	if _, err := c.JSON(t.Context(), Req{Method: "GET", Path: "/"}, &out, 200); err != nil || len(out.A) != 100 {
		t.Fatalf("%v %d", err, len(out.A))
	}
	_, err := c.JSON(t.Context(), Req{Method: "GET", Path: "/"}, &out, 50)
	if f := provider.AsFault(err); f.Kind != provider.FaultTerminal || !strings.Contains(f.Error(), "larger") {
		t.Fatalf("err = %v", err)
	}
}

func TestRetryRules(t *testing.T) {
	tests := []struct {
		name   string
		replay bool
		status int
		after  string
		calls  int32
	}{
		{"503 replay", true, 503, "", 3},
		{"503 no replay", false, 503, "", 1},
		{"503 long wait", true, 503, "60", 1},
		{"503 long wait with a fraction", true, 503, "60.5", 1},
		{"429 short", true, 429, "0.01", 3},
		{"429 long", true, 429, "30", 1},
		{"429 no header", true, 429, "", 1},
		{"400", true, 400, "", 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var n atomic.Int32
			c := client(t, func(w http.ResponseWriter, r *http.Request) {
				n.Add(1)
				if tt.after != "" {
					w.Header().Set("Retry-After", tt.after)
				}
				w.WriteHeader(tt.status)
			})
			_, err := c.JSON(t.Context(), Req{Method: "POST", Path: "/", JSON: 1, Replay: tt.replay}, nil, 100)
			se, ok := errors.AsType[*StatusError](err)
			if !ok || se.Status != tt.status || n.Load() != tt.calls {
				t.Fatalf("err %v calls %d", err, n.Load())
			}
		})
	}
}

func TestEffectOfTransportErrors(t *testing.T) {
	t.Run("dial refused proves no effect", func(t *testing.T) {
		c := New(Options{BaseURL: "https://127.0.0.1:1"})
		_, err := c.JSON(t.Context(), Req{Method: "POST", Path: "/"}, nil, 10)
		if f := provider.AsFault(err); f.Effect != provider.EffectRejected || f.Kind != provider.FaultRetryable {
			t.Fatalf("%+v", f)
		}
	})
	t.Run("cut reply is uncertain", func(t *testing.T) {
		c := client(t, func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) })
		_, err := c.JSON(t.Context(), Req{Method: "POST", Path: "/"}, nil, 10)
		if f := provider.AsFault(err); f.Effect != provider.EffectUncertain || f.Kind != provider.FaultRetryable {
			t.Fatalf("%+v", f)
		}
	})
	t.Run("refusal after a cut reply stays uncertain", func(t *testing.T) {
		var n atomic.Int32
		c := client(t, func(w http.ResponseWriter, _ *http.Request) {
			if n.Add(1) == 1 {
				panic(http.ErrAbortHandler)
			}
			w.WriteHeader(402)
		})
		_, err := c.JSON(t.Context(), Req{Method: "POST", Path: "/", Replay: true}, nil, 10)
		if se, ok := errors.AsType[*StatusError](err); !ok || !se.PriorUncertain {
			t.Fatalf("%v", err)
		}
	})
	t.Run("cancel", func(t *testing.T) {
		c := client(t, func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		_, err := c.JSON(ctx, Req{Method: "GET", Path: "/", Replay: true}, nil, 10)
		if f := provider.AsFault(err); f.Kind != provider.FaultCanceled {
			t.Fatalf("%+v", f)
		}
	})
}

func TestPresignedURL(t *testing.T) {
	var auth atomic.Value
	signed := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		auth.Store(r.Header.Get("Authorization") + "|" + r.URL.RawQuery)
	}))
	defer signed.Close()
	c := New(Options{BaseURL: "https://api.invalid", Transport: signed.Client().Transport, Auth: func(h http.Header) { h.Set("Authorization", "secret") }})
	resp, err := c.Stream(t.Context(), Req{Method: "PUT", Path: signed.URL + "/f?sig=abc", Body: strings.NewReader("hi"), Size: 2, NoAuth: true})
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if auth.Load() != "|sig=abc" {
		t.Fatalf("presigned host saw %q", auth.Load())
	}
	for _, r := range []Req{{Method: "GET", Path: signed.URL}, {Method: "GET", Path: "http://x/", NoAuth: true}} {
		if _, err := c.Stream(t.Context(), r); err == nil {
			t.Errorf("accepted %+v", r)
		}
	}
	// A failed call must not print the signed URL.
	c = New(Options{BaseURL: "https://api.invalid"})
	_, err = c.Stream(t.Context(), Req{Method: "GET", Path: "https://127.0.0.1:1/f?sig=topsecret", NoAuth: true})
	if err == nil || strings.Contains(err.Error(), "topsecret") {
		t.Fatalf("err = %v", err)
	}
}

func TestQueryAndEmptyDelete(t *testing.T) {
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength != 0 || r.Header.Get("Content-Type") != "" || r.URL.Query().Get("label") != "a:b" {
			w.WriteHeader(400)
		}
	})
	if _, err := c.JSON(t.Context(), Req{Method: "DELETE", Path: "/x", Query: url.Values{"label": {"a:b"}}}, nil, 10); err != nil {
		t.Fatal(err)
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
	tests := []struct {
		header string
		body   []float64
		want   time.Duration
	}{
		{"", nil, 0},
		{"7", []float64{99}, 99 * time.Second}, // the longer wait wins
		{"99", []float64{7}, 99 * time.Second},
		{now.Add(90 * time.Second).Format(http.TimeFormat), nil, 90 * time.Second},
		{now.Add(-time.Hour).Format(http.TimeFormat), nil, 0},
		{"soon", []float64{0, 5}, 5 * time.Second},
		{"-3", []float64{2.5}, 2500 * time.Millisecond},
		{"1e300", nil, 24 * time.Hour},
		{"NaN", []float64{4}, 4 * time.Second},
	}
	for _, tt := range tests {
		h := http.Header{}
		if tt.header != "" {
			h.Set("Retry-After", tt.header)
		}
		if got := ParseRetryAfter(h, now, tt.body...); got != tt.want {
			t.Errorf("%q %v: got %s want %s", tt.header, tt.body, got, tt.want)
		}
	}
}

// TestOneRequestOnTheWire uses the real transport. It resends a GET, or a POST with an
// Idempotency-Key, by itself when a kept connection dies, unless the body is opaque.
func TestOneRequestOnTheWire(t *testing.T) {
	keyed := func(key []string, fill func(*Req)) func(*Req) {
		return func(r *Req) {
			r.Method, r.Header = "POST", http.Header{"idempotency-key": key}
			fill(r)
		}
	}
	kinds := map[string]func(*Req){
		"json": func(r *Req) { r.JSON = 1 },
		"raw":  func(r *Req) { r.Raw = []byte("1") },
		"body": func(r *Req) { r.Body, r.Size = strings.NewReader("1"), 1 },

		"empty raw":  func(r *Req) { r.Raw = []byte{} },
		"empty body": func(r *Req) { r.Body = strings.NewReader("") },
		"no body":    func(*Req) {},
	}
	for kind, fill := range maps.Clone(kinds) {
		kinds[kind] = keyed([]string{"k"}, fill)
		kinds[kind+" and a key without a value"] = keyed(nil, fill)
	}
	for _, method := range []string{"GET", "HEAD", "OPTIONS"} {
		kinds[method] = func(r *Req) { r.Method = method }
	}
	for kind, fill := range kinds {
		want := ""
		if strings.HasPrefix(kind, "json") || strings.HasPrefix(kind, "raw") || strings.HasPrefix(kind, "body") {
			want = "1"
		}
		for _, replay := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/replay=%v", kind, replay), func(t *testing.T) {
				var sent atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/warm" {
						io.WriteString(w, "{}")
						return
					}
					if r.Method != "POST" && (r.ContentLength != 0 || r.TransferEncoding != nil || r.Header["Content-Length"] != nil) {
						t.Errorf("announces a body: %d %q %q", r.ContentLength, r.TransferEncoding, r.Header)
					}
					if got, err := io.ReadAll(r.Body); string(got) != want || err != nil {
						t.Errorf("body %q %v", got, err)
					}
					if sent.Add(1) > 1 {
						io.WriteString(w, "{}")
						return
					}
					conn, _, err := http.NewResponseController(w).Hijack()
					if err != nil {
						t.Error(err)
						return
					}
					if tcp, ok := conn.(*net.TCPConn); ok {
						tcp.SetLinger(0) // a reset, not a clean end
					}
					conn.Close()
				}))
				defer srv.Close()
				c := New(Options{BaseURL: srv.URL})
				if _, err := c.JSON(t.Context(), Req{Method: "GET", Path: "/warm", Replay: true}, nil, 100); err != nil {
					t.Fatal(err) // this connection is reused
				}
				req := Req{Path: "/", Replay: replay}
				fill(&req)
				_, err := c.Call(t.Context(), req, nil)
				if replay {
					if err != nil || sent.Load() != 2 {
						t.Errorf("the control run sent %d requests (%v), so this test proves nothing", sent.Load(), err)
					}
					return
				}
				if f := provider.AsFault(err); sent.Load() != 1 || f == nil || f.Effect != provider.EffectUncertain {
					t.Errorf("sent %d times, %v", sent.Load(), err)
				}
			})
		}
	}
}

func TestOneBodyPerRequest(t *testing.T) {
	var got atomic.Value
	c := client(t, func(_ http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		got.Store(fmt.Sprintf("%s|%s|%d", r.Header.Get("Content-Type"), body, r.ContentLength))
	})
	typed := http.Header{"Content-Type": {"application/grpc-web+proto"}}
	for name, tt := range map[string]struct {
		req  Req
		want string // empty for a request that must stay at home
	}{
		"none":              {Req{}, "||0"},
		"json":              {Req{JSON: 1}, "application/json|1|1"},
		"json with a type":  {Req{JSON: 1, Header: typed}, "application/json|1|1"},
		"raw":               {Req{Raw: []byte("ab")}, "application/octet-stream|ab|2"},
		"raw with a type":   {Req{Raw: []byte("ab"), Header: typed}, "application/grpc-web+proto|ab|2"},
		"empty raw":         {Req{Raw: []byte{}, Header: typed}, "application/grpc-web+proto||0"},
		"body":              {Req{Body: strings.NewReader("ab"), Size: 2}, "application/octet-stream|ab|2"},
		"empty body":        {Req{Body: strings.NewReader("")}, "application/octet-stream||0"},
		"body with a type":  {Req{Body: strings.NewReader("ab"), Size: 2, Header: typed}, "application/grpc-web+proto|ab|2"},
		"json and raw":      {Req{JSON: 1, Raw: []byte("ab")}, ""},
		"json and body":     {Req{JSON: 1, Body: strings.NewReader("ab"), Size: 2}, ""},
		"raw and body":      {Req{Raw: []byte("ab"), Body: strings.NewReader("ab"), Size: 2}, ""},
		"empty raw and one": {Req{Raw: []byte{}, JSON: 1}, ""},
	} {
		tt.req.Method, tt.req.Path = "POST", "/"
		for _, stream := range []bool{true, false} {
			if tt.req.Body != nil {
				tt.req.Body = strings.NewReader("ab")
			}
			got.Store("")
			var err error
			if stream {
				var resp *http.Response
				if resp, err = c.Stream(t.Context(), tt.req); err == nil {
					resp.Body.Close()
				}
			} else {
				_, err = c.Call(t.Context(), tt.req, nil)
			}
			if tt.want != "" && err != nil || got.Load() != tt.want {
				t.Errorf("%s, stream %v: sent %q, want %q (%v)", name, stream, got.Load(), tt.want, err)
			}
			if f := provider.AsFault(err); tt.want == "" && (f == nil || f.Effect != provider.EffectRejected) {
				t.Errorf("%s, stream %v: %v", name, stream, err)
			}
		}
	}
}

// watched is a reply that notes its end.
type watched struct {
	io.Reader
	open *atomic.Int32
}

func (w watched) Close() error { w.open.Add(-1); return nil }

// TestCallHoldsNoReplyInItsPause: with one slot of the Pacer, a reply that stays open during
// the pause would block the account.
func TestCallHoldsNoReplyInItsPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var open, sent atomic.Int32
		p := NewPacer(1, 0, 0)
		c := New(Options{BaseURL: "https://x.invalid", Pacer: p, Transport: wireFunc(func(r *http.Request) *http.Response {
			if body, err := io.ReadAll(r.Body); string(body) != "ask" || err != nil {
				t.Errorf("try %d sent %q %v", sent.Load(), body, err)
			}
			open.Add(1)
			sent.Add(1)
			return &http.Response{StatusCode: 200, Header: http.Header{"X": {"1"}}, Body: watched{strings.NewReader("abc"), &open}}
		})})
		go func() {
			time.Sleep(100 * time.Millisecond) // shorter than any pause
			if open.Load() != 0 || len(p.all) != 0 || len(p.general) != 0 {
				t.Errorf("in the pause %d replies are open, with %d and %d slots", open.Load(), len(p.all), len(p.general))
			}
		}()
		meta, err := c.Call(t.Context(), Req{Method: "POST", Path: "/", Raw: []byte("ask"), Replay: true}, func(resp *http.Response) error {
			if sent.Load() < 3 {
				return io.ErrUnexpectedEOF // the reply broke off
			}
			return nil
		})
		if err != nil || meta.Status != 200 || meta.Header.Get("X") != "1" || sent.Load() != 3 || open.Load() != 0 || len(p.all) != 0 {
			t.Errorf("%+v %v after %d requests, %d open", meta, err, sent.Load(), open.Load())
		}
	})
}

// TestCallKeepsTheAnswer: a reply that breaks off is an answer of the cloud and no outage.
func TestCallKeepsTheAnswer(t *testing.T) {
	broken := func(err error) error {
		_, got := New(Options{BaseURL: "https://x.invalid", Transport: &steps{list: []step{{status: 200, body: "x"}}}}).Call(t.Context(), Req{Method: "POST", Path: "/"}, func(*http.Response) error { return err })
		return got
	}
	for name, tt := range map[string]struct {
		err  error
		want provider.FaultKind
	}{
		"cut":      {io.ErrUnexpectedEOF, provider.FaultRetryable},
		"canceled": {context.Canceled, provider.FaultCanceled},
		"a fault":  {&provider.Fault{Kind: provider.FaultTerminal}, provider.FaultTerminal},
	} {
		if f := provider.AsFault(broken(tt.err)); f == nil || f.Kind != tt.want || f.Status != 200 || f.Outage() {
			t.Errorf("%s: %+v", name, f)
		}
	}
}

func TestQueuedRequestIsDroppedAfterItsCutoff(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	defer srv.Close()
	p := NewPacer(1, 0, 0)
	c := New(Options{BaseURL: srv.URL, Transport: srv.Client().Transport, Pacer: p})
	release, err := p.Acquire(t.Context(), false)
	if err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(150*time.Millisecond, release)
	_, err = c.JSON(t.Context(), Req{Method: "POST", Path: "/", JSON: 1, Replay: true, NotAfter: time.Now().Add(50 * time.Millisecond)}, nil, 100)
	if f := provider.AsFault(err); f == nil || f.Code != provider.CodeTooLate || f.Effect != provider.EffectRejected || hits.Load() != 0 {
		t.Errorf("%v after %d requests", err, hits.Load())
	}
	if _, err := c.JSON(t.Context(), Req{Method: "GET", Path: "/", NotAfter: time.Now().Add(time.Minute)}, nil, 100); err != nil || hits.Load() != 1 {
		t.Errorf("the slot is lost: %v", err)
	}
}

func TestSecondCloseGivesNoSlotBack(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()
	p := NewPacer(1, 0, 0)
	c := New(Options{BaseURL: srv.URL, Transport: srv.Client().Transport, Pacer: p})
	resp, err := c.Stream(t.Context(), Req{Method: "GET", Path: "/"})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { resp.Body.Close(); resp.Body.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the second Close hangs")
	}
	if len(p.all) != 0 || len(p.general) != 0 {
		t.Errorf("%d and %d slots in use", len(p.all), len(p.general))
	}
}

func TestCopyBodyKeepsTheError(t *testing.T) {
	broken := errors.New("connection reset")
	body := func(size int64, r io.Reader) *http.Response {
		return &http.Response{ContentLength: size, Body: io.NopCloser(r)}
	}
	for name, tt := range map[string]struct {
		resp *http.Response
		code string
		kind provider.FaultKind
		ok   bool
	}{
		"exact":                {body(-1, strings.NewReader("abcd")), "", 0, true},
		"exact, slow end":      {body(-1, iotest.DataErrReader(iotest.OneByteReader(strings.NewReader("abcd")))), "", 0, true},
		"one byte more":        {body(-1, strings.NewReader("abcde")), "too_large", provider.FaultTerminal, false},
		"announced too large":  {body(5, strings.NewReader("abcde")), "too_large", provider.FaultTerminal, false},
		"reset at the limit":   {body(-1, io.MultiReader(strings.NewReader("abcd"), iotest.ErrReader(broken))), "", provider.FaultRetryable, false},
		"reset before":         {body(-1, io.MultiReader(strings.NewReader("ab"), iotest.ErrReader(broken))), "", provider.FaultRetryable, false},
		"short of its promise": {body(4, strings.NewReader("abc")), "short_read", provider.FaultRetryable, false},
	} {
		n, err := CopyBody(io.Discard, tt.resp, 4, "x")
		if tt.ok {
			if n != 4 || err != nil {
				t.Errorf("%s: %d %v", name, n, err)
			}
		} else if f := provider.AsFault(err); f == nil || f.Code != tt.code || f.Kind != tt.kind {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestPacerKeepsTheTotal(t *testing.T) {
	for total := 1; total <= 5; total++ {
		p := NewPacer(total, 2, 0)
		var held []func()
		grab := func(cleanup bool) bool {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Millisecond)
			defer cancel()
			r, err := p.Acquire(ctx, cleanup)
			if err == nil {
				held = append(held, r)
			}
			return err == nil
		}
		general := 0
		for grab(false) {
			general++
		}
		for grab(true) {
		}
		if len(held) != total || general != max(total-2, 1) {
			t.Errorf("limit %d: %d calls at once, %d of them general", total, len(held), general)
		}
		for _, r := range held {
			r()
		}
		if len(p.all) != 0 || len(p.general) != 0 {
			t.Errorf("limit %d: a slot is lost", total)
		}
	}
}

func TestPacer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := NewPacer(3, 1, 60) // 2 general slots, 1 reserved, one per second, burst 10
		ctx := t.Context()
		a, _ := p.Acquire(ctx, false)
		b, _ := p.Acquire(ctx, false)
		short, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		if _, err := p.Acquire(short, false); err == nil {
			t.Fatal("third general call got a slot")
		}
		start := time.Now()
		c, err := p.Acquire(ctx, true)
		if err != nil || time.Since(start) != 0 {
			t.Fatal("cleanup call had to wait")
		}
		a()
		b()
		c()
		start = time.Now()
		for range 70 {
			r, err := p.Acquire(ctx, false)
			if err != nil {
				t.Fatal(err)
			}
			r()
		}
		if got := time.Since(start); got < 55*time.Second || got > 70*time.Second {
			t.Fatalf("70 calls at 60 per minute took %s", got)
		}
	})
}

// step is one reply of a cloud without a socket. A cut one breaks off in its body, and one
// without a status never comes.
type step struct {
	status   int
	body     string
	location string
	cut      bool
}

type steps struct {
	list []step
	sent int
}

func (s *steps) RoundTrip(*http.Request) (*http.Response, error) {
	now := s.list[min(s.sent, len(s.list)-1)]
	s.sent++
	if now.status == 0 {
		return nil, errors.New("connection reset")
	}
	body := io.Reader(strings.NewReader(now.body))
	if now.cut {
		body = io.MultiReader(body, iotest.ErrReader(io.ErrUnexpectedEOF))
	}
	h := http.Header{}
	if now.location != "" {
		h.Set("Location", now.location)
	}
	return &http.Response{StatusCode: now.status, Header: h, Body: io.NopCloser(body)}, nil
}

// TestAnOutageHidesNoEarlierAnswer: a read is sent again, and the last try says how it ended.
// But when an earlier one did get an answer, the whole call was no outage.
func TestAnOutageHidesNoEarlierAnswer(t *testing.T) {
	const badPlace = "https://%zz/topsecret"
	cut, away, lost := step{status: 200, body: `{"id":`, cut: true}, step{status: 503, body: "{}"}, step{}
	for name, tt := range map[string]struct {
		list   []step
		sent   int
		kind   provider.FaultKind
		status int
		outage bool
	}{
		"an outage":                        {[]step{away}, 3, provider.FaultRetryable, 503, true},
		"no network":                       {[]step{lost}, 3, provider.FaultRetryable, 0, true},
		"cut, then an outage":              {[]step{cut, away, away}, 3, provider.FaultRetryable, 200, false},
		"an outage around the cut one":     {[]step{away, cut, away}, 3, provider.FaultRetryable, 200, false},
		"cut, then no network":             {[]step{cut, lost, lost}, 3, provider.FaultRetryable, 200, false},
		"cut, then a long pause":           {[]step{cut, {status: 503, body: `{"wait":60}`}}, 2, provider.FaultRetryable, 200, false},
		"cut, then gone":                   {[]step{cut, {status: 404, body: "{}"}}, 2, provider.FaultGone, 404, false},
		"cut each time":                    {[]step{cut}, 3, provider.FaultRetryable, 200, false},
		"a redirect to nowhere":            {[]step{{status: 302, location: badPlace}}, 1, provider.FaultTerminal, 302, false},
		"a redirect without a place":       {[]step{{status: 307, body: "{}"}}, 1, provider.FaultTerminal, 307, false},
		"a redirect that says gone":        {[]step{{status: 302, body: `{"code":"gone"}`, location: "/x"}}, 1, provider.FaultTerminal, 302, false},
		"a status above all of them":       {[]step{{status: 600, body: "{}"}}, 1, provider.FaultTerminal, 600, false},
		"a status above all, no JSON":      {[]step{{status: 600, body: "<html>"}}, 1, provider.FaultTerminal, 600, false},
		"a status above all that is clear": {[]step{{status: 604, body: `{"code":"gone"}`}}, 1, provider.FaultTerminal, 604, false},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				read := func(se *StatusError, f *provider.Fault) {
					if strings.Contains(string(se.Body), "gone") {
						f.Kind = provider.FaultGone
					}
					if strings.Contains(string(se.Body), "wait") {
						f.RetryAfter = time.Minute
					}
				}
				wire := &steps{list: tt.list}
				c := New(Options{BaseURL: "https://x.invalid", Transport: wire, Fault: func(se *StatusError) *provider.Fault { return ToFault("x", "", se, read) }})
				_, err := c.JSON(t.Context(), Req{Method: "GET", Path: "/", Replay: true, Strict: true}, nil, 100)
				if err == nil {
					t.Fatal("no error")
				}
				f := ToFault("x", "inspect", err, read)
				if wire.sent != tt.sent || f.Kind != tt.kind || f.Status != tt.status || f.Outage() != tt.outage || f.Kind != provider.FaultGone && f.Effect != provider.EffectUncertain {
					t.Errorf("%d requests, outage %v: %+v", wire.sent, f.Outage(), f)
				}
				if strings.Contains(err.Error()+f.Error(), "topsecret") {
					t.Errorf("the error shows the URL: %v", err)
				}
			})
		})
	}
	t.Run("cut, then out of time", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond) // shorter than any pause
			defer cancel()
			_, err := New(Options{BaseURL: "https://x.invalid", Transport: &steps{list: []step{cut}}}).JSON(ctx, Req{Method: "GET", Path: "/", Replay: true}, nil, 100)
			if f := ToFault("x", "inspect", err, nil); f.Outage() || f.Status != 200 {
				t.Errorf("%+v", f)
			}
		})
	})
	t.Run("cut, then complete", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var out struct{ ID string }
			wire := &steps{list: []step{cut, {status: 200, body: `{"id":"a"}`}}}
			if _, err := New(Options{BaseURL: "https://x.invalid", Transport: wire}).JSON(t.Context(), Req{Method: "GET", Path: "/", Replay: true}, &out, 100); err != nil || out.ID != "a" || wire.sent != 2 {
				t.Errorf("%d requests, %+v %v", wire.sent, out, err)
			}
		})
	})
}

// TestAnErrorReplyEchoesNoKey: a cloud repeats the key of a request in its refusal. Nothing that
// the caller gets may hold it, and what explains the refusal must stay.
func TestAnErrorReplyEchoesNoKey(t *testing.T) {
	const key = providertest.Key
	spelled := func(text string) string { // each letter as an escape
		out := ""
		for _, r := range text {
			out += fmt.Sprintf(`\u%04x`, r)
		}
		return out
	}
	read := func(se *StatusError, f *provider.Fault) {
		var body struct{ Code string }
		if json.Unmarshal(se.Body, &body) == nil {
			f.Code = body.Code
		}
		if f.Code == "plan_required" {
			f.Kind = provider.FaultConfig
		}
	}
	for name, tt := range map[string]struct {
		key    string // "" for the usual one
		status int
		body   string
		kind   provider.FaultKind
		code   string
	}{
		"401 with the key as its code":       {"", 401, `{"code":"` + key + `"}`, provider.FaultAuth, ""},
		"401 with the header as its code":    {"", 401, `{"code":"Bearer ` + key + `"}`, provider.FaultAuth, ""},
		"401 with a part of the key":         {"", 401, `{"code":"` + key[:16] + `"}`, provider.FaultAuth, ""},
		"403 with a part of the key":         {"", 403, `{"code":"bad_` + key[:16] + `"}`, provider.FaultAuth, ""},
		"401 with the key in its message":    {"", 401, `{"code":"invalid_token","message":"` + key + ` is wrong"}`, provider.FaultAuth, "invalid_token"},
		"400 with the key in its code":       {"", 400, `{"code":"bad_` + key + `"}`, provider.FaultTerminal, "bad_redacted"},
		"400 with the header in its code":    {"", 400, `{"code":"Bearer ` + key + `"}`, provider.FaultTerminal, "redacted"},
		"500 with the key in its code":       {"", 500, `{"code":"` + key + `"}`, provider.FaultRetryable, "redacted"},
		"400 with an escaped slash":          {"base64/key/0123", 400, `{"code":"base64\/key\/0123"}`, provider.FaultTerminal, "redacted"},
		"400 with a plain slash":             {"base64/key/0123", 400, `{"code":"base64/key/0123"}`, provider.FaultTerminal, "redacted"},
		"400 with an escaped letter":         {"", 400, `{"code":"\u0073` + key[1:] + `"}`, provider.FaultTerminal, "redacted"},
		"400 with only escaped letters":      {"", 400, `{"code":"bad_` + spelled(key) + `","message":"` + spelled(key) + `"}`, provider.FaultTerminal, "bad_redacted"},
		"500 with an escaped letter":         {"", 500, `{"code":"` + key[:6] + `\u0074` + key[7:] + `"}`, provider.FaultRetryable, "redacted"},
		"400 with an escaped name":           {"", 400, `{"code":"no","\u0073` + key[1:] + `":1}`, provider.FaultTerminal, "no"},
		"400 with a key in two parts":        {"", 400, `{"code":"` + key[:9] + ` \u0000` + key[9:] + `"}`, provider.FaultTerminal, "redacted"},
		"400 with an escape and no JSON":     {"", 400, `{"code":"\u0073` + key[1:] + `"`, provider.FaultRetryable, ""},
		"a key of digits":                    {"1234567890123456", 400, `{"code":"no","n":1234567890123456}`, provider.FaultRetryable, ""},
		"a key with many spellings":          {"odd&key<0123", 400, `{"code":"odd\u0026key\u003c0123"}`, provider.FaultRetryable, ""},
		"a short text is no key":             {"k", 400, `{"code":"kicked"}`, provider.FaultTerminal, "kicked"},
		"the organization is public":         {"", 400, `{"code":"team_0123456789"}`, provider.FaultTerminal, "team_0123456789"},
		"an expired key":                     {"", 401, `{"code":"api_key_expired"}`, provider.FaultAuth, "api_key_expired"},
		"a wrong address":                    {"", 403, `{"code":"ip_not_allowed"}`, provider.FaultAuth, "ip_not_allowed"},
		"no key":                             {"", 401, `{"code":"unauthenticated"}`, provider.FaultAuth, "unauthenticated"},
		"a 403 that is no matter of the key": {"", 403, `{"code":"plan_required"}`, provider.FaultConfig, "plan_required"},
	} {
		t.Run(name, func(t *testing.T) {
			if tt.key == "" {
				tt.key = key
			}
			sent := 0
			c := New(Options{BaseURL: "https://x.invalid", Fault: func(se *StatusError) *provider.Fault { return ToFault("x", "", se, read) },
				Auth: func(h http.Header) {
					h.Set("Authorization", "Bearer "+tt.key)
					h.Set("X-Boat-Org", "team_0123456789")
				},
				Transport: replyFunc(func(r *http.Request) (*http.Response, error) {
					sent++
					h := http.Header{"Www-Authenticate": {r.Header.Get("Authorization")}, "X-Echo": {tt.key}, "Retry-After": {"60"}, "Date": {"Thu, 31 Dec 2026 00:00:00 GMT"}, "Location": {"/?key=" + tt.key}}
					return &http.Response{StatusCode: tt.status, Header: h, Body: io.NopCloser(strings.NewReader(tt.body))}, nil
				})})
			_, err := c.JSON(t.Context(), Req{Method: "GET", Path: "/", Replay: true}, nil, 500)
			se, ok := errors.AsType[*StatusError](err)
			if !ok {
				t.Fatal(err)
			}
			if len(se.Header) != 2 || se.Header.Get("Retry-After") != "60" || se.Header.Get("Date") == "" {
				t.Errorf("headers %v", se.Header)
			}
			f := ToFault("x", "inspect", err, read)
			if f.Kind != tt.kind || f.Code != tt.code || f.RetryAfter != time.Minute || sent != 1 {
				t.Errorf("%d requests, %+v", sent, f)
			}
			var decoded map[string]json.RawMessage
			json.Unmarshal(se.Body, &decoded)
			all := string(se.Body) + f.Error() + f.Code
			for name, raw := range decoded {
				var text string
				json.Unmarshal(raw, &text)
				all += name + text
			}
			if len(tt.key) >= minCredential && strings.Contains(all, tt.key) || strings.Contains(f.Error()+f.Code, key[:12]) {
				t.Errorf("the key is in %q", all)
			}
		})
	}
	const digits = "1234567890123456"
	for name, tt := range map[string]struct {
		key, date, after         string
		wantDate, wantRetryAfter string
	}{
		"the key":              {key, key, key, "", ""},
		"the header":           {key, "Bearer " + key, "Bearer " + key, "", ""},
		"the key after a word": {key, "Thu, 31 Dec 2026 00:00:00 GMT " + key, "60 " + key, "", ""},
		"a key of digits":      {digits, digits, digits, "", "86400"},
		"a longer number":      {digits, "", digits + digits, "", "86400"},
		"digits in a fraction": {digits, "", "0." + digits, "", "0.123"},
		"a key after a number": {key, "", "60.5; " + key, "", ""},
		"negative":             {key, "", "-5", "", ""},
		"a short fraction":     {key, "", "0.01", "", "0.01"},
		"a long fraction":      {key, "", "60.5", "", "60.5"},
		"almost nothing":       {key, "", "1e-9", "", "0.001"},
		"an exponent":          {key, "", "1e300", "", "86400"},
		"out of range":         {key, "", "1e999", "", "86400"},
		"below the range":      {key, "", "-1e999", "", ""},
		"infinite":             {key, "", "Inf", "", ""},
		"no number":            {key, "", "NaN", "", ""},
		"zero":                 {key, "", "0", "", ""},
		"honest":               {key, "Thu, 31 Dec 2026 00:00:00 GMT", " 60 ", "Thu, 31 Dec 2026 00:00:00 GMT", "60"},
		"a date to wait for":   {key, "", "Thu, 31 Dec 2026 00:00:00 GMT", "", "Thu, 31 Dec 2026 00:00:00 GMT"},
	} {
		t.Run("timing, "+name, func(t *testing.T) {
			c := New(Options{BaseURL: "https://x.invalid", Auth: func(h http.Header) { h.Set("Authorization", "Bearer "+tt.key) },
				Transport: replyFunc(func(*http.Request) (*http.Response, error) {
					h := http.Header{"Date": {tt.date, tt.key}, "Retry-After": {tt.after, tt.key}}
					return &http.Response{StatusCode: 400, Header: h, Body: io.NopCloser(strings.NewReader("{}"))}, nil
				})})
			_, err := c.JSON(t.Context(), Req{Method: "GET", Path: "/"}, nil, 100)
			se, ok := errors.AsType[*StatusError](err)
			if !ok {
				t.Fatal(err)
			}
			if se.Header.Get("Date") != tt.wantDate || se.Header.Get("Retry-After") != tt.wantRetryAfter || strings.Contains(fmt.Sprint(se.Header), tt.key) {
				t.Errorf("headers %q", se.Header)
			}
		})
	}
}

// TestAReplyWithoutACredentialKeepsWhatACallerReads: that is the clock, the place of a redirect and
// the body. A signed URL is a secret too, so an echo of it in another header stays out.
func TestAReplyWithoutACredentialKeepsWhatACallerReads(t *testing.T) {
	c := New(Options{BaseURL: "https://x.invalid", Auth: func(h http.Header) { h.Set("Authorization", "Bearer "+providertest.Key) },
		Transport: replyFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 302, Header: http.Header{"Location": {"/there"}, "Date": {"Thu, 31 Dec 2026 00:00:00 GMT"}, "X-Other": {"y"}}, Body: io.NopCloser(strings.NewReader("a"))}, nil
		})})
	_, err := c.Stream(t.Context(), Req{Method: "HEAD", Path: "/", NoAuth: true})
	if se, ok := errors.AsType[*StatusError](err); !ok || se.Header.Get("Location") != "/there" || se.Header.Get("Date") == "" || len(se.Header) != 2 || string(se.Body) != "a" {
		t.Errorf("%+v %v", se, err)
	}
}

type replyFunc func(*http.Request) (*http.Response, error)

func (f replyFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
