package view

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
)

const (
	pagePolicy = "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; base-uri 'none'; object-src 'none'; form-action 'none'"

	maxRequests = 16
	maxLogReads = 4
	markSize    = 16
	rowsUsual   = 50
	rowsMost    = 100
	freshFor    = 500 * time.Millisecond
	stopLimit   = 2 * time.Second
	drainLimit  = 500 * time.Millisecond
)

type Site struct {
	Wave  string
	Token string
	Idle  time.Duration // without an allowed request for this long, Serve ends
	Warn  func(string)
}

type server struct {
	Site
	r     *Reader
	hosts [3]string
	busy  chan struct{}
	logs  chan struct{}
	used  chan struct{}

	mu     sync.Mutex
	latest Snapshot
	taken  time.Time
}

// Serve ends with ctx, or with nil after the idle time. It only ever reads: the page may be framed by
// anybody, which is safe as long as no route changes something.
func Serve(ctx context.Context, ln net.Listener, r *Reader, site Site) error {
	s, err := newServer(ln.Addr().String(), r, site)
	if err != nil {
		return errors.Join(err, ln.Close())
	}
	serving, stop := context.WithCancel(ctx)
	defer stop()
	srv := &http.Server{
		Handler: s, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second,
		MaxHeaderBytes: 8 << 10, ErrorLog: log.New(warner(s.Warn), "", 0), BaseContext: func(net.Listener) context.Context { return serving },
	}
	ended := make(chan error, 1)
	go func() { ended <- srv.Serve(ln) }()
	idle := time.NewTimer(site.Idle)
	defer idle.Stop()
	for waiting := true; waiting; {
		select {
		case err := <-ended:
			return err
		case <-s.used:
			idle.Reset(site.Idle)
		case <-idle.C:
			waiting = false
		case <-ctx.Done():
			waiting = false
		}
	}
	short, cancel := context.WithTimeout(context.WithoutCancel(ctx), stopLimit)
	defer cancel()
	if srv.Shutdown(short) != nil {
		stop()
		srv.Close()
		s.drain(ctx)
	}
	<-ended
	return ctx.Err()
}

// drain waits for the requests that Close left behind, because Close only cuts their connections.
func (s *server) drain(ctx context.Context) {
	short, cancel := context.WithTimeout(context.WithoutCancel(ctx), drainLimit)
	defer cancel()
	for range maxRequests {
		select {
		case s.busy <- struct{}{}:
		case <-short.Done():
			return
		}
	}
}

func newServer(authority string, r *Reader, site Site) (*server, error) {
	_, port, err := net.SplitHostPort(authority)
	if err != nil {
		return nil, err
	}
	if site.Token == "" {
		return nil, errors.New("the page needs a token")
	}
	if r == nil {
		return nil, errors.New("the page needs a reader")
	}
	if site.Warn == nil {
		site.Warn = func(string) {}
	}
	// A tunnel or an editor may show the same port under another name of this machine.
	hosts := [3]string{net.JoinHostPort("127.0.0.1", port), net.JoinHostPort("::1", port), net.JoinHostPort("localhost", port)}
	return &server{Site: site, r: r, hosts: hosts, busy: make(chan struct{}, maxRequests), logs: make(chan struct{}, maxLogReads), used: make(chan struct{}, 1)}, nil
}

type warner func(string)

func (w warner) Write(p []byte) (int, error) {
	w(strings.TrimRight(string(p), "\r\n"))
	return len(p), nil
}

type route struct {
	open   bool // without the token, because it is the same for everybody
	answer func(w http.ResponseWriter, r *http.Request) int
}

func (s *server) routes() map[string]route {
	constant := func(kind, text string) route {
		return route{true, func(w http.ResponseWriter, _ *http.Request) int {
			w.Header().Set("Content-Type", kind+"; charset=utf-8")
			w.Header().Set("Content-Security-Policy", pagePolicy)
			_, _ = w.Write([]byte(text))
			return 0
		}}
	}
	return map[string]route{
		"/": constant("text/html", pageHTML), "/app.js": constant("text/javascript", pageJS), "/app.css": constant("text/css", pageCSS),
		"/api/snapshot": {false, s.snapshot}, "/api/log": {false, s.log},
	}
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h := w.Header()
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("Cache-Control", "no-store")
	select {
	case s.busy <- struct{}{}:
		defer func() { <-s.busy }()
	default:
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if code := s.handle(w, r); code != 0 {
		w.WriteHeader(code)
	}
}

// handle returns the code of a refusal, or 0 after an answer.
func (s *server) handle(w http.ResponseWriter, r *http.Request) int {
	// A name that somebody points at this machine comes with that name in Host.
	if r.Host != s.hosts[0] && r.Host != s.hosts[1] && r.Host != s.hosts[2] {
		return http.StatusForbidden
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		return http.StatusMethodNotAllowed
	}
	if r.ContentLength != 0 || len(r.TransferEncoding) > 0 || r.URL.IsAbs() || r.URL.RawPath != "" {
		return http.StatusBadRequest
	}
	to, ok := s.routes()[r.URL.Path]
	if !ok {
		return http.StatusNotFound
	}
	if to.open {
		return to.answer(w, r)
	}
	w.Header().Set("Cross-Origin-Resource-Policy", "same-origin")
	if !only(r.Header.Values("Origin"), "http://"+r.Host) || !only(r.Header.Values("Sec-Fetch-Site"), "same-origin") {
		return http.StatusForbidden
	}
	if sent := r.Header.Values("Authorization"); len(sent) != 1 || subtle.ConstantTimeCompare([]byte(sent[0]), []byte("Bearer "+s.Token)) != 1 {
		return http.StatusUnauthorized
	}
	select {
	case s.used <- struct{}{}:
	default:
	}
	return to.answer(w, r)
}

func only(sent []string, want string) bool {
	return len(sent) == 0 || len(sent) == 1 && sent[0] == want
}

type page struct {
	Snapshot
	Offset int       `json:"offset"`
	Now    time.Time `json:"now"`
}

func (s *server) snapshot(w http.ResponseWriter, r *http.Request) int {
	q, ok := query(r.URL.RawQuery, "page", "limit")
	at, okAt := q.number("page", 0)
	limit, okLimit := q.number("limit", rowsUsual)
	if !ok || !okAt || !okLimit || limit < 1 || limit > rowsMost {
		return http.StatusBadRequest
	}
	snap, err := s.fresh(r.Context(), Window{int(min(at, math.MaxInt32) * limit), int(limit)})
	if err != nil {
		return s.refused(err, http.StatusGone)
	}
	from := len(snap.Rows)
	if at <= int64(from)/limit {
		from = int(at * limit)
	}
	all := snap.Rows
	snap.Rows = all[from:min(len(all), from+int(limit))]
	return reply(w, page{snap, from, time.Now().UTC()})
}

// fresh costs at most two looks at the disk in a second, however many pages are open.
func (s *server) fresh(ctx context.Context, shown Window) (Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if time.Since(s.taken) < freshFor {
		return s.latest, nil
	}
	snap, err := s.r.Snapshot(ctx, s.Wave, time.Now(), shown)
	if err == nil {
		s.latest, s.taken = snap, time.Now()
	}
	return snap, err
}

func (s *server) log(w http.ResponseWriter, r *http.Request) int {
	q, ok := query(r.URL.RawQuery, "lease", "from", "tail", "gen")
	from, okFrom := q.number("from", -1)
	tail, okTail := q.number("tail", MaxChunk)
	_, both := q["from"]
	if gen, sent := q["gen"]; sent && (!both || len(gen) != markSize) {
		return http.StatusBadRequest
	}
	if !ok || !okFrom || !okTail || both && q["tail"] != "" || tail > MaxChunk || !provider.ValidLease(q["lease"]) {
		return http.StatusBadRequest
	}
	select {
	case s.logs <- struct{}{}:
		defer func() { <-s.logs }()
	default:
		return http.StatusTooManyRequests
	}
	c, err := s.r.Log(r.Context(), s.Wave, q["lease"], from, tail, q["gen"])
	if err != nil {
		return s.refused(err, http.StatusNotFound)
	}
	return reply(w, c)
}

func (s *server) refused(err error, missing int) int {
	switch {
	case errors.Is(err, lease.ErrNotFound):
		return missing
	case !errors.Is(err, context.Canceled):
		s.Warn(fmt.Sprintf("warning: %v", err))
	}
	return http.StatusInternalServerError
}

func reply[T page | Chunk](w http.ResponseWriter, v T) int {
	raw, err := json.Marshal(v)
	if err != nil {
		return http.StatusInternalServerError
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_, _ = w.Write(raw)
	return 0
}

type params map[string]string

// query takes each known name once and nothing else.
func query(raw string, names ...string) (params, bool) {
	values, err := url.ParseQuery(raw)
	if err != nil {
		return nil, false
	}
	out := params{}
	for _, name := range names {
		if got := values[name]; len(got) == 1 {
			out[name] = got[0]
		}
	}
	return out, len(out) == len(values)
}

func (p params) number(name string, usual int64) (int64, bool) {
	text, there := p[name]
	if !there {
		return usual, true
	}
	n, err := strconv.ParseInt(text, 10, 64)
	return n, err == nil && n >= 0 && strconv.FormatInt(n, 10) == text
}
