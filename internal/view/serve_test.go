package view

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
)

const (
	origin = "127.0.0.1:4711"
	token  = "a-token-for-this-test"
)

func newSite(t *testing.T, st *stage) *server {
	t.Helper()
	s, err := newServer(origin, NewReader(st.store, scrub), Site{Wave: st.wave, Token: token, Idle: time.Minute, Warn: func(text string) { t.Log(text) }})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func ask(s http.Handler, method, target string, change func(*http.Request)) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, target, nil)
	r.Host = origin
	r.Header.Set("Authorization", "Bearer "+token)
	if change != nil {
		change(r)
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

// TestEveryRouteOnlyReads is what makes it safe that another page may frame this one.
func TestEveryRouteOnlyReads(t *testing.T) {
	st := newStage(t, "a")
	l := st.put(0, lease.Running, nil)
	s := newSite(t, st)
	paths := map[string]string{"/": "/", "/app.js": "/app.js", "/app.css": "/app.css", "/api/snapshot": "/api/snapshot", "/api/log": "/api/log?lease=" + l.ID}
	if len(s.routes()) != len(paths) {
		t.Fatalf("%d routes, want %d", len(s.routes()), len(paths))
	}
	for path := range s.routes() {
		for _, method := range []string{"POST", "PUT", "PATCH", "DELETE", "OPTIONS", "CONNECT", "TRACE", "get", "BREW"} {
			if w := ask(s, method, paths[path], nil); w.Code != 405 || w.Body.Len() != 0 || w.Header().Get("Allow") != "GET, HEAD" {
				t.Errorf("%s %s: %d", method, path, w.Code)
			}
		}
		for _, method := range []string{"GET", "HEAD"} {
			w := ask(s, method, paths[path], nil)
			if w.Code != 200 {
				t.Errorf("%s %s: %d", method, path, w.Code)
			}
			h := w.Header()
			api := strings.HasPrefix(path, "/api/")
			if h.Get("X-Content-Type-Options") != "nosniff" || h.Get("Referrer-Policy") != "no-referrer" || h.Get("Cache-Control") != "no-store" || h.Get("Set-Cookie") != "" {
				t.Errorf("%s: %v", path, h)
			}
			if api && h.Get("Cross-Origin-Resource-Policy") != "same-origin" || !api && h.Get("Content-Security-Policy") != "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; base-uri 'none'; object-src 'none'; form-action 'none'" {
				t.Errorf("%s: %v", path, h)
			}
			for name := range h {
				if strings.HasPrefix(name, "Access-Control-") {
					t.Errorf("%s: %s", path, name)
				}
			}
		}
	}
	for _, path := range []string{"/x", "/api", "/api/", "/api/cancel", "//", "/app.js/", "/../app.js", "/index.html", "/api/log/x"} {
		if w := ask(s, "GET", path, nil); w.Code != 404 || w.Body.Len() != 0 {
			t.Errorf("%s: %d %q", path, w.Code, w.Body)
		}
	}
	if w := ask(s, "GET", "/", func(r *http.Request) { r.Body, r.ContentLength = io.NopCloser(strings.NewReader("x")), 1 }); w.Code != 400 {
		t.Errorf("a body: %d", w.Code)
	}
	if w := ask(s, "GET", "/%2e", nil); w.Code == 200 {
		t.Error("another spelling of a path")
	}
	if w := ask(s, "GET", "http://"+origin+"/", nil); w.Code != 400 {
		t.Errorf("a request for a proxy: %d", w.Code)
	}
}

func TestOnlyThisMachineAndThisPageGetIn(t *testing.T) {
	s := newSite(t, newStage(t, "a"))
	set := func(name string, values ...string) func(*http.Request) {
		return func(r *http.Request) { r.Header[name] = values }
	}
	host := func(name string) func(*http.Request) { return func(r *http.Request) { r.Host = name } }
	for name, tt := range map[string]struct {
		change     func(*http.Request)
		data, page int
	}{
		"plain":                 {nil, 200, 200},
		"localhost":             {host("localhost:4711"), 200, 200},
		"IPv6":                  {host("[::1]:4711"), 200, 200},
		"another name":          {host("evil.example:4711"), 403, 403},
		"a name that begins so": {host("127.0.0.1.evil.example:4711"), 403, 403},
		"another port":          {host("127.0.0.1:80"), 403, 403},
		"no port":               {host("127.0.0.1"), 403, 403},
		"no host":               {host(""), 403, 403},
		"another loopback":      {host("127.0.0.2:4711"), 403, 403},
		"a forwarded name":      {func(r *http.Request) { r.Host = "evil.example"; r.Header.Set("X-Forwarded-Host", origin) }, 403, 403},
		"own origin":            {set("Origin", "http://"+origin), 200, 200},
		"another origin":        {set("Origin", "https://evil.example"), 403, 200},
		"a null origin":         {set("Origin", "null"), 403, 200},
		"two origins":           {set("Origin", "http://"+origin, "http://"+origin), 403, 200},
		"https":                 {set("Origin", "https://"+origin), 403, 200},
		"the page itself":       {set("Sec-Fetch-Site", "same-origin"), 200, 200},
		"cross-site":            {set("Sec-Fetch-Site", "cross-site"), 403, 200},
		"same-site":             {set("Sec-Fetch-Site", "same-site"), 403, 200},
		"typed in":              {set("Sec-Fetch-Site", "none"), 403, 200},
		"no token":              {func(r *http.Request) { r.Header.Del("Authorization") }, 401, 200},
		"a wrong token":         {set("Authorization", "Bearer "+token+"x"), 401, 200},
		"half a token":          {set("Authorization", "Bearer "+token[:5]), 401, 200},
		"an empty token":        {set("Authorization", "Bearer "), 401, 200},
		"a bare token":          {set("Authorization", token), 401, 200},
		"two tokens":            {set("Authorization", "Bearer "+token, "Bearer "+token), 401, 200},
		"a token in a cookie":   {func(r *http.Request) { r.Header.Del("Authorization"); r.Header.Set("Cookie", "token="+token) }, 401, 200},
	} {
		if w := ask(s, "GET", "/api/snapshot", tt.change); w.Code != tt.data || w.Code != 200 && w.Body.Len() != 0 {
			t.Errorf("%s: the data gave %d, want %d", name, w.Code, tt.data)
		}
		if w := ask(s, "GET", "/", tt.change); w.Code != tt.page {
			t.Errorf("%s: the page gave %d, want %d", name, w.Code, tt.page)
		}
	}
	for _, name := range []string{"token", "t", "access_token"} {
		if w := ask(s, "GET", "/api/snapshot?"+name+"="+token, func(r *http.Request) { r.Header.Del("Authorization") }); w.Code != 401 {
			t.Errorf("a token in the query: %d", w.Code)
		}
	}
	if _, err := newServer(origin, s.r, Site{}); err == nil {
		t.Error("a page without a token")
	}
	if _, err := newServer(origin, nil, Site{Token: token}); err == nil {
		t.Error("a page without a reader")
	}
}

func TestWarningsAreOptionalAndOneLine(t *testing.T) {
	st := newStage(t, "a")
	s, err := newServer(origin, NewReader(st.store, scrub), Site{Wave: st.wave, Token: token, Idle: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	lock := filepath.Join(st.store.WaveDir(st.wave), "lock")
	if err := errors.Join(os.Rename(lock, lock+".old"), os.Symlink("lock.old", lock)); err != nil {
		t.Fatal(err)
	}
	if code := ask(s, "GET", "/api/snapshot", nil).Code; code != 500 {
		t.Errorf("a wave that nobody can read: %d", code)
	}
	got := ""
	log.New(warner(func(text string) { got += "<" + text + ">" }), "", 0).Print("http: a\r\n")
	if got != "<http: a>" {
		t.Errorf("%q", got)
	}
}

// The handler stays in its read until the server gives up on it, and then needs a moment to return.
func TestServeOutlivesItsRequests(t *testing.T) {
	st := newStage(t, "a")
	st.put(0, lease.Running, nil)
	r := NewReader(st.store, scrub)
	var returned atomic.Bool
	r.get = func(ctx context.Context, _ string) (lease.Lease, error) {
		<-ctx.Done()
		time.Sleep(100 * time.Millisecond)
		returned.Store(true)
		return lease.Lease{}, ctx.Err()
	}
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	ended := make(chan error, 1)
	go func() {
		ended <- Serve(t.Context(), ln, r, Site{Wave: st.wave, Token: token, Idle: 500 * time.Millisecond})
	}()
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	io.WriteString(c, "GET /api/snapshot HTTP/1.1\r\nHost: "+ln.Addr().String()+"\r\nAuthorization: Bearer "+token+"\r\n\r\n")
	if err := <-ended; err != nil || !returned.Load() || time.Since(began) > 5*time.Second {
		t.Errorf("after %s: %v, the handler returned: %v", time.Since(began), err, returned.Load())
	}
}

func TestQueriesAreStrict(t *testing.T) {
	st := newStage(t, slices.Repeat([]string{"x"}, 120)...)
	l := st.put(0, lease.Running, nil)
	st.log(l.ID, "a\nb\n")
	other := st.put(0, lease.Running, func(l *lease.Lease) { l.Wave = "w" + provider.NewLeaseID()[1:] })
	s := newSite(t, st)
	id := "/api/log?lease=" + l.ID
	for target, want := range map[string]int{
		"/api/snapshot?page=1": 200, "/api/snapshot?limit=100": 200, "/api/snapshot?limit=101": 400, "/api/snapshot?limit=0": 400, "/api/snapshot?page=-1": 400, "/api/snapshot?page=01": 400,
		"/api/snapshot?page=9223372036854775807": 200, "/api/snapshot?page=9223372036854775808": 400, "/api/snapshot?page=1&page=1": 400, "/api/snapshot?x=1": 400, "/api/snapshot?page": 400, "/api/snapshot?page=%zz": 400,
		id: 200, id + "&tail=65536": 200, id + "&tail=65537": 400, id + "&from=2": 200, id + "&from=99999999999": 200, id + "&from=-1": 400, id + "&from=+1": 400, id + "&from=0x1": 400, id + "&from=1&tail=1": 400, id + "&path=x": 400, id + "&lease=" + l.ID: 400, id + "&from=2&gen=0123456789abcdef": 200, id + "&from=2&gen=": 400, id + "&from=2&gen=x": 400, id + "&gen=0123456789abcdef": 400,
		"/api/log": 400, "/api/log?lease=": 400, "/api/log?lease=../" + l.ID: 400, "/api/log?lease=..%2f" + l.ID: 400, "/api/log?lease=" + l.ID[:20]: 400, "/api/log?lease=" + l.ID + "%00": 400, "/api/log?lease=" + strings.ToUpper(l.ID): 400,
		"/api/log?lease=" + provider.NewLeaseID(): 404, "/api/log?lease=" + other.ID: 404,
	} {
		if w := ask(s, "GET", target, nil); w.Code != want {
			t.Errorf("%s: %d, want %d", target, w.Code, want)
		}
	}
	var got page
	w := ask(s, "GET", "/api/snapshot?page=2", nil)
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || got.Total != 120 || got.Offset != 100 || len(got.Rows) != 20 || got.Rows[0].Index != 100 || got.Now.IsZero() {
		t.Errorf("%+v %v", got, err)
	}
	if text := w.Body.String(); strings.Contains(text, st.store.Dir()) || strings.Contains(text, "acct-7") {
		t.Errorf("a path or an account gets out: %s", text)
	}
	var c Chunk
	if err := json.Unmarshal(ask(s, "GET", id+"&from=2", nil).Body.Bytes(), &c); err != nil || c.Text != "b\n" || c.Next != 4 {
		t.Errorf("%+v %v", c, err)
	}
	os.RemoveAll(st.store.WaveDir(st.wave))
	s.taken = time.Time{}
	if w := ask(s, "GET", "/api/snapshot", nil); w.Code != 410 {
		t.Errorf("a wave that is gone: %d", w.Code)
	}
}

func FuzzQuery(f *testing.F) {
	for _, raw := range []string{"", "from=1", "from=1&from=2", "lease=x&tail=%31", "from=-0", ";"} {
		f.Add(raw)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		q, ok := query(raw, "lease", "from", "tail")
		if n, good := q.number("from", -1); ok && good && n < 0 && q["from"] != "" {
			t.Errorf("%q gave %d", raw, n)
		}
	})
}

func TestTooManyAtOnce(t *testing.T) {
	st := newStage(t, "a")
	l := st.put(0, lease.Running, nil)
	s := newSite(t, st)
	for range maxLogReads {
		s.logs <- struct{}{}
	}
	if w := ask(s, "GET", "/api/log?lease="+l.ID, nil); w.Code != 429 {
		t.Errorf("one log too many: %d", w.Code)
	}
	for range maxRequests {
		s.busy <- struct{}{}
	}
	if w := ask(s, "GET", "/", nil); w.Code != 503 {
		t.Errorf("one request too many: %d", w.Code)
	}
	for range maxRequests {
		<-s.busy
	}
	s.taken, s.latest = time.Now(), Snapshot{Total: 7}
	if w := ask(s, "GET", "/api/snapshot", nil); !strings.Contains(w.Body.String(), `"total":7`) {
		t.Error("two looks at the disk within half a second")
	}
	var wg sync.WaitGroup
	for range 500 {
		wg.Go(func() {
			if w := ask(s, "GET", "/api/snapshot", nil); w.Code != 200 && w.Code != 503 {
				t.Errorf("under load: %d", w.Code)
			}
		})
	}
	wg.Wait()
}

func TestServeEnds(t *testing.T) {
	st := newStage(t, "a")
	start := func(ctx context.Context, idle time.Duration) (string, chan error) {
		ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ended := make(chan error, 1)
		go func() {
			ended <- Serve(ctx, ln, NewReader(st.store, scrub), Site{Wave: st.wave, Token: token, Idle: idle, Warn: func(string) {}})
		}()
		return ln.Addr().String(), ended
	}
	wait := func(what string, ended chan error, want error) {
		t.Helper()
		select {
		case err := <-ended:
			if !errors.Is(err, want) {
				t.Errorf("%s: %v", what, err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("%s: it goes on", what)
		}
	}
	client := &http.Client{Transport: &http.Transport{}}
	defer client.CloseIdleConnections()
	get := func(addr, path, key string) int {
		t.Helper()
		r, err := http.NewRequestWithContext(t.Context(), "GET", "http://"+addr+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Authorization", "Bearer "+key)
		res, err := client.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		io.Copy(io.Discard, res.Body)
		return res.StatusCode
	}

	ctx, cancel := context.WithCancel(t.Context())
	addr, ended := start(ctx, time.Minute)
	if code := get(addr, "/api/snapshot", token); code != 200 {
		t.Errorf("the data: %d", code)
	}
	stuck, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer stuck.Close()
	io.WriteString(stuck, "GET / HT")
	cancel()
	wait("a signal", ended, context.Canceled)
	if again, err := net.Listen("tcp", addr); err != nil {
		t.Errorf("the port is still taken: %v", err)
	} else {
		again.Close()
	}

	const idle = 600 * time.Millisecond
	addr, ended = start(t.Context(), idle)
	began := time.Now()
	for range 4 { // a reader keeps it alive, and somebody without the token doesn't
		time.Sleep(idle / 2)
		get(addr, "/api/snapshot", token)
	}
	used := time.Now()
	get(addr, "/api/snapshot", "x")
	wait("nobody reads", ended, nil)
	if used.Sub(began) < idle || time.Since(used) < idle/2 {
		t.Errorf("ended after %s and %s", used.Sub(began), time.Since(used))
	}
}

// TestThePageIsPlain reads the constants, because the strict headers must never break the page.
func TestThePageIsPlain(t *testing.T) {
	for name, text := range map[string]string{"HTML": pageHTML, "CSS": pageCSS, "JS": pageJS} {
		for _, bad := range []string{"://", "innerHTML", "outerHTML", "insertAdjacent", "eval(", "Function(", "document.write", "sessionStorage", "localStorage", "indexedDB", "document.cookie", "@import", "url(", "`", "style=", "window.open", "postMessage"} {
			if strings.Contains(text, bad) {
				t.Errorf("%s has %q", name, bad)
			}
		}
	}
	if hit := regexp.MustCompile(`(?i)\son[a-z]+\s*=`).FindString(pageHTML); hit != "" {
		t.Errorf("an inline handler: %q", hit)
	}
	if strings.Count(pageHTML, "<script") != 1 || strings.Contains(pageHTML, "<form") || strings.Contains(pageHTML, "<style") {
		t.Error("an inline script, a style or a form")
	}
	for _, id := range regexp.MustCompile(`(?:at|say)\("([a-z]+)"`).FindAllStringSubmatch(pageJS, -1) {
		if !strings.Contains(pageHTML, ` id="`+id[1]+`"`) {
			t.Errorf("the script wants #%s", id[1])
		}
	}
	if !strings.Contains(pageJS, `"&gen=" + gen`) || !strings.Contains(pageJS, "gen = c.gen;") || strings.Count(pageJS, `gen = ""`) != 2 {
		t.Error("the page doesn't send the name of the log back")
	}
	strip, first := strings.Index(pageJS, "history.replaceState"), strings.Index(pageJS, "fetch(")
	if strip < 0 || strip > first || !strings.Contains(pageJS, "location.hash.slice(1)") {
		t.Error("the token stays in the address")
	}
}
