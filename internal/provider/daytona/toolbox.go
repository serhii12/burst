package daytona

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
)

const (
	tokenLife   = 300 // seconds
	tokenLeast  = 60
	tokenMargin = 30 * time.Second // longer than one held request
	maxToken    = 16 << 10
	holdLimit   = 20 * time.Second
	readMargin  = 30 * time.Second
	idlePause   = 200 * time.Millisecond
	maxLogPages = 64

	codeTimedOut  = "timed_out"
	codeTruncated = "truncated"
	codeBadLog    = "bad_log"
)

// The token sits in a closure, so that a dump of a struct around it shows an address and no text.
type token struct{ reveal func() string }

func (token) String() string   { return "" }
func (token) GoString() string { return "" }

// A guest is the toolbox of one sandbox. It can have the host of the control plane, so the two are
// told apart by the credential and the route.
type guest struct {
	http  *httpx.Client
	until time.Time
}

func (a *Adapter) open(id string, number uint64, t token, until time.Time) *guest {
	return &guest{until: until, http: httpx.New(httpx.Options{
		BaseURL: a.c.ToolboxURL + "/" + url.PathEscape(id), Transport: a.checkpoint(id, number), Pacer: a.c.Pacer, UserAgent: a.c.UserAgent,
		Auth:  func(h http.Header) { h.Set("Authorization", "Bearer "+t.reveal()) },
		Fault: func(se *httpx.StatusError) *provider.Fault { return toolboxFault("", se) },
	})}
}

func (g *guest) check(op string, r httpx.Req) error {
	if strings.HasPrefix(r.Path, "/processes") || strings.HasPrefix(r.Path, "/files/") {
		return nil
	}
	return provider.Reject(provider.FaultTerminal, name, op, "the token is only for commands and files")
}

func (g *guest) ask(ctx context.Context, op string, r httpx.Req, want int, limit int64) (record, error) {
	if err := g.check(op, r); err != nil {
		return record{}, err
	}
	r.Strict = true
	return fetch(ctx, g.http, op, r, want, limit, toolboxFault)
}

func (g *guest) stream(ctx context.Context, op string, r httpx.Req) (*http.Response, error) {
	if err := g.check(op, r); err != nil {
		return nil, err
	}
	resp, err := g.http.Stream(ctx, r)
	if err != nil {
		return nil, toolboxFault(op, err)
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, unexpected(op, resp.StatusCode)
	}
	return resp, nil
}

func (b *control) mint(r record, asked time.Duration) (token, time.Time, string) {
	text, until := need[string](r, "access_token"), r.whenever("expires_at").at
	operations, ports := r.texts("operations"), maybe[[]int64](r, "ports") // no ports field means all ports
	slices.Sort(operations)
	sum, now := sha256.Sum256([]byte(text)), time.Now()
	switch {
	case subtle.ConstantTimeCompare(sum[:], b.sum[:]) == 1:
		return token{}, until, "key_as_token"
	case r.err() != nil || need[string](r, "token_type") != "Bearer" || len(text) < 8 || len(text) > maxToken || strings.ContainsFunc(text, func(c rune) bool { return c <= ' ' || c > '~' }):
		return token{}, until, "bad_token"
	case !slices.Equal(operations, []string{"toolbox:exec", "toolbox:fs"}) || ports == nil || len(*ports) != 0:
		return token{}, until, "wider_token"
	case !until.After(now) || until.After(now.Add(min(asked, tokenLife*time.Second))):
		return token{}, until, "bad_token_expiry"
	}
	return token{reveal: func() string { return text }}, until, ""
}

// A call is one operation of the caller. It keeps the key and the admission of its first request to the
// last one, also when somebody changes the key file or looks at the sandbox again in between.
type call struct {
	a      *Adapter
	b      *control
	op     string
	id     string
	number uint64
}

// begin wants a sandbox that Inspect has found ready in this process. The engine goes on with a proven
// owner also after an isolation fault, so a proof alone must not open the toolbox.
func (a *Adapter) begin(ctx context.Context, op string, ref provider.Ref) (*call, error) {
	b, err := a.bind(ctx, op)
	if err != nil {
		return nil, err
	}
	adm, err := a.approved(ref.ID, 0, tokenLeast*time.Second)
	if err != nil {
		return nil, toolboxFault(op, err)
	}
	return &call{a: a, b: b, op: op, id: ref.ID, number: adm.number}, nil
}

// A policy that isn't proven takes the token along, so that the next command reads it again.
func (c *call) guest(ctx context.Context, notAfter time.Time, fresh bool) (*guest, error) {
	adm, err := c.a.approved(c.id, c.number, tokenLeast*time.Second)
	if err != nil {
		return nil, toolboxFault(c.op, err)
	}
	g := adm.client
	usable := g != nil && time.Until(g.until) > tokenMargin
	if usable && !fresh {
		return g, nil
	}
	unsent := func(err error) (*guest, error) {
		f := c.corroborate(ctx, provider.AsFault(err))
		f.Op, f.Effect = c.op, provider.EffectRejected
		return nil, f
	}
	p, err := c.a.policy(ctx, c.b, c.op, c.id, notAfter)
	if err != nil {
		c.a.drop(c.id, g)
		return unsent(err)
	}
	if v := c.a.sealed(p); v.phase != provider.PhaseReady {
		kind := provider.FaultRetryable
		if c.a.drop(c.id, g); v.fatal() {
			c.a.evict(c.id)
			kind = v.kind
		}
		return nil, &provider.Fault{Kind: kind, Effect: provider.EffectRejected, Provider: name, Op: c.op, Code: v.code}
	}
	if adm, err = c.a.approved(c.id, c.number, tokenLeast*time.Second); err != nil {
		return nil, toolboxFault(c.op, err)
	}
	if usable {
		return g, nil
	}
	life := min(int64(time.Until(adm.until)/time.Second), tokenLife)
	if !notAfter.IsZero() {
		life = min(life, max(int64(time.Until(notAfter)/time.Second), tokenLeast))
	}
	line := c.b.over(c.a.checkpoint(c.id, c.number))
	r, err := c.a.askOver(ctx, c.b, line, c.op, httpx.Req{Method: "POST", Path: "/sandboxes/" + url.PathEscape(c.id) + "/access-token", NotAfter: notAfter,
		JSON: mintRequest{Operations: []string{"toolbox:exec", "toolbox:fs"}, Ports: []int{}, TTL: life}}, http.StatusCreated, replyMax)
	flawed := func(status int, code string) (*guest, error) {
		return nil, &provider.Fault{Kind: provider.FaultIsolation, Effect: provider.EffectAccepted, Provider: name, Op: c.op, Status: status, Code: code}
	}
	if err != nil {
		if f := provider.AsFault(err); garbled(f) {
			return flawed(f.Status, "bad_token")
		}
		return unsent(err)
	}
	t, until, flaw := c.b.mint(r, time.Duration(life)*time.Second)
	if flaw != "" {
		return flawed(http.StatusCreated, flaw)
	}
	g = c.a.open(c.id, c.number, t, until)
	c.a.lend(c.id, c.number, g)
	if _, err := c.a.approved(c.id, c.number, 0); err != nil {
		return nil, toolboxFault(c.op, err)
	}
	return g, nil
}

// A 404 or a conflict can mean that the sandbox has ended. Only the control plane knows.
func (c *call) corroborate(ctx context.Context, f *provider.Fault) *provider.Fault {
	if f.Status != http.StatusNotFound && f.Status != http.StatusConflict || f.Kind == provider.FaultTerminal || f.Kind == provider.FaultInactive {
		return f
	}
	m, err := c.a.machine(ctx, c.b, c.op, c.id, false)
	if err != nil || m.odd() || m.status == "running" {
		return f
	}
	return &provider.Fault{Kind: provider.FaultInactive, Effect: f.Effect, Provider: name, Op: c.op, Status: f.Status, Code: "sandbox_ended"}
}

func (c *call) explain(ctx context.Context, g *guest, err error) *provider.Fault {
	f := provider.AsFault(err)
	if refusedKey(f) || f.Code == codeUnproven {
		c.a.drop(c.id, g)
	}
	if f.Code != codeUnproven {
		return f
	}
	return c.corroborate(ctx, f)
}

func (a *Adapter) local(op string, ref provider.Ref) error {
	switch {
	case a.c.ReaperOnly:
		return provider.Reject(provider.FaultConfig, name, op, "this account is only for cleanup")
	case !sandboxID(ref.ID):
		return provider.Reject(provider.FaultTerminal, name, op, "the sandbox ID is not valid")
	}
	return nil
}

func (a *Adapter) localFile(op string, ref provider.Ref, path string) error {
	if err := a.local(op, ref); err != nil {
		return err
	}
	if err := provider.JailPath(ref.WorkDir, path); err != nil {
		return provider.Reject(provider.FaultTerminal, name, op, "%w", err)
	}
	if !utf8.ValidString(path) {
		return provider.Reject(provider.FaultTerminal, name, op, "the path is not valid UTF-8")
	}
	return nil
}

type execStage uint8

const (
	execRuns   execStage = iota // the end of a wait says nothing about the process
	execDrains                  // it has ended, and a part of its output is still there
	execDone
)

// A transcript collects one command. Its output counts only when the process has exited by itself and
// the log has said that nothing follows.
type transcript struct {
	stage  execStage
	id     string
	tag    string
	exit   int
	stdout []byte
	stderr []byte
	cursor string
	seen   map[string]bool // the places where a page has ended
	frames map[string]bool
	pages  int
	idle   bool
}

func (t *transcript) fault(kind provider.FaultKind, code string) error {
	return &provider.Fault{Kind: kind, Provider: name, Op: "exec", Status: http.StatusOK, Code: code}
}

func (t *transcript) process(r record) error {
	id, state, cut := need[string](r, "id"), need[string](r, "state"), need[bool](r, "truncatedHead")
	reason, exit, signal := either[string](r, "reason"), maybe[int32](r, "exitCode"), either[string](r, "signal")
	filled[string](r, "kind", "cwd", "stdin", "keepLogs", "createdAt")
	r.inner("logs")
	if tag := need[string](r, "tag"); r.err() != nil || !plainID(id) || t.id != "" && t.id != id || tag != t.tag {
		return t.fault(provider.FaultTerminal, "wrong_process")
	}
	t.id, t.idle = id, state != "terminal"
	switch {
	case cut:
		return t.fault(provider.FaultTerminal, codeTruncated)
	case state != "terminal":
		return nil
	case reason == "timed_out":
		return t.fault(provider.FaultRetryable, codeTimedOut)
	case reason != "exited" || exit == nil || signal != "":
		return t.fault(provider.FaultRetryable, "process_lost")
	}
	t.stage, t.exit = execDrains, int(*exit)
	return nil
}

// A frame that comes twice would double a part of the output.
func (t *transcript) page(r record) error {
	frames, next, cut, end := r.rows("frames"), need[string](r, "nextCursor"), need[bool](r, "truncatedHead"), need[bool](r, "eof")
	last := t.cursor
	for _, f := range frames {
		filled[int64](f, "timestamp")
		last = need[string](f, "cursor")
		text, channel := need[string](f, "data"), need[string](f, "channel")
		data, err := base64.StdEncoding.Strict().DecodeString(text)
		if r.err() != nil || err != nil || strings.ContainsAny(text, "\r\n") || last == "" || t.frames[last] {
			return t.fault(provider.FaultTerminal, codeBadLog)
		}
		t.frames[last] = true
		switch channel {
		case "stdout":
			if t.stdout = append(t.stdout, data...); len(t.stdout) > provider.MaxExecOutput {
				return t.fault(provider.FaultTerminal, codeTruncated)
			}
		case "stderr": // a slice of data would keep the whole frame in memory
			if t.stderr = append(t.stderr, provider.Tail(data)...); len(t.stderr) > 2*provider.MaxStderr {
				t.stderr = t.stderr[:copy(t.stderr, provider.Tail(t.stderr))]
			}
		case "setup":
		default:
			return t.fault(provider.FaultTerminal, codeBadLog)
		}
	}
	stuck := len(frames) > 0 && (next == "" || t.seen[next])
	back := next != "" && next != last && (t.seen[next] || t.frames[next])
	switch t.pages++; {
	case cut:
		return t.fault(provider.FaultTerminal, codeTruncated)
	case r.err() != nil || t.pages > maxLogPages || stuck || back:
		return t.fault(provider.FaultTerminal, codeBadLog)
	case end && t.stage == execDrains:
		t.stage = execDone
	}
	t.idle = len(frames) == 0
	if t.cursor = cmp.Or(next, t.cursor); t.cursor != "" {
		t.seen[t.cursor] = true
	}
	return nil
}

// The cloud knows no key for a command, so it is sent once. A lost reply leaves it uncertain.
func (a *Adapter) Exec(ctx context.Context, ref provider.Ref, cmd provider.Command) (provider.ExecResult, error) {
	var none provider.ExecResult
	if err := a.local("exec", ref); err != nil {
		return none, err
	}
	if err := provider.CheckCommand(cmd, provider.MaxCommandBytes); err != nil {
		return none, provider.Reject(provider.FaultTerminal, name, "exec", "%w", err)
	}
	if !utf8.ValidString(cmd.Script) { // JSON would silently change it
		return none, provider.Reject(provider.FaultTerminal, name, "exec", "the script is not valid UTF-8")
	}
	c, err := a.begin(ctx, "exec", ref)
	if err != nil {
		return none, err
	}
	g, err := c.guest(ctx, ref.NotAfter, false)
	if err != nil {
		return none, err
	}
	limited, cancel := context.WithTimeout(ctx, cmd.Timeout+readMargin)
	defer cancel()
	t := &transcript{tag: cmd.CallID, seen: map[string]bool{}, frames: map[string]bool{}}
	err = c.launch(limited, g, ref.NotAfter, cmd, t)
	for err == nil && t.stage != execDone {
		err = c.follow(limited, t)
	}
	switch {
	case err == nil:
		return provider.ExecResult{Completed: true, Exit: t.exit, Stdout: t.stdout, Stderr: provider.Tail(t.stderr)}, nil
	case ctx.Err() != nil:
		return none, &provider.Fault{Kind: provider.FaultCanceled, Effect: provider.AsFault(err).Effect, Provider: name, Op: "exec", Err: ctx.Err()}
	case limited.Err() != nil:
		return none, &provider.Fault{Kind: provider.FaultRetryable, Provider: name, Op: "exec", Code: codeTimedOut}
	}
	return none, err
}

func hold(ctx context.Context) string {
	left := holdLimit
	if end, ok := ctx.Deadline(); ok {
		left = min(left, max(time.Until(end), time.Millisecond))
	}
	return strconv.FormatInt(left.Milliseconds(), 10)
}

func (c *call) launch(ctx context.Context, g *guest, notAfter time.Time, cmd provider.Command, t *transcript) error {
	r, err := g.ask(ctx, "exec", httpx.Req{Method: "POST", Path: "/processes", Query: url.Values{"waitMs": {hold(ctx)}, "logs": {"base64"}}, NotAfter: notAfter,
		JSON: processRequest{Argv: []string{"bash", "--noprofile", "--norc", "-c", cmd.Script}, Timeout: cmd.Timeout.Milliseconds(), Tag: cmd.CallID}}, http.StatusCreated, logMax)
	if err != nil {
		return c.explain(ctx, g, err)
	}
	if err := t.process(r); err != nil {
		return err
	}
	if logs, ok := r.inner("logs"); ok {
		return t.page(logs)
	}
	return nil
}

func (c *call) follow(ctx context.Context, t *transcript) error {
	if t.idle { // a cloud that answers at once must not be asked without a pause
		rest := time.NewTimer(idlePause)
		defer rest.Stop()
		select {
		case <-rest.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	// A long command outlives its token. The time limit of the caller was for the command itself.
	g, err := c.guest(ctx, time.Time{}, false)
	if err != nil {
		f := provider.AsFault(err)
		f.Effect = provider.EffectUncertain
		return f
	}
	look := func(path string, q url.Values) (record, error) {
		r, err := g.ask(ctx, "exec", httpx.Req{Method: "GET", Path: "/processes/" + url.PathEscape(t.id) + path, Query: q, Replay: true}, http.StatusOK, logMax)
		if err != nil {
			f := c.explain(ctx, g, err)
			f.Effect = provider.EffectUncertain
			return r, f
		}
		return r, nil
	}
	if t.stage == execDrains {
		q := url.Values{"encoding": {"base64"}}
		if t.cursor != "" {
			q.Set("cursor", t.cursor)
		}
		r, err := look("/logs", q)
		if err != nil {
			return err
		}
		return t.page(r)
	}
	r, err := look("/wait", url.Values{"timeoutMs": {hold(ctx)}})
	if err != nil {
		return err
	}
	// Its words say nothing, because the end of a wait and the end of a process have the same one.
	either[string](r, "reason")
	either[string](r, "signal")
	if either[int32](r, "exitCode"); r.err() != nil {
		return t.fault(provider.FaultTerminal, "wrong_process")
	}
	r, err = look("", nil)
	if err != nil {
		return err
	}
	if err := t.process(r); err != nil {
		return err
	}
	if logs, ok := r.inner("logs"); ok { // the route of the logs brings these frames again, so nobody keeps them here
		return (&transcript{seen: map[string]bool{}, frames: map[string]bool{}}).page(logs)
	}
	return nil
}

// form returns what stands before and after the file, so that the file itself is never in memory.
func form() (kind string, before, after []byte, err error) {
	var b bytes.Buffer
	w := multipart.NewWriter(&b)
	_, err = w.CreateFormFile("file", "payload")
	split := b.Len()
	err = errors.Join(err, w.Close())
	return w.FormDataContentType(), b.Bytes()[:split], b.Bytes()[split:], err
}

func (a *Adapter) Put(ctx context.Context, ref provider.Ref, path string, r io.ReaderAt, size int64) error {
	if err := a.localFile("put", ref, path); err != nil {
		return err
	}
	if size < 0 || size > 0 && r == nil {
		return provider.Reject(provider.FaultTerminal, name, "put", "no source for %d bytes", size)
	}
	kind, before, after, err := form()
	if err != nil {
		return provider.Reject(provider.FaultTerminal, name, "put", "%w", err)
	}
	c, err := a.begin(ctx, "put", ref)
	if err != nil {
		return err
	}
	g, err := c.guest(ctx, ref.NotAfter, true)
	if err != nil {
		return err
	}
	file := io.Reader(bytes.NewReader(nil))
	if size > 0 {
		file = io.NewSectionReader(r, 0, size)
	}
	resp, err := g.stream(ctx, "put", httpx.Req{
		Method: "POST", Path: "/files/upload", Query: url.Values{"path": {path}, "atomic": {"true"}}, Header: http.Header{"Content-Type": {kind}}, NotAfter: ref.NotAfter,
		Body: io.MultiReader(bytes.NewReader(before), file, bytes.NewReader(after)), Size: int64(len(before)) + size + int64(len(after)),
	})
	if err != nil {
		return c.explain(ctx, g, err)
	}
	resp.Body.Close()
	info, err := g.ask(ctx, "put", httpx.Req{Method: "GET", Path: "/files/info", Query: url.Values{"path": {path}}, Replay: true}, http.StatusOK, replyMax)
	if err != nil {
		f := c.explain(ctx, g, err)
		f.Effect = provider.EffectUncertain
		return f
	}
	filled[string](info, "name", "mode", "modTime", "modifiedAt", "owner", "group", "permissions")
	if need[string](info, "path") != path || need[bool](info, "isDir") || need[int64](info, "size") != size || info.err() != nil {
		return &provider.Fault{Kind: provider.FaultRetryable, Provider: name, Op: "put", Status: http.StatusOK, Code: "wrong_file", Err: errors.New("the sandbox has another file than the one that was sent")}
	}
	return nil
}

func (a *Adapter) Get(ctx context.Context, ref provider.Ref, path string, w io.Writer, limit int64) (int64, error) {
	if err := a.localFile("get", ref, path); err != nil {
		return 0, err
	}
	if limit < 0 || w == nil {
		return 0, provider.Reject(provider.FaultTerminal, name, "get", "no place for %d bytes", limit)
	}
	c, err := a.begin(ctx, "get", ref)
	if err != nil {
		return 0, err
	}
	g, err := c.guest(ctx, ref.NotAfter, false)
	if err != nil {
		return 0, err
	}
	resp, err := g.stream(ctx, "get", httpx.Req{Method: "GET", Path: "/files/download", Query: url.Values{"path": {path}}, Header: http.Header{"Accept-Encoding": {"identity"}}, NotAfter: ref.NotAfter})
	if err != nil {
		return 0, c.explain(ctx, g, err)
	}
	defer resp.Body.Close()
	if !plainFile(resp.Header) {
		return 0, unexpected("get", resp.StatusCode)
	}
	n, err := httpx.CopyBody(w, resp, limit, name)
	if err != nil {
		return n, toolboxFault("get", err)
	}
	return n, nil
}

func plainFile(h http.Header) bool {
	kinds, codings := h.Values("Content-Type"), h.Values("Content-Encoding")
	if len(kinds) != 1 || len(codings) > 1 || len(codings) == 1 && codings[0] != "" && !strings.EqualFold(codings[0], "identity") || len(h.Values("Content-Range")) != 0 {
		return false
	}
	kind, _, err := mime.ParseMediaType(kinds[0])
	return err == nil && kind == "application/octet-stream"
}
