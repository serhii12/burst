package e2b

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
)

const (
	envdPort  = "49983"
	guestUser = "user"
	guestAuth = "Basic dXNlcjo=" // "user:", a name without a password

	streamType = "application/connect+json"
	fileType   = "application/octet-stream"
	readMargin = 15 * time.Second
	ackMax     = 1 << 20

	redacted = "[redacted]"
)

// The token sits in a closure, so that a dump of a struct around it shows an address and no text.
type accessToken struct{ reveal func() string }

func (t accessToken) empty() bool { return t.reveal == nil }

func (accessToken) String() string { return redacted }

func (accessToken) GoString() string { return redacted }

func (accessToken) MarshalJSON() ([]byte, error) { return []byte(`"` + redacted + `"`), nil }

func (accessToken) LogValue() slog.Value { return slog.StringValue(redacted) }

// A text that can't be a header leaves the token empty. An error would also hide the owner, and
// then nobody could delete the sandbox.
func (t *accessToken) UnmarshalJSON(b []byte) error {
	*t = accessToken{}
	var s string
	if json.Unmarshal(b, &s) != nil || s == "" {
		return nil
	}
	for _, c := range []byte(s) {
		if c <= ' ' || c > '~' {
			return nil
		}
	}
	t.reveal = func() string { return s }
	return nil
}

func envdFault(op string, err error) *provider.Fault {
	return planeFault(op, err, func(se *httpx.StatusError, _ errorReply, f *provider.Fault) {
		changes := op == "exec" || op == "put"
		switch se.Status {
		case http.StatusBadRequest:
		case http.StatusUnauthorized, http.StatusForbidden:
			f.Kind, f.Code = provider.FaultRetryable, "access_refused"
		case http.StatusNotFound:
			f.Kind, f.Code = provider.FaultTerminal, "not_found"
			if op == "exec" {
				f.Kind, f.Code = provider.FaultConfig, "old_envd"
			}
		case http.StatusNotAcceptable:
			f.Code = "encoded_reply"
		case http.StatusTooManyRequests:
			if changes {
				f.Effect = provider.EffectUncertain
			}
		case http.StatusInsufficientStorage:
			f.Kind, f.Code = provider.FaultTerminal, "no_space"
		default:
			if f.Kind == provider.FaultGone || f.Kind == provider.FaultFunds {
				*f = foreign(se.Status)
			}
		}
	})
}

// An earlier look may have found the sandbox open to the world, so look again right before a guest
// call.
func (a *Adapter) readyDetail(ctx context.Context, op string, ref provider.Ref) (accessToken, error) {
	unsent := func(f *provider.Fault) (accessToken, error) {
		f.Op, f.Effect = op, provider.EffectRejected
		return accessToken{}, f
	}
	obs, token, err := a.detail(ctx, provider.Ref{ID: ref.ID}, ref.NotAfter, true)
	if err != nil {
		return unsent(provider.AsFault(err))
	}
	switch obs.Phase {
	case provider.PhaseReady:
		return token, nil
	case provider.PhaseGone:
		return unsent(&provider.Fault{Kind: provider.FaultGone, Provider: name, Code: "sandbox_gone"})
	case provider.PhaseInactive:
		return unsent(&provider.Fault{Kind: provider.FaultInactive, Provider: name, Code: "paused"})
	}
	return unsent(&provider.Fault{Kind: provider.FaultRetryable, Provider: name, Code: "not_ready"})
}

// The edge says 502 for a sandbox that is gone, that sleeps or that only stumbled, so the control
// plane has to tell.
func (a *Adapter) classifyEnvd(ctx context.Context, op string, ref provider.Ref, err error) *provider.Fault {
	f := envdFault(op, err)
	if f.Status == http.StatusBadGateway {
		return a.corroborate(ctx, op, ref, f)
	}
	return f
}

func (a *Adapter) corroborate(ctx context.Context, op string, ref provider.Ref, f *provider.Fault) *provider.Fault {
	obs, _, err := a.detail(ctx, provider.Ref{ID: ref.ID}, time.Time{}, false)
	if err != nil {
		return f
	}
	told := *f
	switch obs.Phase {
	case provider.PhaseGone:
		told.Kind, told.Code = provider.FaultGone, "sandbox_gone"
	case provider.PhaseInactive:
		told.Kind, told.Code = provider.FaultInactive, "paused"
	default:
		return f
	}
	if told.Effect = provider.EffectUncertain; op == "get" {
		told.Effect = provider.EffectRejected
	}
	return &told
}

func (a *Adapter) admit(op string, ref provider.Ref) error {
	switch {
	case a.c.ReaperOnly:
		return provider.Reject(provider.FaultConfig, name, op, "this account is only for cleanup")
	case !validSandboxID(ref.ID):
		return provider.Reject(provider.FaultTerminal, name, op, "the sandbox ID is not valid")
	}
	return nil
}

func (a *Adapter) admitFile(op string, ref provider.Ref, path string) error {
	if err := a.admit(op, ref); err != nil {
		return err
	}
	if ref.WorkDir != workDir {
		return provider.Reject(provider.FaultTerminal, name, op, "the work directory is %q, want %s", ref.WorkDir, workDir)
	}
	if err := provider.JailPath(ref.WorkDir, path); err != nil {
		return provider.Reject(provider.FaultTerminal, name, op, "%w", err)
	}
	return nil
}

func guestHeader(ref provider.Ref, token accessToken) http.Header {
	return http.Header{"E2b-Sandbox-Id": {ref.ID}, "E2b-Sandbox-Port": {envdPort}, "X-Access-Token": {token.reveal()}}
}

// A second value can contradict the first one, and Header.Get would hide it.
func plain(h http.Header, name string) bool {
	switch values := h.Values(name); len(values) {
	case 0:
		return true
	case 1:
		return values[0] == "" || strings.EqualFold(values[0], "identity")
	}
	return false
}

func carriesStream(h http.Header) bool {
	kinds := h.Values("Content-Type")
	if len(kinds) != 1 || !plain(h, "Content-Encoding") || !plain(h, "Connect-Content-Encoding") {
		return false
	}
	kind, _, err := mime.ParseMediaType(kinds[0])
	return err == nil && kind == streamType
}

// The cloud knows no key for a command, so it is sent once.
func (a *Adapter) Exec(ctx context.Context, ref provider.Ref, cmd provider.Command) (provider.ExecResult, error) {
	var none provider.ExecResult
	if err := a.admit("exec", ref); err != nil {
		return none, err
	}
	if err := provider.CheckCommand(cmd, provider.MaxCommandBytes); err != nil {
		return none, provider.Reject(provider.FaultTerminal, name, "exec", "%w", err)
	}
	if !utf8.ValidString(cmd.Script) { // JSON would silently change it
		return none, provider.Reject(provider.FaultTerminal, name, "exec", "the script is not valid UTF-8")
	}
	seconds := provider.CeilSeconds(cmd.Timeout, 1, 90)
	frame, err := startFrame(cmd.Script, seconds)
	if err != nil {
		return none, provider.Reject(provider.FaultTerminal, name, "exec", "%w", err)
	}
	token, err := a.readyDetail(ctx, "exec", ref)
	if err != nil {
		return none, err
	}
	h := guestHeader(ref, token)
	h.Set("Content-Type", streamType)
	h.Set("Connect-Protocol-Version", "1")
	h.Set("Connect-Timeout-Ms", strconv.FormatInt((seconds+5)*1000, 10))
	h.Set("Keepalive-Ping-Interval", "50")
	h.Set("Accept-Encoding", "identity")
	h.Set("Authorization", guestAuth)
	limited, cancel := context.WithTimeout(ctx, cmd.Timeout+readMargin)
	defer cancel()
	res, err := a.start(limited, httpx.Req{Method: "POST", Path: "/process.Process/Start", Header: h, Size: int64(len(frame)), NotAfter: ref.NotAfter,
		Body: struct{ io.Reader }{bytes.NewReader(frame)}}) // net/http could rewind a plain one and send it again
	switch {
	case err == nil:
		return res, nil
	case ctx.Err() != nil:
		return none, &provider.Fault{Kind: provider.FaultCanceled, Effect: provider.AsFault(err).Effect, Provider: name, Op: "exec", Err: ctx.Err()}
	case limited.Err() != nil:
		return none, &provider.Fault{Kind: provider.FaultRetryable, Effect: provider.EffectUncertain, Provider: name, Op: "exec", Code: codeTimedOut}
	}
	f := a.classifyEnvd(ctx, "exec", ref, err)
	if f.Status == http.StatusOK && f.Code == codeUnavailable {
		f = a.corroborate(ctx, "exec", ref, f)
	}
	return none, f
}

func (a *Adapter) start(ctx context.Context, r httpx.Req) (provider.ExecResult, error) {
	resp, err := a.envd.Stream(ctx, r)
	if err != nil {
		return provider.ExecResult{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !carriesStream(resp.Header) {
		return provider.ExecResult{}, notEnvd("exec", resp.StatusCode)
	}
	return readExecStream(resp.Body, resp.ContentLength)
}

func notEnvd(op string, status int) *provider.Fault {
	return &provider.Fault{Kind: provider.FaultRetryable, Effect: provider.EffectUncertain, Provider: name, Op: op, Status: status, Code: "foreign_reply", Err: errors.New("the reply is not in the form of envd")}
}

type entryInfo struct {
	Path string `json:"path"`
	Name string `json:"name"`
	Type string `json:"type"`
}

func (a *Adapter) Put(ctx context.Context, ref provider.Ref, path string, r io.ReaderAt, size int64) error {
	if err := a.admitFile("put", ref, path); err != nil {
		return err
	}
	if size < 0 || size > 0 && r == nil {
		return provider.Reject(provider.FaultTerminal, name, "put", "no source for %d bytes", size)
	}
	token, err := a.readyDetail(ctx, "put", ref)
	if err != nil {
		return err
	}
	body := io.Reader(bytes.NewReader(nil))
	if size > 0 {
		body = io.NewSectionReader(r, 0, size)
	}
	h := guestHeader(ref, token)
	h.Set("Content-Type", fileType)
	h.Set("Accept-Encoding", "identity") // else net/http unpacks gzip and hides the header
	files, status, err := a.upload(ctx, httpx.Req{Method: "POST", Path: "/files", Query: fileQuery(path), Header: h, Body: body, Size: size, NotAfter: ref.NotAfter})
	if err != nil {
		return a.classifyEnvd(ctx, "put", ref, err)
	}
	if status != http.StatusOK || len(files) != 1 || files[0].Path != path || files[0].Type != "file" || files[0].Name == "" {
		return &provider.Fault{Kind: provider.FaultRetryable, Effect: provider.EffectUncertain, Provider: name, Op: "put", Status: status, Code: "wrong_file", Err: errors.New("the reply is about another file")}
	}
	return nil
}

func (a *Adapter) upload(ctx context.Context, r httpx.Req) (files []entryInfo, status int, err error) {
	resp, err := a.envd.Stream(ctx, r)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	if !carriesAck(resp.Header) {
		return nil, 0, notEnvd("put", resp.StatusCode)
	}
	var ack bytes.Buffer
	if _, err := httpx.CopyBody(&ack, resp, ackMax, name); err != nil {
		f := provider.AsFault(err)
		f.Status = resp.StatusCode // the cloud did answer, so this is no outage
		return nil, 0, f
	}
	if httpx.Unambiguous(ack.Bytes()) != nil {
		return nil, 0, &provider.Fault{Kind: provider.FaultTerminal, Status: resp.StatusCode, Code: "ambiguous_reply", Err: errors.New("the reply is not JSON with one value per name")}
	}
	if json.Unmarshal(ack.Bytes(), &files) != nil { // its error can quote the reply
		return nil, 0, &provider.Fault{Kind: provider.FaultTerminal, Status: resp.StatusCode, Err: errors.New("the reply is not the expected JSON")}
	}
	return files, resp.StatusCode, nil
}

func fileQuery(path string) url.Values {
	return url.Values{"path": {path}, "username": {guestUser}}
}

func (a *Adapter) Get(ctx context.Context, ref provider.Ref, path string, w io.Writer, limit int64) (int64, error) {
	if err := a.admitFile("get", ref, path); err != nil {
		return 0, err
	}
	if limit < 0 || w == nil {
		return 0, provider.Reject(provider.FaultTerminal, name, "get", "no place for %d bytes", limit)
	}
	token, err := a.readyDetail(ctx, "get", ref)
	if err != nil {
		return 0, err
	}
	h := guestHeader(ref, token)
	h.Set("Accept-Encoding", "identity")
	resp, err := a.envd.Stream(ctx, httpx.Req{Method: "GET", Path: "/files", Query: fileQuery(path), Header: h, NotAfter: ref.NotAfter})
	if err != nil {
		return 0, a.classifyEnvd(ctx, "get", ref, err)
	}
	defer resp.Body.Close()
	if !plain(resp.Header, "Content-Encoding") {
		return 0, &provider.Fault{Kind: provider.FaultTerminal, Effect: provider.EffectRejected, Provider: name, Op: "get", Status: resp.StatusCode, Code: "encoded_reply"}
	}
	if resp.StatusCode != http.StatusOK || !carriesFile(resp.Header) {
		return 0, notEnvd("get", resp.StatusCode)
	}
	return httpx.CopyBody(w, resp, limit, name)
}

func soleType(h http.Header) (kind string, ok bool) {
	switch kinds := h.Values("Content-Type"); {
	case len(kinds) == 0, len(kinds) == 1 && kinds[0] == "":
		return "", true
	case len(kinds) > 1:
		return "", false
	default:
		kind, _, err := mime.ParseMediaType(kinds[0])
		return kind, err == nil
	}
}

func carriesFile(h http.Header) bool {
	kind, ok := soleType(h)
	return ok && kind != "application/json" && kind != "text/html"
}

// net/http has taken "chunked" out of the headers, so a Transfer-Encoding that is still there is a
// strange one.
func carriesAck(h http.Header) bool {
	kind, ok := soleType(h)
	return ok && kind != "text/html" && plain(h, "Content-Encoding") && plain(h, "Transfer-Encoding")
}
