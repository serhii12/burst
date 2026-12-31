// Package httpx is the Module for bounded HTTPS calls to a sandbox cloud.
//
// Its Interface has three calls: JSON, Call for a reply that the caller reads by
// itself, and Stream for one that stays open. Its Implementation never follows a
// redirect, never reads a proxy variable, caps every reply that it reads, retries
// only what the caller marked as safe, and never puts a header, a body or a URL
// in an error.
package httpx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

const defaultErrBody = 64 << 10

// Options configures a Client.
type Options struct {
	BaseURL    string
	Auth       func(h http.Header) // never applied when Req.NoAuth is set
	Transport  http.RoundTripper   // nil means NewTransport()
	Pacer      *Pacer              // optional, shared by one account
	UserAgent  string
	MaxErrBody int64
	// Fault reads an error reply. A 5xx that surely changed nothing, such as "no
	// capacity", is not sent again here. Nor is a reply that asks for a long wait.
	Fault func(*StatusError) *provider.Fault
}

// Client sends requests to one base URL.
type Client struct {
	base   string
	auth   func(h http.Header)
	wire   http.RoundTripper // no http.Client, which would read the target of a redirect
	pacer  *Pacer
	agent  string
	maxErr int64
	fault  func(*StatusError) *provider.Fault
}

// NewTransport returns a transport with TLS 1.2 or newer, 15s TCP keepalive and
// no proxy, so credentials can't leave through an ambient proxy variable.
func NewTransport() *http.Transport {
	d := &net.Dialer{
		Timeout:         15 * time.Second,
		KeepAliveConfig: net.KeepAliveConfig{Enable: true, Idle: 15 * time.Second, Interval: 15 * time.Second},
	}
	return &http.Transport{
		Proxy:             nil,
		DialContext:       d.DialContext,
		ForceAttemptHTTP2: true,
		// Find a connection that died while the laptop slept.
		HTTP2:                  &http.HTTP2Config{SendPingTimeout: 15 * time.Second, PingTimeout: 15 * time.Second},
		TLSHandshakeTimeout:    15 * time.Second,
		IdleConnTimeout:        90 * time.Second,
		MaxIdleConnsPerHost:    16,
		ExpectContinueTimeout:  time.Second,
		MaxResponseHeaderBytes: 64 << 10,
	}
}

// New builds a Client.
func New(o Options) *Client {
	if o.Transport == nil {
		o.Transport = NewTransport()
	}
	if o.UserAgent == "" {
		o.UserAgent = "burst"
	}
	if o.MaxErrBody <= 0 {
		o.MaxErrBody = defaultErrBody
	}
	if o.Fault == nil {
		o.Fault = func(se *StatusError) *provider.Fault { return ToFault("", "", se, nil) }
	}
	return &Client{
		base:   strings.TrimRight(o.BaseURL, "/"),
		auth:   o.Auth,
		wire:   o.Transport,
		pacer:  o.Pacer,
		agent:  o.UserAgent,
		maxErr: o.MaxErrBody,
		fault:  o.Fault,
	}
}

// Req is one request. At most one of JSON, Raw and Body is set.
type Req struct {
	Method string
	Path   string // below the base URL. A full https URL only with NoAuth
	Query  url.Values
	Header http.Header
	JSON   any
	Raw    []byte // a complete body of any media type, see Content-Type in Header
	Body   io.Reader
	Size   int64 // exact length, required with Body
	// Replay marks a request that is safe to send twice: a GET, or a mutation
	// with a verified idempotency key.
	Replay bool
	// Strict refuses a reply that names a field twice. Set it where the answer
	// decides whether a sandbox exists or whose it is.
	Strict  bool
	NoAuth  bool // presigned URL: send no credential
	Cleanup bool // use the reserved cleanup lane of the Pacer
	// NotAfter stops a request whose turn comes too late. It is checked after
	// the Pacer and before every resend. Zero means no limit.
	NotAfter time.Time
}

// Meta is the status and the headers of a successful reply.
type Meta struct {
	Status int
	Header http.Header
}

// StatusError is a reply outside 2xx. Its text never shows the body. The
// Adapter reads Body to find the provider code.
type StatusError struct {
	Status int
	Header http.Header // Retry-After, Date and Should-Retry, and with Req.NoAuth also Location
	Body   []byte      // without the credential, nil when it was over the limit or broke off
	// PriorUncertain is set when an earlier try of the same call may have
	// reached the provider, so a clean refusal now proves nothing.
	PriorUncertain bool
}

// Error implements error.
func (e *StatusError) Error() string { return fmt.Sprintf("HTTP %d", e.Status) }

// JSON sends r and decodes the reply into out, which may be nil. It ignores unknown fields.
// An outage in a later try never hides that an earlier one got an answer.
func (c *Client) JSON(ctx context.Context, r Req, out any, maxResp int64) (*Meta, error) {
	return c.Call(ctx, r, func(resp *http.Response) error {
		body, err := io.ReadAll(io.LimitReader(resp.Body, maxResp+1))
		if err != nil {
			return err
		}
		if int64(len(body)) > maxResp {
			return &provider.Fault{Kind: provider.FaultTerminal, Err: fmt.Errorf("reply is larger than %d bytes", maxResp)}
		}
		if r.Strict {
			if err := Unambiguous(body); err != nil {
				return &provider.Fault{Kind: provider.FaultTerminal, Code: "ambiguous_reply", Err: errors.New("the reply is not JSON with one value per name")}
			}
		}
		if out != nil {
			if err := json.Unmarshal(body, out); err != nil {
				// The text of a JSON error can quote the reply, so drop it.
				return &provider.Fault{Kind: provider.FaultTerminal, Err: errors.New("reply is not the expected JSON")}
			}
		}
		return nil
	})
}

// Call sends r and hands each reply inside 2xx to read, which must not keep it. It sends r
// again by the rules of JSON. A fault of read is one try, and so is a body that breaks off.
func (c *Client) Call(ctx context.Context, r Req, read func(*http.Response) error) (*Meta, error) {
	payload, err := r.payload()
	if err != nil {
		return nil, err
	}
	call := callRetry{replay: r.Replay && r.Body == nil}
	for {
		meta, err := c.once(ctx, r, payload, read)
		call = call.after(c.read(ctx, err))
		switch {
		case call.stage == callSucceeded:
			return meta, nil
		case call.stage.terminal():
			return nil, call.verdict(time.Now())
		}
		wait := call.last.pause
		if wait == 0 {
			wait = 200*time.Millisecond + rand.N(1300*time.Millisecond)
		}
		if err := sleep(ctx, wait); err != nil {
			f := transport(err)
			return nil, call.after(attempt{err: f, fault: *f, unsent: true}).verdict(time.Now())
		}
	}
}

// once closes the reply before it returns, so no pause keeps a slot of the Pacer.
func (c *Client) once(ctx context.Context, r Req, payload []byte, read func(*http.Response) error) (*Meta, error) {
	resp, err := c.send(ctx, r, payload)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if read != nil {
		if err := read(resp); err != nil {
			f, ok := errors.AsType[*provider.Fault](err)
			if !ok {
				f = transport(err)
			}
			if f.Status == 0 {
				f.Status = resp.StatusCode // the cloud did answer, so this is no outage
			}
			return nil, f
		}
	}
	return &Meta{Status: resp.StatusCode, Header: resp.Header}, nil
}

// Stream sends r once and returns the open reply. The caller closes the body.
// A status outside 2xx becomes a StatusError.
func (c *Client) Stream(ctx context.Context, r Req) (*http.Response, error) {
	payload, err := r.payload()
	if err != nil {
		return nil, err
	}
	return c.send(ctx, r, payload)
}

// payload returns a body that is complete in memory, or nil.
func (r Req) payload() ([]byte, error) {
	if r.JSON != nil && r.Raw != nil || r.Body != nil && (r.JSON != nil || r.Raw != nil) {
		return nil, local("request sets more than one body")
	}
	if r.JSON == nil {
		return r.Raw, nil
	}
	payload, err := json.Marshal(r.JSON)
	if err != nil {
		return nil, local("encode request: %w", err)
	}
	return payload, nil
}

func (c *Client) send(ctx context.Context, r Req, payload []byte) (*http.Response, error) {
	target, err := c.target(r)
	if err != nil {
		return nil, err
	}
	var body io.Reader
	size := int64(0)
	switch {
	case len(payload) > 0:
		body, size = bytes.NewReader(payload), int64(len(payload))
	case r.Body != nil:
		if r.Size < 0 {
			return nil, local("request body has no known size")
		}
		if size = r.Size; size > 0 {
			body = r.Body
		}
	}
	if body != nil && !r.Replay {
		// net/http resends a request by itself when it can rewind the body and
		// sees an Idempotency-Key. An opaque reader can't be rewound.
		body = struct{ io.Reader }{body}
	}
	req, err := http.NewRequestWithContext(ctx, r.Method, target, body)
	if err != nil {
		return nil, local("request is not valid") // the cause may quote a signed URL
	}
	req.ContentLength = size
	for k, v := range r.Header {
		req.Header[http.CanonicalHeaderKey(k)] = v
	}
	if r.JSON != nil {
		req.Header.Set("Content-Type", "application/json")
	} else if (r.Raw != nil || r.Body != nil) && req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/octet-stream")
	}
	req.Header.Set("User-Agent", c.agent)
	if c.auth != nil && !r.NoAuth {
		c.auth(req.Header)
	}
	if size == 0 && !r.Replay && resends(req) {
		// Only here, because an opaque body of a PUT or a POST goes out in chunks, and a store
		// behind a signed URL refuses an empty file like that. A GET still announces no body.
		req.Body = io.NopCloser(struct{ io.Reader }{http.NoBody})
	}
	release, err := c.turn(ctx, r.Cleanup)
	if err != nil {
		return nil, &provider.Fault{Kind: provider.FaultCanceled, Effect: provider.EffectRejected, Err: err}
	}
	if !r.NotAfter.IsZero() && !time.Now().Before(r.NotAfter) {
		release()
		return nil, &provider.Fault{Kind: provider.FaultTerminal, Effect: provider.EffectRejected, Code: provider.CodeTooLate, Err: errors.New("the sandbox is too close to its expiry")}
	}
	resp, err := c.wire.RoundTrip(req)
	if err != nil {
		release()
		return nil, transport(err)
	}
	if resp.StatusCode/100 != 2 {
		defer release()
		defer resp.Body.Close()
		raw, err := io.ReadAll(io.LimitReader(resp.Body, c.maxErr+1))
		if err != nil || int64(len(raw)) > c.maxErr {
			raw = nil // the first part alone can look like a clear reply
		}
		header := timing(resp.Header)
		if r.NoAuth { // only a request without a credential may learn where a redirect goes
			if to := resp.Header["Location"]; len(to) > 0 {
				header["Location"] = to
			}
		} else if c.auth != nil {
			raw = c.scrub(raw)
		}
		return nil, &StatusError{Status: resp.StatusCode, Header: header, Body: raw}
	}
	resp.Body = &pacedBody{ReadCloser: resp.Body, release: sync.OnceFunc(release)}
	return resp, nil
}

const (
	minCredential = 8 // shorter texts, such as "Bearer", are no secret
	redacted      = "[redacted]"
)

// scrub takes the credential of c out of an error reply, because a cloud may echo it. A body
// that isn't JSON goes as a whole, since nobody reads it.
func (c *Client) scrub(raw []byte) []byte {
	if !json.Valid(raw) {
		return nil
	}
	var secrets []string
	probe := http.Header{}
	c.auth(probe)
	delete(probe, "X-Boat-Org") // a public name, and a part of honest messages
	for _, values := range probe {
		for _, v := range values {
			for _, secret := range append([]string{v}, strings.Fields(v)...) {
				if len(secret) < minCredential {
					continue
				}
				if strings.ContainsFunc(secret, func(r rune) bool { return r < 0x20 || strings.ContainsRune(`"\<>&`, r) }) {
					return nil // JSON can spell it in several ways
				}
				secrets = append(secrets, secret)
			}
		}
	}
	raw = eachText(raw, func(text string) string {
		for _, secret := range secrets {
			text = strings.ReplaceAll(text, secret, redacted)
			// SafeCode drops odd characters later, which would join the parts of a split key.
			if whole := plain(secret); len(whole) >= minCredential && strings.Contains(plain(text), whole) {
				return redacted
			}
		}
		return text
	})
	for _, secret := range secrets { // a key of digits can also be a number
		raw = bytes.ReplaceAll(raw, []byte(secret), []byte(redacted))
	}
	return raw
}

// timing keeps the three headers about time that a caller reads. Each is written anew from its
// meaning, so that no text of the cloud gets through.
func timing(from http.Header) http.Header {
	kept := http.Header{}
	if t, err := http.ParseTime(from.Get("Date")); err == nil {
		kept.Set("Date", t.UTC().Format(http.TimeFormat))
	}
	after := strings.TrimSpace(from.Get("Retry-After"))
	if s, err := strconv.ParseFloat(after, 64); err == nil && !math.IsInf(s, 0) || errors.Is(err, strconv.ErrRange) {
		if s > 0 { // false for NaN
			// Whole milliseconds, because a long fraction could spell a key of digits.
			s = max(1, math.Round(min(s, maxWait.Seconds())*1000)) / 1000
			kept.Set("Retry-After", strconv.FormatFloat(s, 'f', -1, 64))
		}
	} else if t, err := http.ParseTime(after); err == nil {
		kept.Set("Retry-After", t.UTC().Format(http.TimeFormat))
	}
	switch strings.ToLower(strings.TrimSpace(from.Get("Should-Retry"))) {
	case "true":
		kept.Set("Should-Retry", "true")
	case "false":
		kept.Set("Should-Retry", "false")
	}
	return kept
}

// plain drops each character that provider.SafeCode drops.
func plain(text string) string {
	return strings.Map(func(r rune) rune {
		if provider.SafeCode(string(r)) == "" {
			return -1
		}
		return r
	}, text)
}

// eachText passes each string and name of a valid JSON value through change, without its escapes.
// A text that change leaves alone keeps its spelling.
func eachText(raw []byte, change func(string) string) []byte {
	var out []byte
	for len(raw) > 0 {
		size := 1
		if raw[0] == '"' {
			for raw[size] != '"' {
				if raw[size] == '\\' {
					size++
				}
				size++
			}
			size++
		}
		part, text := raw[:size], ""
		if size > 1 && json.Unmarshal(part, &text) == nil {
			if changed := change(text); changed != text {
				part, _ = json.Marshal(changed) // a string always has a spelling
			}
		}
		out, raw = append(out, part...), raw[size:]
	}
	return out
}

// resends reports whether net/http may send req, which has no body, twice by itself. For that
// it wants only the name of the key in the header, so one without a value counts too.
func resends(req *http.Request) bool {
	switch req.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodTrace:
		return true
	}
	_, keyed := req.Header["Idempotency-Key"]
	_, extended := req.Header["X-Idempotency-Key"]
	return keyed || extended
}

// turn waits for the Pacer. The check of ctx has the last word, because it may
// have changed during the wait. It never stops a cleanup.
func (c *Client) turn(ctx context.Context, cleanup bool) (release func(), err error) {
	if cleanup {
		ctx = provider.WithHalt(ctx, nil)
	}
	release, err = c.pacer.Acquire(ctx, cleanup)
	if err != nil {
		return nil, err
	}
	if err := provider.Halted(ctx); err != nil {
		release()
		return nil, err
	}
	return release, nil
}

func (c *Client) target(r Req) (string, error) {
	target := c.base + r.Path
	if strings.Contains(r.Path, "://") {
		if !r.NoAuth || !strings.HasPrefix(r.Path, "https://") {
			return "", local("a full URL needs https and no credential")
		}
		target = r.Path
	}
	if len(r.Query) > 0 {
		target += "?" + r.Query.Encode()
	}
	return target, nil
}

// pacedBody gives the Pacer slot back at the first Close.
type pacedBody struct {
	io.ReadCloser
	release func() // does nothing the second time
}

// Close implements io.Closer.
func (b *pacedBody) Close() error {
	defer b.release()
	return b.ReadCloser.Close()
}

func local(format string, args ...any) *provider.Fault {
	return &provider.Fault{Kind: provider.FaultTerminal, Effect: provider.EffectRejected, Err: fmt.Errorf(format, args...)}
}

// transport maps a network error. It strips the URL, which can be presigned. A
// failed dial proves that the provider never saw the request.
func transport(err error) *provider.Fault {
	if ue, ok := errors.AsType[*url.Error](err); ok {
		err = ue.Err
	}
	f := &provider.Fault{Kind: provider.FaultRetryable, Err: err}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		f.Kind = provider.FaultCanceled
	}
	if op, ok := errors.AsType[*net.OpError](err); ok && op.Op == "dial" {
		f.Effect = provider.EffectRejected
	}
	return f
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

const maxWait = 24 * time.Hour // that a cloud can ask for

// ParseRetryAfter reads Retry-After as seconds or as a date. A longer wait in the
// body wins over the header.
func ParseRetryAfter(h http.Header, now time.Time, bodySeconds ...float64) time.Duration {
	wait := time.Duration(0)
	longest := func(s float64) {
		if s > 0 { // false for NaN
			wait = max(wait, time.Duration(min(s, maxWait.Seconds())*float64(time.Second)))
		}
	}
	v := strings.TrimSpace(h.Get("Retry-After"))
	if s, err := strconv.ParseFloat(v, 64); err == nil {
		longest(s)
	} else if t, err := http.ParseTime(v); err == nil {
		longest(t.Sub(now).Seconds())
	}
	for _, s := range bodySeconds {
		longest(s)
	}
	return wait
}
