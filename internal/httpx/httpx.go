// Package httpx is the Module for bounded HTTPS calls to a sandbox cloud.
//
// Its Interface has two calls, JSON and Stream. Its Implementation never
// follows a redirect, never reads a proxy variable, caps every reply, retries
// only what the caller marked as safe, and never puts a header, a body or a
// URL in an error.
package httpx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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

const (
	maxRetries     = 2
	maxInlineRetry = 3 * time.Second
	defaultErrBody = 64 << 10
)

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

// Req is one request.
type Req struct {
	Method string
	Path   string // below the base URL. A full https URL only with NoAuth
	Query  url.Values
	Header http.Header
	JSON   any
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
	Header http.Header
	Body   []byte // nil when it was over the limit or broke off
	// PriorUncertain is set when an earlier try of the same call may have
	// reached the provider, so a clean refusal now proves nothing.
	PriorUncertain bool
}

// Error implements error.
func (e *StatusError) Error() string { return fmt.Sprintf("HTTP %d", e.Status) }

// JSON sends r and decodes the reply into out, which may be nil. It ignores unknown fields.
// An outage in a later try never hides that an earlier one got an answer.
func (c *Client) JSON(ctx context.Context, r Req, out any, maxResp int64) (*Meta, error) {
	var payload []byte
	if r.JSON != nil {
		var err error
		if payload, err = json.Marshal(r.JSON); err != nil {
			return nil, local("encode request: %w", err)
		}
	}
	uncertain := false
	var answer error // the first failure that was no outage
	for try := 0; ; try++ {
		meta, err := c.once(ctx, r, payload, out, maxResp)
		if err == nil {
			return meta, nil
		}
		wait, again := c.retryable(err)
		if f, ok := errors.AsType[*provider.Fault](err); ok && f.Effect == provider.EffectUncertain {
			uncertain = true
		}
		if se, ok := errors.AsType[*StatusError](err); ok {
			se.PriorUncertain = uncertain
			if down(se.Status) && c.fault(se).Effect == provider.EffectRejected {
				again = false
			} else if down(se.Status) {
				uncertain = true
			}
		}
		if answer == nil && !c.read(err).Outage() {
			answer = err
		}
		if !again || !r.Replay || r.Body != nil || try >= maxRetries || ctx.Err() != nil {
			return nil, c.verdict(err, answer, uncertain)
		}
		if wait == 0 {
			wait = 200*time.Millisecond + rand.N(1300*time.Millisecond)
		}
		if err := sleep(ctx, wait); err != nil {
			return nil, c.verdict(transport(err), answer, uncertain)
		}
	}
}

// down reports whether status says that the cloud itself is in trouble. Nothing above 599
// is a status of HTTP.
func down(status int) bool { return status >= 500 && status <= 599 }

// read gives the meaning of a failed try.
func (c *Client) read(err error) *provider.Fault {
	if se, ok := errors.AsType[*StatusError](err); ok {
		return c.fault(se)
	}
	return provider.AsFault(err)
}

// verdict picks the error of a whole call. The last one counts, unless it is an outage and
// an earlier try got an answer. The pause that the outage asks for stays.
func (c *Client) verdict(last, answer error, uncertain bool) error {
	if out := c.read(last); answer != nil && out.Outage() {
		last = answer
		if se, ok := errors.AsType[*StatusError](last); ok {
			se.PriorUncertain = uncertain
		} else if f, ok := errors.AsType[*provider.Fault](last); ok {
			f.RetryAfter = max(f.RetryAfter, out.Wait(time.Now()))
		}
	}
	if f, ok := errors.AsType[*provider.Fault](last); ok && uncertain {
		f.Effect = provider.EffectUncertain
	}
	return last
}

func (c *Client) once(ctx context.Context, r Req, payload []byte, out any, maxResp int64) (*Meta, error) {
	resp, err := c.send(ctx, r, payload)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResp+1))
	if err != nil {
		f := transport(err)
		f.Status = resp.StatusCode // the cloud did answer, so this is no outage
		return nil, f
	}
	if int64(len(body)) > maxResp {
		return nil, &provider.Fault{Kind: provider.FaultTerminal, Status: resp.StatusCode, Err: fmt.Errorf("reply is larger than %d bytes", maxResp)}
	}
	if r.Strict {
		if err := Unambiguous(body); err != nil {
			return nil, &provider.Fault{Kind: provider.FaultTerminal, Status: resp.StatusCode, Code: "ambiguous_reply", Err: errors.New("the reply is not JSON with one value per name")}
		}
	}
	if out != nil {
		if err := json.Unmarshal(body, out); err != nil {
			// The text of a JSON error can quote the reply, so drop it.
			return nil, &provider.Fault{Kind: provider.FaultTerminal, Status: resp.StatusCode, Err: errors.New("reply is not the expected JSON")}
		}
	}
	return &Meta{Status: resp.StatusCode, Header: resp.Header}, nil
}

// Stream sends r once and returns the open reply. The caller closes the body.
// A status outside 2xx becomes a StatusError.
func (c *Client) Stream(ctx context.Context, r Req) (*http.Response, error) {
	var payload []byte
	if r.JSON != nil {
		var err error
		if payload, err = json.Marshal(r.JSON); err != nil {
			return nil, local("encode request: %w", err)
		}
	}
	return c.send(ctx, r, payload)
}

func (c *Client) send(ctx context.Context, r Req, payload []byte) (*http.Response, error) {
	target, err := c.target(r)
	if err != nil {
		return nil, err
	}
	var body io.Reader
	size := int64(0)
	switch {
	case payload != nil:
		body, size = bytes.NewReader(payload), int64(len(payload))
		if !r.Replay {
			// net/http resends a request by itself when it can rewind the body and
			// sees an Idempotency-Key. An opaque reader can't be rewound.
			body = struct{ io.Reader }{body}
		}
	case r.Body != nil:
		if r.Size < 0 {
			return nil, local("request body has no known size")
		}
		if size = r.Size; size > 0 {
			body = r.Body
		}
	}
	req, err := http.NewRequestWithContext(ctx, r.Method, target, body)
	if err != nil {
		return nil, local("request is not valid") // the cause may quote a signed URL
	}
	req.ContentLength = size
	for k, v := range r.Header {
		req.Header[http.CanonicalHeaderKey(k)] = v
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	} else if r.Body != nil && req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/octet-stream")
	}
	req.Header.Set("User-Agent", c.agent)
	if c.auth != nil && !r.NoAuth {
		c.auth(req.Header)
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
		return nil, &StatusError{Status: resp.StatusCode, Header: resp.Header, Body: raw}
	}
	resp.Body = &pacedBody{ReadCloser: resp.Body, release: sync.OnceFunc(release)}
	return resp, nil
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

// retryable reports whether err is transient, and the wait that the provider
// asked for in a header or in the body.
func (c *Client) retryable(err error) (time.Duration, bool) {
	if f, ok := errors.AsType[*provider.Fault](err); ok {
		return 0, f.Kind == provider.FaultRetryable
	}
	se, ok := errors.AsType[*StatusError](err)
	if !ok {
		return 0, false
	}
	now := time.Now()
	wait := max(ParseRetryAfter(se.Header, now), c.fault(se).Wait(now))
	switch se.Status {
	case http.StatusTooManyRequests:
		return wait, wait > 0 && wait <= maxInlineRetry
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return wait, wait <= maxInlineRetry
	}
	return 0, false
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

// ParseRetryAfter reads Retry-After as seconds or as a date. A longer wait in the
// body wins over the header.
func ParseRetryAfter(h http.Header, now time.Time, bodySeconds ...float64) time.Duration {
	const ceiling = 24 * time.Hour
	wait := time.Duration(0)
	longest := func(s float64) {
		if s > 0 { // false for NaN
			wait = max(wait, time.Duration(min(s, ceiling.Seconds())*float64(time.Second)))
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
