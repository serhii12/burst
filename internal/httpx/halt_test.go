package httpx

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

// wireFunc is a cloud without a socket, for tests in virtual time.
type wireFunc func(*http.Request) *http.Response

func (f wireFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r), nil }

func answer(status int, h http.Header) *http.Response {
	return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(strings.NewReader("{}"))}
}

// TestCancelReachesAQueuedRequest: the Pacer lets the second call go after 20
// seconds. A cancel during that time must keep it at home.
func TestCancelReachesAQueuedRequest(t *testing.T) {
	stop := errors.New("canceled")
	for name, tt := range map[string]struct {
		at, latest time.Duration
		cleanup    bool
		sent       int
	}{
		"early":                  {time.Second, 2 * time.Second, false, 1},
		"just before its turn":   {20*time.Second - time.Nanosecond, 20 * time.Second, false, 1},
		"never":                  {time.Hour, 20 * time.Second, false, 2},
		"a cleanup is no target": {0, 0, true, 2},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sent := 0
				c := New(Options{BaseURL: "https://x.invalid", Pacer: NewPacer(4, 1, 3), Transport: wireFunc(func(*http.Request) *http.Response { sent++; return answer(200, nil) })})
				if _, err := c.JSON(t.Context(), Req{Method: "GET", Path: "/"}, nil, 100); err != nil {
					t.Fatal(err)
				}
				start := time.Now()
				ctx := provider.WithHalt(t.Context(), func() error {
					if time.Since(start) >= tt.at {
						return stop
					}
					return nil
				})
				_, err := c.JSON(ctx, Req{Method: "POST", Path: "/", JSON: 1, Cleanup: tt.cleanup}, nil, 100)
				if sent != tt.sent || time.Since(start) > tt.latest || (err == nil) != (tt.sent == 2) {
					t.Errorf("%d requests after %s: %v", sent, time.Since(start), err)
				}
				if f := provider.AsFault(err); err != nil && (!errors.Is(err, stop) || f.Kind != provider.FaultCanceled || f.Effect != provider.EffectRejected) {
					t.Errorf("%+v", f)
				}
				if len(c.pacer.all) != 0 || len(c.pacer.general) != 0 {
					t.Error("a slot is lost")
				}
			})
		})
	}
}

// TestCancelBeforeACallThatNeedsNoWait: without a wait there is no look during
// it, so the one before the request is all that is left.
func TestCancelBeforeACallThatNeedsNoWait(t *testing.T) {
	for _, p := range []*Pacer{nil, NewPacer(4, 1, 0)} {
		sent, stop := 0, errors.New("canceled")
		c := New(Options{BaseURL: "https://x.invalid", Pacer: p, Transport: wireFunc(func(*http.Request) *http.Response { sent++; return answer(200, nil) })})
		ctx := provider.WithHalt(t.Context(), func() error { return stop })
		if _, err := c.JSON(ctx, Req{Method: "POST", Path: "/", JSON: 1, Replay: true}, nil, 100); !errors.Is(err, stop) || sent != 0 {
			t.Errorf("%d requests, %v", sent, err)
		}
		if _, err := c.JSON(ctx, Req{Method: "DELETE", Path: "/", Cleanup: true}, nil, 100); err != nil || sent != 1 {
			t.Errorf("the cleanup was stopped: %v", err)
		}
	}
}

func TestCancelReachesACallThatWaitsForASlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, start := NewPacer(1, 0, 0), time.Now()
		release, err := p.Acquire(t.Context(), false)
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		stop := errors.New("canceled")
		_, err = p.Acquire(provider.WithHalt(t.Context(), func() error { return stop }), false)
		if !errors.Is(err, stop) || time.Since(start) != haltLook {
			t.Errorf("%v after %s", err, time.Since(start))
		}
	})
}

func TestNothingLeavesAtTheCutoff(t *testing.T) {
	for _, tt := range []struct {
		cutoff time.Duration
		sent   int
	}{{20 * time.Second, 1}, {20*time.Second + time.Nanosecond, 2}} {
		synctest.Test(t, func(t *testing.T) {
			sent := 0
			c := New(Options{BaseURL: "https://x.invalid", Pacer: NewPacer(4, 1, 3), Transport: wireFunc(func(*http.Request) *http.Response { sent++; return answer(200, nil) })})
			c.JSON(t.Context(), Req{Method: "GET", Path: "/"}, nil, 100)
			_, err := c.JSON(t.Context(), Req{Method: "POST", Path: "/", NotAfter: time.Now().Add(tt.cutoff)}, nil, 100)
			if sent != tt.sent || (err == nil) != (tt.sent == 2) {
				t.Errorf("cutoff %s: %d requests, %v", tt.cutoff, sent, err)
			}
		})
	}
}

// TestLongerWaitInTheBodyWins: the header allows a quick retry, the body doesn't.
func TestLongerWaitInTheBodyWins(t *testing.T) {
	for _, tt := range []struct {
		body time.Duration
		sent int
		took time.Duration
	}{{90 * time.Second, 1, 0}, {2 * time.Second, 3, 4 * time.Second}, {0, 3, 2 * time.Second}} {
		for _, status := range []int{429, 503} {
			synctest.Test(t, func(t *testing.T) {
				sent, start := 0, time.Now()
				c := New(Options{
					BaseURL:   "https://x.invalid",
					Transport: wireFunc(func(*http.Request) *http.Response { sent++; return answer(status, http.Header{"Retry-After": {"1"}}) }),
					Fault: func(*StatusError) *provider.Fault {
						return &provider.Fault{Kind: provider.FaultRetryable, RetryAt: time.Now().Add(tt.body)}
					},
				})
				ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
				defer cancel()
				if _, err := c.JSON(ctx, Req{Method: "GET", Path: "/", Replay: true}, nil, 100); err == nil || sent != tt.sent || time.Since(start) != tt.took {
					t.Errorf("%d with %s in the body: %d requests in %s, %v", status, tt.body, sent, time.Since(start), err)
				}
			})
		}
	}
}
