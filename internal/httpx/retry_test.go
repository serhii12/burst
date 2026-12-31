package httpx

import (
	"errors"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

// answered is a try that ended with a status.
func answered(status int, kind provider.FaultKind, effect provider.FaultEffect, pause time.Duration) attempt {
	return attempt{err: &StatusError{Status: status}, status: status, fault: provider.Fault{Kind: kind, Effect: effect, Status: status}, pause: pause}
}

// broke is a try that ended without a status.
func broke(kind provider.FaultKind, effect provider.FaultEffect) attempt {
	f := provider.Fault{Kind: kind, Effect: effect}
	return attempt{err: &f, fault: f}
}

func TestEachTryMovesTheCall(t *testing.T) {
	const second = time.Second
	var (
		lost    = broke(provider.FaultRetryable, provider.EffectUncertain)
		unsent  = broke(provider.FaultRetryable, provider.EffectRejected)
		late    = broke(provider.FaultTerminal, provider.EffectRejected)
		away    = answered(503, provider.FaultRetryable, provider.EffectUncertain, 0)
		full    = answered(503, provider.FaultCapacity, provider.EffectRejected, 0)
		broken  = answered(500, provider.FaultRetryable, provider.EffectUncertain, 0)
		limited = answered(429, provider.FaultRateLimited, provider.EffectRejected, second)
		unclear = answered(429, provider.FaultRateLimited, provider.EffectUncertain, second)
		denied  = answered(402, provider.FaultFunds, provider.EffectRejected, 0)
		stopped = attempt{err: errors.New("canceled"), fault: provider.Fault{Kind: provider.FaultCanceled}, unsent: true}
		ended   = away
		patient = away
		waiting = lost
	)
	ended.over, patient.pause, waiting.pause = true, maxInlineRetry+1, maxInlineRetry+1
	for name, tt := range map[string]struct {
		once  bool // the request must not be sent twice
		tries []attempt
		want  callStage
	}{
		"nothing yet":                       {false, nil, callReady},
		"good":                              {false, []attempt{{}}, callSucceeded},
		"good after an outage":              {false, []attempt{away, {}}, callSucceeded},
		"never sent":                        {false, []attempt{unsent}, callRetryClean},
		"never sent three times":            {false, []attempt{unsent, unsent, unsent}, callFailedClean},
		"cut":                               {false, []attempt{lost}, callRetryUncertain},
		"cut, not to be repeated":           {true, []attempt{lost}, callFailedUncertain},
		"never sent, not to be repeated":    {true, []attempt{unsent}, callFailedClean},
		"the doubt stays":                   {false, []attempt{lost, unsent}, callRetryUncertain},
		"the doubt stays until the end":     {false, []attempt{lost, denied}, callFailedUncertain},
		"refused":                           {false, []attempt{denied}, callFailedClean},
		"too late":                          {false, []attempt{late}, callFailedClean},
		"away three times":                  {false, []attempt{away, away, away}, callFailedUncertain},
		"cut, with a long wait":             {false, []attempt{waiting}, callFailedUncertain},
		"away for long":                     {false, []attempt{patient}, callFailedUncertain},
		"away, and the time is up":          {false, []attempt{ended}, callFailedUncertain},
		"no such 5xx is passing":            {false, []attempt{broken}, callFailedUncertain},
		"full":                              {false, []attempt{full}, callFailedClean},
		"full after a cut":                  {false, []attempt{lost, full}, callFailedUncertain},
		"full after an outage":              {false, []attempt{away, full}, callFailedUncertain},
		"limited":                           {false, []attempt{limited}, callRetryClean},
		"limited, effect unknown":           {false, []attempt{unclear}, callRetryUncertain},
		"limited, effect unknown, refused":  {false, []attempt{unclear, denied}, callFailedUncertain},
		"stopped in the pause":              {false, []attempt{limited, stopped}, callFailedClean},
		"stopped in the pause, with doubts": {false, []attempt{away, stopped}, callFailedUncertain},
		"a good call is over":               {false, []attempt{{}, denied}, callSucceeded},
		"a failed call is over":             {false, []attempt{denied, {}}, callFailedClean},
	} {
		call := callRetry{replay: !tt.once}
		for _, a := range tt.tries {
			call = call.after(a)
		}
		if call.stage != tt.want {
			t.Errorf("%s: stage %d, want %d", name, call.stage, tt.want)
		}
	}
}

// TestOnlyTheVerdictChangesAnError: a mark that is set too early changes what the next
// reader makes of the reply.
func TestOnlyTheVerdictChangesAnError(t *testing.T) {
	first, last := answered(503, provider.FaultRetryable, provider.EffectUncertain, 0), answered(402, provider.FaultFunds, provider.EffectRejected, 0)
	call := callRetry{replay: true}.after(first).after(last)
	for _, a := range []attempt{first, last} {
		if se, ok := errors.AsType[*StatusError](a.err); !ok || se.PriorUncertain {
			t.Errorf("%+v changed before the end", a.err)
		}
	}
	se, ok := errors.AsType[*StatusError](call.verdict(time.Now()))
	if !ok || se.Status != 402 || !se.PriorUncertain {
		t.Errorf("%+v", se)
	}
	alone := callRetry{replay: true}.after(answered(500, provider.FaultRetryable, provider.EffectUncertain, 0))
	if se, ok := errors.AsType[*StatusError](alone.verdict(time.Now())); !ok || se.PriorUncertain {
		t.Errorf("there was no earlier try: %+v", se)
	}
}

// TestARefusalIsReadOnceAndNotRepeated: the cloud first breaks, then says that it surely did
// nothing. That 5xx is the caller's to handle, however the call began.
func TestARefusalIsReadOnceAndNotRepeated(t *testing.T) {
	classify := func(se *StatusError, f *provider.Fault) {
		switch string(se.Body) {
		case `"full"`:
			f.Kind, f.Effect = provider.FaultCapacity, provider.EffectRejected
		case `"unknown"`:
			f.Effect, f.RetryAfter = provider.EffectUncertain, time.Second
		}
	}
	for name, tt := range map[string]struct {
		replies []step
		sent    int
	}{
		"full at once":             {[]step{{status: 503, body: `"full"`}}, 1},
		"an outage, then full":     {[]step{{status: 502, body: "{}"}, {status: 503, body: `"full"`}}, 2},
		"no reply, then full":      {[]step{{}, {status: 503, body: `"full"`}}, 2},
		"unknown, then no funds":   {[]step{{status: 429, body: `"unknown"`}, {status: 402, body: "{}"}}, 2},
		"an outage, then no funds": {[]step{{status: 503, body: "{}"}, {status: 402, body: "{}"}}, 2},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				wire, read := &steps{list: tt.replies}, 0
				c := New(Options{BaseURL: "https://x.invalid", Transport: wire, Fault: func(se *StatusError) *provider.Fault {
					if read++; se.PriorUncertain {
						t.Error("the mark was set before the reply was read")
					}
					return ToFault("x", "", se, classify)
				}})
				_, err := c.JSON(t.Context(), Req{Method: "POST", Path: "/", Replay: true}, nil, 100)
				statuses := 0
				for _, r := range tt.replies {
					if r.status != 0 {
						statuses++
					}
				}
				if wire.sent != tt.sent || read != statuses {
					t.Errorf("%d requests, want %d, and %d reads of %d replies", wire.sent, tt.sent, read, statuses)
				}
				want := provider.EffectUncertain
				if tt.sent == 1 {
					want = provider.EffectRejected
				}
				if f := ToFault("x", "create", err, classify); f.Effect != want {
					t.Errorf("effect %d: %+v", f.Effect, f)
				}
			})
		})
	}
}

// TestAFaultOfTheReaderAsksForItsPause: a reply inside 2xx can hold a refusal of its own. Its
// wait counts like Retry-After, and a long one is for the caller to handle.
func TestAFaultOfTheReaderAsksForItsPause(t *testing.T) {
	for name, tt := range map[string]struct {
		kind   provider.FaultKind
		status int
		after  time.Duration
		replay bool
		sent   int
	}{
		"no wait":              {provider.FaultRetryable, 503, 0, true, 3},
		"a short wait":         {provider.FaultRetryable, 503, maxInlineRetry, true, 3},
		"a long wait":          {provider.FaultRetryable, 503, maxInlineRetry + time.Millisecond, true, 1},
		"a refusal":            {provider.FaultConfig, 400, 0, true, 1},
		"not to be repeated":   {provider.FaultRetryable, 503, 0, false, 1},
		"no status of its own": {provider.FaultRetryable, 0, 0, true, 3},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				wire := &steps{list: []step{{status: 200, body: "x"}}}
				start := time.Now()
				_, err := New(Options{BaseURL: "https://x.invalid", Transport: wire}).Call(t.Context(), Req{Method: "POST", Path: "/", Raw: []byte("a"), Replay: tt.replay}, func(*http.Response) error {
					return &provider.Fault{Kind: tt.kind, Status: tt.status, RetryAfter: tt.after}
				})
				want := tt.status
				if want == 0 {
					want = 200
				}
				if f := provider.AsFault(err); f == nil || f.Status != want || f.Kind != tt.kind || wire.sent != tt.sent || tt.after > 0 && time.Since(start) != time.Duration(tt.sent-1)*tt.after {
					t.Errorf("%d requests in %s: %+v", wire.sent, time.Since(start), f)
				}
			})
		})
	}
}
