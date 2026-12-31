package httpx

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

const (
	maxRetries     = 2
	maxInlineRetry = 3 * time.Second
)

// callStage is how far one call has come. The words clean and uncertain say whether a try
// may have reached the provider, which no later refusal can take back.
type callStage uint8

const (
	callReady callStage = iota
	callRetryClean
	callRetryUncertain
	callSucceeded
	callFailedClean
	callFailedUncertain
)

func (s callStage) terminal() bool { return s >= callSucceeded }

// uncertain reports whether some try may have had an effect.
func (s callStage) uncertain() bool { return s == callRetryUncertain || s == callFailedUncertain }

// attempt is the end of one try. Its meaning is read once, from an error that nobody has
// changed yet.
type attempt struct {
	err    error // nil after a good reply
	status int   // outside of 2xx, or 0 when the error is no such reply
	fault  provider.Fault
	pause  time.Duration // that the provider asked for
	unsent bool          // the call was stopped in its pause, so nothing left
	over   bool          // the context has ended
}

// read gives the meaning of a try that ended with err.
func (c *Client) read(ctx context.Context, err error) attempt {
	a := attempt{err: err, over: ctx.Err() != nil}
	if err == nil {
		return a
	}
	se, ok := errors.AsType[*StatusError](err)
	if !ok {
		a.fault = *provider.AsFault(err)
		a.pause = a.fault.Wait(time.Now())
		return a
	}
	now := time.Now()
	a.status, a.fault = se.Status, *c.fault(se)
	a.pause = max(ParseRetryAfter(se.Header, now), a.fault.Wait(now))
	return a
}

// transient reports whether another try can go better, and soon enough to wait for it here.
// A 5xx that surely changed nothing, such as "no capacity", is for the caller to handle.
func (a attempt) transient() bool {
	switch a.status {
	case 0:
		return a.fault.Kind == provider.FaultRetryable && a.pause <= maxInlineRetry
	case http.StatusTooManyRequests:
		return a.pause > 0 && a.pause <= maxInlineRetry
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return a.fault.Effect != provider.EffectRejected && a.pause <= maxInlineRetry
	}
	return false
}

// callRetry is one call over all its tries.
type callRetry struct {
	stage  callStage
	replay bool // the request may be sent twice
	tries  int  // that have ended
	last   attempt
	prior  bool    // a try before the last one may have had an effect
	answer attempt // the first failure that was no outage, if any
}

// after returns the call as it stands when one more try has ended with a. A call that is
// over stays as it is.
func (s callRetry) after(a attempt) callRetry {
	if s.stage.terminal() {
		return s
	}
	s.prior, s.last = s.stage.uncertain(), a
	if a.err == nil {
		s.stage = callSucceeded
		return s
	}
	if s.answer.err == nil && !a.fault.Outage() {
		s.answer = a
	}
	uncertain := s.prior || !a.unsent && a.fault.Effect != provider.EffectRejected
	again := s.replay && s.tries < maxRetries && !a.over && !a.unsent && a.transient()
	s.tries++
	switch {
	case again && uncertain:
		s.stage = callRetryUncertain
	case again:
		s.stage = callRetryClean
	case uncertain:
		s.stage = callFailedUncertain
	default:
		s.stage = callFailedClean
	}
	return s
}

// verdict is the error of a failed call. The last one counts, unless it is an outage and an
// earlier try got an answer. Only here an error changes, because nobody reads it again.
func (s callRetry) verdict(now time.Time) error {
	end, prior, pause := s.last, s.prior, time.Duration(0)
	if s.answer.err != nil && s.last.fault.Outage() {
		end, prior, pause = s.answer, s.stage.uncertain(), s.last.fault.Wait(now)
	}
	if se, ok := errors.AsType[*StatusError](end.err); ok {
		se.PriorUncertain = prior
	} else if f, ok := errors.AsType[*provider.Fault](end.err); ok {
		f.RetryAfter = max(f.RetryAfter, pause)
		if s.stage.uncertain() {
			f.Effect = provider.EffectUncertain
		}
	}
	return end.err
}
