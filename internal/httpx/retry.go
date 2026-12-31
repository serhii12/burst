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

func (s callStage) uncertain() bool { return s == callRetryUncertain || s == callFailedUncertain }

type attempt struct {
	err    error
	status int
	fault  provider.Fault
	pause  time.Duration
	unsent bool
	over   bool
}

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

type callRetry struct {
	stage  callStage
	replay bool
	tries  int
	last   attempt
	prior  bool
	answer attempt
}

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
