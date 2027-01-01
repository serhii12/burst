package daytona

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
)

const (
	codeForeign    = "foreign_reply"
	codeUnproven   = "unproven_404"
	codeRetired    = "route_retired"
	codeIncomplete = "incomplete_reply"
)

type refusal struct {
	status       int
	code, source string
	wait         time.Duration
}

func (r refusal) daemon() bool { return r.source == "DAYTONA_DAEMON" }

func readRefusal(se *httpx.StatusError) (refusal, bool) {
	body := read(se.Body)
	r := refusal{status: se.Status, code: need[string](body, "code"), source: need[string](body, "source")}
	need[string](body, "message")
	r.wait = time.Duration(min(max(either[int64](body, "retry_after_seconds"), 0), 86400)) * time.Second
	return r, body.err() == nil && r.code != ""
}

// word lets only these codes out, because a cloud can put anything into that field.
func (r refusal) word() string {
	const known = " UNAUTHORIZED FORBIDDEN FEATURE_NOT_ENABLED ENTITLEMENT_REQUIRED ORG_SUSPENDED PROJECT_BUDGET_EXCEEDED PAYMENT_REQUIRED" +
		" BAD_REQUEST CREATE_TTL_OUT_OF_RANGE DEFAULT_IMAGE_NOT_CONFIGURED CREATE_BODY_TOO_LARGE PAYLOAD_TOO_LARGE UNKNOWN_REGION REGION_MISMATCH REGION_REQUIRED" +
		" IDEMPOTENCY_KEY_REQUIRED IDEMPOTENCY_KEY_REUSED NOT_FOUND IMAGE_NOT_FOUND IMAGE_NOT_READY REGION_UNAVAILABLE CONFLICT" +
		" RATE_LIMITED TOO_MANY_REQUESTS OVERLOADED LIMIT_EXCEEDED DELETE_LOCK_TIMEOUT SEARCH_NOT_CONFIGURED SEARCH_UNAVAILABLE" +
		" PLACEMENT_UNAVAILABLE SERVICE_UNAVAILABLE SANDBOX_WAKING SANDBOX_NOT_RUNNING SANDBOX_START_FAILED" +
		" FILE_NOT_FOUND FILE_ACCESS_DENIED INVALID_FILE_PATH ATOMIC_UPLOAD_UNSUPPORTED PROCESS_NOT_FOUND PROCESS_START_FAILED CURSOR_EXPIRED "
	if strings.Contains(known, " "+r.code+" ") {
		return strings.ToLower(r.code)
	}
	return "other_refusal"
}

func (r refusal) fault(kind provider.FaultKind, effect provider.FaultEffect) provider.Fault {
	return provider.Fault{Kind: kind, Effect: effect, Code: r.word(), RetryAfter: r.wait}
}

// An unknown route answers with the same 404 as a deleted sandbox, so neither a 404 nor a 410 is ever
// a proof here.
func controlRule(op string, r refusal) provider.Fault {
	const sure, unsure = provider.EffectRejected, provider.EffectUncertain
	if r.source != "DAYTONA_API" && r.source != "DAYTONA_ROUTER" || r.status == http.StatusUnauthorized && r.code != "UNAUTHORIZED" {
		return foreign(r.status)
	}
	if r.code == "IDEMPOTENCY_KEY_REUSED" { // an earlier request stands behind it
		return r.fault(provider.FaultTerminal, unsure)
	}
	switch r.status {
	case http.StatusUnauthorized:
		return r.fault(provider.FaultAuth, sure)
	case http.StatusPaymentRequired:
		return r.fault(provider.FaultFunds, sure)
	case http.StatusForbidden:
		if r.code == "FEATURE_NOT_ENABLED" || r.code == "ENTITLEMENT_REQUIRED" {
			return r.fault(provider.FaultConfig, sure)
		}
		return r.fault(provider.FaultAuth, sure)
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity, http.StatusNotImplemented:
		return r.fault(provider.FaultConfig, sure)
	case http.StatusNotFound:
		if op == "create" || op == "list" || op == "preflight" {
			return r.fault(provider.FaultConfig, sure)
		}
		return provider.Fault{Kind: provider.FaultRetryable, Effect: unsure, Code: codeUnproven}
	case http.StatusGone:
		return provider.Fault{Kind: provider.FaultConfig, Effect: unsure, Code: codeRetired}
	case http.StatusConflict:
		switch {
		case op == "delete":
			return r.fault(provider.FaultRetryable, unsure)
		case r.code == "REGION_UNAVAILABLE":
			return r.fault(provider.FaultCapacity, sure)
		case r.code == "IMAGE_NOT_READY":
			return r.fault(provider.FaultRetryable, sure)
		}
		return r.fault(provider.FaultConfig, unsure)
	case http.StatusTooManyRequests:
		switch r.code {
		case "LIMIT_EXCEEDED":
			return r.fault(provider.FaultCapacity, sure)
		case "DELETE_LOCK_TIMEOUT":
			return r.fault(provider.FaultRetryable, unsure)
		}
		return r.fault(provider.FaultRateLimited, sure)
	case http.StatusRequestTimeout:
		return r.fault(provider.FaultRetryable, unsure)
	case http.StatusServiceUnavailable:
		if op == "create" {
			return r.fault(provider.FaultCapacity, unsure)
		}
	}
	if r.status >= 500 {
		return r.fault(provider.FaultRetryable, unsure)
	}
	return r.fault(provider.FaultConfig, unsure)
}

// Nothing here says that the sandbox is gone or that the key is bad, because only the control plane
// knows both.
func toolboxRule(op string, r refusal) provider.Fault {
	effect := provider.EffectUncertain
	if op == "get" {
		effect = provider.EffectRejected
	}
	switch {
	case r.daemon() && r.status < 500 && r.status != http.StatusRequestTimeout:
		return r.fault(provider.FaultTerminal, effect)
	case r.source == "DAYTONA_PROXY" && (r.code == "SANDBOX_NOT_RUNNING" || r.code == "SANDBOX_START_FAILED"):
		return r.fault(provider.FaultInactive, effect)
	case !r.daemon() && r.source != "DAYTONA_PROXY" && r.source != "DAYTONA_API" && r.source != "DAYTONA_ROUTER":
		return foreign(r.status)
	case r.status == http.StatusUnauthorized, r.status == http.StatusForbidden:
		return provider.Fault{Kind: provider.FaultRetryable, Effect: provider.EffectRejected, Code: "token_refused"}
	case r.status == http.StatusNotFound:
		return provider.Fault{Kind: provider.FaultRetryable, Effect: effect, Code: codeUnproven}
	case r.status == http.StatusTooManyRequests:
		return r.fault(provider.FaultRateLimited, effect)
	case r.status == http.StatusRequestTimeout, r.status >= 500:
		return r.fault(provider.FaultRetryable, effect)
	}
	return r.fault(provider.FaultTerminal, effect)
}

func foreign(status int) provider.Fault {
	f := provider.Fault{Kind: provider.FaultRetryable, Effect: provider.EffectUncertain, Code: codeForeign}
	if status == http.StatusTooManyRequests {
		f.Kind = provider.FaultRateLimited
	}
	return f
}

func toFault(op string, err error, rule func(string, refusal) provider.Fault) *provider.Fault {
	known := false
	f := httpx.ToFault(name, op, err, func(se *httpx.StatusError, f *provider.Fault) {
		r, ok := readRefusal(se)
		if known = ok; ok {
			*f = rule(op, r)
		} else {
			*f = foreign(se.Status)
		}
	})
	if _, replied := errors.AsType[*httpx.StatusError](err); replied && !known {
		f.Code = codeForeign
	}
	// net/http quotes the bytes of a broken reply, so only what this machine says itself stays.
	dial, local := errors.AsType[*net.OpError](f.Err)
	switch {
	case errors.Is(f.Err, context.Canceled):
		f.Err = context.Canceled
	case errors.Is(f.Err, context.DeadlineExceeded):
		f.Err = context.DeadlineExceeded
	case f.Kind == provider.FaultRetryable && f.Code == "" && !(local && dial.Op == "dial"):
		f.Err = errors.New("the connection broke")
	}
	return f
}

func controlFault(op string, err error) *provider.Fault { return toFault(op, err, controlRule) }

func toolboxFault(op string, err error) *provider.Fault { return toFault(op, err, toolboxRule) }

// It is no outage: the cloud did answer, but nobody may trust what it said.
func incomplete(op string, status int, err error) *provider.Fault {
	return &provider.Fault{Provider: name, Op: op, Status: status, Code: codeIncomplete, Err: err}
}
