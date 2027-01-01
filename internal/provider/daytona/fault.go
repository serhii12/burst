package daytona

import (
	"context"
	"errors"
	"net"
	"net/http"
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
	switch r.code {
	case "UNAUTHORIZED":
		return "unauthorized"
	case "FORBIDDEN":
		return "forbidden"
	case "FEATURE_NOT_ENABLED":
		return "feature_not_enabled"
	case "ENTITLEMENT_REQUIRED":
		return "entitlement_required"
	case "ORG_SUSPENDED":
		return "org_suspended"
	case "PROJECT_BUDGET_EXCEEDED":
		return "project_budget_exceeded"
	case "PAYMENT_REQUIRED":
		return "payment_required"
	case "BAD_REQUEST":
		return "bad_request"
	case "CREATE_TTL_OUT_OF_RANGE":
		return "create_ttl_out_of_range"
	case "DEFAULT_IMAGE_NOT_CONFIGURED":
		return "default_image_not_configured"
	case "CREATE_BODY_TOO_LARGE":
		return "create_body_too_large"
	case "PAYLOAD_TOO_LARGE":
		return "payload_too_large"
	case "UNKNOWN_REGION":
		return "unknown_region"
	case "REGION_MISMATCH":
		return "region_mismatch"
	case "REGION_REQUIRED":
		return "region_required"
	case "IDEMPOTENCY_KEY_REQUIRED":
		return "idempotency_key_required"
	case "IDEMPOTENCY_KEY_REUSED":
		return "idempotency_key_reused"
	case "NOT_FOUND":
		return "not_found"
	case "IMAGE_NOT_FOUND":
		return "image_not_found"
	case "IMAGE_NOT_READY":
		return "image_not_ready"
	case "REGION_UNAVAILABLE":
		return "region_unavailable"
	case "CONFLICT":
		return "conflict"
	case "RATE_LIMITED":
		return "rate_limited"
	case "TOO_MANY_REQUESTS":
		return "too_many_requests"
	case "OVERLOADED":
		return "overloaded"
	case "LIMIT_EXCEEDED":
		return "limit_exceeded"
	case "DELETE_LOCK_TIMEOUT":
		return "delete_lock_timeout"
	case "SEARCH_NOT_CONFIGURED":
		return "search_not_configured"
	case "SEARCH_UNAVAILABLE":
		return "search_unavailable"
	case "PLACEMENT_UNAVAILABLE":
		return "placement_unavailable"
	case "SERVICE_UNAVAILABLE":
		return "service_unavailable"
	case "SANDBOX_WAKING":
		return "sandbox_waking"
	case "SANDBOX_NOT_RUNNING":
		return "sandbox_not_running"
	case "SANDBOX_START_FAILED":
		return "sandbox_start_failed"
	case "FILE_NOT_FOUND":
		return "file_not_found"
	case "FILE_ACCESS_DENIED":
		return "file_access_denied"
	case "INVALID_FILE_PATH":
		return "invalid_file_path"
	case "ATOMIC_UPLOAD_UNSUPPORTED":
		return "atomic_upload_unsupported"
	case "PROCESS_NOT_FOUND":
		return "process_not_found"
	case "PROCESS_START_FAILED":
		return "process_start_failed"
	case "CURSOR_EXPIRED":
		return "cursor_expired"
	}
	return "other_refusal"
}

func (r refusal) fault(kind provider.FaultKind, effect provider.FaultEffect) provider.Fault {
	return provider.Fault{Kind: kind, Effect: effect, Code: r.word(), RetryAfter: r.wait}
}

// An unknown route answers with the same 404 as a deleted sandbox, so neither a 404 nor a 410 is ever
// a proof here, whatever code comes with it.
func controlRule(op string, r refusal) provider.Fault {
	const unsure = provider.EffectUncertain
	sure, reused := provider.EffectRejected, r.code == "IDEMPOTENCY_KEY_REUSED"
	if reused { // an earlier request stands behind it
		sure = unsure
	}
	switch {
	case r.source != "DAYTONA_API" && r.source != "DAYTONA_ROUTER" || r.status == http.StatusUnauthorized && r.code != "UNAUTHORIZED":
		return foreign(r.status)
	case r.status == http.StatusGone:
		return provider.Fault{Kind: provider.FaultConfig, Effect: unsure, Code: codeRetired}
	case r.status == http.StatusNotFound && (op == "create" || op == "list" || op == "preflight"):
		return r.fault(provider.FaultConfig, sure)
	case r.status == http.StatusNotFound:
		return provider.Fault{Kind: provider.FaultRetryable, Effect: unsure, Code: codeUnproven}
	case reused:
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
	case !r.daemon() && r.source != "DAYTONA_PROXY" && r.source != "DAYTONA_API" && r.source != "DAYTONA_ROUTER":
		return foreign(r.status)
	case r.status == http.StatusGone:
		return provider.Fault{Kind: provider.FaultConfig, Effect: effect, Code: codeRetired}
	case r.status == http.StatusNotFound && !r.daemon(): // the daemon itself speaks about a file or a process
		return provider.Fault{Kind: provider.FaultRetryable, Effect: effect, Code: codeUnproven}
	case r.daemon() && r.status < 500 && r.status != http.StatusRequestTimeout:
		return r.fault(provider.FaultTerminal, effect)
	case r.source == "DAYTONA_PROXY" && (r.code == "SANDBOX_NOT_RUNNING" || r.code == "SANDBOX_START_FAILED"):
		return r.fault(provider.FaultInactive, effect)
	case r.status == http.StatusUnauthorized, r.status == http.StatusForbidden:
		return provider.Fault{Kind: provider.FaultRetryable, Effect: provider.EffectRejected, Code: "token_refused"}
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
	if bar, ok := errors.AsType[barred](err); ok {
		return bar.fault(op)
	}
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

// garbled is a success with a text that nobody can read. The cloud has done what it was asked for.
func garbled(f *provider.Fault) bool {
	return f.Status/100 == 2 && f.Kind == provider.FaultTerminal
}

func refusedKey(f *provider.Fault) bool {
	return f.Status == http.StatusUnauthorized || f.Status == http.StatusForbidden
}
