package daytona

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func envelope(code, source string) string {
	return fmt.Sprintf(`{"code":%q,"message":"m","source":%q,"trace_id":"t"}`, code, source)
}

func status(code int, body string) error {
	return &httpx.StatusError{Status: code, Header: http.Header{}, Body: []byte(body)}
}

func same(t *testing.T, about string, f *provider.Fault, kind provider.FaultKind, effect provider.FaultEffect, code string) {
	t.Helper()
	if f == nil || f.Kind != kind || f.Effect != effect || f.Code != code || f.Provider != name {
		t.Errorf("%s: %+v, want %s, effect %d, code %q", about, f, kind, effect, code)
	}
}

const (
	unsure = provider.EffectUncertain
	sure   = provider.EffectRejected
)

// TestRoute404IsNoProof: this is what api.daytona.com says to an unknown route, and also what it says
// about a deleted sandbox.
func TestRoute404IsNoProof(t *testing.T) {
	for _, op := range []string{"inspect", "delete", "exec", ""} {
		same(t, op, controlFault(op, status(404, envelope("NOT_FOUND", "DAYTONA_API"))), provider.FaultRetryable, unsure, "unproven_404")
	}
}

func TestUnproven404StaysRetryable(t *testing.T) {
	for _, code := range []string{"NOT_FOUND", "SANDBOX_NOT_FOUND", "WORKLOAD_PLANE_ELSEWHERE", "GONE", "IDEMPOTENCY_KEY_REUSED"} {
		same(t, code, controlFault("inspect", status(404, envelope(code, "DAYTONA_API"))), provider.FaultRetryable, unsure, "unproven_404")
	}
	for _, op := range []string{"create", "list", "preflight"} {
		same(t, op, controlFault(op, status(404, envelope("NOT_FOUND", "DAYTONA_API"))), provider.FaultConfig, sure, "not_found")
	}
}

func TestRetiredRouteIsNoProof(t *testing.T) {
	for _, op := range []string{"inspect", "delete", "create", "list"} {
		for _, code := range []string{"GONE", "IDEMPOTENCY_KEY_REUSED"} {
			same(t, op+" "+code, controlFault(op, status(410, envelope(code, "DAYTONA_API"))), provider.FaultConfig, unsure, "route_retired")
		}
	}
	// The key belongs to an earlier create, so this one may still have made a sandbox.
	same(t, "a reused key", controlFault("create", status(404, envelope("IDEMPOTENCY_KEY_REUSED", "DAYTONA_API"))), provider.FaultConfig, unsure, "idempotency_key_reused")
}

// TestOnlyWholeCodesAreKnown: two known codes with a space between them are no known code.
func TestOnlyWholeCodesAreKnown(t *testing.T) {
	for _, code := range []string{"UNAUTHORIZED FORBIDDEN", "NOT_FOUND IMAGE_NOT_FOUND", " CONFLICT", "CONFLICT ", "conflict", "CONFLICT\x00", "", " "} {
		if got := (refusal{code: code}).word(); got != "other_refusal" {
			t.Errorf("%q passes as %q", code, got)
		}
	}
	same(t, "a pair", controlFault("create", status(400, envelope("BAD_REQUEST CREATE_TTL_OUT_OF_RANGE", "DAYTONA_API"))), provider.FaultConfig, sure, "other_refusal")
	known := refusal{code: "IDEMPOTENCY_KEY_REUSED"}
	if got := known.word(); got != "idempotency_key_reused" {
		t.Errorf("%q", got)
	}
	if n := testing.AllocsPerRun(100, func() { _ = known.word() }); n != 0 {
		t.Errorf("%v allocations for a known code", n)
	}
}

func Test404SourceMatters(t *testing.T) {
	for _, body := range []string{
		envelope("NOT_FOUND", "DAYTONA_PROXY"), envelope("NOT_FOUND", "DAYTONA_DAEMON"), envelope("NOT_FOUND", ""), envelope("NOT_FOUND", "daytona_api"), envelope("", "DAYTONA_API"),
		`{"code":"NOT_FOUND","message":"m"}`, `{"code":"NOT_FOUND","source":"DAYTONA_API"}`, `{"code":null,"message":"m","source":"DAYTONA_API"}`, `{"code":404,"message":"m","source":"DAYTONA_API"}`,
		`{"Code":"NOT_FOUND","message":"m","source":"DAYTONA_API"}`, `{"code":"NOT_FOUND","message":"\ud83d","source":"DAYTONA_API"}`, "{\"code\":\"NOT_FOUND\",\"message\":\"\xff\",\"source\":\"DAYTONA_API\"}", `{}`, `null`, `[]`, `"x"`,
	} {
		for _, op := range []string{"inspect", "delete", "create", "list"} {
			same(t, op+" "+body, controlFault(op, status(404, body)), provider.FaultRetryable, unsure, "foreign_reply")
		}
	}
	for _, body := range providertest.UnclearErrors("CONFLICT", "NOT_FOUND") {
		for _, code := range []int{400, 401, 403, 404, 409, 410, 500, 503} {
			same(t, body, controlFault("inspect", status(code, body)), provider.FaultRetryable, unsure, "foreign_reply")
			same(t, body, toolboxFault("exec", status(code, body)), provider.FaultRetryable, unsure, "foreign_reply")
		}
		same(t, body, controlFault("create", status(429, body)), provider.FaultRateLimited, unsure, "foreign_reply")
	}
}

func TestControlFaults(t *testing.T) {
	const api, router = "DAYTONA_API", "DAYTONA_ROUTER"
	for _, tt := range []struct {
		op           string
		status       int
		code, source string
		kind         provider.FaultKind
		effect       provider.FaultEffect
		want         string
	}{
		{"inspect", 401, "UNAUTHORIZED", api, provider.FaultAuth, sure, "unauthorized"},
		{"inspect", 401, "NOT_FOUND", api, provider.FaultRetryable, unsure, "foreign_reply"},
		{"list", 403, "FORBIDDEN", api, provider.FaultAuth, sure, "forbidden"},
		{"list", 403, "USER_SUSPENDED", api, provider.FaultAuth, sure, ""},
		{"create", 403, "FEATURE_NOT_ENABLED", api, provider.FaultConfig, sure, "feature_not_enabled"},
		{"create", 403, "ENTITLEMENT_REQUIRED", api, provider.FaultConfig, sure, "entitlement_required"},
		{"create", 402, "PROJECT_BUDGET_EXCEEDED", api, provider.FaultFunds, sure, "project_budget_exceeded"},
		{"create", 402, "ORG_SUSPENDED", api, provider.FaultFunds, sure, "org_suspended"},
		{"create", 400, "CREATE_TTL_OUT_OF_RANGE", api, provider.FaultConfig, sure, "create_ttl_out_of_range"},
		{"create", 400, "UNKNOWN_REGION", router, provider.FaultConfig, sure, "unknown_region"},
		{"create", 413, "CREATE_BODY_TOO_LARGE", router, provider.FaultConfig, sure, "create_body_too_large"},
		{"create", 422, "A_NEW_ONE", api, provider.FaultConfig, sure, "other_refusal"},
		{"create", 404, "IMAGE_NOT_FOUND", api, provider.FaultConfig, sure, "image_not_found"},
		{"create", 409, "IDEMPOTENCY_KEY_REUSED", api, provider.FaultTerminal, unsure, "idempotency_key_reused"},
		{"create", 422, "IDEMPOTENCY_KEY_REUSED", api, provider.FaultTerminal, unsure, "idempotency_key_reused"},
		{"create", 409, "REGION_UNAVAILABLE", api, provider.FaultCapacity, sure, "region_unavailable"},
		{"create", 409, "IMAGE_NOT_READY", api, provider.FaultRetryable, sure, "image_not_ready"},
		{"create", 409, "CONFLICT", api, provider.FaultConfig, unsure, "conflict"},
		{"delete", 409, "CONFLICT", api, provider.FaultRetryable, unsure, "conflict"},
		{"create", 429, "RATE_LIMITED", api, provider.FaultRateLimited, sure, "rate_limited"},
		{"create", 429, "OVERLOADED", api, provider.FaultRateLimited, sure, "overloaded"},
		{"create", 429, "LIMIT_EXCEEDED", api, provider.FaultCapacity, sure, "limit_exceeded"},
		{"delete", 429, "DELETE_LOCK_TIMEOUT", api, provider.FaultRetryable, unsure, "delete_lock_timeout"},
		{"create", 503, "PLACEMENT_UNAVAILABLE", router, provider.FaultCapacity, unsure, "placement_unavailable"},
		{"list", 503, "SEARCH_UNAVAILABLE", api, provider.FaultRetryable, unsure, "search_unavailable"},
		{"list", 501, "SEARCH_NOT_CONFIGURED", api, provider.FaultConfig, sure, "search_not_configured"},
		{"create", 500, "INTERNAL_SERVER_ERROR", api, provider.FaultRetryable, unsure, "other_refusal"},
		{"create", 408, "REQUEST_TIMEOUT", api, provider.FaultRetryable, unsure, "other_refusal"},
		{"create", 418, "TEAPOT", api, provider.FaultConfig, unsure, "other_refusal"},
	} {
		same(t, fmt.Sprintf("%s, HTTP %d %s", tt.op, tt.status, tt.code), controlFault(tt.op, status(tt.status, envelope(tt.code, tt.source))), tt.kind, tt.effect, tt.want)
	}
	late := &httpx.StatusError{Status: 400, Header: http.Header{}, Body: []byte(envelope("BAD_REQUEST", api)), PriorUncertain: true}
	same(t, "a refusal after a lost try", controlFault("create", late), provider.FaultConfig, unsure, "bad_request")
}

func TestWaitsComeFromTheCloud(t *testing.T) {
	for body, want := range map[string]time.Duration{`,"retry_after_seconds":7`: 7 * time.Second, `,"retry_after_seconds":null`: 2 * time.Second, `,"retry_after_seconds":-5`: 2 * time.Second, `,"retry_after_seconds":9000000000000000000`: 24 * time.Hour} {
		se := &httpx.StatusError{Status: 429, Header: http.Header{"Retry-After": {"2"}}, Body: []byte(strings.Replace(envelope("RATE_LIMITED", "DAYTONA_API"), "}", body+"}", 1))}
		if f := controlFault("list", se); f.Kind != provider.FaultRateLimited || f.RetryAfter != want {
			t.Errorf("%s: %+v, want %s", body, f, want)
		}
	}
}

// TestToolbox404IsNeverGone covers each code that the daemon, the proxy and the router know.
func TestToolbox404IsNeverGone(t *testing.T) {
	const daemon, proxy, api = "DAYTONA_DAEMON", "DAYTONA_PROXY", "DAYTONA_API"
	for _, tt := range []struct {
		op           string
		status       int
		code, source string
		kind         provider.FaultKind
		effect       provider.FaultEffect
		want         string
	}{
		{"exec", 404, "NOT_FOUND", api, provider.FaultRetryable, unsure, "unproven_404"},
		{"exec", 404, "NOT_FOUND", proxy, provider.FaultRetryable, unsure, "unproven_404"},
		{"get", 404, "FILE_NOT_FOUND", daemon, provider.FaultTerminal, sure, "file_not_found"},
		{"exec", 404, "PROCESS_NOT_FOUND", daemon, provider.FaultTerminal, unsure, "process_not_found"},
		{"put", 403, "FILE_ACCESS_DENIED", daemon, provider.FaultTerminal, unsure, "file_access_denied"},
		{"put", 400, "INVALID_FILE_PATH", daemon, provider.FaultTerminal, unsure, "invalid_file_path"},
		{"put", 409, "ATOMIC_UPLOAD_UNSUPPORTED", daemon, provider.FaultTerminal, unsure, "atomic_upload_unsupported"},
		{"exec", 409, "CURSOR_EXPIRED", daemon, provider.FaultTerminal, unsure, "cursor_expired"},
		{"exec", 410, "SESSION_ENDED", daemon, provider.FaultConfig, unsure, "route_retired"},
		{"exec", 410, "GONE", api, provider.FaultConfig, unsure, "route_retired"},
		{"put", 410, "SANDBOX_NOT_RUNNING", proxy, provider.FaultConfig, unsure, "route_retired"},
		{"get", 410, "FILE_NOT_FOUND", daemon, provider.FaultConfig, sure, "route_retired"},
		{"exec", 404, "SANDBOX_NOT_RUNNING", proxy, provider.FaultRetryable, unsure, "unproven_404"},
		{"exec", 409, "SANDBOX_NOT_RUNNING", proxy, provider.FaultInactive, unsure, "sandbox_not_running"},
		{"get", 409, "SANDBOX_START_FAILED", proxy, provider.FaultInactive, sure, "sandbox_start_failed"},
		{"exec", 409, "SANDBOX_NOT_RUNNING", daemon, provider.FaultTerminal, unsure, "sandbox_not_running"},
		{"exec", 503, "SANDBOX_WAKING", proxy, provider.FaultRetryable, unsure, "sandbox_waking"},
		{"exec", 502, "BAD_GATEWAY", proxy, provider.FaultRetryable, unsure, "other_refusal"},
		{"exec", 408, "PROCESS_EXECUTION_TIMEOUT", daemon, provider.FaultRetryable, unsure, "other_refusal"},
		{"exec", 429, "RATE_LIMITED", api, provider.FaultRateLimited, unsure, "rate_limited"},
		{"exec", 402, "ORG_SUSPENDED", api, provider.FaultTerminal, unsure, "org_suspended"},
		{"exec", 404, "NOT_FOUND", "SOMEBODY", provider.FaultRetryable, unsure, "foreign_reply"},
	} {
		same(t, fmt.Sprintf("%s, HTTP %d %s of %s", tt.op, tt.status, tt.code, tt.source), toolboxFault(tt.op, status(tt.status, envelope(tt.code, tt.source))), tt.kind, tt.effect, tt.want)
	}
}

func TestToolbox401KeepsAccountAlive(t *testing.T) {
	for _, source := range []string{"DAYTONA_API", "DAYTONA_PROXY", "DAYTONA_ROUTER"} {
		for code, word := range map[int]string{401: "UNAUTHORIZED", 403: "FORBIDDEN"} {
			same(t, source+" "+word, toolboxFault("exec", status(code, envelope(word, source))), provider.FaultRetryable, sure, "token_refused")
		}
	}
	same(t, "the daemon", toolboxFault("exec", status(401, envelope("GIT_AUTH_FAILED", "DAYTONA_DAEMON"))), provider.FaultTerminal, unsure, "other_refusal")
}

// TestFaultsRepeatNothing: a fault goes into logs and leases, so no text of the cloud may be in it.
func TestFaultsRepeatNothing(t *testing.T) {
	const hostile = "HOSTILE-dtn-text"
	for _, err := range []error{
		status(404, fmt.Sprintf(`{"code":%q,"message":%q,"source":"DAYTONA_API","trace_id":%q}`, hostile, hostile, hostile)),
		status(400, fmt.Sprintf(`{"code":%q,"message":"m","source":"DAYTONA_API"}`, hostile)),
		status(409, fmt.Sprintf(`{"code":%q,"message":"m","source":%q}`, hostile, hostile)),
		status(500, hostile),
		&provider.Fault{Kind: provider.FaultRetryable, Err: fmt.Errorf("malformed HTTP response %q", hostile)},
	} {
		for _, f := range []*provider.Fault{controlFault("inspect", err), toolboxFault("exec", err)} {
			if text := fmt.Sprintf("%v %+v %#v %v", f, f, f, f.Err); strings.Contains(text, "HOSTILE") {
				t.Errorf("%v: %s", err, text)
			}
		}
	}
	refused := &net.OpError{Op: "dial", Err: errors.New("connection refused")}
	if f := controlFault("list", &provider.Fault{Kind: provider.FaultRetryable, Effect: sure, Err: refused}); !errors.Is(f, refused) || f.Effect != sure {
		t.Errorf("a dial that fails tells why: %+v", f)
	}
}
