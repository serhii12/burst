package provider

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// FaultEffect says whether a failed mutation may have happened anyway.
type FaultEffect uint8

const (
	EffectUncertain FaultEffect = iota // it may have happened, reconcile first
	EffectRejected                     // it did not happen
	EffectAccepted                     // it happened
)

// FaultKind says what the caller should do next.
type FaultKind uint8

const (
	FaultTerminal    FaultKind = iota // do not retry
	FaultRetryable                    // transient, retry by the Effect rules
	FaultRateLimited                  // cool the account, fail over
	FaultCapacity                     // cool the account or profile, fail over
	FaultAuth                         // disable the account for this process
	FaultFunds                        // disable the account for this process
	FaultConfig                       // disable the profile
	FaultGone                         // the cloud says that the sandbox is deleted
	FaultInactive                     // it exists, but it can't run a command
	FaultIsolation                    // delete the sandbox, disable the profile
	FaultCanceled                     // context canceled or timed out
)

// String implements fmt.Stringer.
func (k FaultKind) String() string {
	switch k {
	case FaultRetryable:
		return "retryable"
	case FaultRateLimited:
		return "rate_limited"
	case FaultCapacity:
		return "capacity"
	case FaultAuth:
		return "auth"
	case FaultFunds:
		return "funds"
	case FaultConfig:
		return "config"
	case FaultGone:
		return "gone"
	case FaultInactive:
		return "inactive"
	case FaultIsolation:
		return "isolation"
	case FaultCanceled:
		return "canceled"
	}
	return "terminal"
}

// CodeTooLate marks a command that was held back, because its sandbox was too
// close to the expiry when its turn came.
const CodeTooLate = "too_late"

// CodeWrongSandbox marks a reply that names another sandbox than the one in question, or
// none. It proves nothing about either of them.
const CodeWrongSandbox = "wrong_sandbox"

// Named refuses a reply about the sandbox asked unless it names exactly that one.
func Named(provider, op, asked, named string) error {
	if named != "" && named == asked {
		return nil
	}
	return &Fault{Provider: provider, Op: op, Code: CodeWrongSandbox, Err: fmt.Errorf("the reply about sandbox %q names %q", SafeCode(asked), SafeCode(named))}
}

// CodeWrongOperation marks a reply that names another operation than the deletion in question,
// or none. It proves nothing, whatever state that operation is in.
const CodeWrongOperation = "wrong_operation"

// Deletion refuses the operation that a reply names, unless it is exactly the asked one and
// its kind is the word of this cloud for the deletion of a sandbox.
func Deletion(provider, asked, named, kind, want string) error {
	if named != "" && named == asked && kind == want {
		return nil
	}
	return &Fault{Provider: provider, Op: "delete", Code: CodeWrongOperation, Err: fmt.Errorf("the reply about the deletion %q names operation %q of kind %q", SafeCode(asked), SafeCode(named), SafeCode(kind))}
}

// Fault is the error type of the Seam. It never holds a header, a body or a key.
type Fault struct {
	Kind       FaultKind
	Effect     FaultEffect
	Provider   string
	Op         string
	Status     int
	Code       string
	RetryAfter time.Duration
	RetryAt    time.Time
	Err        error
}

// Error implements error.
func (f *Fault) Error() string {
	var b strings.Builder
	if f.Provider != "" {
		b.WriteString(f.Provider + " ")
	}
	if f.Op != "" {
		b.WriteString(f.Op + ": ")
	}
	b.WriteString(f.Kind.String())
	if f.Status != 0 {
		fmt.Fprintf(&b, " (HTTP %d)", f.Status)
	}
	if f.Code != "" {
		b.WriteString(" " + f.Code)
	}
	if f.Err != nil {
		b.WriteString(": " + f.Err.Error())
	}
	return b.String()
}

// Unwrap returns the cause.
func (f *Fault) Unwrap() error { return f.Err }

// Wait returns how long the provider asked the caller to wait, seen from now.
func (f *Fault) Wait(now time.Time) time.Duration {
	return max(f.RetryAfter, f.RetryAt.Sub(now), 0)
}

// Outage reports whether the cloud gave no answer: the network broke, the cloud is down,
// or it wants a pause. A reply that came but can't be trusted is no outage.
func (f *Fault) Outage() bool {
	switch f.Kind {
	case FaultRetryable, FaultRateLimited, FaultCanceled:
	default:
		return false
	}
	switch f.Status {
	case 0, 408, 429: // 0: no reply at all
		return f.Effect != EffectAccepted
	}
	return f.Status >= 500 && f.Status <= 599
}

// AsFault turns any error into a Fault. A foreign error becomes terminal and
// uncertain. A context error becomes canceled and uncertain.
func AsFault(err error) *Fault {
	if err == nil {
		return nil
	}
	if f, ok := errors.AsType[*Fault](err); ok {
		return f
	}
	kind := FaultTerminal
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		kind = FaultCanceled
	}
	return &Fault{Kind: kind, Err: err}
}

// Reject builds a local fault for a request that was never sent.
func Reject(kind FaultKind, provider, op, format string, args ...any) *Fault {
	return &Fault{Kind: kind, Effect: EffectRejected, Provider: provider, Op: op, Err: fmt.Errorf(format, args...)}
}

// SafeCode shortens a provider code and drops everything but plain characters,
// so that a hostile reply can't write to a terminal.
func SafeCode(s string) string {
	out := make([]byte, 0, min(len(s), 64))
	for i := 0; i < len(s) && len(out) < 64; i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '.' {
			out = append(out, c)
		}
	}
	return string(out)
}
