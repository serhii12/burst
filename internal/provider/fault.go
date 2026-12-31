package provider

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

type FaultEffect uint8

const (
	EffectUncertain FaultEffect = iota
	EffectRejected
	EffectAccepted
)

type FaultKind uint8

const (
	FaultTerminal FaultKind = iota
	FaultRetryable
	FaultRateLimited
	FaultCapacity
	FaultAuth
	FaultFunds
	FaultConfig
	FaultGone
	FaultInactive
	FaultIsolation
	FaultCanceled
)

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

const CodeTooLate = "too_late"

// It proves nothing about either of the two sandboxes.
const CodeWrongSandbox = "wrong_sandbox"

func Named(provider, op, asked, named string) error {
	if named != "" && named == asked {
		return nil
	}
	return &Fault{Provider: provider, Op: op, Code: CodeWrongSandbox, Err: fmt.Errorf("the reply about sandbox %q names %q", SafeCode(asked), SafeCode(named))}
}

const CodeWrongOperation = "wrong_operation"

func Deletion(provider, asked, named, kind, want string) error {
	if named != "" && named == asked && kind == want {
		return nil
	}
	return &Fault{Provider: provider, Op: "delete", Code: CodeWrongOperation, Err: fmt.Errorf("the reply about the deletion %q names operation %q of kind %q", SafeCode(asked), SafeCode(named), SafeCode(kind))}
}

// A Fault never holds a header, a body or a key.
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

func (f *Fault) Unwrap() error { return f.Err }

func (f *Fault) Wait(now time.Time) time.Duration {
	return max(f.RetryAfter, f.RetryAt.Sub(now), 0)
}

// A reply that came but can't be trusted is no outage.
func (f *Fault) Outage() bool {
	switch f.Kind {
	case FaultRetryable, FaultRateLimited, FaultCanceled:
	default:
		return false
	}
	switch f.Status {
	case 0, 408, 429:
		return f.Effect != EffectAccepted
	}
	return f.Status >= 500 && f.Status <= 599
}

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

func Reject(kind FaultKind, provider, op, format string, args ...any) *Fault {
	return &Fault{Kind: kind, Effect: EffectRejected, Provider: provider, Op: op, Err: fmt.Errorf(format, args...)}
}

// A hostile reply must not write to a terminal.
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
