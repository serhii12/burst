//go:build experimental_adapters

package e2b

import (
	"encoding/json"
	"log/slog"
	"net/http"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
)

const redacted = "[redacted]"

// accessToken opens the guest of one sandbox. It sits in a closure, so that a dump of a
// struct around it shows an address and no text.
type accessToken struct{ reveal func() string }

func (t accessToken) empty() bool { return t.reveal == nil }

// String hides the token.
func (accessToken) String() string { return redacted }

// GoString hides it from %#v.
func (accessToken) GoString() string { return redacted }

// MarshalJSON hides it from each encoder.
func (accessToken) MarshalJSON() ([]byte, error) { return []byte(`"` + redacted + `"`), nil }

// LogValue hides it from each logger.
func (accessToken) LogValue() slog.Value { return slog.StringValue(redacted) }

// UnmarshalJSON leaves the token empty when the text can't be a header. An error would also
// hide the owner of the sandbox, and then nobody could delete it.
func (t *accessToken) UnmarshalJSON(b []byte) error {
	*t = accessToken{}
	var s string
	if json.Unmarshal(b, &s) != nil || s == "" {
		return nil
	}
	for _, c := range []byte(s) {
		if c <= ' ' || c > '~' {
			return nil
		}
	}
	t.reveal = func() string { return s }
	return nil
}

// envdFault reads an error of the data plane. This plane knows files and processes, so it
// never says that a sandbox is gone or that the key of the account is bad.
func envdFault(op string, err error) *provider.Fault {
	return planeFault(op, err, func(se *httpx.StatusError, _ errorReply, f *provider.Fault) {
		changes := op == "exec" || op == "put"
		switch se.Status {
		case http.StatusBadRequest:
		case http.StatusUnauthorized, http.StatusForbidden:
			f.Kind, f.Code = provider.FaultRetryable, "access_refused"
		case http.StatusNotFound:
			f.Kind, f.Code = provider.FaultTerminal, "not_found"
			if op == "exec" {
				f.Kind, f.Code = provider.FaultConfig, "old_envd"
			}
		case http.StatusNotAcceptable:
			f.Code = "encoded_reply"
		case http.StatusTooManyRequests:
			if changes {
				f.Effect = provider.EffectUncertain
			}
		case http.StatusInsufficientStorage:
			f.Kind, f.Code = provider.FaultTerminal, "no_space"
		default:
			if f.Kind == provider.FaultGone || f.Kind == provider.FaultFunds {
				*f = foreign(se.Status)
			}
		}
	})
}
