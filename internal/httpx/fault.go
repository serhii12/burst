package httpx

import (
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

// ToFault turns an error of this Module into a Fault. classify corrects the usual meaning
// of a status from 400 to 599 with the code in a clear body. Any other body is never read.
func ToFault(name, op string, err error, classify func(*StatusError, *provider.Fault)) *provider.Fault {
	var f provider.Fault
	if se, ok := errors.AsType[*StatusError](err); ok {
		f = byStatus(se.Status)
		switch {
		case se.Status < 400 || se.Status > 599:
			f = provider.Fault{Err: errors.New("the reply is no answer of this API")}
		case Unambiguous(se.Body) != nil:
			f = unclear(se.Status)
		case classify != nil:
			classify(se, &f)
		}
		if f.Kind == provider.FaultAuth && !knownRefusal(f.Code) {
			f.Code = ""
		}
		if f.Kind == provider.FaultGone && (op == "create" || op == "preflight" || op == "list") {
			f.Kind = provider.FaultConfig // no sandbox was asked about, so the config names nothing
		}
		f.Status, f.Code = se.Status, provider.SafeCode(f.Code)
		f.RetryAfter = ParseRetryAfter(se.Header, time.Now(), f.RetryAfter.Seconds())
		if se.PriorUncertain && f.Effect == provider.EffectRejected {
			f.Effect = provider.EffectUncertain
		}
	} else {
		f = *provider.AsFault(err)
	}
	f.Provider, f.Op = name, op
	return &f
}

// knownRefusal lists the codes that may explain a refused key. A cloud can put the key itself
// there, or a part of it that no search for the whole key finds.
func knownRefusal(code string) bool {
	switch code {
	case "api_key_expired", "ip_not_allowed", "unauthenticated", "unauthorized", "forbidden", "permission_denied",
		"invalid_api_key", "invalid_token", "token_expired", "insufficient_scope":
		return true
	}
	return false
}

// unclear is the fault of an error reply that isn't one JSON value with one value
// per name. It proves neither a refusal nor a deletion, whatever its status says.
func unclear(status int) provider.Fault {
	f := provider.Fault{Kind: provider.FaultRetryable, Effect: provider.EffectUncertain, Err: errors.New("the error reply is not JSON with one value per name")}
	if status == http.StatusTooManyRequests {
		f.Kind = provider.FaultRateLimited
	}
	return f
}

// down reports whether status says that the cloud itself is in trouble. Nothing above 599
// is a status of HTTP.
func down(status int) bool { return status >= 500 && status <= 599 }

func byStatus(status int) provider.Fault {
	f := provider.Fault{Kind: provider.FaultTerminal, Effect: provider.EffectRejected}
	switch {
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		f.Kind = provider.FaultAuth
	case status == http.StatusPaymentRequired:
		f.Kind = provider.FaultFunds
	case status == http.StatusNotFound || status == http.StatusGone:
		f.Kind = provider.FaultGone
	case status == http.StatusRequestTimeout:
		f.Kind, f.Effect = provider.FaultRetryable, provider.EffectUncertain
	case status == http.StatusTooManyRequests:
		f.Kind = provider.FaultRateLimited
	case down(status):
		f.Kind, f.Effect = provider.FaultRetryable, provider.EffectUncertain
	}
	return f
}

// CopyBody copies a raw download of at most limit bytes into w. A body that is
// larger, ends early or breaks at any byte is an error.
func CopyBody(w io.Writer, resp *http.Response, limit int64, name string) (int64, error) {
	tooLarge := &provider.Fault{Kind: provider.FaultTerminal, Provider: name, Op: "get", Code: "too_large"}
	if resp.ContentLength > limit {
		return 0, tooLarge
	}
	n, err := io.Copy(w, io.LimitReader(resp.Body, limit))
	if err != nil {
		f := transport(err)
		f.Provider, f.Op = name, "get"
		return n, f
	}
	// The byte after the limit tells a complete body from a longer one, and a
	// clean end from a connection that broke right there.
	switch extra, err := io.ReadFull(resp.Body, make([]byte, 1)); {
	case extra > 0:
		return n, tooLarge
	case !errors.Is(err, io.EOF):
		f := transport(err)
		f.Provider, f.Op = name, "get"
		return n, f
	}
	if resp.ContentLength >= 0 && n != resp.ContentLength {
		return n, &provider.Fault{Kind: provider.FaultRetryable, Provider: name, Op: "get", Code: "short_read"}
	}
	return n, nil
}
