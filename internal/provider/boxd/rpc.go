package boxd

import (
	"cmp"
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
)

const (
	replyMax  = 4 << 20
	rowsMax   = 32 << 20
	keyPrefix = "bxd_"
	keyMin    = 16
)

// method is a call of boxd. These twelve are all that burst makes.
type method string

const (
	listOrgs    method = "ListOrgs"
	listVars    method = "ListVars"
	listRegions method = "ListRegions"
	getSizes    method = "GetOrgMachineDefaults"
	getLimit    method = "GetOrgMachineLimit"
	createVM    method = "CreateVm"
	getVM       method = "GetVm"
	listVMs     method = "ListVms"
	destroyVM   method = "DestroyVm"
	execute     method = "Exec"
	readFile    method = "FsRead"
	writeFile   method = "FsWrite"
)

// oneMachine reports whether the call names a machine, so that "not found" is about it.
func (m method) oneMachine() bool {
	return slices.Contains([]method{getVM, destroyVM, execute, readFile, writeFile}, m)
}

func (m method) file() bool { return m == readFile || m == writeFile }

// errand is why requests are made, which is the same for all requests of one method of the
// Seam.
type errand struct {
	op       string
	cleanup  bool
	notAfter time.Time
}

type call struct {
	errand
	method  method
	lane    lane
	message []byte
	replay  bool
	most    int64     // bytes of one message in the reply, 0 for the usual limit
	upload  io.Reader // frames that take the place of message
	size    int64     // of upload
}

// credential wants the key itself. The other tokens of boxd work only on its website, and one
// that was pasted with a line break would end the header.
func (a *Adapter) credential(op string) (string, error) {
	key := a.c.Key()
	if !strings.HasPrefix(key, keyPrefix) || len(key) < keyMin || !plain(key) {
		return "", provider.Reject(provider.FaultConfig, name, op, "the key is no API key of boxd, which starts with %s", keyPrefix)
	}
	return key, nil
}

func (a *Adapter) request(c call) (httpx.Req, error) {
	key, err := a.credential(c.op)
	if err != nil {
		return httpx.Req{}, err
	}
	r := httpx.Req{
		Method: http.MethodPost, Path: "/boxd.api.v1.BoxdApi/" + string(c.method), Replay: c.replay, Cleanup: c.cleanup, NotAfter: c.notAfter,
		Header: http.Header{"Content-Type": {mediaType}, "X-Grpc-Web": {"1"}, "Accept-Encoding": {"identity"}, "Authorization": {"Bearer " + key}},
	}
	if c.upload != nil {
		r.Body, r.Size = c.upload, c.size
	} else {
		r.Raw = frame(c.message)
	}
	return r, nil
}

// unary makes a call with one message each way.
func unary[T any](ctx context.Context, a *Adapter, c call, decode func([]byte) (T, error)) (T, error) {
	var out, none T
	req, err := a.request(c)
	if err != nil {
		return none, err
	}
	_, err = c.lane.http.Call(ctx, req, func(resp *http.Response) error {
		r, err := openReply(resp, true, cmp.Or(c.most, replyMax))
		if err != nil {
			return c.broken(ctx, err)
		}
		out, err = conclude(ctx, c, r, decode)
		return err
	})
	if err != nil {
		return none, c.fault(err)
	}
	return out, nil
}

// open sends a call once and leaves its reply open. The caller closes it.
func (a *Adapter) open(ctx context.Context, c call, single bool) (*reply, error) {
	req, err := a.request(c)
	if err != nil {
		return nil, err
	}
	resp, err := c.lane.http.Stream(ctx, req)
	if err != nil {
		return nil, c.fault(err)
	}
	r, err := openReply(resp, single, cmp.Or(c.most, replyMax))
	if err != nil {
		resp.Body.Close()
		return nil, c.broken(ctx, err)
	}
	return r, nil
}

// conclude reads the only message of r, or says why there is none.
func conclude[T any](ctx context.Context, c call, r *reply, decode func([]byte) (T, error)) (T, error) {
	var none T
	message, err := r.only()
	if err != nil {
		return none, c.broken(ctx, err)
	}
	if r.end.code != 0 {
		return none, c.refused(ctx, r)
	}
	out, err := decode(message)
	if err != nil {
		return none, c.broken(ctx, err)
	}
	return out, nil
}

// broken is the fault of a reply that came but can't be trusted. The cloud did answer, so this
// is no outage. It proves neither a refusal nor a deletion.
func (e errand) broken(ctx context.Context, why error) *provider.Fault {
	f := &provider.Fault{Kind: provider.FaultRetryable, Provider: name, Op: e.op, Status: http.StatusOK, Code: "bad_reply", Err: why}
	if ctx.Err() != nil {
		f.Kind, f.Code, f.Err = provider.FaultCanceled, "", ctx.Err()
	}
	return f
}

// refused is the fault of a complete reply with a status that is not 0.
func (c call) refused(ctx context.Context, r *reply) *provider.Fault {
	f := c.method.fault(r.end, time.Now())
	f.Provider, f.Op = name, c.op
	if r.frames > 0 && f.Effect == provider.EffectRejected {
		f.Effect = provider.EffectUncertain // it had begun
	}
	if ctx.Err() != nil && (r.end.code == statusCancelled || r.end.code == statusLate) {
		f.Kind, f.Err = provider.FaultCanceled, ctx.Err()
	}
	return f
}

// fault finishes an error of httpx.
func (c call) fault(err error) *provider.Fault {
	var f provider.Fault
	if se, ok := errors.AsType[*httpx.StatusError](err); ok {
		f = *refusal(c.op, se)
	} else {
		f = *provider.AsFault(err)
	}
	f.Provider, f.Op = name, c.op
	return &f
}

// refusal reads an HTTP status outside of 2xx. boxd answers with 200 and a status of its own,
// so this comes from something in front of it, which knows nothing about a machine.
func refusal(op string, se *httpx.StatusError) *provider.Fault {
	f := provider.Fault{Kind: provider.FaultRetryable, Effect: provider.EffectUncertain, Status: se.Status, RetryAfter: httpx.ParseRetryAfter(se.Header, time.Now())}
	switch {
	case se.Status == http.StatusUnauthorized || se.Status == http.StatusForbidden:
		f.Kind, f.Effect = provider.FaultAuth, provider.EffectRejected
	case se.Status == http.StatusTooManyRequests:
		f.Kind, f.Effect = provider.FaultRateLimited, provider.EffectRejected
	case se.Status == http.StatusRequestTimeout || se.Status >= 500 && se.Status <= 599:
	case op == "preflight":
		f.Kind, f.Effect = provider.FaultConfig, provider.EffectRejected
		f.Err = errors.New("there is no boxd at base_url, its calls live on port " + callPort)
	default:
		f.Err = errors.New("this is no reply of boxd")
	}
	if se.PriorUncertain && f.Effect == provider.EffectRejected {
		f.Effect = provider.EffectUncertain
	}
	return &f
}

// The statuses of gRPC that need a second look.
const (
	statusCancelled   = 1
	statusLate        = 4
	statusUnavailable = 14
)

// statusName is the name that gRPC gives to a status from 1 to 16.
func statusName(code int) string {
	return [maxStatus + 1]string{
		"ok", "cancelled", "unknown", "invalid_argument", "deadline_exceeded", "not_found", "already_exists", "permission_denied", "resource_exhausted",
		"failed_precondition", "aborted", "out_of_range", "unimplemented", "internal", "unavailable", "data_loss", "unauthenticated",
	}[code]
}

// aboutFile reports whether a reason speaks about a path in the machine and not about the
// machine.
func aboutFile(reason string) bool {
	return slices.Contains([]string{
		"not_found", "permission_denied", "file_exists", "is_a_directory", "not_a_directory", "directory_not_empty", "not_a_regular_file",
		"symlink_loop", "name_too_long", "invalid_path", "no_space", "read_only", "busy", "cross_device", "size_mismatch", "io_error",
	}, reason)
}

// fault is the meaning of each status. Status is the closest one of HTTP, because the engine
// tells an outage by it. The text of the cloud can quote a request, so it never gets in.
func (m method) fault(t trailer, now time.Time) *provider.Fault {
	f := &provider.Fault{
		Kind: provider.FaultTerminal, Effect: provider.EffectRejected, Status: http.StatusBadRequest,
		Code:       cmp.Or(provider.SafeCode(t.reason), statusName(t.code)),
		RetryAfter: httpx.ParseRetryAfter(http.Header{"Retry-After": {t.wait}}, now),
	}
	switch t.code {
	case 3: // invalid argument
		f.Kind = provider.FaultConfig
	case statusLate:
		f.Kind, f.Effect, f.Status = provider.FaultRetryable, provider.EffectUncertain, http.StatusGatewayTimeout
	case 5: // not found
		f.Kind, f.Status = provider.FaultConfig, http.StatusNotFound
		if m.oneMachine() {
			f.Kind = provider.FaultGone
		}
	case 6: // already exists
		f.Status = http.StatusConflict
	case 7: // permission denied
		f.Kind, f.Status = provider.FaultAuth, http.StatusForbidden
		if m == listVars {
			f.Kind, f.Err = provider.FaultConfig, errors.New("this key can't see the variables of the org, use the key of a member")
		}
		if m.oneMachine() {
			f.Kind, f.Effect = provider.FaultTerminal, provider.EffectUncertain
		}
	case 8: // resource exhausted
		f.Kind, f.Status = provider.FaultRateLimited, http.StatusTooManyRequests
		if m == createVM {
			f.Kind = provider.FaultCapacity
		}
	case 9: // failed precondition
		switch {
		case t.reason == "agent_outdated":
			f.Kind = provider.FaultConfig
		case m == destroyVM:
			f.Effect = provider.EffectUncertain
		case m == execute || m.file():
			f.Kind = provider.FaultInactive
		default:
			f.Kind = provider.FaultConfig
		}
	case 11: // out of range
	case 12: // unimplemented
		f.Kind, f.Status = provider.FaultConfig, http.StatusNotImplemented
		f.Err = errors.New("the cluster is too old for burst")
	case statusUnavailable:
		f.Kind, f.Effect, f.Status = provider.FaultRetryable, provider.EffectUncertain, http.StatusServiceUnavailable
	case 16: // unauthenticated
		f.Kind, f.Status = provider.FaultAuth, http.StatusUnauthorized
		if strings.HasPrefix(t.message, "invalid token") || strings.Contains(t.message, "accepted over TLS only") {
			f.Kind, f.Code = provider.FaultConfig, "key_not_direct"
			f.Err = errors.New("the cluster doesn't take an API key directly, or the key is wrong")
		}
	default:
		f.Kind, f.Effect, f.Status = provider.FaultRetryable, provider.EffectUncertain, http.StatusInternalServerError
	}
	if m.file() && aboutFile(t.reason) && slices.Contains([]int{3, 5, 6, 7, 8, 9}, t.code) {
		f.Kind, f.Effect = provider.FaultTerminal, provider.EffectRejected // the machine itself is fine
	}
	return f
}
