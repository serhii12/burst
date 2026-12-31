package app

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/serhii12/burst/internal/engine"
	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/patch"
	"github.com/serhii12/burst/internal/provider"
)

// record is everything that --json can print. schemas/v1.json describes each of them, and
// the tests compare the two.
type record interface {
	check | doneLine | resultLine | statusLine | errorLine | engine.Event | engine.ReapReport | patch.Verdict
}

// line writes one NDJSON record. A reader that is gone must not stop the cleanup, so the
// first failure is only remembered. It changes the exit code at the end.
func line[T record](a *app, v T) {
	raw, err := json.Marshal(v)
	if err != nil {
		raw, _ = json.Marshal(errorLine{Event: "error", Exit: engine.ExitInfra, Code: codeInternal, Message: "failed to encode json record"})
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, lost := a.Stdout.Write(append(raw, '\n')); err == nil {
		err = lost
	}
	if a.writeErr == nil {
		a.writeErr = err
	}
}

// resultLine is the JSON form of one result.
type resultLine struct {
	Event   string        `json:"event"`
	Lease   string        `json:"lease,omitempty"`
	Task    string        `json:"task,omitempty"`
	Profile string        `json:"profile,omitempty"`
	Outcome lease.Outcome `json:"outcome"`
	Cleanup lease.Cleanup `json:"cleanup"`
	Exit    *int          `json:"exit,omitempty"`
	Verdict string        `json:"verdict,omitempty"`
	Patch   string        `json:"patch,omitempty"`
	Report  string        `json:"report,omitempty"`
	Skipped []string      `json:"skipped,omitempty"`
	Detail  string        `json:"detail,omitempty"`
	Next    string        `json:"next,omitzero"`
}

func resultOf(l lease.Lease) resultLine {
	return resultLine{
		Event: "result", Lease: l.ID, Task: l.Name, Profile: l.Profile, Outcome: l.Outcome,
		Cleanup: cmp.Or(l.Cleanup, lease.CleanupNone), // a job without a lease has nothing to clean
		Exit:    l.Exit, Verdict: l.Verdict, Patch: l.PatchSHA, Report: reportDir(l), Skipped: l.Skipped, Detail: l.Detail,
	}
}

const nextReap = "burst reap"

// resultNext returns the command that goes on after r, or "". It is always free, and applies
// nothing.
func resultNext(r engine.Result) string {
	l := r.Lease
	switch {
	case r.Debt():
		return nextReap
	case l.PatchBytes > 0 && l.Verdict != "" && l.Verdict != patch.Reject && provider.ValidLease(l.ID):
		return "burst apply " + l.ID + " --check"
	}
	return ""
}

// doneLine is the last JSON record of a run. Its Exit is the one of the process.
type doneLine struct {
	Event string `json:"event"`
	Wave  string `json:"wave"`
	Exit  int    `json:"exit"`
	Next  string `json:"next,omitzero"`
}

func doneNext(code int) string {
	if code == engine.ExitDebt {
		return nextReap
	}
	return ""
}

// statusLine is what others may know of a lease. The file on disk has more, for the
// reconciliation, and may change with every version.
type statusLine struct {
	Event      string              `json:"event"`
	Lease      string              `json:"lease"`
	Wave       string              `json:"wave,omitempty"`
	Task       string              `json:"task,omitempty"`
	Pool       string              `json:"pool"`
	Account    provider.AccountKey `json:"account"`
	Profile    string              `json:"profile"`
	Phase      lease.Phase         `json:"phase"`
	Attempt    int                 `json:"attempt"`
	Created    time.Time           `json:"created"`
	Updated    time.Time           `json:"updated"`
	Expires    time.Time           `json:"expires"`
	RemoteID   string              `json:"remote_id,omitempty"`
	Repo       string              `json:"repo,omitempty"`
	Outcome    lease.Outcome       `json:"outcome"`
	Exit       *int                `json:"exit,omitempty"`
	Cleanup    lease.Cleanup       `json:"cleanup"`
	Evidence   lease.Evidence      `json:"evidence,omitempty"`
	Detail     string              `json:"detail,omitempty"`
	Patch      string              `json:"patch,omitempty"`
	PatchBytes int64               `json:"patch_bytes,omitempty"`
	Verdict    string              `json:"verdict,omitempty"`
	Report     string              `json:"report,omitempty"`
	Skipped    []string            `json:"skipped,omitempty"`
	Debt       bool                `json:"debt"`
}

func statusOf(l lease.Lease) statusLine {
	return statusLine{
		Event: "status", Lease: l.ID, Wave: l.Wave, Task: l.Name, Pool: l.Pool, Account: l.Account, Profile: l.Profile,
		Phase: l.Phase, Attempt: l.Attempt, Created: l.Created, Updated: l.Updated, Expires: l.Expires, RemoteID: l.RemoteID, Repo: l.Repo,
		Outcome: l.Outcome, Exit: l.Exit, Cleanup: l.Cleanup, Evidence: l.Evidence, Detail: l.Detail,
		Patch: l.PatchSHA, PatchBytes: l.PatchBytes, Verdict: l.Verdict, Report: reportDir(l), Skipped: l.Skipped, Debt: l.Debt(),
	}
}

// shown is a lease as others may see it. An older burst took any name, also a key.
func (a *app) shown(l lease.Lease) lease.Lease {
	for _, text := range []*string{&l.Wave, &l.Name, &l.Pool, &l.Account.Provider, &l.Account.AccountID, &l.Profile, &l.RemoteID, &l.Repo, &l.Detail, &l.PatchSHA, &l.Verdict} {
		*text = a.hide(*text)
	}
	l.Outcome, l.Evidence = lease.Outcome(a.hide(string(l.Outcome))), lease.Evidence(a.hide(string(l.Evidence)))
	l.Skipped = slices.Clone(l.Skipped)
	for i, path := range l.Skipped {
		l.Skipped[i] = a.hide(path)
	}
	return l
}

// remember makes hide know more keys.
func (a *app) remember(keys []fsx.Secret) {
	for _, k := range keys {
		quoted := strconv.Quote(k.Reveal()) // an error often quotes what was typed
		for _, spelling := range []string{k.Reveal(), quoted[1 : len(quoted)-1]} {
			if !slices.Contains(a.hidden, spelling) {
				a.hidden = append(a.hidden, spelling)
			}
		}
	}
	slices.SortFunc(a.hidden, func(x, y string) int { return len(y) - len(x) })
}

// recall remembers the keys of the config, because a command can fail before it loads them. A
// config with a mistake still names them.
func (a *app) recall() {
	for _, at := range slices.Compact([]string{a.config, a.configPath()}) {
		path, err := filepath.Abs(at)
		if at == "" || err != nil {
			continue
		}
		c, _ := loadConfig(path, runsJobs)
		c.dir = filepath.Dir(path)
		a.remember(c.readable())
	}
}

// hide takes the known keys out of text. One that control characters split is whole again on a
// terminal, so nothing stays of a text with such a key.
func (a *app) hide(text string) string {
	redacted := fsx.Secret{}.String()
	for _, key := range a.hidden {
		text = strings.ReplaceAll(text, key, redacted)
	}
	plain := engine.Printable(text)
	for _, key := range a.hidden {
		if strings.Contains(plain, key) {
			return redacted
		}
	}
	return text
}

// recordable refuses a lease from the disk with a value that no record may have. Only what
// prints a lease asks, because the reaper must still find the sandbox of a damaged one.
func recordable(l lease.Lease) error {
	wrong := func(field, value string) error {
		return fmt.Errorf("lease %s is damaged: the %s can't be %q", l.ID, field, value)
	}
	switch l.Outcome {
	case lease.OutcomeNone, lease.OutcomeOK, lease.OutcomeJobFailed, lease.OutcomeInfraFailed, lease.OutcomeCanceled,
		lease.OutcomeExpired, lease.OutcomeLost, lease.OutcomeLogOverflow, lease.OutcomePatchRejected:
	default:
		return wrong("outcome", string(l.Outcome))
	}
	switch l.Evidence {
	case "", lease.EvidenceProvider, lease.EvidenceOperation, lease.EvidenceNotFound, lease.EvidenceNeverExists:
	default:
		return wrong("evidence", string(l.Evidence))
	}
	switch l.Verdict {
	case "", patch.Clean, patch.Warn, patch.Reject:
	default:
		return wrong("verdict", l.Verdict)
	}
	switch {
	case l.Attempt < 0:
		return wrong("attempt", strconv.Itoa(l.Attempt))
	case l.PatchBytes < 0:
		return wrong("size of the patch", strconv.FormatInt(l.PatchBytes, 10))
	}
	return nil
}

func reportDir(l lease.Lease) string {
	if l.Report {
		return "report"
	}
	return ""
}

// check is one line of the doctor.
type check struct {
	Name   string `json:"check"`
	Level  string `json:"level"` // ok, warn or fail
	Detail string `json:"detail,omitempty"`
	Next   string `json:"next,omitzero"`
}

// verdictOf gives a verdict that was never reached the same lists as any other, so that no
// reader meets a null.
func verdictOf(v patch.Verdict) patch.Verdict {
	if v.Files == nil {
		v.Files = []patch.File{}
	}
	if v.Findings == nil {
		v.Findings = []patch.Finding{}
	}
	return v
}

// errorCode says what kind of problem ended a command. The set is closed.
type errorCode string

const (
	codeUnknownCommand errorCode = "unknown_command"
	codePolicyDenied   errorCode = "policy_denied"
	codeUsage          errorCode = "usage"
	codeConfig         errorCode = "config"
	codeExport         errorCode = "export" // the working tree can't be sent
	codeNotFound       errorCode = "not_found"
	codeBusy           errorCode = "busy"
	codeFailed         errorCode = "failed"
	codeInfra          errorCode = "infra"
	codeDebt           errorCode = "debt"
	codeInterrupted    errorCode = "interrupted"
	codeInternal       errorCode = "internal"
	codeError          errorCode = "error"
)

// errorLine tells why a command failed. Its Exit is the one of the process, and Next is a
// burst command that helps and never spends money.
type errorLine struct {
	Event   string    `json:"event"`
	Exit    int       `json:"exit"`
	Code    errorCode `json:"code"`
	Message string    `json:"message"`
	Next    string    `json:"next,omitzero"`
}

// codedError carries what errorLine needs from the place that knows it. Nothing ever
// parses the text of an error. next holds only fixed words and checked lease IDs.
type codedError struct {
	code errorCode
	next string
	err  error
}

// Error implements error.
func (c *codedError) Error() string { return c.err.Error() }

// Unwrap returns the cause.
func (c *codedError) Unwrap() error { return c.err }

// refuse makes err one for the user to fix, with the exit code 4. A code that err already
// has stays, because it was given closer to the cause.
func refuse(code errorCode, next string, err error) error {
	if _, ok := errors.AsType[*codedError](err); !ok {
		err = &codedError{code, next, err}
	}
	return &usageError{err}
}

// allowed asks the host policy about a path.
func (a *app) allowed(ctx context.Context, what, path string) error {
	if err := a.policy.checkPath(ctx, what, path); err != nil {
		return &codedError{codePolicyDenied, "", err}
	}
	return nil
}

// combineExit returns the worse of two exit codes. The numbers have no order: a sandbox
// that may still exist beats an interrupt, although 130 is larger.
func combineExit(base, extra int) int {
	for _, code := range []int{engine.ExitDebt, engine.ExitInterrupted, engine.ExitInfra, engine.ExitUsage, engine.ExitJobFailed} {
		if base == code || extra == code {
			return code
		}
	}
	return engine.ExitOK
}

// classifyError picks the code and the next command. An open debt comes first, whatever
// else went wrong, because it costs money.
func classifyError(name string, exit int, err error) (errorCode, string) {
	if exit == engine.ExitDebt {
		return codeDebt, nextReap
	}
	if c, ok := errors.AsType[*codedError](err); ok {
		switch {
		case c.code != codeUsage || c.next != "":
			return c.code, c.next
		case name == "print": // it has no flags, so it has no help of its own
			return c.code, "burst help"
		}
		return c.code, "burst " + name + " -h"
	}
	switch {
	case errors.Is(err, lease.ErrBusy):
		return codeBusy, "burst status"
	case errors.Is(err, lease.ErrNotFound):
		return codeNotFound, "burst status"
	}
	switch exit {
	case engine.ExitInterrupted:
		return codeInterrupted, "burst status"
	case engine.ExitInfra:
		return codeInfra, "burst doctor"
	case engine.ExitUsage: // what the engine refuses comes from the config
		return codeConfig, "burst doctor"
	case engine.ExitJobFailed:
		return codeFailed, ""
	}
	return codeError, ""
}

const maxMessage = 500 // bytes

// oneLine puts an error on one short line that can't drive a terminal.
func oneLine(err error) string {
	lines := strings.FieldsFunc(engine.Printable(err.Error()), func(r rune) bool { return r == '\n' })
	text := strings.Join(strings.Fields(strings.Join(lines, "; ")), " ")
	return strings.ToValidUTF8(text[:min(len(text), maxMessage)], "")
}

func (a *app) problem(name string, exit int, err error) {
	if a.json {
		code, next := classifyError(name, exit, err)
		line(a, errorLine{Event: "error", Exit: exit, Code: code, Message: oneLine(errors.New(a.hide(err.Error()))), Next: next})
	}
}

// conclude turns the end of a command into its exit code. Without a summary, the error is
// the last record.
func (a *app) conclude(ctx context.Context, name string, code int, err error) int {
	if err != nil {
		a.recall()
		if _, ok := errors.AsType[*usageError](err); ok {
			code = engine.ExitUsage
		} else {
			code = combineExit(code, engine.ExitJobFailed)
		}
		a.errorf("%v", err)
		if !a.summed {
			a.problem(name, code, err)
		}
	}
	return a.settle(ctx, code)
}

// settle keeps a command from passing for a success when a record got lost. It never
// touches another code, above all not the one for a sandbox that may still exist.
func (a *app) settle(ctx context.Context, code int) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	switch {
	case a.writeErr == nil || code != engine.ExitOK:
		return code
	case ctx.Err() != nil:
		return engine.ExitInterrupted
	}
	return engine.ExitInfra
}

// wantsJSON looks for --json before anything is parsed, because a refusal of the policy and
// a bad flag need the same form as the rest. Without f it knows no flag that takes a value.
func wantsJSON(f *flag.FlagSet, args []string) bool {
	if i := slices.Index(args, "--"); i >= 0 {
		args = args[:i]
	}
	found := false
	for i := 0; i < len(args); i++ {
		text, dash := strings.CutPrefix(args[i], "-")
		name, value, has := strings.Cut(strings.TrimPrefix(text, "-"), "=")
		switch {
		case !dash:
		case name == "json" && !has:
			found = true
		case name == "json":
			if on, err := strconv.ParseBool(value); err == nil {
				found = on
			}
		case f != nil && !has && takesValue(f.Lookup(name)):
			i++
		}
	}
	return found
}

func takesValue(f *flag.Flag) bool {
	if f == nil {
		return false
	}
	b, ok := f.Value.(interface{ IsBoolFlag() bool })
	return !ok || !b.IsBoolFlag()
}

// parse is the way into every command with flags. The host policy comes first, also before
// the help. Then the flags may stand before and after the arguments.
func (a *app) parse(ctx context.Context, f *flag.FlagSet, args []string) (pos, tail []string, err error) {
	wanted := wantsJSON(f, args)
	a.json = wanted
	if a.policy, err = loadPolicy(ctx, a.policyPath, a.policyUID); err == nil {
		err = a.policy.checkUser(os.Geteuid())
	}
	if err != nil {
		return nil, nil, refuse(codePolicyDenied, "", err)
	}
	var said bytes.Buffer // package flag prints by itself, and a program has the record
	f.SetOutput(&said)
	if pos, tail, err = parse(f, args); err != nil {
		a.json = wanted // package flag has stopped halfway, maybe before the last --json
	}
	if !a.json || errors.Is(err, flag.ErrHelp) {
		a.mu.Lock()
		defer a.mu.Unlock()
		a.Stderr.Write(said.Bytes())
	}
	return pos, tail, err
}
