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

type record interface {
	check | doneLine | resultLine | statusLine | sessionLine | errorLine | versionLine | demoLine | engine.Event | engine.ReapReport | patch.Verdict
}

// line writes one NDJSON record. A reader that is gone must not stop the cleanup, so the
// first failure is only remembered. It changes the exit code at the end.
func line[T record](a *app, v T) {
	raw, err := encode(v)
	a.mu.Lock()
	defer a.mu.Unlock()
	a.put(raw, err)
}

func answer[T record](a *app, v T) {
	raw, err := encode(v)
	a.mu.Lock()
	defer a.mu.Unlock()
	a.put(raw, err)
	a.closed = true
}

func encode[T record](v T) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		raw, _ = json.Marshal(errorLine{Event: "error", Exit: engine.ExitInfra, Code: codeInternal, Message: "failed to encode json record"})
	}
	return append(raw, '\n'), err
}

// put needs the lock.
func (a *app) put(raw []byte, err error) {
	if lost := post(a.Stdout, raw); err == nil {
		err = lost
	}
	if a.writeErr == nil {
		a.writeErr = err
	}
}

type resultLine struct {
	Event   string           `json:"event"`
	Index   *int             `json:"index,omitempty"`
	Lease   string           `json:"lease,omitempty"`
	Task    string           `json:"task,omitempty"`
	Profile string           `json:"profile,omitempty"`
	Posture provider.Posture `json:"posture,omitempty"`
	Outcome lease.Outcome    `json:"outcome"`
	Cleanup lease.Cleanup    `json:"cleanup"`
	Exit    *int             `json:"exit,omitempty"`
	Verdict string           `json:"verdict,omitempty"`
	Patch   string           `json:"patch,omitempty"`
	Report  string           `json:"report,omitempty"`
	Skipped []string         `json:"skipped,omitempty"`
	Detail  string           `json:"detail,omitempty"`
	Next    string           `json:"next,omitzero"`
}

func resultOf(l lease.Lease) resultLine {
	return resultLine{
		Event: "result", Lease: l.ID, Task: l.Name, Profile: l.Profile, Posture: l.Posture, Outcome: l.Outcome,
		Cleanup: cmp.Or(l.Cleanup, lease.CleanupNone),
		Exit:    l.Exit, Verdict: l.Verdict, Patch: l.PatchSHA, Report: reportDir(l), Skipped: l.Skipped, Detail: l.Detail,
	}
}

const (
	nextReap = "burst reap"
	nextLs   = "burst ls"
)

func resultNext(r engine.Result) string {
	l := r.Lease
	switch {
	case r.Debt():
		return nextReap
	case r.Occupied():
		return nextLs
	case l.PatchBytes > 0 && l.Verdict != "" && l.Verdict != patch.Reject && provider.ValidLease(l.ID):
		return "burst apply " + l.ID + " --check"
	}
	return ""
}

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

type statusLine struct {
	Event      string              `json:"event"`
	Lease      string              `json:"lease"`
	Wave       string              `json:"wave,omitempty"`
	Task       string              `json:"task,omitempty"`
	Pool       string              `json:"pool"`
	Account    provider.AccountKey `json:"account"`
	Profile    string              `json:"profile"`
	Kind       lease.Kind          `json:"kind,omitempty"`
	Posture    provider.Posture    `json:"posture,omitempty"`
	Phase      lease.Phase         `json:"phase"`
	Attempt    int                 `json:"attempt"`
	Created    time.Time           `json:"created"`
	Updated    time.Time           `json:"updated"`
	Expires    time.Time           `json:"expires"`
	OpenedAt   time.Time           `json:"opened_at,omitzero"`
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
		Event: "status", Lease: l.ID, Wave: l.Wave, Task: l.Name, Pool: l.Pool, Account: l.Account, Profile: l.Profile, Kind: l.Kind, Posture: l.Posture,
		Phase: l.Phase, Attempt: l.Attempt, Created: l.Created, Updated: l.Updated, Expires: l.Expires, OpenedAt: l.OpenedAt, RemoteID: l.RemoteID, Repo: l.Repo,
		Outcome: l.Outcome, Exit: l.Exit, Cleanup: l.Cleanup, Evidence: l.Evidence, Detail: l.Detail,
		Patch: l.PatchSHA, PatchBytes: l.PatchBytes, Verdict: l.Verdict, Report: reportDir(l), Skipped: l.Skipped, Debt: l.CleanupDebt(time.Now()),
	}
}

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

func (a *app) remember(keys []fsx.Secret) {
	for _, k := range keys {
		quoted := strconv.Quote(k.Reveal())
		for _, spelling := range []string{k.Reveal(), quoted[1 : len(quoted)-1]} {
			if !slices.Contains(a.hidden, spelling) {
				a.hidden = append(a.hidden, spelling)
			}
		}
	}
	slices.SortFunc(a.hidden, func(x, y string) int { return len(y) - len(x) })
}

// A command can fail before it loads its keys, and a config with a mistake still names them.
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

// A key that control characters split is whole again on a terminal, so nothing stays of a text with
// such a key.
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

// Only what prints a lease asks this, because the reaper must still find the sandbox of a damaged
// one.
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

type check struct {
	Name   string `json:"check"`
	Level  string `json:"level"`
	Detail string `json:"detail,omitempty"`
	Next   string `json:"next,omitzero"`
}

func verdictOf(v patch.Verdict) patch.Verdict {
	if v.Files == nil {
		v.Files = []patch.File{}
	}
	if v.Findings == nil {
		v.Findings = []patch.Finding{}
	}
	return v
}

type versionLine struct {
	Event             string `json:"event"`
	Version           string `json:"version"`
	Previous          string `json:"previous,omitzero"`
	Latest            string `json:"latest,omitzero"`
	UpdateAvailable   *bool  `json:"update_available,omitzero"`
	Path              string `json:"path,omitzero"`
	Changed           *bool  `json:"changed,omitzero"`
	DurabilityWarning string `json:"durability_warning,omitzero"`
	Next              string `json:"next,omitzero"`
}

type demoStep string

const (
	stepSecretScan   demoStep = "secret_scan"
	stepCleanJob     demoStep = "clean_job"
	stepHostilePatch demoStep = "hostile_patch"
	stepDone         demoStep = "done"
)

type demoLine struct {
	Event     string   `json:"event"`
	Step      demoStep `json:"step"`
	Expected  bool     `json:"expected,omitzero"`
	Blocked   bool     `json:"blocked,omitzero"`
	Simulated bool     `json:"simulated,omitzero"`
	CostUSD   *int     `json:"cost_usd,omitzero"`
	Verdict   string   `json:"verdict,omitzero"`
	Rule      string   `json:"rule,omitzero"`
	Path      string   `json:"path,omitzero"`
	Files     []string `json:"files,omitzero"`
	Applied   *bool    `json:"applied,omitzero"`
	OK        bool     `json:"ok,omitzero"`
	Seconds   float64  `json:"seconds,omitzero"`
	Message   string   `json:"message,omitzero"`
	Next      string   `json:"next,omitzero"`
}

type errorCode string

const (
	codeUnknownCommand errorCode = "unknown_command"
	codePolicyDenied   errorCode = "policy_denied"
	codeUsage          errorCode = "usage"
	codeConfig         errorCode = "config"
	codeExport         errorCode = "export"
	codeNotFound       errorCode = "not_found"
	codeBusy           errorCode = "busy"
	codeFailed         errorCode = "failed"
	codeInfra          errorCode = "infra"
	codeDebt           errorCode = "debt"
	codeInterrupted    errorCode = "interrupted"
	codeInternal       errorCode = "internal"
	codeError          errorCode = "error"

	codeGitMissing       errorCode = "git_missing"
	codeDemoFailed       errorCode = "demo_failed"
	codeNoRelease        errorCode = "no_release"
	codeNetwork          errorCode = "network"
	codeRedirectRejected errorCode = "redirect_rejected"
	codeChecksumMismatch errorCode = "checksum_mismatch"
	codeBadArchive       errorCode = "bad_archive"
	codeManagedInstall   errorCode = "managed_install"
	codeDevBuild         errorCode = "dev_build"
	codeTargetUnsafe     errorCode = "target_unsafe"
)

type errorLine struct {
	Event   string    `json:"event"`
	Exit    int       `json:"exit"`
	Code    errorCode `json:"code"`
	Message string    `json:"message"`
	Next    string    `json:"next,omitzero"`
}

type codedError struct {
	code errorCode
	next string
	err  error
}

func (c *codedError) Error() string { return c.err.Error() }

func (c *codedError) Unwrap() error { return c.err }

func refuse(code errorCode, next string, err error) error {
	if _, ok := errors.AsType[*codedError](err); !ok {
		err = &codedError{code, next, err}
	}
	return &usageError{err}
}

func (a *app) admit(ctx context.Context) error {
	p, err := loadPolicy(ctx, a.policyPath, a.policyUID)
	if err == nil {
		err = p.checkUser(os.Geteuid())
	}
	if err != nil {
		return denied(err)
	}
	a.policy = p
	return nil
}

func (a *app) allowed(ctx context.Context, what, path string) error {
	if err := a.policy.checkPath(ctx, what, path); err != nil {
		return denied(err)
	}
	return nil
}

func denied(err error) error {
	if errors.Is(err, context.Canceled) {
		return &codedError{codeInterrupted, "", err}
	}
	return refuse(codePolicyDenied, "", err)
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

// An open debt comes first, whatever else went wrong, because it costs money.
func classifyError(name string, exit int, err error) (errorCode, string) {
	c, coded := errors.AsType[*codedError](err)
	if exit == engine.ExitDebt {
		if coded && c.code == codeDebt { // reap keeps an open session
			return c.code, c.next
		}
		return codeDebt, nextReap
	}
	if exit == engine.ExitInterrupted && (!coded || c.code != codeInterrupted) {
		return codeInterrupted, "burst status"
	}
	if coded {
		switch {
		case c.code != codeUsage || c.next != "":
			return c.code, c.next
		case name == "print":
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
	case engine.ExitInfra:
		return codeInfra, "burst doctor"
	case engine.ExitUsage:
		return codeConfig, "burst doctor"
	case engine.ExitJobFailed:
		return codeFailed, ""
	}
	return codeError, ""
}

const maxMessage = 500

// Each URL is hidden, because one can carry a password or an access key.
func oneLine(err error) string {
	lines := strings.FieldsFunc(engine.Printable(err.Error()), func(r rune) bool { return r == '\n' })
	words := strings.Fields(strings.Join(lines, "; "))
	for i, w := range words {
		if strings.Contains(w, "://") {
			words[i] = "(URL)"
		}
	}
	text := strings.Join(words, " ")
	return strings.ToValidUTF8(text[:min(len(text), maxMessage)], "")
}

func (a *app) problem(name string, exit int, err error) {
	if !a.json {
		return
	}
	code, next := classifyError(name, exit, err)
	raw, encodeErr := encode(errorLine{Event: "error", Exit: exit, Code: code, Message: oneLine(errors.New(a.hide(err.Error()))), Next: next})
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.closed {
		a.put(raw, encodeErr)
	}
}

func (a *app) conclude(ctx context.Context, name string, code int, err error) int {
	if err != nil {
		if name != "demo" && name != "ls" {
			a.recall()
		}
		_, usage := errors.AsType[*usageError](err)
		switch {
		case code == engine.ExitOK && errors.Is(err, context.Canceled):
			code = engine.ExitInterrupted
		case usage && code != engine.ExitDebt:
			code = engine.ExitUsage
		default:
			code = combineExit(code, engine.ExitJobFailed)
		}
		a.errorf("%v", err)
		a.problem(name, code, err)
	}
	return a.settle(ctx, code)
}

// settle keeps a command from passing for a success when a record got lost. It never
// touches another code, above all not the one for a sandbox that may still exist.
func (a *app) settle(ctx context.Context, code int) int {
	lost := a.stdout.flush()
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.json && a.writeErr == nil {
		a.writeErr = lost
	}
	switch {
	case a.writeErr == nil || code != engine.ExitOK:
		return code
	case ctx.Err() != nil:
		return engine.ExitInterrupted
	}
	return engine.ExitInfra
}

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

func (a *app) parse(ctx context.Context, f *flag.FlagSet, args []string) (pos, tail []string, err error) {
	a.json = wantsJSON(f, args)
	if err := a.admit(ctx); err != nil {
		return nil, nil, err
	}
	return a.read(f, args)
}

func (a *app) read(f *flag.FlagSet, args []string) (pos, tail []string, err error) {
	wanted := wantsJSON(f, args)
	var help bytes.Buffer
	f.SetOutput(&help)
	if pos, tail, err = parse(f, args); err != nil {
		a.json = wanted // package flag has stopped halfway, maybe before the last --json
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.Stderr.Write(help.Bytes())
	return pos, tail, err
}
