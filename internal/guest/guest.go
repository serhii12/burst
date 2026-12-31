// Package guest is the Module that runs one job inside one sandbox.
//
// Its Interface is seven steps: Probe, Unpack, JobFiles, Start, Poll, Stop and
// Export. Its Implementation is a set of short POSIX scripts that go through
// the Exec method of the provider Seam, plus strict parsers for their replies.
// Every cloud therefore gets the same job, log and patch behavior. A user
// command never becomes part of a control script: it travels as base64 or as a
// NUL-delimited list.
//
// The guest is hostile. A reply is parsed, bounded and never trusted.
package guest

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

const (
	// PollChunk is the most log bytes that one Poll returns.
	PollChunk = 256 << 10
	// SourceFile, ScriptFile and EnvFile are the names that the caller uploads.
	SourceFile = "source.tar.gz"
	ScriptFile = "job.sh"
	EnvFile    = "job.env"
	// PatchFile and ReportFile are what Export leaves behind.
	PatchFile  = "out/patch"
	ReportFile = "out/report.tar"

	startAcks = 100 // looks for the wrapper, a tenth of a second apart
)

// ExecFunc runs one short script. The engine wraps Provider.Exec with it, so
// that call IDs and the expiry guard stay in one place.
type ExecFunc func(ctx context.Context, script string, timeout time.Duration) (provider.ExecResult, error)

// Guest talks to one sandbox.
type Guest struct {
	exec ExecFunc
	work string // absolute work directory, known after Probe
	user string // unprivileged user, or "" when the shell isn't root
}

// New returns a Guest. work may be empty until Probe has found it.
func New(exec ExecFunc, work, user string) *Guest {
	return &Guest{exec: exec, work: work, user: user}
}

// WorkDir returns the work directory.
func (g *Guest) WorkDir() string { return g.work }

// ProbeOptions says what the job needs.
type ProbeOptions struct {
	User       string   // account for the job when the shell is root
	Tools      []string // extra programs that must exist
	WaitDocker bool
	MinFreeKiB int64
}

// ProbeResult is what the machine offers.
type ProbeResult struct {
	WorkDir    string
	User       string // "" when no privilege drop is needed
	Arch       string
	FreeKiB    int64
	HasSetsid  bool
	HasTimeout bool
}

// Probe checks the tools, creates the private work directory, looks for leaked
// credentials, and picks the unprivileged account.
func (g *Guest) Probe(ctx context.Context, o ProbeOptions) (ProbeResult, error) {
	var r ProbeResult
	for _, name := range append([]string{o.User}, o.Tools...) {
		if name != "" && !plain(name, "._+-") {
			return r, provider.Reject(provider.FaultConfig, "", "exec", "name %q is not valid", name)
		}
	}
	limit, docker := 30*time.Second, "0"
	if o.WaitDocker {
		limit, docker = 85*time.Second, "1"
	}
	out, err := g.run(ctx, "probe", limit, vars{
		"W": g.work, "GU": o.User, "NEED": strings.Join(o.Tools, " "), "DOCKER": docker, "MINFREE": strconv.FormatInt(o.MinFreeKiB, 10),
	}, probeScript)
	if err != nil {
		return r, err
	}
	f := strings.Split(firstLine(out), " ")
	switch {
	case f[0] == "TAINT" && len(f) == 2:
		return r, fault(provider.FaultIsolation, "probe", "credentials in the sandbox: %s", provider.SafeCode(strings.ReplaceAll(f[1], "/", "_")))
	case f[0] == "P0" && len(f) == 2:
		return r, fault(provider.FaultConfig, "probe", "%s", printable(f[1]))
	case f[0] != "P1" || len(f) != 7:
		return r, badReply("probe")
	}
	free, err := strconv.ParseInt(f[4], 10, 64)
	if err != nil || !validWork(f[1]) || f[2] != "-" && !plain(f[2], "._-") || !plain(f[3], "_-") || g.work != "" && g.work != f[1] {
		return r, badReply("probe")
	}
	r = ProbeResult{WorkDir: f[1], Arch: f[3], FreeKiB: free, HasSetsid: f[5] == "1", HasTimeout: f[6] == "1"}
	if f[2] != "-" {
		r.User = f[2]
	}
	g.work, g.user = r.WorkDir, r.User
	return r, nil
}

// Unpack verifies the uploaded source, extracts it, and builds the baseline
// commit. The tree of that commit must equal baseTree.
func (g *Guest) Unpack(ctx context.Context, sha256, baseTree, objectFormat string) error {
	if !hexID(sha256, 64) || !hexID(baseTree, 40) && !hexID(baseTree, 64) || objectFormat != "sha1" && objectFormat != "sha256" {
		return provider.Reject(provider.FaultTerminal, "", "exec", "unpack: manifest is not valid")
	}
	body := prelude("unpack-tree", vars{"W": g.work, "BASE": baseTree, "FMT": objectFormat}) + unpackTree
	out, err := g.run(ctx, "unpack", 90*time.Second, vars{"W": g.work, "U": g.user, "SHA": sha256, "BODY": body}, unpackScript)
	if err != nil {
		return err
	}
	switch line := firstLine(out); {
	case line == "U1 "+baseTree:
		return nil
	case strings.HasPrefix(line, "U0 "):
		return fault(provider.FaultTerminal, "unpack", "%s", printable(line[3:]))
	}
	return badReply("unpack")
}

// Start launches the job once and waits until its wrapper runs. A second call
// changes nothing.
func (g *Guest) Start(ctx context.Context) error {
	out, err := g.run(ctx, "start", 30*time.Second, vars{"W": g.work, "U": g.user, "LAUNCH": launchScript, "ACK": strconv.Itoa(startAcks)}, startScript)
	if err != nil {
		return err
	}
	switch line := firstLine(out); {
	case line == "S1 started" || line == "S1 already":
		return nil
	case strings.HasPrefix(line, "S0 "):
		return fault(provider.FaultTerminal, "start", "%s", printable(line[3:]))
	}
	return badReply("start")
}

// PollResult is one look at a running job.
type PollResult struct {
	Size    int64  // bytes in the guest log now, never above the limit
	Dropped int64  // bytes that the limit cut off
	Done    bool   // the job has ended
	Exit    int    // valid with Done
	Lost    bool   // the job wrapper died without an exit code
	Output  []byte // log bytes from the requested offset
}

// Poll reads the exit code first, then the log from offset. That order can't
// lose the last output of a job that ends between the two reads.
func (g *Guest) Poll(ctx context.Context, offset int64) (PollResult, error) {
	var r PollResult
	out, err := g.run(ctx, "poll", 30*time.Second, vars{"W": g.work, "O": strconv.FormatInt(offset, 10), "MAX": strconv.Itoa(PollChunk)}, pollScript)
	if err != nil {
		return r, err
	}
	head, body, _ := bytes.Cut(out, []byte("\n"))
	f := strings.Split(string(head), " ")
	if len(f) != 5 || f[0] != "B1" {
		return r, badReply("poll")
	}
	size, err1 := strconv.ParseInt(f[1], 10, 64)
	n, err2 := strconv.Atoi(f[3])
	dropped, err3 := strconv.ParseInt(f[4], 10, 64)
	if err1 != nil || err2 != nil || err3 != nil || size < 0 || n < 0 || n > PollChunk || dropped < 0 {
		return r, badReply("poll")
	}
	r.Size, r.Dropped = size, dropped
	switch f[2] {
	case "-":
	case "lost":
		r.Lost = true
	default:
		code, err := strconv.Atoi(f[2])
		if err != nil || code < 0 || code > 255 {
			return r, badReply("poll")
		}
		r.Done, r.Exit = true, code
	}
	r.Output, err = base64.StdEncoding.DecodeString(string(bytes.TrimSpace(body)))
	if err != nil || len(r.Output) != n {
		return r, badReply("poll")
	}
	return r, nil
}

// Stop ends the job: TERM first, KILL after five seconds.
func (g *Guest) Stop(ctx context.Context) error {
	out, err := g.run(ctx, "stop", 30*time.Second, vars{"W": g.work}, stopScript)
	if err != nil {
		return err
	}
	if firstLine(out) != "K1 ok" {
		return badReply("stop")
	}
	return nil
}

// ExportOptions says what to bring home.
type ExportOptions struct {
	BaseTree    string
	Patch       bool
	AllowBinary bool
	Reports     []string // relative paths inside the source tree
	MaxPatch    int64
	MaxReport   int64
}

// ExportResult describes the files that Export made. The digest proves the
// transport, never the content.
type ExportResult struct {
	SHA256     string // "" when no patch was asked for
	PatchBytes int64
	Overflow   bool
	ReportSize int64    // 0 when there is none, -1 when it is over the limit
	Skipped    []string // "nested:path", "binary:path" or "unreadable:"
}

// Export writes the patch and the report archive.
func (g *Guest) Export(ctx context.Context, o ExportOptions) (ExportResult, error) {
	var r ExportResult
	for _, p := range o.Reports {
		if err := ValidReport(p); err != nil {
			return r, provider.Reject(provider.FaultConfig, "", "exec", "%w", err)
		}
	}
	if !hexID(o.BaseTree, 40) && !hexID(o.BaseTree, 64) {
		return r, provider.Reject(provider.FaultTerminal, "", "exec", "export: base tree is not valid")
	}
	var reports strings.Builder
	for _, p := range o.Reports {
		reports.WriteString(" " + quote(p))
	}
	body := prelude("export-tree", vars{
		"W": g.work, "BASE": o.BaseTree, "PATCH": flag(o.Patch), "BIN": flag(o.AllowBinary),
		"MAXP": strconv.FormatInt(o.MaxPatch, 10), "MAXR": strconv.FormatInt(o.MaxReport, 10),
	}) + "set --" + reports.String() + "\n" + exportTree
	out, err := g.run(ctx, "export", 90*time.Second, vars{"W": g.work, "U": g.user, "BODY": body}, exportScript)
	if err != nil {
		return r, err
	}
	line := firstLine(out)
	if reason, ok := strings.CutPrefix(line, "E0 "); ok {
		return r, fault(provider.FaultTerminal, "export", "%s", printable(reason))
	}
	f := strings.Split(line, " ")
	if len(f) != 6 || f[0] != "E1" {
		return r, badReply("export")
	}
	size, err1 := strconv.ParseInt(f[2], 10, 64)
	report, err2 := strconv.ParseInt(f[4], 10, 64)
	if err1 != nil || err2 != nil || size < 0 || report < -1 || f[3] != "0" && f[3] != "1" || o.Patch != hexID(f[1], 64) {
		return r, badReply("export")
	}
	r = ExportResult{PatchBytes: size, Overflow: f[3] == "1", ReportSize: report}
	if o.Patch {
		r.SHA256 = f[1]
	}
	if f[5] != "-" {
		raw, err := base64.StdEncoding.DecodeString(f[5])
		if err != nil {
			return r, badReply("export")
		}
		for p := range strings.SplitSeq(strings.TrimSuffix(string(raw), "\x00"), "\x00") {
			r.Skipped = append(r.Skipped, printable(p))
		}
	}
	return r, nil
}

// ValidReport accepts a clean relative path that stays in the source tree.
func ValidReport(p string) error {
	if p == "" || p == "." || path.IsAbs(p) || path.Clean(p) != p || p == ".." || strings.HasPrefix(p, "../") ||
		strings.ContainsAny(p, "\x00\n\r") || p == ".git" || strings.HasPrefix(p, ".git/") {
		return fmt.Errorf("report path %q: want a clean relative path inside the repo", p)
	}
	return nil
}

type vars map[string]string

// prelude starts a script. The marker comment names the step for a person who
// reads the process list, and for the scripted test guest.
func prelude(step string, v vars) string {
	var b strings.Builder
	b.WriteString("# burst:" + step + "\nLC_ALL=C; export LC_ALL\n")
	for _, k := range []string{"W", "U", "GU", "NEED", "DOCKER", "MINFREE", "SHA", "BASE", "FMT", "O", "MAX", "PATCH", "BIN", "MAXP", "MAXR", "BODY", "LAUNCH", "ACK"} {
		if val, ok := v[k]; ok {
			b.WriteString(k + "=" + quote(val) + "\n")
		}
	}
	return b.String()
}

func (g *Guest) run(ctx context.Context, step string, limit time.Duration, v vars, script string) ([]byte, error) {
	if step != "probe" && !validWork(g.work) {
		return nil, provider.Reject(provider.FaultTerminal, "", "exec", "%s: no work directory", step)
	}
	res, err := g.exec(ctx, prelude(step, v)+script, limit)
	if err != nil {
		return nil, err
	}
	if !res.Completed {
		return nil, &provider.Fault{Kind: provider.FaultRetryable, Op: "exec", Code: step + "_incomplete"}
	}
	if res.Exit != 0 {
		return nil, fault(provider.FaultTerminal, step, "exit %d: %s", res.Exit, printable(string(provider.Tail(res.Stderr))))
	}
	return res.Stdout, nil
}

func fault(kind provider.FaultKind, step, format string, args ...any) *provider.Fault {
	return &provider.Fault{Kind: kind, Effect: provider.EffectAccepted, Op: "exec", Code: step + "_failed", Err: fmt.Errorf(format, args...)}
}

func badReply(step string) *provider.Fault {
	return &provider.Fault{Kind: provider.FaultTerminal, Op: "exec", Code: step + "_bad_reply", Err: errors.New("the guest gave a malformed reply")}
}

// quote makes s one shell word.
func quote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

func flag(b bool) string {
	if b {
		return "1"
	}
	return "0"
}

func firstLine(b []byte) string {
	line, _, _ := bytes.Cut(b, []byte("\n"))
	return string(line)
}

func hexID(s string, n int) bool {
	if len(s) != n {
		return false
	}
	for _, c := range []byte(s) {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func plain(s, extra string) bool {
	for _, c := range []byte(s) {
		if (c < '0' || c > '9') && (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && strings.IndexByte(extra, c) < 0 {
			return false
		}
	}
	return s != "" && s[0] != '-'
}

func validWork(s string) bool {
	return len(s) > 1 && s[0] == '/' && path.Clean(s) == s && plain(s[1:], "._/-")
}

// printable drops control characters from guest text and caps it.
func printable(s string) string {
	s = strings.Map(func(r rune) rune {
		if r < 0x20 || r >= 0x7f && r < 0xa0 || r == 0xfffd {
			return ' '
		}
		return r
	}, strings.ToValidUTF8(s, " "))
	if len(s) > 400 {
		s = strings.ToValidUTF8(s[len(s)-400:], "")
	}
	return strings.TrimSpace(s)
}
