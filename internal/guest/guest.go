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
	PollChunk  = 256 << 10
	SourceFile = "source.tar.gz"
	ScriptFile = "job.sh"
	EnvFile    = "job.env"
	PatchFile  = "out/patch"
	ReportFile = "out/report.tar"

	startAcks = 100
	loginWait = 10 // seconds
)

type ExecFunc func(ctx context.Context, script string, timeout time.Duration) (provider.ExecResult, error)

type Guest struct {
	exec ExecFunc
	work string
	user string
}

func New(exec ExecFunc, work, user string) *Guest {
	return &Guest{exec: exec, work: work, user: user}
}

func (g *Guest) WorkDir() string { return g.work }

type ProbeOptions struct {
	User       string
	Tools      []string
	WaitDocker bool
	MinFreeKiB int64
}

type ProbeResult struct {
	WorkDir    string
	User       string
	Arch       string
	FreeKiB    int64
	HasSetsid  bool
	HasTimeout bool
}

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

// AgentScan looks for logins that the posture doesn't allow, and for the one that an agent needs. With the
// proxy posture each of the secrets has to be a placeholder. Else the only one is provider.SecretGitHub.
func (g *Guest) AgentScan(ctx context.Context, p provider.Posture, secrets []string) error {
	for i, s := range secrets {
		if !provider.ValidSecret(s) { // never quoted, because it may be the secret itself
			return provider.Reject(provider.FaultConfig, "", "exec", "secret %d has no valid name", i+1)
		}
	}
	out, err := g.run(ctx, "agent-scan", 30*time.Second, vars{"U": g.user, "MODE": p.String(), "SECRETS": strings.Join(secrets, " "), "WAIT": strconv.Itoa(loginWait)}, agentScript)
	if err != nil {
		return err
	}
	line := firstLine(out)
	if code, ok := strings.CutPrefix(line, "TAINT "); ok {
		return fault(provider.FaultIsolation, "agent_scan", "credentials in the sandbox: %s", provider.SafeCode(strings.ReplaceAll(code, "/", "_")))
	}
	if reason, ok := strings.CutPrefix(line, "P0 "); ok {
		return fault(provider.FaultConfig, "agent_scan", "%s", printable(reason))
	}
	if line != "A1 ok" {
		return badReply("agent_scan")
	}
	return nil
}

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

type PollResult struct {
	Size    int64
	Dropped int64
	Done    bool
	Exit    int
	Lost    bool
	Absent  bool
	Output  []byte
}

// The exit code is read before the log. That order can't lose the last output of a job that ends
// between the two reads.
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
	case "none":
		r.Absent = true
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

type ExportOptions struct {
	BaseTree    string
	Patch       bool
	AllowBinary bool
	Reports     []string
	MaxPatch    int64
	MaxReport   int64
}

type ExportResult struct {
	SHA256     string
	PatchBytes int64
	Overflow   bool
	ReportSize int64
	Skipped    []string
}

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

func ValidReport(p string) error {
	if p == "" || p == "." || path.IsAbs(p) || path.Clean(p) != p || p == ".." || strings.HasPrefix(p, "../") ||
		strings.ContainsAny(p, "\x00\n\r") || p == ".git" || strings.HasPrefix(p, ".git/") {
		return fmt.Errorf("report path %q: want a clean relative path inside the repo", p)
	}
	return nil
}

type vars map[string]string

// The marker comment also names the step for the scripted test guest.
func prelude(step string, v vars) string {
	var b strings.Builder
	b.WriteString("# burst:" + step + "\nLC_ALL=C; export LC_ALL\n")
	for _, k := range []string{"W", "U", "GU", "NEED", "DOCKER", "MINFREE", "SHA", "BASE", "FMT", "O", "MAX", "PATCH", "BIN", "MAXP", "MAXR", "BODY", "LAUNCH", "LIMIT", "ACK", "MODE", "SECRETS", "WAIT"} {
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
