// Package app is the Module that joins everything into the burst command.
//
// Its Interface is Main. Its Implementation reads the config, enforces the host
// policy, builds the Adapters, runs one subcommand, prints events, and picks
// the exit code. It is the only place that reads the process environment or
// knows a cloud by name.
package app

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/serhii12/burst/internal/engine"
	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/patch"
	"github.com/serhii12/burst/internal/provider"
)

// Version is the burst version. The User-Agent holds it and nothing else.
const Version = "1.0.0"

// Env is the outside world of one command.
type Env struct {
	Args   []string // without the program name
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
	Abort  <-chan struct{} // closed by the second signal

	// The rest is for tests in this package.
	getenv     func(string) string
	policyPath string
	policyUID  uint32
	build      builder
	date       func(ctx context.Context, cloud, baseURL string) (time.Time, error) // the clock of a cloud
}

type app struct {
	Env
	policy hostPolicy
	config string // --config
	json   bool

	mu     sync.Mutex // guards the two writers and closed
	closed bool       // the last JSON record is out

	hidden []string // the keys in each spelling, the longest first
}

const usage = `burst runs jobs in throwaway cloud sandboxes and always cleans up.

  burst run     [flags] -- CMD...          one job
  burst wave    [flags] --jobs FILE        many jobs, one JSON object per line
  burst wave    [flags] --shards M -- CMD  the same job M times, with {i} and {n}
  burst status  [LEASE | --wave ID]        what is running and what is left
  burst cancel  LEASE | --wave ID | --all  stop jobs
  burst collect LEASE [--wait] [--out DIR] finish a job whose process died
  burst apply   LEASE [--check] [--force]  put a reviewed patch into your tree
  burst reap    [--stateless] [--dry-run]  delete what is expired or orphaned
  burst doctor  [--reaper]                 check this machine and every account
  burst init                               make the config and the reap key
  burst prune   [--older 14d]              remove finished leases
  burst print   cron | cron-reaper | launchd | systemd | config-example | reaper-config
  burst version

Run "burst COMMAND -h" for the flags.

Exit codes: 0 all good, 1 a job failed, 2 the cloud failed, 3 a sandbox may
still exist (run "burst reap"), 4 bad usage or config, 130 interrupted.
`

// usageError makes the exit code 4.
type usageError struct{ err error }

// Error implements error.
func (u *usageError) Error() string { return u.err.Error() }

// Unwrap returns the cause.
func (u *usageError) Unwrap() error { return u.err }

func badUsage(format string, args ...any) error {
	return &usageError{&codedError{code: codeUsage, err: fmt.Errorf(format, args...)}}
}

const codeUsage = "usage" // the help of the command tells more

// codedError tells a program what is wrong, and what to run next if that helps.
type codedError struct {
	code, next string
	err        error
}

// Error implements error.
func (c *codedError) Error() string { return c.err.Error() }

// Unwrap returns the cause.
func (c *codedError) Unwrap() error { return c.err }

// coded adds a code to err, unless a place closer to the cause has given one.
func coded(code, next string, err error) error {
	if _, ok := errors.AsType[*codedError](err); ok || err == nil {
		return err
	}
	return &codedError{code: code, next: next, err: err}
}

// Main runs one command and returns the exit code.
func Main(ctx context.Context, env Env) int {
	if env.getenv == nil {
		env.getenv = os.Getenv
	}
	if env.policyPath == "" {
		env.policyPath = systemPolicyPath
	}
	if env.build == nil {
		env.build = buildProvider
	}
	if env.date == nil {
		env.date = cloudDate
	}
	a := &app{Env: env}
	if len(env.Args) == 0 || env.Args[0] == "help" || env.Args[0] == "-h" || env.Args[0] == "--help" {
		fmt.Fprint(a.Stdout, usage)
		if len(env.Args) == 0 {
			return engine.ExitUsage
		}
		return engine.ExitOK
	}
	name, args := env.Args[0], env.Args[1:]
	commands := map[string]func(context.Context, []string) (int, error){
		"run": a.run, "wave": a.wave, "status": a.status, "cancel": a.cancel, "collect": a.collect, "apply": a.apply,
		"reap": a.reap, "doctor": a.doctor, "init": a.init, "prune": a.prune, "print": a.print, "version": a.version,
	}
	cmd, ok := commands[name]
	if !ok {
		a.json = wantsJSON(nil, env.Args)
		return a.fail(name, 0, &usageError{&codedError{code: "unknown_command", next: "burst help", err: errors.New("unknown command, run: burst help")}})
	}
	code, err := cmd(ctx, args)
	switch {
	case errors.Is(err, flag.ErrHelp):
		return engine.ExitOK
	case err != nil:
		return a.fail(name, code, err)
	}
	return code
}

// fail reports the error of a command and returns the exit code. A program that reads JSON hears
// of it in the last record, which is this one unless the command has written its own.
func (a *app) fail(command string, code int, err error) int {
	a.recall()
	text := a.hide(engine.Printable(err.Error()))
	a.errorf("%s", text)
	if _, ok := errors.AsType[*usageError](err); ok {
		code = engine.ExitUsage
	}
	code = max(code, engine.ExitJobFailed)
	a.mu.Lock()
	silent := !a.json || a.closed
	a.mu.Unlock()
	if !silent {
		word, next := explain(command, code, err)
		last(a, errorLine{Event: "error", Exit: code, Code: word, Message: summarize(errors.New(text)), Next: next})
	}
	return code
}

// errorLine is the last JSON record of a command that failed before it could write another one.
type errorLine struct {
	Event   string `json:"event"`
	Exit    int    `json:"exit"`
	Code    string `json:"code"` // one of a closed list, see explain
	Message string `json:"message"`
	Next    string `json:"next,omitzero"` // a safe command, or none
}

// explain returns the code of an error and a command that helps. It reads types and the exit
// code, never the text.
func explain(command string, code int, err error) (word, next string) {
	c, known := errors.AsType[*codedError](err)
	_, usage := errors.AsType[*usageError](err)
	switch {
	case known && c.code == codeUsage && c.next == "" && command == "print": // it has no flags, so no help either
		return c.code, "burst help"
	case known && c.code == codeUsage && c.next == "":
		return c.code, "burst " + command + " -h"
	case known:
		return c.code, c.next
	case errors.Is(err, lease.ErrBusy):
		return "busy", "burst status"
	case errors.Is(err, lease.ErrNotFound):
		return "not_found", "burst status"
	case usage:
		return "config", "burst doctor"
	case code == engine.ExitDebt:
		return "debt", "burst reap"
	case code == engine.ExitInfra:
		return "infra", "burst doctor"
	case code == engine.ExitInterrupted:
		return "interrupted", "burst status"
	}
	return "error", ""
}

const maxSummary = 500 // bytes of an error in JSON

// summarize puts an error on one short line that can't drive a terminal.
func summarize(err error) string {
	lines := strings.FieldsFunc(engine.Printable(err.Error()), func(r rune) bool { return r == '\n' })
	text := strings.Join(strings.Fields(strings.Join(lines, "; ")), " ")
	return strings.ToValidUTF8(text[:min(len(text), maxSummary)], "")
}

func (a *app) errorf(format string, args ...any) {
	a.mu.Lock()
	defer a.mu.Unlock()
	fmt.Fprintf(a.Stderr, "burst: %s\n", a.hide(engine.Printable(fmt.Sprintf(format, args...))))
}

// remember makes hide know more keys.
func (a *app) remember(keys []fsx.Secret) {
	for _, k := range keys {
		quoted := strconv.Quote(k.Reveal()) // an error often quotes what was typed
		a.hidden = append(a.hidden, k.Reveal(), quoted[1:len(quoted)-1])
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
		files := slices.Collect(maps.Values(c.ReapKeys.Files))
		for _, account := range c.Accounts {
			files = append(files, account.KeyFile)
		}
		for _, file := range files {
			if k, err := c.secret(file); err == nil {
				a.remember([]fsx.Secret{k})
			}
		}
	}
}

// hide takes the known keys out of text. A user can type one where burst wants something else.
func (a *app) hide(text string) string {
	for _, key := range a.hidden {
		text = strings.ReplaceAll(text, key, fsx.Secret{}.String())
	}
	return text
}

func (a *app) printf(format string, args ...any) {
	a.mu.Lock()
	defer a.mu.Unlock()
	fmt.Fprint(a.Stdout, engine.Printable(fmt.Sprintf(format, args...)))
}

// record is everything that --json can print.
type record interface {
	check | doneLine | errorLine | resultLine | engine.Event | engine.ReapReport | lease.Lease | patch.Verdict
}

// line writes one NDJSON record.
func line[T record](a *app, v T) {
	raw, err := json.Marshal(v)
	if err != nil {
		raw = []byte(`{"event":"error"}`)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.Stdout.Write(append(raw, '\n'))
}

// last writes a record that can end the output of a command. After it no error record follows.
func last[T record](a *app, v T) {
	a.mu.Lock()
	a.closed = true
	a.mu.Unlock()
	line(a, v)
}

// flags starts a flag set with the flags of every command.
func (a *app) flags(name string) *flag.FlagSet {
	f := flag.NewFlagSet("burst "+name, flag.ContinueOnError)
	f.SetOutput(a.Stderr)
	f.StringVar(&a.config, "config", a.configPath(), "config file")
	f.BoolVar(&a.json, "json", false, "print JSON")
	return f
}

// parse enforces the host policy and reads the flags of a command. The policy comes first, so
// that a denied user doesn't even get the help.
func (a *app) parse(ctx context.Context, f *flag.FlagSet, args []string) (pos, tail []string, err error) {
	wants := wantsJSON(f, args) // for a failure before or in the flags
	a.json = wants
	if a.policy, err = loadPolicy(ctx, a.policyPath, a.policyUID); err == nil {
		err = a.policy.checkUser(os.Geteuid())
	}
	if err != nil {
		return nil, nil, &usageError{coded(codePolicy, "", err)}
	}
	a.json = false // the flags have the last word
	if pos, tail, err = parse(f, args); err != nil {
		a.json = wants
	}
	return pos, tail, err
}

// wantsJSON looks for --json without parsing the flags. The value of another flag is no wish, and
// neither is a word of the job. f is nil when no flag is known.
func wantsJSON(f *flag.FlagSet, args []string) bool {
	if i := slices.Index(args, "--"); i >= 0 {
		args = args[:i]
	}
	wants := false
	for i := 0; i < len(args); i++ {
		name, dashed := strings.CutPrefix(args[i], "-")
		if !dashed {
			continue
		}
		name, value, given := strings.Cut(strings.TrimPrefix(name, "-"), "=")
		if name == "json" {
			if on, err := strconv.ParseBool(value); !given {
				wants = true
			} else if err == nil {
				wants = on
			}
			continue
		}
		if f == nil || given {
			continue
		}
		if known := f.Lookup(name); known != nil {
			if b, ok := known.Value.(interface{ IsBoolFlag() bool }); !ok || !b.IsBoolFlag() {
				i++ // its value
			}
		}
	}
	return wants
}

// parse accepts flags before and after the arguments. Everything after "--" is
// left alone and returned as tail.
func parse(f *flag.FlagSet, args []string) (pos, tail []string, err error) {
	for i, x := range args {
		if x == "--" {
			args, tail = args[:i], args[i+1:]
			break
		}
	}
	out, total := f.Output(), len(args)
	f.SetOutput(io.Discard) // the flag package repeats what was typed, and that can be a key
	defer f.SetOutput(out)
	for len(args) > 0 {
		if err := f.Parse(args); err != nil {
			f.SetOutput(out)
			f.Usage()
			if errors.Is(err, flag.ErrHelp) {
				return nil, nil, err
			}
			return nil, nil, badFlag(f, total-f.NArg(), err)
		}
		if args = f.Args(); len(args) > 0 {
			pos, args = append(pos, args[0]), args[1:]
		}
	}
	return pos, tail, nil
}

// badFlag names a flag only when the command has it. Of anything else it tells the place, at.
func badFlag(f *flag.FlagSet, at int, err error) error {
	text, known := err.Error(), ""
	f.VisitAll(func(x *flag.Flag) {
		if strings.Contains(text, " -"+x.Name+": ") || strings.HasSuffix(text, ": -"+x.Name) {
			known = x.Name
		}
	})
	if known != "" {
		return badUsage("--%s needs a valid value", known)
	}
	return badUsage("argument %d is no flag of this command", at)
}

// list is a flag that may be given many times.
type list []string

// String implements flag.Value.
func (l *list) String() string { return strings.Join(*l, ",") }

// Set implements flag.Value.
func (l *list) Set(s string) error { *l = append(*l, s); return nil }

// span is a duration flag that also knows days.
type span time.Duration

// String implements flag.Value.
func (s *span) String() string { return time.Duration(*s).String() }

// Set implements flag.Value.
func (s *span) Set(text string) error {
	v, err := parseDuration(text)
	*s = span(v)
	return err
}

func (a *app) home(variable, fallback string) string {
	if v := a.getenv(variable); filepath.IsAbs(v) {
		return v
	}
	return filepath.Join(a.getenv("HOME"), fallback)
}

func (a *app) configPath() string {
	return filepath.Join(a.home("XDG_CONFIG_HOME", ".config"), "burst", "config.json")
}

func (a *app) stateDir(c config) string {
	if c.StateDir != "" {
		return c.StateDir
	}
	return filepath.Join(a.home("XDG_STATE_HOME", ".local/state"), "burst")
}

// load reads the config and opens the state directory.
func (a *app) load(ctx context.Context, u use) (config, *lease.Store, error) {
	path, err := filepath.Abs(a.config)
	if err != nil {
		return config{}, nil, &usageError{err}
	}
	c, err := loadConfig(path, u)
	if err != nil {
		return c, nil, &usageError{err}
	}
	for what, p := range map[string]string{"patch_dir": c.PatchDir, "state_dir": a.stateDir(c)} {
		if err := a.policy.checkPath(ctx, what, p); err != nil {
			return c, nil, &usageError{err}
		}
	}
	s, err := lease.Open(a.stateDir(c))
	if err != nil {
		return c, nil, &usageError{err}
	}
	return c, s, nil
}

// ready is a loaded config with a working engine.
type ready struct {
	c       config
	store   *lease.Store
	keys    secrets
	engine  *engine.Engine
	names   []engine.Profile
	partial error // accounts or profiles that could not be built
}

// start loads the config and builds the engine.
func (a *app) start(ctx context.Context, size provider.Size, u use) (ready, error) {
	c, store, err := a.load(ctx, u)
	if err != nil {
		return ready{}, err
	}
	return a.assemble(c, store, size, u)
}

// assemble builds the engine. Commands that run jobs refuse a partial one.
func (a *app) assemble(c config, store *lease.Store, size provider.Size, u use) (ready, error) {
	keys, ring, partial, err := c.loadSecrets()
	a.remember(keys.all())
	if err != nil {
		return ready{}, &usageError{err}
	}
	const agent = "burst/" + Version
	profiles, err := c.profiles(keys, size, agent, a.build)
	if u == reaperOnly {
		more, moreErr := c.reapers(keys, agent, a.build)
		profiles, err = append(profiles, more...), errors.Join(err, moreErr)
	}
	r := ready{c: c, store: store, keys: keys, names: profiles, partial: errors.Join(partial, err)}
	r.engine = engine.New(engine.Options{Store: store, Keys: ring, Pool: c.Pool, Profiles: profiles, Policy: c.patchPolicy(), PatchDir: c.PatchDir, Events: a.event})
	return r, nil
}

// event prints one event of the engine. Job output goes to stdout, everything
// else to stderr, so that "burst run" can stand in a pipe.
func (a *app) event(e engine.Event) {
	if a.json {
		line(a, e)
		return
	}
	e.Task, e.Text = strings.ReplaceAll(engine.Printable(e.Task), "\n", " "), engine.Printable(e.Text)
	a.mu.Lock()
	defer a.mu.Unlock()
	if e.Kind == "log" {
		for line := range strings.Lines(e.Text) {
			if e.Task != "" {
				fmt.Fprintf(a.Stdout, "[%s] ", e.Task)
			}
			fmt.Fprint(a.Stdout, line)
			if !strings.HasSuffix(line, "\n") {
				fmt.Fprintln(a.Stdout)
			}
		}
		return
	}
	if e.Kind == "finished" {
		return // the summary has it
	}
	fmt.Fprintf(a.Stderr, "burst: %s", e.Kind)
	for _, s := range []string{e.Task, e.Lease, e.Profile, e.Text} {
		if s != "" {
			fmt.Fprintf(a.Stderr, " %s", s)
		}
	}
	fmt.Fprintln(a.Stderr)
}

func (a *app) version(context.Context, []string) (int, error) {
	a.printf("burst %s\n", buildVersion())
	return engine.ExitOK, nil
}

func buildVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok || info.Main.Version == "" || info.Main.Version == "(devel)" {
		return Version
	}
	return strings.TrimPrefix(info.Main.Version, "v")
}
