// Package app is the Module that joins everything into the burst command.
//
// Its Interface is Main. Its Implementation reads the config, enforces the host
// policy, builds the Adapters, runs one subcommand, prints events, and picks
// the exit code. It is the only place that reads the process environment or
// knows a cloud by name.
package app

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/serhii12/burst/internal/engine"
	"github.com/serhii12/burst/internal/lease"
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
	mute   bool // print no events

	summed bool // a summary with the exit code is out

	hidden []string // the keys of this machine in each spelling, the longest first

	mu       sync.Mutex // guards the two writers
	writeErr error      // the first record that got lost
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
	return refuse(codeUsage, "", fmt.Errorf(format, args...))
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
		return a.conclude(ctx, name, 0, refuse(codeUnknownCommand, "burst help", errors.New("unknown command, run: burst help")))
	}
	code, err := cmd(ctx, args)
	if errors.Is(err, flag.ErrHelp) {
		return engine.ExitOK
	}
	return a.conclude(ctx, name, code, err)
}

func (a *app) errorf(format string, args ...any) {
	a.mu.Lock()
	defer a.mu.Unlock()
	fmt.Fprintf(a.Stderr, "burst: %s\n", a.hide(engine.Printable(fmt.Sprintf(format, args...))))
}

func (a *app) printf(format string, args ...any) {
	a.mu.Lock()
	defer a.mu.Unlock()
	fmt.Fprint(a.Stdout, engine.Printable(fmt.Sprintf(format, args...)))
}

// flags starts a flag set with the flags of every command.
func (a *app) flags(name string) *flag.FlagSet {
	f := flag.NewFlagSet("burst "+name, flag.ContinueOnError)
	f.StringVar(&a.config, "config", a.configPath(), "config file")
	f.BoolVar(&a.json, "json", false, "print JSON")
	return f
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
		return config{}, nil, refuse(codeConfig, "", err)
	}
	c, err := loadConfig(path, u)
	if err != nil {
		next := "burst doctor"
		if errors.Is(err, fs.ErrNotExist) {
			next = "burst init"
		}
		return c, nil, refuse(codeConfig, next, err)
	}
	for what, p := range map[string]string{"patch_dir": c.PatchDir, "state_dir": a.stateDir(c)} {
		if err := a.allowed(ctx, what, p); err != nil {
			return c, nil, &usageError{err}
		}
	}
	s, err := lease.Open(a.stateDir(c))
	if err != nil {
		return c, nil, refuse(codeConfig, "burst doctor", err)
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
		return ready{}, refuse(codeConfig, "burst doctor", err)
	}
	const agent = "burst/" + Version
	profiles, err := c.profiles(keys, size, agent, a.build)
	if u == reaperOnly {
		more, moreErr := c.reapers(keys, agent, a.build)
		profiles, err = append(profiles, more...), errors.Join(err, moreErr)
	}
	r := ready{c: c, store: store, keys: keys, names: profiles}
	if err := errors.Join(partial, err); err != nil {
		r.partial = &codedError{codeConfig, "burst doctor", err}
	}
	r.engine = engine.New(engine.Options{Store: store, Keys: ring, Pool: c.Pool, Profiles: profiles, Policy: c.patchPolicy(), PatchDir: c.PatchDir, Events: a.event})
	return r, nil
}

// event prints one event of the engine. Job output goes to stdout, everything
// else to stderr, so that "burst run" can stand in a pipe.
func (a *app) event(e engine.Event) {
	if a.mute {
		return
	}
	e.Task = a.hide(e.Task)
	if e.Kind != "log" { // the output of a job stays as it is, no key was ever in its sandbox
		e.Text = a.hide(e.Text)
	}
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
