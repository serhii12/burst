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
	"github.com/serhii12/burst/internal/release"
)

type Env struct {
	Args   []string
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
	Abort  <-chan struct{}

	getenv     func(string) string
	policyPath string
	policyUID  uint32
	build      builder
	date       func(ctx context.Context, cloud, baseURL string) (time.Time, error)
	release    func() *release.Client
	exe        func() (string, error)
	releaseTag string
	demoRoot   string
}

type app struct {
	Env
	policy hostPolicy
	config string
	json   bool
	mute   bool

	hidden []string

	stdout, stderr *outlet // behind Stdout and Stderr of Env, nil without Main

	mu       sync.Mutex
	writeErr error
	gap      bool // the last log line found no room
	closed   bool // the last record is out, so an error record would contradict it
}

const usage = `burst runs jobs in throwaway cloud sandboxes and always cleans up.

  burst demo                               see the guards at work, for $0 and offline
  burst run     [flags] -- CMD...          one job
  burst wave    [flags] --jobs FILE        many jobs, one JSON object per line
  burst wave    [flags] --shards M -- CMD  the same job M times, with {i} and {n}
  burst status  [LEASE | --wave ID]        what is running and what is left
  burst watch   [--wave ID] [--plain]      follow a wave in the terminal
  burst ui      [--wave ID] [--addr A]     the same in a browser, on 127.0.0.1 only
  burst cancel  LEASE | --wave ID | --all  stop jobs
  burst collect LEASE [--wait] [--out DIR] finish a job whose process died
  burst apply   LEASE [--check] [--force]  put a reviewed patch into your tree
  burst up      --profile NAME [--name N] [--ttl 4h] [--upload] [--hook NAME]
                                           open a sandbox that stays until its ttl
  burst ls      [--all]                    the open sessions, from this machine only
  burst down    LEASE | NAME | --all       end a session and delete its sandbox
  burst reap    [--stateless] [--dry-run]  delete what is expired or orphaned
  burst doctor  [--reaper]                 check this machine and every account
  burst init                               make the config and the reap key
  burst prune   [--older 14d]              remove finished leases
  burst print   cron | cron-reaper | launchd | systemd | config-example | reaper-config
  burst version [--check]                  this version, and with --check the latest
  burst upgrade                            replace this binary with the latest release

Run "burst COMMAND -h" for the flags.

Exit codes: 0 all good, 1 a job failed, 2 the cloud failed, 3 a sandbox may
still exist (run "burst reap"), 4 bad usage or config, 130 interrupted.
`

type usageError struct{ err error }

func (u *usageError) Error() string { return u.err.Error() }

func (u *usageError) Unwrap() error { return u.err }

func badUsage(format string, args ...any) error {
	return refuse(codeUsage, "", fmt.Errorf(format, args...))
}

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
	if env.release == nil {
		env.release = func() *release.Client { return release.New(release.Options{UserAgent: userAgent()}) }
	}
	if env.exe == nil {
		env.exe = os.Executable
	}
	a := &app{Env: env, stdout: newOutlet(env.Stdout, ctx.Done(), env.Abort), stderr: newOutlet(env.Stderr, ctx.Done(), env.Abort)}
	a.Stdout, a.Stderr = a.stdout, a.stderr
	defer a.stderr.flush()
	defer a.stdout.flush()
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
		"reap": a.reap, "doctor": a.doctor, "init": a.init, "prune": a.prune, "print": a.print, "version": a.version, "upgrade": a.upgrade, "demo": a.demo,
		"watch": a.watch, "ui": a.ui, "up": a.up, "ls": a.ls, "down": a.down,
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
	_ = post(a.Stderr, []byte("burst: "+a.hide(engine.Printable(fmt.Sprintf(format, args...)))+"\n"))
}

func (a *app) printf(format string, args ...any) {
	a.mu.Lock()
	defer a.mu.Unlock()
	fmt.Fprint(a.Stdout, engine.Printable(fmt.Sprintf(format, args...)))
}

func (a *app) flags(name string) *flag.FlagSet {
	f := a.bare(name)
	f.StringVar(&a.config, "config", a.configPath(), "config file")
	return f
}

func parse(f *flag.FlagSet, args []string) (pos, tail []string, err error) {
	for i, x := range args {
		if x == "--" {
			args, tail = args[:i], args[i+1:]
			break
		}
	}
	out := f.Output()
	f.SetOutput(io.Discard) // the flag package repeats what was typed, and that can be a key
	defer f.SetOutput(out)
	total := len(args)
	for len(args) > 0 {
		if err := f.Parse(args); errors.Is(err, flag.ErrHelp) {
			f.SetOutput(out)
			f.Usage()
			return nil, nil, err
		} else if err != nil {
			return nil, nil, refusal(f, args, total-len(args))
		}
		if args = f.Args(); len(args) > 0 {
			pos, args = append(pos, args[0]), args[1:]
		}
	}
	return pos, tail, nil
}

// The text never quotes what was typed, because that can be a secret. It tells only the place.
func refusal(f *flag.FlagSet, args []string, from int) error {
	what := "a flag is wrong"
	f.Visit(func(given *flag.Flag) {
		if once, ok := given.Value.(*waveFlag); ok {
			*once = waveFlag{} // the loop below sets each flag again
		}
	})
	for i := 0; i < len(args); i++ {
		name, value, inline := strings.Cut(strings.TrimPrefix(strings.TrimPrefix(args[i], "-"), "-"), "=")
		known := f.Lookup(name)
		if known == nil {
			what = fmt.Sprintf("argument %d is no flag of this command", from+i+1)
			break
		}
		if !inline && !takesValue(known) {
			continue
		}
		if !inline {
			if i++; i == len(args) {
				what = "--" + name + " needs a value"
				break
			}
			value = args[i]
		}
		if known.Value.Set(value) != nil {
			what = "--" + name + " has a bad value"
			break
		}
	}
	return badUsage("%s, see: %s -h", what, f.Name())
}

type list []string

func (l *list) String() string { return strings.Join(*l, ",") }

func (l *list) Set(s string) error { *l = append(*l, s); return nil }

type span time.Duration

func (s *span) String() string { return time.Duration(*s).String() }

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

func (a *app) load(ctx context.Context, u use) (config, *lease.Store, error) {
	c, err := a.settings(ctx, u)
	if err != nil {
		return c, nil, err
	}
	s, err := lease.Open(a.stateDir(c))
	if err != nil {
		return c, nil, refuse(codeConfig, "burst doctor", err)
	}
	return c, s, nil
}

func (a *app) settings(ctx context.Context, u use) (config, error) {
	path, err := filepath.Abs(a.config)
	if err != nil {
		return config{}, refuse(codeConfig, "", err)
	}
	c, err := loadConfig(path, u)
	if err != nil {
		next := "burst doctor"
		if errors.Is(err, fs.ErrNotExist) {
			next = "burst init"
		}
		return c, refuse(codeConfig, next, err)
	}
	for what, p := range map[string]string{"patch_dir": c.PatchDir, "state_dir": a.stateDir(c)} {
		if err := a.allowed(ctx, what, p); err != nil {
			return c, err
		}
	}
	return c, nil
}

type ready struct {
	c       config
	store   *lease.Store
	keys    secrets
	engine  *engine.Engine
	names   []engine.Profile
	partial error
}

func (a *app) start(ctx context.Context, size provider.Size, u use) (ready, error) {
	c, store, err := a.load(ctx, u)
	if err != nil {
		return ready{}, err
	}
	return a.assemble(c, store, size, u)
}

func (a *app) assemble(c config, store *lease.Store, size provider.Size, u use) (ready, error) {
	keys, ring, partial, err := c.loadSecrets()
	a.remember(keys.all())
	if err != nil {
		return ready{}, refuse(codeConfig, "burst doctor", err)
	}
	agent := userAgent()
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

// Job output goes to stdout and everything else to stderr, so that "burst run" can stand in a pipe.
func (a *app) event(e engine.Event) {
	if a.mute {
		return
	}
	e.Task = a.hide(e.Task)
	if e.Kind != "log" { // no key of burst was ever in the sandbox of a job, and the engine hides each token that is
		e.Text = a.hide(e.Text)
	}
	if a.json {
		if raw, err := encode(e); err == nil && e.Kind == "log" {
			a.live(e, raw)
			return
		}
		line(a, e)
		return
	}
	e.Task, e.Text = strings.ReplaceAll(engine.Printable(e.Task), "\n", " "), engine.Printable(e.Text)
	var text strings.Builder // one write for each event, so that no part of it can get lost alone
	if e.Kind == "log" {
		for line := range strings.Lines(e.Text) {
			if e.Task != "" {
				fmt.Fprintf(&text, "[%s] ", e.Task)
			}
			text.WriteString(strings.TrimSuffix(line, "\n") + "\n")
		}
		a.live(e, []byte(text.String()))
		return
	}
	if e.Kind == "finished" {
		return
	}
	fmt.Fprintf(&text, "burst: %s", e.Kind)
	for _, s := range []string{e.Task, e.Lease, e.Profile, e.Text} {
		if s != "" {
			fmt.Fprintf(&text, " %s", s)
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	_ = post(a.Stderr, []byte(text.String()+"\n"))
}

// live waits only for a reader that goes on reading, because its worker holds a sandbox that costs money.
// Without one the output is left out here, and out.log still has it. The wait is no reason to hold the lock.
func (a *app) live(e engine.Event, raw []byte) {
	taken := offer(a.Stdout, raw)
	a.mu.Lock()
	first := !taken && !a.gap
	a.gap = !taken
	a.mu.Unlock()
	if first {
		a.event(engine.Event{Time: time.Now().UTC(), Kind: "warning", Lease: e.Lease, Task: e.Task, Profile: e.Profile, Text: "nobody reads the output, so live log lines are left out from here on. out.log has all of them"})
	}
}

func buildVersion() string {
	if releaseTag != "" {
		return strings.TrimPrefix(releaseTag, "v")
	}
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" && info.Main.Version != "(devel)" {
		return strings.TrimPrefix(info.Main.Version, "v")
	}
	return "0.0.0-dev"
}

func userAgent() string { return "burst/" + buildVersion() }
