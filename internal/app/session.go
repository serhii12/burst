package app

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/serhii12/burst/internal/engine"
	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/guest"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/source"
)

const (
	maxSessionName = 48
	hookDir        = "hooks"
	hookTime       = 45 * time.Second
	maxHookEnv     = 64 << 10
	closesAtOnce   = 8
)

type hookConfig struct {
	Command string   `json:"command"`
	Timeout duration `json:"timeout"`
	EnvFile string   `json:"env_file"`
}

type sessionLine struct {
	Event    string              `json:"event"`
	Lease    string              `json:"lease"`
	Name     string              `json:"name,omitempty"`
	Pool     string              `json:"pool"`
	Account  provider.AccountKey `json:"account"`
	Profile  string              `json:"profile"`
	Posture  provider.Posture    `json:"posture,omitempty"`
	Phase    lease.Phase         `json:"phase"`
	Created  time.Time           `json:"created"`
	Updated  time.Time           `json:"updated"`
	Expires  time.Time           `json:"expires"`
	OpenedAt time.Time           `json:"opened_at,omitzero"`
	RemoteID string              `json:"remote_id,omitempty"`
	Cleanup  lease.Cleanup       `json:"cleanup"`
	Evidence lease.Evidence      `json:"evidence,omitempty"`
	Managed  bool                `json:"managed"`
	Debt     bool                `json:"debt"`
	Next     string              `json:"next,omitzero"`
}

func sessionOf(l lease.Lease, now time.Time) sessionLine {
	return sessionLine{
		Event: "session", Lease: l.ID, Name: l.Name, Pool: l.Pool, Account: l.Account, Profile: l.Profile, Posture: l.Posture,
		Phase: l.Phase, Created: l.Created, Updated: l.Updated, Expires: l.Expires, OpenedAt: l.OpenedAt, RemoteID: l.RemoteID,
		Cleanup: l.Cleanup, Evidence: l.Evidence, Managed: l.Managed(now), Debt: l.CleanupDebt(now), Next: sessionNext(l, now),
	}
}

func sessionNext(l lease.Lease, now time.Time) string {
	switch {
	case l.Phase.Terminal():
		return ""
	case l.Phase == lease.Deleting || !now.Before(l.Expires):
		return nextReap
	}
	return "burst down " + l.ID
}

func phaseOf(l lease.Lease) string {
	if l.Phase == lease.Ready && l.OpenedAt.IsZero() {
		return "preparing"
	}
	return string(l.Phase)
}

func leftOf(l lease.Lease, now time.Time) string {
	left := l.Expires.Sub(now)
	switch {
	case l.Phase.Terminal():
		return ""
	case left <= 0:
		return "overdue"
	case left < time.Minute:
		return "<1m"
	}
	return strings.TrimSuffix(left.Truncate(time.Minute).String(), "0s")
}

func (a *app) tellSessions(leases ...lease.Lease) error {
	now := time.Now()
	if a.json {
		for _, l := range leases {
			line(a, sessionOf(a.shown(l), now))
		}
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	w := tabwriter.NewWriter(a.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "LEASE\tNAME\tPROFILE\tPOSTURE\tPHASE\tLEFT\tREMOTE_ID")
	for _, l := range leases {
		l = a.shown(l)
		cell := func(text string) string { return strings.Join(strings.Fields(engine.Printable(text)), " ") }
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n", l.ID, cell(l.Name), cell(l.Profile), cmp.Or(l.Posture.String(), "strict"), phaseOf(l), leftOf(l, now), cell(l.RemoteID))
	}
	return w.Flush()
}

func (a *app) delivered() error {
	lost := a.stdout.flush()
	a.mu.Lock()
	defer a.mu.Unlock()
	return errors.Join(a.writeErr, lost)
}

func validSessionName(name string) bool {
	if name == "" || len(name) > maxSessionName || name[0] < 'a' || name[0] > 'z' || provider.ValidLease(name) {
		return false
	}
	return !strings.ContainsFunc(name, func(r rune) bool { return r != '-' && (r < '0' || r > '9') && (r < 'a' || r > 'z') })
}

func (a *app) up(ctx context.Context, args []string) (int, error) {
	var j jobFlags
	ttl := span(engine.DefaultSession)
	f := a.flags("up")
	var profile waveFlag
	f.Var(&profile, "profile", "the one profile `NAME` to use")
	name := f.String("name", "", "name for ls and down, such as dev")
	f.Var(&ttl, "ttl", "life of the session, 5m to 24h, or to 12h for an agent")
	f.StringVar(&j.size, "size", "", "machine size: s, m or l")
	upload := f.Bool("upload", false, "send the working tree too, without it the sandbox is empty")
	f.StringVar(&j.repo, "repo", ".", "top directory of the Git working tree for --upload")
	f.Var(&j.include, "include", "untracked path to send too, for --upload (repeat)")
	hook := f.String("hook", "", "hook of the config that runs once before the session opens")
	pos, tail, err := a.parse(ctx, f, args)
	if err != nil {
		return 0, err
	}
	a.mute = a.json
	given := map[string]bool{}
	f.Visit(func(x *flag.Flag) { given[x.Name] = true })
	switch {
	case len(pos)+len(tail) > 0 || profile.id == "" || strings.Contains(profile.id, ","):
		return 0, badUsage("want: burst up --profile NAME [--name NAME] [--ttl 4h] [--size s] [--upload] [--hook NAME], with exactly one profile")
	case given["name"] && *name == "" || given["hook"] && *hook == "":
		return 0, badUsage("--name and --hook need a value, or leave them out")
	case !*upload && (given["repo"] || given["include"]):
		return 0, badUsage("--repo and --include need --upload")
	}
	c, store, err := a.load(ctx, runsJobs)
	if err != nil {
		return 0, err
	}
	size, ok := provider.ParseSize(cmp.Or(j.size, c.Defaults.Size))
	if !ok {
		return 0, badUsage("--size must be s, m or l")
	}
	rd, err := a.assemble(c, store, size, runsJobs)
	if err != nil {
		return 0, err
	}
	if rd.partial != nil {
		return 0, refuse(codeConfig, "burst doctor", rd.partial)
	}
	if _, secret := source.HoldsToken(*name, rd.keys.all()); *name != "" && (secret || !validSessionName(*name)) {
		return 0, badUsage("--name must be 1 to %d of a-z, 0-9 and -, start with a letter, and be no lease ID and no secret", maxSessionName)
	}
	spec := engine.SessionSpec{Name: *name, Profile: profile.id, Size: size, TTL: time.Duration(ttl), Abort: a.Abort}
	posture, err := rd.engine.CheckSession(spec.Profile, spec.TTL, 0)
	if err != nil {
		return 0, refuse(codeUsage, "", err)
	}
	if err := store.NameFree(c.Pool, *name); errors.Is(err, lease.ErrNameTaken) {
		return 0, refuse(codeUsage, nextLs, err)
	} else if err != nil {
		return 0, refuse(codeConfig, "burst doctor", err)
	}
	if *hook != "" {
		h, err := a.hook(ctx, rd, *hook, posture)
		if err != nil {
			return 0, refuse(codeConfig, "", fmt.Errorf("--hook: %w", err))
		}
		spec.Hook = &h
	}
	if *upload {
		src, drop, err := a.scratch(ctx, j, rd)
		if err != nil {
			if ctx.Err() != nil {
				return engine.ExitInterrupted, err
			}
			return 0, refuse(codeExport, "", err)
		}
		defer drop()
		if _, err := rd.engine.CheckSession(spec.Profile, spec.TTL, src.Manifest.Bytes); err != nil {
			return 0, refuse(codeExport, "", err)
		}
		spec.Source = &src
	}
	for _, r := range rd.engine.Preflight(ctx, []string{spec.Profile}) {
		for _, text := range r.Info.Warnings {
			a.errorf("warning: %s: %s", r.Profile, text)
		}
		if r.Err != nil {
			a.errorf("warning: %s gets no session for now: %v", r.Profile, r.Err)
		}
	}
	return a.opened(ctx, rd.engine.Up(ctx, spec))
}

func (a *app) opened(ctx context.Context, s engine.Session) (int, error) {
	code := s.ExitCode(ctx.Err() != nil)
	if s.Lease.ID != "" {
		if err := a.tellSessions(s.Lease); err != nil && s.Err != nil {
			a.errorf("%v", err)
		}
	}
	switch {
	case s.Err == nil:
	case errors.Is(s.Err, lease.ErrNameTaken):
		return 0, refuse(codeUsage, nextLs, s.Err)
	case s.Occupied():
		return code, &codedError{codeInfra, nextLs, s.Err}
	default:
		return code, s.Err
	}
	if a.delivered() != nil {
		return engine.ExitDebt, &codedError{codeDebt, nextLs, fmt.Errorf("session %s is open and costs money, but its record got lost on the way out. Find it with: burst ls", s.Lease.ID)}
	}
	if !a.json {
		a.errorf("the session is open until %s. End it with: burst down %s", s.Lease.Expires.Local().Format(time.DateTime), cmp.Or(s.Lease.Name, s.Lease.ID))
	}
	return engine.ExitOK, nil
}

func (a *app) scratch(ctx context.Context, j jobFlags, rd ready) (engine.Source, func(), error) {
	repo, err := a.repo(ctx, j.repo)
	if err != nil {
		return engine.Source{}, nil, err
	}
	for _, p := range j.include {
		if err := a.allowed(ctx, "--include", filepath.Join(repo, p)); err != nil {
			return engine.Source{}, nil, err
		}
	}
	src, unlock, err := a.export(ctx, lease.ScratchID(), repo, j, rd)
	if err != nil {
		return src, nil, err
	}
	return src, func() {
		if err := os.RemoveAll(src.Dir); err != nil {
			a.errorf("warning: %v", err)
		}
		unlock()
	}, nil
}

// Whoever can use the sandbox can read its hook, so no key of anybody may be in there.
func (a *app) hook(ctx context.Context, rd ready, name string, posture provider.Posture) (guest.Hook, error) {
	raw, ok := rd.c.Hooks[name]
	if !ok {
		return guest.Hook{}, errors.New("the config has no hook with this name")
	}
	h := hookConfig{Timeout: duration(hookTime)}
	if err := errors.Join(strict(raw, &h), unambiguous(raw)); err != nil {
		return guest.Hook{}, err
	}
	out := guest.Hook{Command: h.Command, Timeout: time.Duration(h.Timeout)}
	env := ""
	if h.EnvFile != "" {
		if !filepath.IsLocal(h.EnvFile) || filepath.Clean(h.EnvFile) != h.EnvFile || filepath.Dir(h.EnvFile) != hookDir {
			return guest.Hook{}, fmt.Errorf("env_file must be a file in %s/ next to the config", hookDir)
		}
		if err := a.allowed(ctx, "env_file", filepath.Join(rd.c.dir, h.EnvFile)); err != nil {
			return guest.Hook{}, err
		}
		text, err := fsx.ReadPrivate(rd.c.dir, h.EnvFile, maxHookEnv)
		if err != nil {
			return guest.Hook{}, err
		}
		env = string(text)
		if out.Env, err = guest.ParseEnv(env); err != nil {
			return guest.Hook{}, err
		}
	}
	if err := out.Validate(); err != nil {
		return guest.Hook{}, err
	}
	for what, text := range map[string]string{"the command": h.Command, "env_file": env} {
		if err := secretFree(text, rd.keys, posture); err != nil {
			return guest.Hook{}, fmt.Errorf("%s %w", what, err)
		}
	}
	return out, nil
}

func secretFree(text string, keys secrets, posture provider.Posture) error {
	for _, seen := range []string{text, engine.Printable(text)} {
		if rule, hit := source.HoldsToken(seen, keys.all()); hit {
			return fmt.Errorf("holds a secret (%s)", rule)
		}
		if p := personalLogin(seen); p != "" {
			return fmt.Errorf("holds a personal login or a cloud key (%s...)", p)
		}
		if p := rawKey(seen); p != "" && posture != provider.PostureStrict {
			return fmt.Errorf("holds what looks like a raw key (%s...), and a profile for agents takes none", p)
		}
	}
	return nil
}

// ls reads no key and asks no cloud, so it also works when nothing else does.
func (a *app) ls(ctx context.Context, args []string) (int, error) {
	f := a.flags("ls")
	all := f.Bool("all", false, "show the ended sessions too")
	pos, tail, err := a.parse(ctx, f, args)
	if err != nil {
		return 0, err
	}
	if len(pos)+len(tail) > 0 {
		return 0, badUsage("want: burst ls [--all]")
	}
	c, err := a.settings(ctx, endsSessions)
	if err != nil {
		if coded, ok := errors.AsType[*codedError](err); ok && coded.code == codeConfig && !errors.Is(err, fs.ErrNotExist) {
			err = refuse(codeConfig, coded.next, errors.New("the config is not valid, find out why with: burst doctor"))
		}
		return 0, err
	}
	var open []lease.Lease
	s, err := lease.OpenReadOnly(ctx, a.stateDir(c))
	switch {
	case err == nil:
		open, err = sessionsOf(s, c.Pool, *all)
	case errors.Is(err, lease.ErrNotFound):
		err = nil
	default:
		return 0, refuse(codeConfig, "burst doctor", err)
	}
	return engine.ExitOK, errors.Join(a.tellSessions(open...), unquoted(err))
}

// unquoted leaves out what stands in a damaged lease. It may be a key, and ls knows none that it could hide.
func unquoted(err error) error {
	if all, ok := err.(interface{ Unwrap() []error }); ok {
		var errs []error
		for _, one := range all.Unwrap() {
			errs = append(errs, unquoted(one))
		}
		return errors.Join(errs...)
	}
	if d, ok := errors.AsType[*lease.Damaged](err); ok {
		return fmt.Errorf("lease %s is damaged, find out why with: burst doctor", d.ID)
	}
	return err
}

func sessionsOf(s *lease.Store, pool string, all bool) ([]lease.Lease, error) {
	leases, err := s.List()
	var out []lease.Lease
	for _, l := range leases {
		if l.Kind == lease.KindSession && l.Pool == pool && (all || !l.Phase.Terminal()) {
			out = append(out, l)
		}
	}
	return out, err
}

func (a *app) down(ctx context.Context, args []string) (int, error) {
	f := a.flags("down")
	all := f.Bool("all", false, "end every session of this pool")
	pos, tail, err := a.parse(ctx, f, args)
	if err != nil {
		return 0, err
	}
	a.mute = a.json
	if len(tail) > 0 || len(pos) > 1 || (len(pos) == 1) == *all || len(pos) == 1 && pos[0] == "" {
		return 0, badUsage("want: burst down LEASE, burst down NAME or burst down --all")
	}
	c, store, err := a.load(ctx, endsSessions)
	if err != nil {
		return 0, err
	}
	if *all {
		targets, damage := sessionsOf(store, c.Pool, false)
		code, err := a.close(ctx, c, store, targets, "")
		if _, refused := errors.AsType[*usageError](err); refused || damage != nil { // an open session may be in there
			code = engine.ExitDebt
		}
		if err = errors.Join(err, damage); err != nil && code == engine.ExitDebt {
			err = &codedError{codeDebt, "burst down --all", err}
		}
		return code, err
	}
	target, err := oneSession(store, c.Pool, pos[0])
	if err != nil {
		if _, usage := errors.AsType[*usageError](err); usage {
			return 0, err
		}
		return engine.ExitDebt, err
	}
	if target.Phase.Terminal() {
		return engine.ExitOK, a.tellSessions(target)
	}
	name := pos[0]
	if name == target.ID {
		name = ""
	}
	code, err := a.close(ctx, c, store, []lease.Lease{target}, name)
	switch {
	case errors.Is(err, engine.ErrBooting):
		return 0, refuse(codeBusy, "burst cancel "+target.ID, err)
	case errors.Is(err, lease.ErrNotFound):
		return 0, refuse(codeNotFound, nextLs, err)
	case code == engine.ExitDebt:
		return code, &codedError{codeDebt, "burst down " + target.ID, err}
	}
	return code, err
}

// oneSession never quotes what was typed, because that can be a key.
func oneSession(s *lease.Store, pool, target string) (lease.Lease, error) {
	if provider.ValidLease(target) {
		l, err := s.Get(target)
		switch {
		case errors.Is(err, lease.ErrNotFound):
			return l, refuse(codeNotFound, nextLs, err)
		case err != nil:
			return l, err
		case l.Kind != lease.KindSession:
			return l, refuse(codeUsage, "burst status "+l.ID, fmt.Errorf("lease %s: %w", l.ID, engine.ErrNoSession))
		case l.Pool != pool:
			return l, refuse(codeUsage, nextLs, fmt.Errorf("lease %s belongs to another pool", l.ID))
		}
		return l, nil
	}
	missing := refuse(codeNotFound, nextLs, errors.New("no open session has this name. An ID of a cloud is no name, use the lease"))
	if !validSessionName(target) {
		return lease.Lease{}, missing
	}
	open, err := sessionsOf(s, pool, false)
	for _, l := range open {
		if l.Name == target {
			return l, nil
		}
	}
	if err != nil { // it may be the one that nobody can read
		return lease.Lease{}, err
	}
	return lease.Lease{}, missing
}

func (a *app) close(ctx context.Context, c config, store *lease.Store, targets []lease.Lease, name string) (int, error) {
	if len(targets) == 0 {
		return engine.ExitOK, nil
	}
	e, err := a.closer(c, store, targets)
	if err != nil {
		return 0, err
	}
	ended, errs := make([]lease.Lease, len(targets)), make([]error, len(targets))
	turns := make(chan struct{}, closesAtOnce)
	var wg sync.WaitGroup
	for i, l := range targets {
		wg.Go(func() {
			turns <- struct{}{}
			defer func() { <-turns }()
			if ended[i] = l; ctx.Err() != nil && len(targets) > 1 {
				errs[i] = fmt.Errorf("lease %s: %w", l.ID, context.Cause(ctx))
				return
			}
			now, err := e.Close(ctx, a.Abort, l.ID, name)
			if now.ID != "" {
				ended[i] = now
			}
			if err != nil {
				errs[i] = fmt.Errorf("lease %s: %w", l.ID, err)
			}
			if a.json {
				errs[i] = errors.Join(errs[i], a.tellSessions(ended[i]))
			}
		})
	}
	wg.Wait()
	code, open := engine.ExitOK, false
	for i := range targets {
		open = open || errs[i] != nil || !ended[i].Phase.Terminal()
	}
	if open {
		code = engine.ExitDebt
	}
	if !a.json {
		errs = append(errs, a.tellSessions(ended...))
	}
	return code, errors.Join(errs...)
}

// closer needs no profile: an account alone can delete what one of its old profiles has made.
func (a *app) closer(c config, store *lease.Store, targets []lease.Lease) (*engine.Engine, error) {
	keys, ring, partial, err := c.loadSecrets()
	a.remember(keys.all())
	if err != nil {
		return nil, refuse(codeConfig, "burst doctor", err)
	}
	agent := userAgent()
	profiles, broken := c.profiles(keys, provider.SizeUnset, agent, a.build)
	reached := map[provider.AccountKey]bool{}
	for _, p := range profiles {
		reached[p.Provider.Traits().Account] = true
	}
	wanted := map[provider.AccountKey]bool{}
	for _, l := range targets {
		wanted[l.Account] = true
	}
	for name, ac := range c.Accounts {
		k := provider.AccountKey{Provider: ac.Provider, AccountID: ac.AccountID}
		if !wanted[k] || reached[k] {
			continue
		}
		p, err := c.cleaner(keys, name, agent, a.build)
		if err != nil {
			a.errorf("warning: %v", errors.Join(err, partial, broken))
			continue
		}
		profiles = append(profiles, p)
	}
	return engine.New(engine.Options{Store: store, Keys: ring, Pool: c.Pool, Profiles: profiles, Policy: c.patchPolicy(), Events: a.event}), nil
}
