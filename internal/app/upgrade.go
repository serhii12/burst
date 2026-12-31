package app

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"runtime"
	"strings"
	"time"

	"github.com/serhii12/burst/internal/engine"
	"github.com/serhii12/burst/internal/release"
)

const (
	checkTime   = 15 * time.Second
	upgradeTime = 5 * time.Minute
)

// versionLine is the JSON form of "burst version" and "burst upgrade".
type versionLine struct {
	Event             string `json:"event"`   // "version"
	Version           string `json:"version"` // what is installed when the command ends
	Previous          string `json:"previous,omitzero"`
	Latest            string `json:"latest,omitzero"`
	UpdateAvailable   *bool  `json:"update_available,omitzero"`
	Path              string `json:"path,omitzero"`
	Changed           *bool  `json:"changed,omitzero"`
	DurabilityWarning string `json:"durability_warning,omitzero"`
	Next              string `json:"next,omitzero"`
}

// current returns the version of this binary and whether a release has stamped it.
func (a *app) current() (version string, official bool) {
	if a.releaseTag != "" {
		return strings.TrimPrefix(a.releaseTag, "v"), true
	}
	return buildVersion(), releaseTag != ""
}

// version answers at once and offline. Only --check asks GitHub.
func (a *app) version(ctx context.Context, args []string) (int, error) {
	f := a.bare("version")
	check := f.Bool("check", false, "ask GitHub whether there is a newer release")
	a.json = wantsJSON(f, args)
	pos, tail, err := parse(f, args)
	if err != nil {
		return 0, err
	}
	if len(pos)+len(tail) > 0 {
		return 0, badUsage("want: burst version [--check] [--json]")
	}
	now, official := a.current()
	if *check {
		return a.checkVersion(ctx, now, official)
	}
	if a.json {
		line(a, versionLine{Event: "version", Version: now})
	} else {
		a.printf("burst %s\n", now)
	}
	return engine.ExitOK, nil
}

func (a *app) checkVersion(ctx context.Context, now string, official bool) (int, error) {
	if err := a.admit(ctx); err != nil {
		return 0, err
	}
	exe, err := a.program(ctx)
	if err != nil {
		return 0, err
	}
	manager, err := release.Manager(ctx, exe)
	if err != nil {
		return releaseProblem(ctx, "", err)
	}
	asking, cancel := context.WithTimeout(ctx, checkTime)
	defer cancel()
	latest, err := a.release().Latest(asking)
	if err != nil {
		return releaseProblem(ctx, manager, err)
	}
	// A development build has no place in the order of the releases.
	mine, ordered := release.Parse(now)
	newer := ordered && latest.Newer(mine)
	advice := howToUpgrade(manager)
	if advice == "" && manager == "" && official {
		advice = "burst upgrade"
	}
	if !newer {
		advice = ""
	}
	if a.json {
		line(a, versionLine{Event: "version", Version: now, Latest: latest.String(), UpdateAvailable: new(newer), Next: advice})
		return engine.ExitOK, nil
	}
	a.printf("burst %s\n", now)
	switch {
	case !ordered:
		a.printf("latest %s, but this is a development build\n", latest)
	case !newer:
		a.printf("this is the latest\n")
	case advice != "":
		a.printf("latest %s, run: %s\n", latest, advice)
	default:
		a.printf("latest %s, update it the way you installed it\n", latest)
	}
	return engine.ExitOK, nil
}

// upgrade replaces this binary with the latest release.
func (a *app) upgrade(ctx context.Context, args []string) (int, error) {
	f := a.bare("upgrade")
	pos, tail, err := a.parse(ctx, f, args)
	if err != nil {
		return 0, err
	}
	if len(pos)+len(tail) > 0 {
		return 0, badUsage("want: burst upgrade [--json]")
	}
	exe, err := a.program(ctx)
	if err != nil {
		return 0, err
	}
	now, official := a.current()
	mine, ordered := release.Parse(now)
	working, cancel := context.WithTimeout(ctx, upgradeTime)
	defer cancel()
	rep, err := a.release().Upgrade(working, release.Request{Exe: exe, Current: mine, OfficialBuild: official && ordered, GOOS: runtime.GOOS, GOARCH: runtime.GOARCH})
	if err != nil {
		return releaseProblem(ctx, rep.Manager, err)
	}
	installed := rep.From
	if rep.Changed {
		installed = rep.To
	}
	if rep.DurabilityWarning != "" {
		a.errorf("warning: %s", rep.DurabilityWarning)
	}
	switch {
	case a.json:
		line(a, versionLine{Event: "version", Version: installed.String(), Previous: rep.From.String(), Latest: rep.To.String(), Path: rep.Path, Changed: new(rep.Changed), DurabilityWarning: rep.DurabilityWarning})
	case rep.Changed:
		a.printf("burst %s -> %s at %s\n", rep.From, rep.To, rep.Path)
	default:
		a.printf("burst %s is already the latest\n", rep.From)
	}
	return engine.ExitOK, nil
}

// program returns the path of this binary, if the host policy allows both that path and the
// file behind it.
func (a *app) program(ctx context.Context) (string, error) {
	exe, err := a.exe()
	if err != nil {
		return "", &codedError{code: "target_unsafe", err: fmt.Errorf("find this binary: %w", err)}
	}
	return exe, a.allowed(ctx, "binary", exe)
}

func howToUpgrade(manager string) string {
	if manager == release.Homebrew {
		return "brew upgrade burst"
	}
	return ""
}

// releaseProblem picks the exit code and the name of a failed check or upgrade. In all of
// them the installed binary is still the old one.
func releaseProblem(ctx context.Context, manager string, err error) (int, error) {
	if ctx.Err() != nil {
		return engine.ExitInterrupted, &codedError{code: "interrupted", err: errors.New("interrupted, nothing was replaced")}
	}
	next := howToUpgrade(manager)
	if errors.Is(err, release.ErrManaged) && next != "" {
		err = fmt.Errorf("%w, run: %s", err, next)
	}
	for _, x := range []struct {
		is   release.Error
		exit int
		code string
	}{
		{release.ErrChecksum, engine.ExitJobFailed, "checksum_mismatch"},
		{release.ErrArchive, engine.ExitJobFailed, "bad_archive"},
		{release.ErrRedirect, engine.ExitInfra, "redirect_rejected"},
		{release.ErrNoRelease, engine.ExitInfra, "no_release"},
		{release.ErrManaged, engine.ExitUsage, "managed_install"},
		{release.ErrDevBuild, engine.ExitUsage, "dev_build"},
		{release.ErrBusy, engine.ExitUsage, "busy"},
		{release.ErrTarget, engine.ExitUsage, "target_unsafe"},
	} {
		if errors.Is(err, x.is) {
			return x.exit, &codedError{code: x.code, next: next, err: err}
		}
	}
	return engine.ExitInfra, &codedError{code: "network", err: err}
}

// bare starts a flag set for a command that needs no config.
func (a *app) bare(name string) *flag.FlagSet {
	f := flag.NewFlagSet("burst "+name, flag.ContinueOnError)
	f.SetOutput(a.Stderr)
	f.BoolVar(&a.json, "json", false, "print JSON")
	return f
}
