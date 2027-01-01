package app

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/serhii12/burst/internal/engine"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/source"
	"github.com/serhii12/burst/internal/view"
)

const (
	minInterval = 200 * time.Millisecond
	maxInterval = time.Minute
	maxNamed    = 10
)

// InterruptNotice is for the first Ctrl-C. In doubt it names the sandboxes.
func InterruptNotice(args []string) string {
	if len(args) > 0 {
		switch args[0] {
		case "watch", "ui":
			return "burst: stopped watching, the wave goes on\n"
		case "status", "ls", "doctor", "print", "version", "help":
			return "burst: stopping\n"
		}
	}
	return "burst: stopping, sandboxes are being deleted. Press Ctrl-C again to give up\n"
}

// waveFlag takes one value, and tells --wave= from no --wave at all, or a script with an empty variable gets some
// other wave.
type waveFlag struct {
	id  string
	set bool
}

func (c *waveFlag) String() string { return c.id }

func (c *waveFlag) Set(text string) error {
	if c.set {
		return errors.New("want it once")
	}
	*c = waveFlag{text, true}
	return nil
}

func (a *app) watch(ctx context.Context, args []string) (int, error) {
	every := span(time.Second)
	f := a.flags("watch")
	plain := f.Bool("plain", false, "print one line for each change, as in a pipe")
	f.Var(&every, "interval", "time between two looks, 200ms to 1m")
	var wave waveFlag
	f.Var(&wave, "wave", "this wave `ID`, by default the one that runs or the newest")
	pos, tail, err := a.parse(ctx, f, args)
	if err != nil {
		return 0, err
	}
	if len(pos) > 1 || len(tail) > 0 || time.Duration(every) < minInterval || time.Duration(every) > maxInterval {
		return 0, badUsage("want: burst watch [WAVE | --wave ID] [--plain] [--interval 200ms to 1m]")
	}
	if len(pos) == 1 {
		if wave.set {
			return 0, badUsage("name the wave once: burst watch WAVE, or burst watch --wave ID")
		}
		wave = waveFlag{pos[0], true}
	}
	r, id, err := a.viewer(ctx, wave)
	if err != nil {
		return 0, err
	}
	return a.follow(ctx, r, id, !*plain && a.onTerminal(ctx), time.Duration(every))
}

// onTerminal asks the original stdout, because the outlet in front of it is never a terminal.
func (a *app) onTerminal(ctx context.Context) bool {
	if term := a.getenv("TERM"); a.stdout == nil || term == "" || term == "dumb" || ctx.Err() != nil {
		return false
	}
	f, ok := a.stdout.to.(*os.File)
	if !ok {
		return false
	}
	info, err := f.Stat()
	if err != nil || info.Mode()&os.ModeCharDevice == 0 {
		return false
	}
	null, err := os.Stat(os.DevNull)
	return err == nil && !os.SameFile(info, null)
}

func (a *app) follow(ctx context.Context, r *view.Reader, wave string, screen bool, every time.Duration) (int, error) {
	last, err := a.looks(ctx, r, wave, screen, every)
	switch {
	case ctx.Err() != nil:
		return engine.ExitInterrupted, nil
	case errors.Is(err, lease.ErrNotFound):
		return engine.ExitJobFailed, &codedError{codeNotFound, "burst status", errors.New("the wave was removed")}
	case err != nil:
		return engine.ExitJobFailed, err
	}
	a.printf("%s", view.Table(last, time.Now()))
	if !last.Settled() {
		return engine.ExitJobFailed, &codedError{codeFailed, "burst status", errors.New("the wave was interrupted, so some jobs have no end. Finish one with: burst collect LEASE")}
	}
	return engine.ExitOK, nil
}

func (a *app) looks(ctx context.Context, r *view.Reader, wave string, screen bool, every time.Duration) (last view.Snapshot, err error) {
	if screen {
		defer func() { err = errors.Join(err, a.draw(view.Leave)) }()
		if err := a.draw(view.Enter); err != nil {
			return last, err
		}
	}
	tick := time.NewTicker(every)
	defer tick.Stop()
	var told view.Snapshot
	for {
		now := time.Now()
		s, err := r.Snapshot(ctx, wave, now, view.Window{})
		if err != nil {
			return last, err
		}
		switch {
		case screen:
			err = a.draw(string(view.Frame(s, now)))
		case s.Pending == 0: // a printed line can't be taken back
			for _, change := range view.Changes(told, s) {
				a.printf("%s %s\n", now.Format(time.TimeOnly), change)
			}
			told, err = s, a.stdout.flush()
		}
		if last = s; err != nil || !s.Live && s.Pending == 0 {
			return last, err
		}
		pause := every
		if s.Pending > 0 {
			pause = minInterval
		}
		tick.Reset(pause)
		select {
		case <-ctx.Done():
			return last, ctx.Err()
		case <-tick.C:
		}
	}
}

func (a *app) draw(text string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, err := a.Stdout.Write([]byte(text))
	return err
}

func (a *app) viewer(ctx context.Context, chosen waveFlag) (*view.Reader, string, error) {
	if a.json {
		next := "burst status --json"
		if lease.ValidWave(chosen.id) {
			next = "burst status --wave " + chosen.id + " --json"
		}
		return nil, "", refuse(codeUsage, next, errors.New("this view is for people and has no --json"))
	}
	if chosen.set && !lease.ValidWave(chosen.id) {
		return nil, "", refuse(codeUsage, "burst status", errors.New("that is no wave ID"))
	}
	path, err := filepath.Abs(a.config)
	if err != nil {
		return nil, "", refuse(codeConfig, "", err)
	}
	if err := a.allowed(ctx, "config", path); err != nil {
		return nil, "", err
	}
	c, err := a.settings(ctx, runsJobs)
	if err != nil {
		return nil, "", err
	}
	a.remember(c.readable())
	s, err := lease.OpenReadOnly(ctx, a.stateDir(c))
	if errors.Is(err, lease.ErrNotFound) {
		return nil, "", refuse(codeNotFound, "burst status", err)
	}
	if err != nil {
		return nil, "", refuse(codeConfig, "burst doctor", err)
	}
	wave, err := chosenWave(ctx, s, chosen.id)
	if err != nil {
		return nil, "", err
	}
	return view.NewReader(s, a.scrub), wave, nil
}

func chosenWave(ctx context.Context, s *lease.Store, wave string) (string, error) {
	if wave != "" {
		if _, err := s.Wave(ctx, wave); errors.Is(err, lease.ErrNotFound) {
			return "", refuse(codeNotFound, "burst status", err)
		} else if err != nil {
			return "", err
		}
		return wave, nil
	}
	all, err := s.Waves(ctx)
	if err != nil {
		return "", err
	}
	if len(all) == 0 {
		return "", refuse(codeNotFound, "burst status", errors.New("there is no wave on this machine yet"))
	}
	var live []string
	for _, w := range all {
		if w.Live {
			live = append(live, w.ID)
		}
	}
	switch {
	case len(live) == 0:
		return all[0].ID, nil
	case len(live) == 1:
		return live[0], nil
	}
	named := strings.Join(live[:min(len(live), maxNamed)], " ")
	return "", refuse(codeUsage, "burst status", fmt.Errorf("%d waves are running, name one: %s", len(live), named))
}

// scrub takes whole lines. A line with a token goes as a whole, because the rest of it can tell more.
func (a *app) scrub(text string) string {
	plain := engine.Printable(text)
	_, raw := source.HoldsToken(text, nil)
	_, seen := source.HoldsToken(plain, nil)
	if !raw && !seen && a.hide(text) == text {
		return plain
	}
	var b strings.Builder
	block := false
	for l := range strings.Lines(text) {
		body, ending := strings.CutSuffix(l, "\n")
		shown, in := a.scrubLine(body, block)
		b.WriteString(shown)
		if block = in; ending {
			b.WriteByte('\n')
		}
	}
	return b.String()
}

// scrubLine also hides what follows the first line of a private key, up to its last one.
func (a *app) scrubLine(text string, block bool) (shown string, still bool) {
	plain := engine.Printable(text)
	rule, hit := source.HoldsToken(text, nil)
	if !hit {
		rule, hit = source.HoldsToken(plain, nil)
	}
	ends := strings.Contains(plain, "-----END ")
	switch {
	case hit:
		return "[redacted: " + rule + "]", rule == "private_key" && !ends
	case block:
		return "[redacted: private_key]", !ends
	}
	return engine.Printable(a.hide(text)), false
}
