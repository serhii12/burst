package guest

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/serhii12/burst/internal/provider"
)

const (
	MaxHook        = 16 << 10
	MaxHookTimeout = 75 * time.Second
	HookPrefix     = "BURST_HOOK_"

	hookMargin = 15 * time.Second
)

// Only HookFailed says for sure how the hook ended.
const (
	HookFailed      = "hook_failed"
	HookTimedOut    = "hook_timed_out"
	HookRefused     = "hook_refused"
	HookUnconfirmed = "hook_unconfirmed"
)

type Hook struct {
	Command string
	Env     []EnvVar
	Timeout time.Duration
}

func (h Hook) Validate() error {
	switch {
	case h.Command == "" || len(h.Command) > MaxHook:
		return fmt.Errorf("the command must have 1 to %d bytes", MaxHook)
	case !utf8.ValidString(h.Command) || strings.ContainsRune(h.Command, utf8.RuneError):
		return errors.New("the command is not valid UTF-8")
	case strings.IndexByte(h.Command, 0) >= 0:
		return errors.New("the command holds a NUL byte")
	case h.Timeout < time.Second || h.Timeout > MaxHookTimeout:
		return fmt.Errorf("the timeout must be 1s to %s", MaxHookTimeout)
	}
	for i, v := range h.Env {
		if !validKey(v.Key) || !strings.HasPrefix(v.Key, HookPrefix) || strings.IndexByte(v.Value, 0) >= 0 {
			return fmt.Errorf("variable %d is not valid, each name must start with %s", i+1, HookPrefix)
		}
	}
	return nil
}

func (h Hook) Files() (Files, error) {
	if err := h.Validate(); err != nil {
		return Files{}, err
	}
	return Files{Script: []byte(h.Command + "\n"), Env: exports(h.Env)}, nil
}

// RunHook sends one call and never a second one. Its errors have fixed words, because the output of
// the hook and the reply of a cloud could hold anything.
func (g *Guest) RunHook(ctx context.Context, limit time.Duration) error {
	if !validWork(g.work) {
		return provider.Reject(provider.FaultTerminal, "", "exec", "hook: no work directory")
	}
	if g.user != "" && !plain(g.user, "._-") {
		return provider.Reject(provider.FaultTerminal, "", "exec", "hook: the name of the user is not valid")
	}
	if limit < time.Second || limit > MaxHookTimeout {
		return provider.Reject(provider.FaultTerminal, "", "exec", "hook: the timeout must be 1s to %s", MaxHookTimeout)
	}
	seconds := strconv.FormatInt(int64((limit+time.Second-1)/time.Second), 10)
	body := prelude("hook-body", vars{"W": g.work, "U": g.user, "LAUNCH": hookLaunch, "LIMIT": seconds}) + hookBody
	res, err := g.exec(ctx, prelude("hook", vars{"W": g.work, "U": g.user, "BODY": body})+hookScript, limit+hookMargin)
	if err != nil {
		f := provider.AsFault(err)
		return &provider.Fault{Kind: f.Kind, Effect: f.Effect, Op: "exec", Code: HookUnconfirmed, Err: errors.New("the cloud didn't confirm how the hook ended")}
	}
	reply := strings.TrimSuffix(string(res.Stdout), "\n")
	code, refused := strings.CutPrefix(reply, "H0 ")
	status, failed := strings.CutPrefix(code, "exit_")
	n, numErr := strconv.Atoi(status)
	said := func(code, format string, args ...any) error {
		return &provider.Fault{Kind: provider.FaultTerminal, Effect: provider.EffectAccepted, Op: "exec", Code: code, Err: fmt.Errorf(format, args...)}
	}
	switch {
	case !res.Completed || res.Exit != 0:
	case reply == "H1 ok":
		return nil
	case refused && failed && numErr == nil && n > 0 && n < 256 && strconv.Itoa(n) == status:
		return said(HookFailed, "the hook ended with exit %d", n)
	case reply == "H0 timed_out":
		return said(HookTimedOut, "the hook took longer than %s", limit)
	case reply == "H0 no_timeout":
		return said(HookRefused, "the sandbox has no timeout command that takes -k")
	case reply == "H0 no_work_dir", reply == "H0 no_hook", reply == "H0 setup":
		return said(HookRefused, "the sandbox can't take the hook")
	}
	return said(HookUnconfirmed, "the sandbox didn't confirm how the hook ended")
}
