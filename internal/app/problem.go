package app

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/serhii12/burst/internal/engine"
	"github.com/serhii12/burst/internal/lease"
)

// errorLine is the one record that a failed --json command prints before it has any result.
type errorLine struct {
	Event   string `json:"event"`         // "error"
	Exit    int    `json:"exit"`          // the exit code of the process
	Code    string `json:"code"`          // from a fixed set, in snake_case
	Message string `json:"message"`       // one printable line of at most 500 bytes
	Next    string `json:"next,omitzero"` // a command that is safe to run, never prose or a URL
}

const (
	maxMessage  = 500
	interrupted = "interrupted" // the code of a command that Ctrl-C has ended
)

// codedError names a failure for scripts. People see only the cause.
type codedError struct {
	code, next string
	err        error
}

// Error implements error.
func (c *codedError) Error() string { return c.err.Error() }

// Unwrap returns the cause.
func (c *codedError) Unwrap() error { return c.err }

// badConfig marks a config or a key that a person has to repair.
func badConfig(err error) error { return usageAs("config", "burst doctor", err) }

// badExport marks a working tree that can't be sent as it is.
func badExport(err error) error { return usageAs("export", "", err) }

// usageAs names err unless something closer to the cause has done it.
func usageAs(code, next string, err error) error {
	if _, named := errors.AsType[*codedError](err); named {
		return &usageError{err}
	}
	return &usageError{&codedError{code: code, next: next, err: err}}
}

// fail reports err once for people and, with --json, once for scripts. It returns the exit code.
func (a *app) fail(name string, code int, err error) int {
	a.errorf("%v", err)
	exit := max(code, engine.ExitJobFailed)
	_, usage := errors.AsType[*usageError](err)
	switch {
	case code == engine.ExitOK && errors.Is(err, context.Canceled): // it ended before the command had a code of its own
		exit = engine.ExitInterrupted
	case usage:
		exit = engine.ExitUsage
	}
	if a.json {
		raw := encode(problem(name, exit, err))
		a.mu.Lock()
		defer a.mu.Unlock()
		if !a.closed {
			a.Stdout.Write(raw)
		}
	}
	return exit
}

// problem reads the types in err, never its text.
func problem(name string, exit int, err error) errorLine {
	p := errorLine{Event: "error", Exit: exit, Code: "error", Message: short(err.Error())}
	coded, known := errors.AsType[*codedError](err)
	_, usage := errors.AsType[*usageError](err)
	switch {
	case exit == engine.ExitInterrupted && (!known || coded.code != interrupted):
		p.Code, p.Next = interrupted, "burst status"
	case known:
		p.Code, p.Next = coded.code, coded.next
	case errors.Is(err, lease.ErrBusy):
		p.Code, p.Next = "busy", "burst status"
	case errors.Is(err, lease.ErrNotFound):
		p.Code, p.Next = "not_found", "burst status"
	case usage && name == "print": // it has no -h
		p.Code, p.Next = "usage", "burst help"
	case usage:
		p.Code, p.Next = "usage", "burst "+name+" -h"
	case exit == engine.ExitDebt:
		p.Code, p.Next = "debt", "burst reap"
	case exit == engine.ExitInfra:
		p.Code, p.Next = "infra", "burst doctor"
	}
	return p
}

// short also hides each URL, because one can carry a password or an access key.
func short(text string) string {
	words := strings.Fields(engine.Printable(text))
	for i, w := range words {
		if strings.Contains(w, "://") {
			words[i] = "(URL)"
		}
	}
	text = strings.Join(words, " ")
	if len(text) > maxMessage {
		text = strings.ToValidUTF8(text[:maxMessage], "")
	}
	return text
}

// wantsJSON finds --json before the flags are parsed, so that a bad flag or a denied user still
// gives a record. The value of another flag is no --json, nor is anything after "--".
func wantsJSON(f *flag.FlagSet, args []string) bool {
	want := false
	for i := 0; i < len(args) && args[i] != "--"; i++ {
		if !strings.HasPrefix(args[i], "-") {
			continue
		}
		name, value, inline := split(args[i])
		if name == "json" {
			on, err := strconv.ParseBool(value)
			want = !inline || on && err == nil
			continue
		}
		if f == nil || inline {
			continue
		}
		if known := f.Lookup(name); known != nil && !boolean(known.Value) {
			i++
		}
	}
	return want
}

// split takes one flag apart, as the flag package does.
func split(arg string) (name, value string, inline bool) {
	return strings.Cut(strings.TrimPrefix(strings.TrimPrefix(arg, "-"), "-"), "=")
}

// refusal says which flag f has refused, and never its value, which can be a URL or a secret.
// args starts with a flag, because the flag package stops at everything else.
func refusal(f *flag.FlagSet, args []string) error {
	what := "a flag is wrong"
	for i := 0; i < len(args); i++ {
		name, value, inline := split(args[i])
		known := f.Lookup(name)
		if known == nil {
			what = "unknown flag" + shown(" --", name)
			break
		}
		if !inline && boolean(known.Value) {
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
	return fmt.Errorf("%s, see: %s -h", what, f.Name())
}

// shown returns name behind before, or nothing when it doesn't look like the name of a flag or
// a command. A mistyped line can hold a secret in its place.
func shown(before, name string) string {
	if name == "" || len(name) > 32 || strings.Trim(name, "abcdefghijklmnopqrstuvwxyz-") != "" {
		return ""
	}
	return before + name
}

func boolean(v flag.Value) bool {
	b, ok := v.(interface{ IsBoolFlag() bool })
	return ok && b.IsBoolFlag()
}

// parse enforces the host policy and then reads the flags. A denied user can't even ask for -h.
func (a *app) parse(ctx context.Context, f *flag.FlagSet, args []string) (pos, tail []string, err error) {
	a.json = wantsJSON(f, args)
	if err := a.admit(ctx); err != nil {
		return nil, nil, err
	}
	return parse(f, args)
}

// admit loads the host policy and checks the user against it.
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

// allowed asks the host policy about one path.
func (a *app) allowed(ctx context.Context, what, path string) error {
	if err := a.policy.checkPath(ctx, what, path); err != nil {
		return denied(err)
	}
	return nil
}

// denied names a refusal of the host policy. A check that Ctrl-C has stopped refused nothing.
func denied(err error) error {
	if errors.Is(err, context.Canceled) {
		return &codedError{code: interrupted, err: err}
	}
	return &usageError{&codedError{code: "policy_denied", err: err}}
}
