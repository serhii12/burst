// Package engine is the Module that turns jobs into sandboxes and back.
//
// Its Interface is Wave, Collect, Reap and Preflight. Its Implementation joins
// the admission gate, the life of one lease, the rolling worker pool and the
// reaper in one place. That Locality matters: who holds a lease, who gives a
// slot back and who may delete a sandbox are decided together.
//
// Two results stay apart everywhere: how the work ended, and whether the
// sandbox is gone.
package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/serhii12/burst/internal/guest"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/patch"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/source"
)

const (
	execMargin    = lease.CommandMargin
	collectMargin = 45 * time.Second  // no collection this close to the expiry
	workMargin    = 120 * time.Second // the job is stopped this long before it
	cleanupLimit  = 45 * time.Second
	confirmLimit  = 20 * time.Second
	reapConfirm   = 5 * time.Second  // short, because the next sweep asks again
	lockLimit     = 10 * time.Second // for an account that another process holds
)

// Reasons that change what a caller does next.
const (
	errNoProfile = engineError("check --profile and the config")
	errLate      = engineError("too close to the expiry of the sandbox")
	errCanceled  = engineError("canceled")
	errRemoving  = engineError("the cloud accepted the delete but hasn't finished it")
	errStuck     = engineError("every slot belongs to a sandbox that may still exist, run: burst reap")
	errForeign   = engineError("the cloud doesn't prove that it's ours")
	errOwed      = engineError("a deletion for this lease is still open, run: burst reap")
)

type engineError string

// Error implements error.
func (e engineError) Error() string { return string(e) }

// Account is one cloud account with its limits.
type Account struct {
	MaxLive   int
	PerMinute int
	PerHour   int
	PerDay    int
}

// Profile is one way to get a sandbox. Several profiles may share an account.
type Profile struct {
	Name         string
	Provider     provider.Provider
	Account      Account
	MaxLive      int
	GuestUser    string
	Tools        []string
	WaitDocker   bool
	BootTimeout  time.Duration
	NativeDelete bool // policy: only a hard-delete backstop may run jobs
}

// Event is one line of progress. Text is already safe to print.
type Event struct {
	Time    time.Time `json:"time"`
	Kind    string    `json:"event"`
	Lease   string    `json:"lease,omitempty"`
	Task    string    `json:"task,omitempty"`
	Profile string    `json:"profile,omitempty"`
	Text    string    `json:"text,omitempty"`
}

// Options builds an Engine.
type Options struct {
	Store    *lease.Store
	Keys     *provider.Keyring
	Pool     string
	Profiles []Profile // in order of preference
	Policy   patch.Policy
	PatchDir string      // extra copy of each patch, may be ""
	Events   func(Event) // may be nil, called from many goroutines
}

// Engine runs jobs and cleans up after them.
type Engine struct {
	store    *lease.Store
	keys     *provider.Keyring
	pool     string
	profiles []Profile
	policy   patch.Policy
	patchDir string
	events   func(Event)
	gate     *gate
}

// New builds an Engine.
func New(o Options) *Engine {
	if o.Events == nil {
		o.Events = func(Event) {}
	}
	for i := range o.Profiles {
		if o.Profiles[i].BootTimeout <= 0 {
			o.Profiles[i].BootTimeout = 180 * time.Second
		}
	}
	return &Engine{
		store: o.Store, keys: o.Keys, pool: o.Pool, profiles: o.Profiles, policy: o.Policy,
		patchDir: o.PatchDir, events: o.Events, gate: newGate(o.Store),
	}
}

func (e *Engine) emit(kind string, l lease.Lease, format string, args ...any) {
	e.events(Event{Time: time.Now().UTC(), Kind: kind, Lease: l.ID, Task: l.Name, Profile: l.Profile, Text: Printable(fmt.Sprintf(format, args...))})
}

// Printable drops control and direction characters from text of a guest or a
// provider, so that it can't drive a terminal.
func Printable(s string) string {
	return strings.Map(func(r rune) rune {
		if r < 0x20 && r != '\n' && r != '\t' || r >= 0x7f && r < 0xa0 || r >= 0x202a && r <= 0x202e || r >= 0x2066 && r <= 0x2069 || r == 0x200e || r == 0x200f {
			return -1
		}
		return r
	}, strings.ToValidUTF8(s, "?"))
}

// PreflightResult is the answer for one profile.
type PreflightResult struct {
	Account provider.AccountKey
	Profile string
	Info    provider.AccountInfo
	Err     error
}

// Preflight asks each named profile, or all, whether it can work. Only a yes
// opens its lane. Accounts are asked at once, the profiles of one in turn.
func (e *Engine) Preflight(ctx context.Context, names []string) []PreflightResult {
	return e.ask(ctx, slices.DeleteFunc(slices.Clone(e.profiles), func(p Profile) bool { return len(names) > 0 && !slices.Contains(names, p.Name) }))
}

func (e *Engine) ask(ctx context.Context, profiles []Profile) []PreflightResult {
	out := make([]PreflightResult, len(profiles))
	accounts := map[provider.AccountKey][]int{}
	for i, p := range profiles {
		k := p.Provider.Traits().Account
		out[i] = PreflightResult{Account: k, Profile: p.Name}
		accounts[k] = append(accounts[k], i)
	}
	var wg sync.WaitGroup
	for _, list := range accounts {
		wg.Go(func() {
			for n, i := range list {
				p := profiles[i]
				// A twin on the same Adapter has the same answer. A dead account
				// answers for all. Any other failure says nothing about a sibling.
				twin := slices.IndexFunc(list[:n], func(j int) bool { return profiles[j].Provider == p.Provider })
				if err := e.gate.cause(p); err != nil {
					out[i].Err = err
				} else if twin >= 0 {
					out[i].Info = out[list[twin]].Info
					out[i].Err = e.gate.learn(ctx, p, out[i].Info, out[list[twin]].Err)
				} else {
					out[i].Info, out[i].Err = e.gate.check(ctx, p)
				}
			}
		})
	}
	wg.Wait()
	return out
}

// Check finds a wrong profile name, TTL or source size without any network call.
func (e *Engine) Check(names []string, ttl time.Duration, sourceBytes int64) error {
	_, err := e.eligible(names, ttl, sourceBytes)
	return err
}

// Task is one job of a wave.
type Task struct {
	Name        string
	Job         guest.Job
	NoPatch     bool
	NeedPatch   bool // an empty patch is a failure
	AllowBinary bool
	Reports     []string
}

// Source is an export that every task of a wave shares.
type Source struct {
	Wave     string
	Dir      string
	Repo     string
	Manifest source.Manifest
}

func (s Source) base() patch.Base {
	return patch.Base{Tree: s.Manifest.BaseTree, ObjectFormat: s.Manifest.ObjectFormat, Objects: source.ObjectsPath(s.Dir)}
}

// Result is the end of one task.
type Result struct {
	Index int
	Lease lease.Lease
	Err   error // why the task has no work result

	started bool // the job may have run
	retry   bool // a definite failure before the start
}

// Debt reports whether a sandbox may still exist, because of this task or because
// earlier ones kept this task from its slot.
func (r Result) Debt() bool {
	return r.Lease.ID != "" && r.Lease.Debt() || errors.Is(r.Err, errStuck)
}

// failed reports whether the job itself is to blame.
func (r Result) failed() bool {
	switch r.Lease.Outcome {
	case lease.OutcomeJobFailed, lease.OutcomeLogOverflow, lease.OutcomePatchRejected:
		return true
	}
	return false
}

// Exit codes of the CLI.
const (
	ExitOK          = 0
	ExitJobFailed   = 1
	ExitInfra       = 2
	ExitDebt        = 3
	ExitUsage       = 4
	ExitInterrupted = 130
)

// ExitCode folds the results. A sandbox that may still exist beats everything.
func ExitCode(results []Result, interrupted bool) int {
	debt, infra, failed := false, false, false
	for _, r := range results {
		switch {
		case r.Debt():
			debt = true
		case r.failed():
			failed = true
		case r.Lease.Outcome != lease.OutcomeOK:
			infra = true
		}
	}
	switch {
	case debt:
		return ExitDebt
	case interrupted:
		return ExitInterrupted
	case infra:
		return ExitInfra
	case failed:
		return ExitJobFailed
	}
	return ExitOK
}

// eligible returns the profiles that can take the source and the TTL at all.
func (e *Engine) eligible(names []string, ttl time.Duration, sourceBytes int64) ([]Profile, error) {
	for _, n := range names {
		if !slices.ContainsFunc(e.profiles, func(p Profile) bool { return p.Name == n }) {
			return nil, fmt.Errorf("profile %q is not in the config: %w", n, errNoProfile)
		}
	}
	var out []Profile
	var why []error
	for _, p := range e.profiles {
		if len(names) > 0 && !slices.Contains(names, p.Name) {
			continue
		}
		t := p.Provider.Traits()
		switch {
		case ttl > t.MaxTTL:
			why = append(why, fmt.Errorf("%s: ttl %s is over its limit of %s", p.Name, ttl, t.MaxTTL))
		case sourceBytes > t.MaxSourceBytes:
			why = append(why, fmt.Errorf("%s: the source has %d bytes, its limit is %d", p.Name, sourceBytes, t.MaxSourceBytes))
		case p.NativeDelete && t.Backstop != provider.BackstopHardDelete:
			why = append(why, fmt.Errorf("%s: policy wants a native delete, it only has %s", p.Name, t.Backstop))
		default:
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no profile can run this: %w", errors.Join(append(why, errNoProfile)...))
	}
	if len(names) > 0 { // the command line order wins
		slices.SortStableFunc(out, func(a, b Profile) int { return slices.Index(names, a.Name) - slices.Index(names, b.Name) })
	}
	return out, nil
}

// detached returns a context for cleanup. It survives the end of ctx, but not
// the time limit and not abort, which is the second Ctrl-C.
func detached(ctx context.Context, abort <-chan struct{}, d time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), d)
	if abort != nil {
		go func() {
			select {
			case <-abort:
				cancel()
			case <-ctx.Done():
			}
		}()
	}
	return ctx, cancel
}

// letGo releases a lease, also after the end of ctx. When another process blocks
// the account for too long, the next Reserve takes the slot back.
func (e *Engine) letGo(ctx context.Context, h *lease.Held) {
	ctx, cancel := detached(ctx, nil, lockLimit)
	defer cancel()
	_ = e.gate.release(ctx, h) // the lease itself is on disk
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// prove checks that o belongs to this pool and account and carries a valid proof.
// Nothing is adopted or deleted without it.
func (e *Engine) prove(k provider.AccountKey, o provider.Owner) error {
	if o.Lease == "" || o.Pool != e.pool || o.Provider != k.Provider || o.AccountID != k.AccountID {
		return errors.New("labels are missing or malformed")
	}
	return e.keys.Verify(o)
}

// owns also checks that o is the owner that l asked for.
func (e *Engine) owns(l lease.Lease, o provider.Owner) error {
	if err := e.prove(l.Account, o); err != nil {
		return err
	}
	if o.Lease != l.ID || !o.Expires.Equal(l.Expires) {
		return errors.New("the sandbox belongs to another lease")
	}
	return nil
}

// inspect asks about one sandbox and refuses an answer about another one.
func inspect(ctx context.Context, p provider.Provider, ref provider.Ref) (provider.Observation, error) {
	obs, err := p.Inspect(ctx, ref)
	return about(ref, obs, err)
}

// about compares the sandbox of a question with the one that the answer names. Only
// an error without any answer may leave the name out.
func about(ref provider.Ref, obs provider.Observation, err error) (provider.Observation, error) {
	silent := err != nil && obs.Ref.ID == "" && obs.Owner == (provider.Owner{}) && provider.AsFault(err).Code != provider.CodeWrongSandbox
	if silent || obs.Ref.ID != "" && obs.Ref.ID == ref.ID {
		return obs, err
	}
	return provider.Observation{Ref: ref}, &provider.Fault{
		Kind: provider.FaultIsolation, Effect: provider.EffectAccepted, Code: provider.CodeWrongSandbox,
		Err: fmt.Errorf("the answer about sandbox %s names %q: %w", provider.SafeCode(ref.ID), provider.SafeCode(obs.Ref.ID), errForeign),
	}
}
