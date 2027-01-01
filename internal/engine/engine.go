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
	collectMargin = 45 * time.Second
	workMargin    = 120 * time.Second
	cleanupLimit  = 45 * time.Second
	confirmLimit  = 20 * time.Second
	reapConfirm   = 5 * time.Second
	lockLimit     = 10 * time.Second
	agentMaxTTL   = 12 * time.Hour
)

const (
	errNoProfile = engineError("check --profile and the config")
	errLate      = engineError("too close to the expiry of the sandbox")
	errCanceled  = engineError("canceled")
	errRemoving  = engineError("the cloud accepted the delete but hasn't finished it")
	errStuck     = engineError("every slot belongs to a sandbox that may still exist, run: burst reap")
	errOccupied  = engineError("open sessions use every slot, see: burst ls. End one with: burst down LEASE")
	errForeign   = engineError("the cloud doesn't prove that it's ours")
	errPaysTwice = engineError("--retry-after-start could pay for the same agent work twice, so only a strict profile takes it")
	errOwed      = engineError("a deletion for this lease is still open, run: burst reap")
)

// The caller says what to do instead, so these are open.
const (
	ErrSession   = engineError("it is a session and no job")
	ErrNoSession = engineError("it is a job and no session")
	ErrBooting   = engineError("the session is still starting")
)

type engineError string

func (e engineError) Error() string { return string(e) }

type Account struct {
	MaxLive   int
	PerMinute int
	PerHour   int
	PerDay    int
}

type Profile struct {
	Name         string
	Provider     provider.Provider
	Account      Account
	MaxLive      int
	GuestUser    string
	Tools        []string
	WaitDocker   bool
	BootTimeout  time.Duration
	NativeDelete bool
}

func (p Profile) posture() provider.Posture { return p.Provider.Traits().Posture }

type Event struct {
	Time    time.Time `json:"time"`
	Kind    string    `json:"event"`
	Lease   string    `json:"lease,omitempty"`
	Task    string    `json:"task,omitempty"`
	Profile string    `json:"profile,omitempty"`
	Text    string    `json:"text,omitempty"`
}

type Options struct {
	Store    *lease.Store
	Keys     *provider.Keyring
	Pool     string
	Profiles []Profile
	Policy   patch.Policy
	PatchDir string
	Events   func(Event)
}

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

func New(o Options) *Engine {
	if o.Events == nil {
		o.Events = func(Event) {}
	}
	for i := range o.Profiles {
		if o.Profiles[i].BootTimeout <= 0 {
			o.Profiles[i].BootTimeout = 180 * time.Second
		}
	}
	e := &Engine{
		store: o.Store, keys: o.Keys, pool: o.Pool, profiles: o.Profiles, policy: o.Policy,
		patchDir: o.PatchDir, events: o.Events,
	}
	e.gate = newGate(o.Store, func(l lease.Lease, until time.Time) {
		e.emit("waiting", l, "every start of this time window is used, the next one is free at %s", until.UTC().Format(time.RFC3339))
	})
	return e
}

func (e *Engine) emit(kind string, l lease.Lease, format string, args ...any) {
	e.events(Event{Time: time.Now().UTC(), Kind: kind, Lease: l.ID, Task: l.Name, Profile: l.Profile, Text: Printable(fmt.Sprintf(format, args...))})
}

// Text of a guest or a provider must not drive a terminal.
func Printable(s string) string {
	return strings.Map(func(r rune) rune {
		if r < 0x20 && r != '\n' && r != '\t' || r >= 0x7f && r < 0xa0 || r >= 0x202a && r <= 0x202e || r >= 0x2066 && r <= 0x2069 || r == 0x200e || r == 0x200f {
			return -1
		}
		return r
	}, strings.ToValidUTF8(s, "?"))
}

type PreflightResult struct {
	Account provider.AccountKey
	Profile string
	Info    provider.AccountInfo
	Err     error
}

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

type Choice struct {
	Profiles []string
	Posture  provider.Posture
	GitHub   bool // whether each of them may have a GitHub login
}

func (e *Engine) Check(names []string, ttl time.Duration, sourceBytes int64) (Choice, error) {
	profiles, err := e.eligible(names, ttl, sourceBytes)
	if err != nil {
		return Choice{}, err
	}
	c := Choice{Posture: profiles[0].posture(), GitHub: true}
	for _, p := range profiles {
		c.Profiles = append(c.Profiles, p.Name)
		c.GitHub = c.GitHub && slices.Contains(p.Provider.Traits().Secrets, provider.SecretGitHub)
	}
	return c, nil
}

type Task struct {
	Name        string
	Job         guest.Job
	NoPatch     bool
	NeedPatch   bool
	AllowBinary bool
	Reports     []string
	MaxReport   int64
}

type Source struct {
	Wave     string
	Dir      string
	Repo     string
	Manifest source.Manifest
}

func (s Source) base() patch.Base {
	return patch.Base{Tree: s.Manifest.BaseTree, ObjectFormat: s.Manifest.ObjectFormat, Objects: source.ObjectsPath(s.Dir)}
}

type Result struct {
	Index int
	Lease lease.Lease
	Err   error

	started bool
	again   retryClass
}

func (r Result) Debt() bool {
	return r.Lease.ID != "" && r.Lease.Debt() || errors.Is(r.Err, errStuck)
}

func (r Result) Occupied() bool { return errors.Is(r.Err, errOccupied) && !r.Debt() }

func (r Result) failed() bool {
	switch r.Lease.Outcome {
	case lease.OutcomeJobFailed, lease.OutcomeLogOverflow, lease.OutcomePatchRejected:
		return true
	}
	return false
}

const (
	ExitOK          = 0
	ExitJobFailed   = 1
	ExitInfra       = 2
	ExitDebt        = 3
	ExitUsage       = 4
	ExitInterrupted = 130
)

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

func (e *Engine) eligible(names []string, ttl time.Duration, sourceBytes int64) ([]Profile, error) {
	for _, n := range names {
		if !slices.ContainsFunc(e.profiles, func(p Profile) bool { return p.Name == n }) {
			return nil, fmt.Errorf("profile %q is not in the config: %w", n, errNoProfile)
		}
	}
	var named []Profile
	for _, p := range e.profiles {
		if slices.Contains(names, p.Name) {
			named = append(named, p)
		}
	}
	for _, p := range named {
		if p.posture() != named[0].posture() {
			return nil, fmt.Errorf("profiles %s and %s have different postures, so one run can't use both: %w", named[0].Name, p.Name, errNoProfile)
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
		case len(names) == 0 && t.Posture != provider.PostureStrict:
			why = append(why, fmt.Errorf("%s: its posture is %s, so it only runs with --profile %s", p.Name, t.Posture, p.Name))
		case t.Posture != provider.PostureStrict && ttl > agentMaxTTL:
			why = append(why, fmt.Errorf("%s: ttl %s is over the limit of %s for the posture %s", p.Name, ttl, agentMaxTTL, t.Posture))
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
	if len(names) > 0 {
		slices.SortStableFunc(out, func(a, b Profile) int { return slices.Index(names, a.Name) - slices.Index(names, b.Name) })
	}
	return out, nil
}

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

func (e *Engine) letGo(ctx context.Context, h *lease.Held) {
	ctx, cancel := detached(ctx, nil, lockLimit)
	defer cancel()
	_ = e.gate.release(ctx, h)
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

// Nothing is adopted or deleted without this proof.
func (e *Engine) prove(k provider.AccountKey, o provider.Owner) error {
	if o.Lease == "" || o.Pool != e.pool || o.Provider != k.Provider || o.AccountID != k.AccountID {
		return errors.New("labels are missing or malformed")
	}
	return e.keys.Verify(o)
}

func (e *Engine) owns(l lease.Lease, o provider.Owner) error {
	if err := e.prove(l.Account, o); err != nil {
		return err
	}
	if o.Lease != l.ID || !o.Expires.Equal(l.Expires) {
		return errors.New("the sandbox belongs to another lease")
	}
	return nil
}

func inspect(ctx context.Context, p provider.Provider, ref provider.Ref) (provider.Observation, error) {
	obs, err := p.Inspect(ctx, ref)
	return about(ref, obs, err)
}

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
