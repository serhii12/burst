package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/serhii12/burst/internal/guest"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
)

const (
	MinSession     = 5 * time.Minute
	MaxSession     = 24 * time.Hour
	DefaultSession = 4 * time.Hour

	cutoffSlack   = 20 * time.Minute // what each Adapter may add to the life that it asks for
	handoffMargin = 2 * time.Minute
)

type SessionSpec struct {
	Name    string
	Profile string
	Size    provider.Size
	TTL     time.Duration
	Source  *Source // nil sends nothing
	Hook    *guest.Hook
	Abort   <-chan struct{}
}

type Session struct {
	Lease lease.Lease
	Err   error
}

func (s Session) Occupied() bool { return Result{Lease: s.Lease, Err: s.Err}.Occupied() }

func (s Session) ExitCode(interrupted bool) int {
	switch {
	case s.Err == nil:
		return ExitOK
	case Result{Lease: s.Lease, Err: s.Err}.Debt():
		return ExitDebt
	case interrupted:
		return ExitInterrupted
	case provider.AsFault(s.Err).Code == guest.HookFailed:
		return ExitJobFailed
	}
	return ExitInfra
}

func (e *Engine) CheckSession(name string, ttl time.Duration, sourceBytes int64) (provider.Posture, error) {
	p, err := e.sessionProfile(name, ttl, sourceBytes)
	if err != nil {
		return provider.PostureStrict, err
	}
	return p.posture(), nil
}

// Nobody waits for a session, so its cloud has to stop it even when no reaper runs.
func (e *Engine) sessionProfile(name string, ttl time.Duration, sourceBytes int64) (Profile, error) {
	if ttl < MinSession || ttl > MaxSession {
		return Profile{}, fmt.Errorf("the ttl of a session must be %s to %s", MinSession, MaxSession)
	}
	profiles, err := e.eligible([]string{name}, ttl, sourceBytes)
	if err != nil {
		return Profile{}, err
	}
	if t := profiles[0].Provider.Traits(); t.Backstop < provider.BackstopHardStop {
		return Profile{}, fmt.Errorf("%s: the cloud never stops a busy sandbox by itself (%s), so it can't hold a session: %w", name, t.Backstop, errNoProfile)
	}
	return profiles[0], nil
}

func (e *Engine) Up(ctx context.Context, s SessionSpec) Session {
	draft := lease.Lease{Kind: lease.KindSession, Name: s.Name, Pool: e.pool, Size: s.Size}
	src := Source{}
	if s.Source != nil {
		src = *s.Source
		src.Wave = ""
	}
	p, err := e.sessionProfile(s.Profile, s.TTL, src.Manifest.Bytes)
	if err == nil && s.Size == provider.SizeUnset {
		err = errors.New("the session has no machine size")
	}
	if err != nil {
		return Session{draft, err}
	}
	if !e.gate.checked(p) {
		e.ask(ctx, []Profile{p})
	}
	held, p, err := e.gate.place(ctx, []Profile{p}, draft, s.TTL)
	if err != nil {
		return Session{draft, err}
	}
	defer e.letGo(ctx, held)
	r := newRun(e, held, p, src)
	r.abort = s.Abort
	if err = r.open(ctx, s); err == nil {
		return Session{held.Lease(), nil}
	}
	r.fail(ctx, err)
	r.finish(ctx)
	if crowded(err) && e.gate.owed(ctx, []Profile{p}, draft) {
		err = errors.Join(err, errStuck)
	}
	return Session{held.Lease(), err}
}

func (r *run) open(ctx context.Context, s SessionSpec) error {
	if err := r.create(ctx, s.Size, s.TTL, 1); err != nil {
		return err
	}
	r.enter(stagePreparing)
	if err := r.vouch(ctx); err != nil {
		return err
	}
	if _, err := r.survey(ctx); err != nil {
		return err
	}
	if s.Source != nil {
		if err := r.sendSource(ctx); err != nil {
			return err
		}
		if err := r.guest.Unpack(ctx, r.src.Manifest.SHA256, r.src.Manifest.BaseTree, r.src.Manifest.ObjectFormat); err != nil {
			return err
		}
	}
	if s.Hook != nil {
		if err := r.hook(ctx, *s.Hook); err != nil {
			return err
		}
	}
	if err := r.vouch(ctx); err != nil {
		return err
	}
	return r.handOver(ctx)
}

// vouch looks at the sandbox itself. A cloud that took the request may still have set no end to it, and
// then a session could cost money for ever.
func (r *run) vouch(ctx context.Context) error {
	var obs provider.Observation
	err := r.call(ctx, execTries, func() (err error) {
		short, cancel := context.WithTimeout(ctx, callLimit)
		defer cancel()
		obs, err = inspect(r.guarded(short), r.p.Provider, r.held.Lease().Ref())
		r.weigh(obs, err)
		return err
	})
	if err != nil {
		return err
	}
	l := r.held.Lease()
	refused := func(code, format string, args ...any) error {
		return &provider.Fault{Kind: provider.FaultTerminal, Effect: provider.EffectAccepted, Provider: l.Account.Provider, Op: "inspect", Code: code, Err: fmt.Errorf(format, args...)}
	}
	switch {
	case r.claim != ours:
		return provider.AsFault(r.isolation(ctx, "the sandbox has the labels of another owner"))
	case obs.Phase != provider.PhaseReady:
		return refused("session_"+obs.Phase.String(), "the sandbox is %s", obs.Phase)
	case obs.Unhealthy:
		return refused("session_unhealthy", "the sandbox is not healthy")
	case obs.Cutoff.IsZero():
		return refused("no_cutoff", "the cloud names no time at which it ends the sandbox")
	case obs.Cutoff.Before(l.Expires) || obs.Cutoff.After(l.Expires.Add(cutoffSlack)):
		return refused("wrong_cutoff", "the cloud ends the sandbox at %s, want %s to %s later", obs.Cutoff.UTC().Format(time.RFC3339), l.Expires.Format(time.RFC3339), cutoffSlack)
	}
	return nil
}

func (r *run) hook(ctx context.Context, h guest.Hook) error {
	files, err := h.Files()
	if err != nil {
		return err
	}
	if err := r.sendScript(ctx, files); err != nil {
		return err
	}
	r.e.emit("started", r.held.Lease(), "the hook has %s", h.Timeout)
	l := r.held.Lease()
	return guest.New(r.execOnce, l.WorkDir, l.GuestUser).RunHook(ctx, h.Timeout)
}

func (r *run) handOver(ctx context.Context) error {
	if err := r.halted(ctx); err != nil {
		return err
	}
	now := time.Now().UTC().Round(0)
	if !now.Before(r.held.Lease().Expires.Add(-handoffMargin)) {
		return errLate
	}
	if err := r.held.Apply(lease.SessionOpened{At: now}); err != nil {
		return err
	}
	return r.halted(ctx) // the stop may have come during the write, and the lease is still ours
}

func (e *Engine) Close(ctx context.Context, abort <-chan struct{}, id, name string) (lease.Lease, error) {
	held, l, err := e.take(ctx, id)
	if held == nil {
		return l, err
	}
	defer e.letGo(ctx, held)
	return e.closeHeld(ctx, abort, held, name)
}

func (e *Engine) closeHeld(ctx context.Context, abort <-chan struct{}, held *lease.Held, name string) (lease.Lease, error) {
	l, err := held.Lease(), error(nil)
	switch { // what take has seen was not under the lock
	case l.Kind != lease.KindSession:
		return l, ErrNoSession
	case l.Pool != e.pool || name != "" && l.Name != name:
		return l, lease.ErrNotFound
	case l.Phase.Terminal():
		return l, nil
	}
	ctx, cancel := detached(ctx, abort, cleanupLimit+confirmLimit)
	defer cancel()
	r := newRun(e, held, Profile{}, Source{})
	r.abort, r.state.stage = abort, stageDeleting
	if l.Phase == lease.Reserved {
		r.end(lease.OutcomeCanceled, "ended by burst down")
		err := r.abandon()
		return held.Lease(), err
	}
	if r.p, err = e.cleaner(l); err != nil {
		return l, err
	}
	if l.RemoteID == "" {
		err := r.settle(ctx, &provider.Fault{Kind: provider.FaultRetryable, Op: "create", Code: "controller_died"})
		if l = held.Lease(); l.RemoteID == "" {
			return l, err
		}
	}
	err = e.end(ctx, held, r.p.Provider)
	if errors.Is(err, errForeign) {
		e.emit("alert", held.Lease(), "%v", err)
	}
	e.gate.free(ctx, held)
	return held.Lease(), err
}

// take waits a moment for a reaper that looks at the session. A burst up keeps it for longer, and there
// only a cancel helps.
func (e *Engine) take(ctx context.Context, id string) (*lease.Held, lease.Lease, error) {
	for end := time.Now().Add(lockLimit); ; {
		l, err := e.store.Get(id)
		switch {
		case err != nil:
			return nil, l, err
		case l.Kind != lease.KindSession:
			return nil, l, ErrNoSession
		case l.Phase.Terminal():
			return nil, l, nil
		}
		held, ok, err := e.store.TryAcquire(id)
		switch {
		case err != nil:
			return nil, l, err
		case ok:
			return held, held.Lease(), nil
		case l.OpenedAt.IsZero() && l.Phase != lease.Deleting:
			return nil, l, ErrBooting
		case !time.Now().Before(end) || sleep(ctx, 250*time.Millisecond) != nil:
			return nil, l, lease.ErrBusy
		}
	}
}

func (e *Engine) cleaner(l lease.Lease) (Profile, error) {
	var fit []Profile
	for _, p := range e.profiles {
		if p.Provider.Traits().Account == l.Account {
			fit = append(fit, p)
		}
	}
	if len(fit) == 0 {
		return Profile{}, fmt.Errorf("lease %s needs the account %s, which the config no longer has", l.ID, l.Account)
	}
	if i := slices.IndexFunc(fit, func(p Profile) bool { return p.Name == l.Profile }); i >= 0 {
		return fit[i], nil
	}
	return fit[0], nil
}

func (e *Engine) end(ctx context.Context, held *lease.Held, p provider.Provider) error {
	l := held.Lease()
	seen, err := e.vet(ctx, p, l, vetTries)
	if err != nil {
		return err
	}
	if seen.claim == ours {
		if err := e.alone(ctx, p, l); err != nil {
			return err
		}
	}
	work := lease.Work{}
	if l.Outcome == lease.OutcomeNone {
		work = verdictOn(lease.OutcomeCanceled, "ended by burst down")
	}
	err = e.remove(ctx, held, p, seen.claim, work)
	if err == nil && held.Lease().Debt() {
		return errRemoving
	}
	return err
}

// alone refuses when the list shows a second sandbox of the lease, because nobody can say which of them
// is the copy. Without a whole list one could hide.
func (e *Engine) alone(ctx context.Context, p provider.Provider, l lease.Lease) error {
	n := 0
	for sb, err := range p.List(ctx, e.pool) {
		if err != nil {
			return fmt.Errorf("does sandbox %s have a copy: %w", provider.SafeCode(l.RemoteID), err)
		}
		if sb.RawLabels[provider.LabelLease] != l.ID {
			continue
		}
		if n++; n > 1 || sb.ID != l.RemoteID {
			return fmt.Errorf("sandbox %s stays untouched, another one has its labels: %w", provider.SafeCode(l.RemoteID), errForeign)
		}
	}
	return nil
}
