package providertest

import (
	"context"
	"fmt"
	"io"
	"iter"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

type Fake struct {
	Key  provider.AccountKey
	T    provider.Traits
	Info provider.AccountInfo

	NewGuest        func(id string) Guest
	BootPolls       int
	DeletePolls     int
	Fail            func(op string, n int) error
	DropCreateReply func(n int) bool
	ListBreaksAfter int
	// Cutoff is when the cloud ends a sandbox by itself, by default 5 minutes after its expiry.
	Cutoff func(o provider.Owner) time.Time
	OnCall func(op string, ref provider.Ref)

	mu    sync.Mutex
	vms   map[string]*fakeVM
	keys  map[string]string
	count map[string]int
	seq   int
	peak  int
}

type fakeVM struct {
	sb       provider.Sandbox
	guest    Guest
	polls    int
	deleting bool
	delPolls int
}

var _ provider.Provider = (*Fake)(nil)

func NewFake(account string) *Fake {
	k := provider.AccountKey{Provider: "fake", AccountID: account}
	return &Fake{
		Key: k,
		T:   provider.Traits{Provider: "fake", Account: k, MaxTTL: 24 * time.Hour, Backstop: provider.BackstopHardDelete, MaxSourceBytes: 512 << 20, AwakeMiB: 4096},
	}
}

func (f *Fake) enter(op string, ref provider.Ref) error {
	f.mu.Lock()
	if f.count == nil {
		f.count, f.vms, f.keys = map[string]int{}, map[string]*fakeVM{}, map[string]string{}
	}
	f.count[op]++
	n := f.count[op]
	f.mu.Unlock()
	if f.OnCall != nil {
		f.OnCall(op, ref)
	}
	if f.Fail != nil {
		return f.Fail(op, n)
	}
	return nil
}

func (f *Fake) Calls(op string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.count[op]
}

func (f *Fake) Peak() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.peak
}

func (f *Fake) IDs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Sorted(maps.Keys(f.vms))
}

func (f *Fake) Vanish(id string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.vms, id)
}

func (f *Fake) Edit(id string, change func(*provider.Sandbox)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(&f.vms[id].sb)
}

func (f *Fake) Add(sb provider.Sandbox) {
	f.enter("add", provider.Ref{})
	f.mu.Lock()
	defer f.mu.Unlock()
	f.vms[sb.ID] = &fakeVM{sb: sb, guest: &ScriptedGuest{}}
}

func (f *Fake) Traits() provider.Traits { return f.T }

func (f *Fake) Preflight(ctx context.Context) (provider.AccountInfo, error) {
	if err := f.enter("preflight", provider.Ref{}); err != nil {
		return provider.AccountInfo{}, err
	}
	info := f.Info
	info.Account = f.Key
	return info, ctx.Err()
}

func (f *Fake) Create(ctx context.Context, spec provider.Spec) (provider.Observation, error) {
	if err := f.enter("create", provider.Ref{}); err != nil {
		return provider.Observation{}, err
	}
	if ctx.Err() != nil {
		return provider.Observation{}, provider.AsFault(ctx.Err())
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	key := fmt.Sprintf("%s-%d", spec.Owner.Lease, spec.Attempt)
	id, again := f.keys[key]
	if !again {
		f.seq++
		id = fmt.Sprintf("vm%04d", f.seq)
		var g Guest = &ScriptedGuest{}
		if f.NewGuest != nil {
			g = f.NewGuest(id)
		}
		labels := spec.Owner.Labels()
		f.vms[id] = &fakeVM{guest: g, sb: provider.Sandbox{
			ID: id, RawLabels: labels, Owner: provider.OwnerFromLabels(f.Key, labels), Created: time.Now(), Phase: provider.PhasePending,
		}}
		f.keys[key] = id
		f.peak = max(f.peak, len(f.vms))
	}
	if f.DropCreateReply != nil && f.DropCreateReply(f.count["create"]) {
		return provider.Observation{}, &provider.Fault{Kind: provider.FaultRetryable, Provider: "fake", Op: "create", Code: "reply_lost"}
	}
	return provider.Observation{Ref: provider.Ref{ID: id}, Phase: provider.PhasePending}, nil
}

func (f *Fake) Inspect(_ context.Context, ref provider.Ref) (provider.Observation, error) {
	if err := f.enter("inspect", ref); err != nil {
		return provider.Observation{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	vm, ok := f.vms[ref.ID]
	if !ok {
		return provider.Observation{Ref: ref, Phase: provider.PhaseGone}, nil
	}
	if vm.deleting {
		if vm.delPolls++; vm.delPolls >= f.DeletePolls {
			f.remove(ref.ID)
			return provider.Observation{Ref: ref, Phase: provider.PhaseGone}, nil
		}
		return provider.Observation{Ref: ref, Phase: provider.PhaseRemoving, Owner: vm.sb.Owner}, nil
	}
	if vm.sb.Phase == provider.PhasePending {
		if vm.polls++; vm.polls > f.BootPolls {
			vm.sb.Phase = provider.PhaseReady
		}
	}
	ref.WorkDir = vm.guest.WorkDir()
	cutoff := vm.sb.Owner.Expires.Add(5 * time.Minute)
	if f.Cutoff != nil {
		cutoff = f.Cutoff(vm.sb.Owner)
	}
	return provider.Observation{Ref: ref, Phase: vm.sb.Phase, Owner: vm.sb.Owner, Created: vm.sb.Created, Cutoff: cutoff, Unhealthy: vm.sb.Unhealthy, Reason: vm.sb.Reason}, nil
}

func (f *Fake) remove(id string) {
	if d, ok := f.vms[id].guest.(interface{ Destroy() }); ok {
		d.Destroy()
	}
	delete(f.vms, id)
}

func (f *Fake) List(ctx context.Context, pool string) iter.Seq2[provider.Sandbox, error] {
	return func(yield func(provider.Sandbox, error) bool) {
		if err := f.enter("list", provider.Ref{}); err != nil {
			yield(provider.Sandbox{}, err)
			return
		}
		f.mu.Lock()
		var rows []provider.Sandbox
		for _, id := range slices.Sorted(maps.Keys(f.vms)) {
			if sb := f.vms[id].sb; sb.RawLabels[provider.LabelPool] == pool {
				rows = append(rows, sb)
			}
		}
		f.mu.Unlock()
		for i, sb := range rows {
			if f.ListBreaksAfter > 0 && i == f.ListBreaksAfter {
				break
			}
			if !yield(sb, ctx.Err()) || ctx.Err() != nil {
				return
			}
		}
		if f.ListBreaksAfter > 0 {
			yield(provider.Sandbox{}, &provider.Fault{Kind: provider.FaultRetryable, Provider: "fake", Op: "list", Code: "repeated_cursor"})
		}
	}
}

func (f *Fake) guest(op string, ref provider.Ref) (Guest, error) {
	if err := f.enter(op, ref); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	vm, ok := f.vms[ref.ID]
	if !ok || vm.deleting {
		return nil, &provider.Fault{Kind: provider.FaultGone, Effect: provider.EffectRejected, Provider: "fake", Op: op, Status: 404}
	}
	return vm.guest, nil
}

func (f *Fake) Exec(ctx context.Context, ref provider.Ref, cmd provider.Command) (provider.ExecResult, error) {
	if err := provider.CheckCommand(cmd, provider.MaxCommandBytes); err != nil {
		return provider.ExecResult{}, provider.Reject(provider.FaultTerminal, "fake", "exec", "%w", err)
	}
	g, err := f.guest("exec", ref)
	if err != nil {
		return provider.ExecResult{}, err
	}
	return g.Exec(ctx, cmd)
}

func (f *Fake) Put(ctx context.Context, ref provider.Ref, path string, r io.ReaderAt, size int64) error {
	if err := provider.JailPath(ref.WorkDir, path); err != nil {
		return provider.Reject(provider.FaultTerminal, "fake", "put", "%w", err)
	}
	g, err := f.guest("put", ref)
	if err != nil {
		return err
	}
	if ctx.Err() != nil {
		return provider.AsFault(ctx.Err())
	}
	return g.Put(path, r, size)
}

func (f *Fake) Get(ctx context.Context, ref provider.Ref, path string, w io.Writer, limit int64) (int64, error) {
	if err := provider.JailPath(ref.WorkDir, path); err != nil {
		return 0, provider.Reject(provider.FaultTerminal, "fake", "get", "%w", err)
	}
	g, err := f.guest("get", ref)
	if err != nil {
		return 0, err
	}
	if ctx.Err() != nil {
		return 0, provider.AsFault(ctx.Err())
	}
	return g.Get(path, w, limit)
}

func (f *Fake) Delete(_ context.Context, ref provider.Ref, _ string) (provider.Observation, error) {
	if err := f.enter("delete", ref); err != nil {
		return provider.Observation{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	vm, ok := f.vms[ref.ID]
	if !ok {
		return provider.Observation{Ref: ref, Phase: provider.PhaseGone}, nil
	}
	if f.DeletePolls > 0 {
		vm.deleting = true
		ref.DeleteOp = "del-" + ref.ID
		return provider.Observation{Ref: ref, Phase: provider.PhaseRemoving}, nil
	}
	f.remove(ref.ID)
	return provider.Observation{Ref: ref, Phase: provider.PhaseGone}, nil
}
