package provider

import (
	"context"
	"errors"
	"io"
	"iter"
	"slices"
)

const CodeProtected = "protected_id"

type protected struct {
	Provider
	ids []string
}

// Protect keeps every request about these sandboxes away from the cloud. In a list they own nothing,
// so labels that somebody copied onto one raise an alert and never allow a deletion.
func Protect(p Provider, ids []string) Provider {
	if len(ids) == 0 {
		return p
	}
	return &protected{Provider: p, ids: slices.Clone(ids)}
}

func (p *protected) refuse(op string, ref Ref) error {
	if !slices.Contains(p.ids, ref.ID) {
		return nil
	}
	return &Fault{
		Kind: FaultIsolation, Effect: EffectRejected, Provider: p.Traits().Provider, Op: op, Code: CodeProtected,
		Err: errors.New("the config protects this sandbox (protected_ids)"),
	}
}

func (p *protected) Inspect(ctx context.Context, ref Ref) (Observation, error) {
	if err := p.refuse("inspect", ref); err != nil {
		return Observation{Ref: ref}, err
	}
	return p.Provider.Inspect(ctx, ref)
}

func (p *protected) List(ctx context.Context, pool string) iter.Seq2[Sandbox, error] {
	return func(yield func(Sandbox, error) bool) {
		for sb, err := range p.Provider.List(ctx, pool) {
			if slices.Contains(p.ids, sb.ID) {
				sb.Owner = Owner{}
			}
			if !yield(sb, err) {
				return
			}
		}
	}
}

func (p *protected) Exec(ctx context.Context, ref Ref, cmd Command) (ExecResult, error) {
	if err := p.refuse("exec", ref); err != nil {
		return ExecResult{}, err
	}
	return p.Provider.Exec(ctx, ref, cmd)
}

func (p *protected) Put(ctx context.Context, ref Ref, path string, r io.ReaderAt, size int64) error {
	if err := p.refuse("put", ref); err != nil {
		return err
	}
	return p.Provider.Put(ctx, ref, path, r, size)
}

func (p *protected) Get(ctx context.Context, ref Ref, path string, w io.Writer, limit int64) (int64, error) {
	if err := p.refuse("get", ref); err != nil {
		return 0, err
	}
	return p.Provider.Get(ctx, ref, path, w, limit)
}

func (p *protected) Delete(ctx context.Context, ref Ref, deleteKey string) (Observation, error) {
	if err := p.refuse("delete", ref); err != nil {
		return Observation{Ref: ref}, err
	}
	return p.Provider.Delete(ctx, ref, deleteKey)
}
