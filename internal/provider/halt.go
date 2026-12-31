package provider

import "context"

type haltKey struct{}

func WithHalt(ctx context.Context, check func() error) context.Context {
	return context.WithValue(ctx, haltKey{}, check)
}

func Halted(ctx context.Context) error {
	if check, ok := ctx.Value(haltKey{}).(func() error); ok && check != nil {
		return check()
	}
	return nil
}
