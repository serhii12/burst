package provider

import "context"

type haltKey struct{}

// WithHalt returns a context whose requests ask check right before they leave,
// and while they wait for their turn. A request that has left goes on.
func WithHalt(ctx context.Context, check func() error) context.Context {
	return context.WithValue(ctx, haltKey{}, check)
}

// Halted returns the reason why no new request may leave under ctx, or nil.
func Halted(ctx context.Context) error {
	if check, ok := ctx.Value(haltKey{}).(func() error); ok && check != nil {
		return check()
	}
	return nil
}
