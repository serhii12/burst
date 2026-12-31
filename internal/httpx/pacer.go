package httpx

import (
	"context"
	"sync"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

const haltLook = time.Second // how often a waiting call asks its check

// Pacer limits the calls in flight and the calls per minute of one account.
// Cleanup has reserved slots and skips the rate wait, so no wave delays a delete.
type Pacer struct {
	all     chan struct{} // every call in flight
	general chan struct{} // the calls that are no cleanup
	every   time.Duration
	burst   int

	mu   sync.Mutex
	next time.Time // when the bucket is full again
}

// NewPacer allows maxInFlight calls at once, and keeps reserveCleanup of them
// for cleanup. With one slot both share it. reqPerMin of 0 means no rate limit.
func NewPacer(maxInFlight, reserveCleanup, reqPerMin int) *Pacer {
	maxInFlight = max(maxInFlight, 1)
	p := &Pacer{
		all:     make(chan struct{}, maxInFlight),
		general: make(chan struct{}, max(maxInFlight-max(reserveCleanup, 1), 1)),
	}
	if reqPerMin > 0 {
		p.every = time.Minute / time.Duration(reqPerMin)
		p.burst = max(reqPerMin/6, 1)
	}
	return p
}

// Acquire waits for a slot, but not longer than ctx and its check allow. A nil
// Pacer never waits. The caller must call release once.
func (p *Pacer) Acquire(ctx context.Context, cleanup bool) (release func(), err error) {
	if p == nil {
		return func() {}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !cleanup {
		if err := p.pace(ctx); err != nil {
			return nil, err
		}
		if err := enter(ctx, p.general); err != nil {
			return nil, err
		}
	}
	free := func() {
		if !cleanup {
			<-p.general
		}
	}
	if err := enter(ctx, p.all); err != nil {
		free()
		return nil, err
	}
	return func() { <-p.all; free() }, nil
}

func enter(ctx context.Context, slots chan struct{}) error {
	look := time.NewTicker(haltLook)
	defer look.Stop()
	for {
		select {
		case slots <- struct{}{}:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-look.C:
			if err := provider.Halted(ctx); err != nil {
				return err
			}
		}
	}
}

// pace takes one token. next runs ahead of the clock by one interval per token
// that is in use. The caller waits for the part above the burst size.
func (p *Pacer) pace(ctx context.Context) error {
	if p.every == 0 {
		return nil
	}
	p.mu.Lock()
	now := time.Now()
	if p.next.Before(now) {
		p.next = now
	}
	p.next = p.next.Add(p.every)
	wait := p.next.Sub(now) - time.Duration(p.burst)*p.every
	p.mu.Unlock()
	for end := now.Add(wait); ; {
		left := time.Until(end)
		if left <= 0 {
			return nil
		}
		if err := sleep(ctx, min(left, haltLook)); err != nil {
			return err
		}
		if err := provider.Halted(ctx); err != nil {
			return err
		}
	}
}
