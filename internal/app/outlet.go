package app

import (
	"bytes"
	"io"
	"slices"
	"sync"
	"time"
)

const (
	// Together all writes wait this long for a stalled reader once the command is stopping.
	outputPatience = time.Second
	outputPiece    = 32 << 10

	errStalled = outputError("nobody reads the output")
)

type outputError string

func (e outputError) Error() string { return string(e) }

// A write to a stalled pipe or terminal never returns, so it runs in a goroutine of its own. A
// caller waits for it as for any write until leaving is closed. The cleanup must go on after that.
type outlet struct {
	to      io.Writer
	leaving <-chan struct{}
	moved   chan struct{}

	mu       sync.Mutex
	waiting  []*parcel
	idle     chan struct{} // nil while nothing is being written, else closed at the end of that
	patience time.Duration
	lost     error
	gaveUp   bool
}

type parcel struct {
	raw  []byte
	done chan struct{}
	n    int
	err  error
}

func newOutlet(to io.Writer, leaving <-chan struct{}) *outlet {
	return &outlet{to: to, leaving: leaving, moved: make(chan struct{}, 1), patience: outputPatience}
}

func (o *outlet) Write(raw []byte) (int, error) {
	p := &parcel{raw: bytes.Clone(raw), done: make(chan struct{})}
	o.mu.Lock()
	if o.gaveUp {
		o.mu.Unlock()
		return 0, errStalled
	}
	o.waiting = append(o.waiting, p)
	if o.idle == nil {
		o.idle = make(chan struct{})
		go o.drain()
	}
	o.mu.Unlock()
	select {
	case <-p.done:
		return p.n, p.err
	case <-o.leaving:
	}
	o.mu.Lock()
	patience := o.patience
	o.mu.Unlock()
	began, timer := time.Now(), time.NewTimer(patience)
	defer timer.Stop()
	select {
	case <-p.done:
		o.spend(time.Since(began))
		return p.n, p.err
	case <-timer.C:
	}
	o.spend(patience)
	return len(raw), nil // it stays in the queue, and flush tells whether it got out
}

func (o *outlet) spend(d time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.patience = max(o.patience-d, 0)
}

func (o *outlet) drain() {
	for {
		o.mu.Lock()
		if len(o.waiting) == 0 {
			close(o.idle)
			o.idle = nil
			o.mu.Unlock()
			return
		}
		p := o.waiting[0]
		o.waiting = o.waiting[1:]
		o.mu.Unlock()
		for piece := range slices.Chunk(p.raw, outputPiece) {
			n, err := o.to.Write(piece)
			p.n += n
			select {
			case o.moved <- struct{}{}:
			default:
			}
			if err != nil {
				p.err = err
				o.lose(err)
				break
			}
		}
		close(p.done)
	}
}

func (o *outlet) lose(err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.lost == nil {
		o.lost = err
	}
}

// stalled reports whether live log lines should be dropped. out.log has all of them. Records and
// messages still wait in the queue, so what gets out is whole and in order.
func (o *outlet) stalled() bool {
	if o == nil {
		return false
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.patience == 0 && o.idle != nil
}

// flush waits for the queue as long as the reader takes something now and then.
func (o *outlet) flush(abort <-chan struct{}) error {
	if o == nil {
		return nil
	}
	o.mu.Lock()
	idle, gaveUp := o.idle, o.gaveUp
	o.mu.Unlock()
	if idle != nil && !gaveUp {
		o.await(idle, abort)
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.lost
}

func (o *outlet) await(idle, abort <-chan struct{}) {
	timer := time.NewTimer(outputPatience)
	defer timer.Stop()
	for {
		select {
		case <-idle:
			return
		case <-o.moved:
			timer.Reset(outputPatience)
			continue
		case <-timer.C:
		case <-abort:
		}
		o.lose(errStalled)
		o.mu.Lock()
		o.waiting, o.gaveUp = nil, true
		o.mu.Unlock()
		return
	}
}
