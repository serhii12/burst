package app

import (
	"bytes"
	"io"
	"slices"
	"sync"
	"time"
)

const (
	// Once the command is stopping, a reader that takes nothing for this long is given up.
	// A full queue takes no live line from then on either.
	outputPatience = time.Second
	outputPiece    = 32 << 10
	outputRoom     = 32 << 20

	errStalled = outputError("nobody reads the output")
)

type outputError string

func (e outputError) Error() string { return string(e) }

// A write to a stalled pipe or terminal never returns, so it runs in a goroutine of its own. A worker
// only queues its output with post and offer, because a stalled reader must not keep a sandbox alive.
type outlet struct {
	to      io.Writer
	leaving <-chan struct{}
	abort   <-chan struct{}
	moved   chan struct{}

	mu      sync.Mutex
	waiting []*parcel
	size    int           // of what waits, with the parcel that is being written
	idle    chan struct{} // nil while nothing is being written, else closed at the end of that
	room    chan struct{} // closed and made anew whenever the queue gets shorter
	active  time.Time     // when the reader last took something, or the first of it began to wait
	lost    error
	gaveUp  bool
}

type parcel struct {
	raw  []byte
	done chan struct{}
	n    int
	err  error
}

func newOutlet(to io.Writer, leaving, abort <-chan struct{}) *outlet {
	return &outlet{to: to, leaving: leaving, abort: abort, moved: make(chan struct{}, 1), room: make(chan struct{})}
}

func post(w io.Writer, raw []byte) error {
	o, ok := w.(*outlet)
	if !ok {
		_, err := w.Write(raw)
		return err
	}
	_, err := o.queue(raw)
	return err
}

// offer reports whether raw will be written. In a full queue it waits for a reader that goes on reading,
// and gives up on one that took nothing for the time of outputPatience.
func offer(w io.Writer, raw []byte) bool {
	o, ok := w.(*outlet)
	if !ok {
		_, _ = w.Write(raw)
		return true
	}
	for {
		o.mu.Lock()
		if o.gaveUp || o.size == 0 || o.size+len(raw) <= outputRoom {
			p, _ := o.add(raw)
			o.mu.Unlock()
			return p != nil
		}
		room, left := o.room, time.Until(o.active.Add(outputPatience))
		o.mu.Unlock()
		if left <= 0 || !o.pause(room, left) {
			return false
		}
	}
}

// pause returns false once the command is stopping, because then the sandboxes come first.
func (o *outlet) pause(room <-chan struct{}, d time.Duration) bool {
	late := time.NewTimer(d)
	defer late.Stop()
	select {
	case <-room:
	case <-late.C:
	case <-o.leaving:
		return false
	case <-o.abort:
		return false
	}
	return true
}

func (o *outlet) queue(raw []byte) (*parcel, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.add(raw)
}

// add needs the lock.
func (o *outlet) add(raw []byte) (*parcel, error) {
	if o.gaveUp {
		return nil, errStalled
	}
	p := &parcel{raw: bytes.Clone(raw), done: make(chan struct{})}
	o.waiting = append(o.waiting, p)
	o.size += len(raw)
	if o.idle == nil {
		o.idle, o.active = make(chan struct{}), time.Now()
		go o.drain()
	}
	return p, o.lost
}

func (o *outlet) Write(raw []byte) (int, error) {
	p, err := o.queue(raw)
	if p == nil {
		return 0, err
	}
	if !o.await(p.done) {
		return 0, errStalled
	}
	return p.n, p.err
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
		o.waiting[0] = nil // or the array behind it keeps every parcel of a long wave
		if o.waiting = o.waiting[1:]; len(o.waiting) == 0 {
			o.waiting = nil
		}
		o.mu.Unlock()
		for piece := range slices.Chunk(p.raw, outputPiece) {
			n, err := o.to.Write(piece)
			p.n += n
			o.mu.Lock()
			o.active = time.Now()
			o.mu.Unlock()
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
		o.mu.Lock()
		o.size -= len(p.raw)
		close(o.room)
		o.room = make(chan struct{})
		o.mu.Unlock()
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

// flush returns the first write that failed. By then no worker is left, so it may wait for the reader as
// long as any other program does.
func (o *outlet) flush() error {
	if o == nil {
		return nil
	}
	o.mu.Lock()
	idle, gaveUp := o.idle, o.gaveUp
	o.mu.Unlock()
	if idle != nil && !gaveUp {
		o.await(idle)
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.lost
}

func (o *outlet) await(goal <-chan struct{}) bool {
	leaving, hurry := o.leaving, false
	patience := time.NewTimer(outputPatience)
	defer patience.Stop()
	patience.Stop()
	for {
		select {
		case <-goal:
			return true
		case <-leaving:
			leaving, hurry = nil, true
			patience.Reset(outputPatience)
			continue
		case <-o.moved:
			if hurry {
				patience.Reset(outputPatience)
			}
			continue
		case <-patience.C:
		case <-o.abort:
		}
		o.lose(errStalled)
		o.mu.Lock()
		o.waiting, o.size, o.gaveUp = nil, 0, true
		o.mu.Unlock()
		return false
	}
}
