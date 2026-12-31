// Command burst runs jobs in throwaway cloud sandboxes.
package main

import (
	"context"
	"io"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/serhii12/burst/internal/app"
)

func main() { os.Exit(run()) }

// run turns the first signal into a clean stop, and a later one into an abort of the
// cleanup too. A reader that goes away only ever asks for the clean stop.
func run() int {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	signals := make(chan os.Signal, 16) // a broken pipe sends one for each write
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM, syscall.SIGPIPE)
	defer signal.Stop(signals)
	abort, done := make(chan struct{}), make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() { watch(signals, done, cancel, abort, os.Stderr) })
	defer wg.Wait()
	defer close(done)
	return app.Main(ctx, app.Env{Args: os.Args[1:], Stdin: os.Stdin, Stdout: os.Stdout, Stderr: os.Stderr, Abort: abort})
}

// signalState is how far the process is on its way out.
type signalState uint8

const (
	sigRunning  signalState = iota
	sigStopping             // jobs are being stopped, sandboxes are being deleted
	sigAborting             // the cleanup has been given up
)

// signalEvent is what a signal means for a run.
type signalEvent uint8

const (
	evInterrupt signalEvent = iota // SIGINT or SIGTERM
	evPipe                         // SIGPIPE: nobody reads the output any more
)

// signalAction is what the process does about it.
type signalAction uint8

const (
	actNone signalAction = iota
	actStop
	actStopNotice // stop, and say how to give up
	actAbort
)

// doubled is the time in which two interrupts count as one. A terminal signals the whole
// process group, and a wrapper such as npx then passes on its own copy.
const doubled = time.Second

// stepSignal is the whole table. stoppingAt is when the clean stop began.
func stepSignal(state signalState, stoppingAt, now time.Time, ev signalEvent) (next signalState, nextAt time.Time, action signalAction) {
	switch {
	case state == sigRunning && ev == evPipe:
		return sigStopping, now, actStop
	case state == sigRunning && ev == evInterrupt:
		return sigStopping, now, actStopNotice
	case state == sigStopping && ev == evInterrupt && now.Sub(stoppingAt) >= doubled:
		return sigAborting, stoppingAt, actAbort
	}
	return state, stoppingAt, actNone
}

// watch acts on each signal until done is closed.
func watch(signals <-chan os.Signal, done <-chan struct{}, stop func(), abort chan<- struct{}, stderr io.Writer) {
	state, stoppingAt, action := sigRunning, time.Time{}, actNone
	for {
		select {
		case <-done:
			return
		case s := <-signals:
			ev := evInterrupt
			if s == syscall.SIGPIPE {
				ev = evPipe
			}
			state, stoppingAt, action = stepSignal(state, stoppingAt, time.Now(), ev)
		}
		switch action {
		case actStop:
			stop()
		case actStopNotice:
			stop()
			// Nobody may read stderr. A full pipe must not keep the next signal waiting.
			go io.WriteString(stderr, "burst: stopping, sandboxes are being deleted. Press Ctrl-C again to give up\n")
		case actAbort:
			close(abort)
		}
	}
}
