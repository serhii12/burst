package app

import (
	"bytes"
	"context"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"io"
	"maps"
	"os"
	"os/signal"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"
)

// underSignals runs a command as cmd/burst does. This package can't import a main package,
// so what follows is a copy, and TestSignalsAreTheRealOnes compares it word by word.
func underSignals(command func(ctx context.Context, abort <-chan struct{}) int) int {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	signals := make(chan os.Signal, 16)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM, syscall.SIGPIPE)
	defer signal.Stop(signals)
	abort, done := make(chan struct{}), make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() { watch(signals, done, cancel, abort, os.Stderr) })
	defer wg.Wait()
	defer close(done)
	return command(ctx, abort)
}

func TestSignalsAreTheRealOnes(t *testing.T) {
	declared := func(path string, but ...string) map[string]string {
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, path, nil, parser.ParseComments|parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]string{}
		for _, d := range file.Decls {
			var text bytes.Buffer
			if err := printer.Fprint(&text, fset, d); err != nil {
				t.Fatal(err)
			}
			name := text.String()
			switch d := d.(type) {
			case *ast.FuncDecl:
				name = d.Name.Name
			case *ast.GenDecl:
				if d.Tok == token.IMPORT {
					continue
				}
			}
			if !slices.Contains(but, name) {
				out[name] = text.String()
			}
		}
		return out
	}
	want, got := declared("../../cmd/burst/main.go", "main", "run"), declared("signals_test.go", "underSignals", "TestSignalsAreTheRealOnes")
	if len(want) < 6 || !maps.Equal(want, got) {
		t.Errorf("copy the signal code of cmd/burst/main.go to signals_test.go again\nmain has %d declarations, the copy %d", len(want), len(got))
	}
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
