package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestSignals(t *testing.T) {
	type sent struct {
		after time.Duration // since the first signal
		ev    signalEvent
		want  signalAction
	}
	const ms = time.Millisecond
	for name, tt := range map[string]struct {
		signals []sent
		end     signalState
	}{
		"one interrupt":                 {[]sent{{0, evInterrupt, actStopNotice}}, sigStopping},
		"one broken pipe":               {[]sent{{0, evPipe, actStop}}, sigStopping},
		"a pipe breaks at each write":   {[]sent{{0, evPipe, actStop}, {ms, evPipe, actNone}, {5000 * ms, evPipe, actNone}}, sigStopping},
		"one key press, sent twice":     {[]sent{{0, evInterrupt, actStopNotice}, {10 * ms, evInterrupt, actNone}}, sigStopping},
		"just too early":                {[]sent{{0, evInterrupt, actStopNotice}, {999 * ms, evInterrupt, actNone}}, sigStopping},
		"on time":                       {[]sent{{0, evInterrupt, actStopNotice}, {1000 * ms, evInterrupt, actAbort}}, sigAborting},
		"pressed again":                 {[]sent{{0, evInterrupt, actStopNotice}, {1100 * ms, evInterrupt, actAbort}}, sigAborting},
		"the early one moves nothing":   {[]sent{{0, evInterrupt, actStopNotice}, {900 * ms, evInterrupt, actNone}, {1100 * ms, evInterrupt, actAbort}}, sigAborting},
		"a pipe, then a doubled one":    {[]sent{{0, evPipe, actStop}, {10 * ms, evInterrupt, actNone}}, sigStopping},
		"a pipe, then a person":         {[]sent{{0, evPipe, actStop}, {2000 * ms, evInterrupt, actAbort}}, sigAborting},
		"a person, then a pipe":         {[]sent{{0, evInterrupt, actStopNotice}, {2000 * ms, evPipe, actNone}, {9000 * ms, evPipe, actNone}}, sigStopping},
		"nothing comes after the abort": {[]sent{{0, evInterrupt, actStopNotice}, {1100 * ms, evInterrupt, actAbort}, {3000 * ms, evInterrupt, actNone}, {3000 * ms, evPipe, actNone}}, sigAborting},
	} {
		state, start, at := sigRunning, time.Now(), time.Time{}
		for i, s := range tt.signals {
			var got signalAction
			if state, at, got = stepSignal(state, at, start.Add(s.after), s.ev); got != s.want {
				t.Errorf("%s: signal %d gave action %d, want %d", name, i+1, got, s.want)
			}
		}
		if state != tt.end {
			t.Errorf("%s: ended in state %d, want %d", name, state, tt.end)
		}
	}
}

// TestAFullStderrBlocksNoSignal: a program that starts burst may never read its stderr. Its
// second interrupt must still give up, and burst must still end.
func TestAFullStderrBlocksNoSignal(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	w.SetWriteDeadline(time.Now().Add(100 * time.Millisecond))
	n, err := w.Write(make([]byte, 1<<20))
	if !errors.Is(err, os.ErrDeadlineExceeded) || n < 1<<16 {
		t.Fatalf("the pipe took %d bytes: %v", n, err)
	}
	w.SetWriteDeadline(time.Time{})

	signals, done, abort, ended := make(chan os.Signal), make(chan struct{}), make(chan struct{}), make(chan struct{})
	stopped := make(chan struct{})
	go func() {
		watch(signals, done, func() { close(stopped) }, abort, w)
		close(ended)
	}()
	soon := func(what string, c <-chan struct{}) {
		t.Helper()
		select {
		case <-c:
		case <-time.After(5 * time.Second):
			t.Fatalf("%s hangs behind a full stderr", what)
		}
	}
	signals <- os.Interrupt
	soon("the stop", stopped)
	time.Sleep(doubled + 50*time.Millisecond) // the watcher reads the real clock
	select {
	case signals <- os.Interrupt:
	case <-time.After(5 * time.Second):
		t.Fatal("nobody takes the second interrupt")
	}
	soon("the abort", abort)
	close(done)
	soon("the end", ended)
}

// TestAClosedPipeDoesNotKill starts the real command behind a reader that is gone, as in
// "burst run | head -1". A kill would skip the cleanup and leave a paid sandbox behind.
func TestAClosedPipeDoesNotKill(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "burst")
	if out, err := exec.CommandContext(t.Context(), "go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	home := t.TempDir()
	for _, args := range [][]string{{"help"}, {"version"}, {"print", "config-example"}} {
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		r.Close()
		cmd := exec.CommandContext(t.Context(), bin, args...)
		cmd.Env, cmd.Stdout = []string{"HOME=" + home}, w
		err = cmd.Run()
		w.Close()
		if _, exited := errors.AsType[*exec.ExitError](err); err != nil && !exited {
			t.Fatal(err)
		}
		ws, ok := cmd.ProcessState.Sys().(syscall.WaitStatus)
		if !ok || ws.Signaled() {
			t.Errorf("burst %v ended by %v", args, cmd.ProcessState)
		}
	}
}
