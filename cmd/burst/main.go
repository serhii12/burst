// Command burst runs jobs in throwaway cloud sandboxes.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/serhii12/burst/internal/app"
)

func main() { os.Exit(run()) }

// run turns the first signal into a clean stop and the second into an abort of
// the cleanup too.
func run() int {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	abort := make(chan struct{})
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-signals
		cancel()
		os.Stderr.WriteString("burst: stopping, sandboxes are being deleted. Press Ctrl-C again to give up\n")
		<-signals
		close(abort)
	}()
	return app.Main(ctx, app.Env{Args: os.Args[1:], Stdin: os.Stdin, Stdout: os.Stdout, Stderr: os.Stderr, Abort: abort})
}
