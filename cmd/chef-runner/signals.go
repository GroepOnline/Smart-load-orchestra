package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
)

// oneShotSignalContext returns a context cancelled on the first SIGINT or
// SIGTERM and immediately unregisters the signal handler before cancelling
// the context so a subsequent Ctrl-C or SIGTERM terminates the process with
// the default OS signal disposition instead of being swallowed during shutdown.
func oneShotSignalContext(parent context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancel(parent)
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer signal.Stop(sigCh)
		select {
		case <-parent.Done():
			cancel()
		case <-ctx.Done():
		case <-sigCh:
			signal.Stop(sigCh)
			cancel()
		}
	}()
	return ctx, func() {
		signal.Stop(sigCh)
		cancel()
		<-done
	}
}
