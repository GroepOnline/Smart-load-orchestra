package runnerapp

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
// If a second signal is already buffered before signal.Stop completes, it is
// re-raised once the default OS disposition has been restored.
func oneShotSignalContext(parent context.Context) (context.Context, func()) {
	return oneShotSignalContextWith(parent, signal.Notify, signal.Stop, reRaiseSignal)
}

func oneShotSignalContextWith(
	parent context.Context,
	notify func(c chan<- os.Signal, sig ...os.Signal),
	stopNotify func(c chan<- os.Signal),
	reRaise func(os.Signal),
) (context.Context, func()) {
	ctx, cancel := context.WithCancel(parent)
	sigCh := make(chan os.Signal, 2)
	notify(sigCh, os.Interrupt, syscall.SIGTERM)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer stopNotify(sigCh)
		select {
		case <-parent.Done():
			cancel()
		case <-ctx.Done():
		case <-sigCh:
			stopNotify(sigCh)
			select {
			case second := <-sigCh:
				reRaise(second)
			default:
			}
			cancel()
		}
	}()
	return ctx, func() {
		stopNotify(sigCh)
		cancel()
		<-done
	}
}

func reRaiseSignal(sig os.Signal) {
	if s, ok := sig.(syscall.Signal); ok {
		_ = syscall.Kill(os.Getpid(), s)
	}
}
