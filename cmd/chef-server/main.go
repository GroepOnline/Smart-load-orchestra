// Command chef-server serves the control, node, and telemetry planes for the
// Smart Workload Orchestrator.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/GroepOnline/Smart-load-orchestra/internal/serverapp"
)

// version is stamped at release time via -ldflags "-X main.version=<v>".
var (
	version  = "dev"
	exitFunc = os.Exit
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := serverapp.Run(ctx, version, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		exitFunc(1)
	}
}
