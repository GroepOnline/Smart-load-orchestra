package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
)

const envMetaGateBin = "CHEF_META_GATE_BIN"

// metaCmd forwards to the shared ChefGroep meta-harness (meta-gate / harness).
// The implementation lives in GroepOnline/chefgroep-meta-harness; chef-cli only
// provides the unified entry point so operators do not need a second PATH lookup.
func metaCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	binary := os.Getenv(envMetaGateBin)
	if binary == "" {
		found, err := exec.LookPath("meta-gate")
		if err != nil {
			return fmt.Errorf("meta-gate not found on PATH (install GroepOnline/chefgroep-meta-harness or set %s)", envMetaGateBin)
		}
		binary = found
	}
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = stdin, stdout, stderr
	if err := cmd.Run(); err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return fmt.Errorf("meta-gate exited with status %d", exit.ExitCode())
		}
		return fmt.Errorf("run meta-gate: %w", err)
	}
	return nil
}
