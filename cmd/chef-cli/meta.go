package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"syscall"

	"github.com/GroepOnline/Smart-load-orchestra/internal/metagate"
)

const (
	envMetaGateBin            = "CHEF_META_GATE_BIN"
	envMetaGateMinVersion     = "CHEF_META_GATE_MIN_VERSION"
	defaultMinMetaGateVersion = "v0.7.10"
)

// metaCmd forwards to the shared ChefGroep meta-harness (meta-gate / harness).
// The implementation lives in GroepOnline/chefgroep-meta-harness; chef-cli only
// provides the unified entry point so operators do not need a second PATH lookup.
func metaCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	binary := os.Getenv(envMetaGateBin)
	if binary == "" {
		found, err := exec.LookPath("meta-gate")
		if err != nil {
			if errors.Is(err, exec.ErrNotFound) {
				return fmt.Errorf("meta-gate not found on PATH (install GroepOnline/chefgroep-meta-harness or set %s)", envMetaGateBin)
			}
			return fmt.Errorf("resolve meta-gate on PATH: %w (install GroepOnline/chefgroep-meta-harness or set %s)", err, envMetaGateBin)
		}
		binary = found
	}
	if !metagate.ShouldSkipVersionCheck(args) {
		if err := metagate.VerifyMinVersion(ctx, binary, envMetaGateBin, envMetaGateMinVersion, defaultMinMetaGateVersion); err != nil {
			return err
		}
	}
	cmd := exec.CommandContext(ctx, binary, args...) //nolint:gosec // CLI launches operator-requested subprocess
	cmd.Stdin, cmd.Stdout, cmd.Stderr = stdin, stdout, stderr
	if err := cmd.Run(); err != nil {
		if exit, ok := errors.AsType[*exec.ExitError](err); ok {
			if code := exit.ExitCode(); code >= 0 {
				return &exitCodeError{
					code:   code,
					msg:    fmt.Sprintf("meta-gate exited with status %d", code),
					silent: true,
				}
			}
			return &exitCodeError{
				code:   signalExitCode(exit),
				msg:    fmt.Sprintf("meta-gate terminated: %s", exit.ProcessState),
				silent: false,
			}
		}
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("run meta-gate (%s=%q): %w (install GroepOnline/chefgroep-meta-harness or set %s)", envMetaGateBin, binary, err, envMetaGateBin)
		}
		return fmt.Errorf("run meta-gate: %w", err)
	}
	return nil
}

func signalExitCode(exit *exec.ExitError) int {
	if exit == nil || exit.ProcessState == nil {
		return 1
	}
	if status, ok := exit.Sys().(syscall.WaitStatus); ok && status.Signaled() {
		if sig := int(status.Signal()); sig > 0 {
			return 128 + sig
		}
	}
	return 1
}
