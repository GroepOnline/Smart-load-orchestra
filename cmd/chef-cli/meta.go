package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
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
	if !skipMetaGateVersionCheck(args) {
		if err := verifyMetaGateVersion(ctx, binary); err != nil {
			return err
		}
	}
	cmd := exec.CommandContext(ctx, binary, args...)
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

func skipMetaGateVersionCheck(args []string) bool {
	if len(args) == 0 {
		return true
	}
	switch args[0] {
	case "version", "--version", "-v", "help", "-h", "--help":
		return true
	default:
		return false
	}
}

func verifyMetaGateVersion(ctx context.Context, binary string) error {
	minRaw := strings.TrimSpace(os.Getenv(envMetaGateMinVersion))
	if minRaw == "" {
		minRaw = defaultMinMetaGateVersion
	}
	minVer, err := parseSemver(minRaw)
	if err != nil {
		return fmt.Errorf("invalid %s=%q: %w", envMetaGateMinVersion, minRaw, err)
	}
	out, err := exec.CommandContext(ctx, binary, "--version").CombinedOutput()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("run meta-gate (%s=%q): %w (install GroepOnline/chefgroep-meta-harness or set %s)", envMetaGateBin, binary, err, envMetaGateBin)
		}
		return fmt.Errorf("check meta-gate version (%s --version): %w (output: %q; upgrade GroepOnline/chefgroep-meta-harness to >= %s)", binary, err, strings.TrimSpace(string(out)), minRaw)
	}
	gotVer, gotRaw, err := parseMetaGateVersionOutput(string(out))
	if err != nil {
		return fmt.Errorf("parse meta-gate version from %q: %w (upgrade GroepOnline/chefgroep-meta-harness to >= %s)", strings.TrimSpace(string(out)), err, minRaw)
	}
	if compareSemver(gotVer, minVer) < 0 {
		return fmt.Errorf("meta-gate %s is below minimum required %s (upgrade GroepOnline/chefgroep-meta-harness on this runner/host or set %s)", gotRaw, minRaw, envMetaGateBin)
	}
	return nil
}

func parseMetaGateVersionOutput(raw string) ([3]int, string, error) {
	for token := range strings.FieldsSeq(raw) {
		v, err := parseSemver(token)
		if err == nil {
			return v, token, nil
		}
	}
	return [3]int{}, "", errors.New("no semantic version found")
}

func parseSemver(raw string) ([3]int, error) {
	s := strings.TrimSpace(raw)
	s = strings.TrimPrefix(s, "v")
	if idx := strings.IndexAny(s, "-+"); idx >= 0 {
		s = s[:idx]
	}
	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return [3]int{}, fmt.Errorf("expected major.minor.patch, got %q", raw)
	}
	var out [3]int
	for i, p := range parts {
		if p == "" {
			return [3]int{}, fmt.Errorf("empty version component in %q", raw)
		}
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 {
			return [3]int{}, fmt.Errorf("invalid version component %q in %q", p, raw)
		}
		out[i] = n
	}
	return out, nil
}

func compareSemver(a, b [3]int) int {
	for i := range a {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}
	return 0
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
