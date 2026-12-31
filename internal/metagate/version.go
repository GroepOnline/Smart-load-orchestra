// Package metagate resolves, verifies, and invokes the shared ChefGroep
// meta-gate binary with fail-closed minimum version enforcement.
package metagate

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

// ExitError reports a non-zero exit status or signal termination from meta-gate.
type ExitError struct {
	Code   int
	Msg    string
	Silent bool
}

func (e *ExitError) Error() string {
	return e.Msg
}

// ResolveBinary resolves the meta-gate binary from envBin or PATH.
func ResolveBinary(envBin string) (string, error) {
	if binary := os.Getenv(envBin); binary != "" {
		return binary, nil
	}
	found, err := exec.LookPath("meta-gate")
	if err != nil {
		if errors.Is(err, exec.ErrNotFound) {
			return "", fmt.Errorf("meta-gate not found on PATH (install GroepOnline/chefgroep-meta-harness or set %s)", envBin)
		}
		return "", fmt.Errorf("resolve meta-gate on PATH: %w (install GroepOnline/chefgroep-meta-harness or set %s)", err, envBin)
	}
	return found, nil
}

// Run resolves meta-gate, enforces the minimum version floor for non-introspection
// commands, and executes the subprocess forwarding stdio.
func Run(ctx context.Context, args []string, envBin, envMinVersion, defaultMinVersion string, stdin io.Reader, stdout, stderr io.Writer) error {
	binary, err := ResolveBinary(envBin)
	if err != nil {
		return err
	}
	if !ShouldSkipVersionCheck(args) {
		if err := VerifyMinVersion(ctx, binary, envBin, envMinVersion, defaultMinVersion); err != nil {
			return err
		}
	}
	cmd := exec.CommandContext(ctx, binary, args...) //nolint:gosec // CLI launches operator-requested subprocess
	cmd.Stdin, cmd.Stdout, cmd.Stderr = stdin, stdout, stderr
	if err := cmd.Run(); err != nil {
		if exit, ok := errors.AsType[*exec.ExitError](err); ok {
			if code := exit.ExitCode(); code >= 0 {
				return &ExitError{
					Code:   code,
					Msg:    fmt.Sprintf("meta-gate exited with status %d", code),
					Silent: true,
				}
			}
			return &ExitError{
				Code:   SignalExitCode(exit),
				Msg:    fmt.Sprintf("meta-gate terminated: %s", exit.ProcessState),
				Silent: false,
			}
		}
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("run meta-gate (%s=%q): %w (install GroepOnline/chefgroep-meta-harness or set %s)", envBin, binary, err, envBin)
		}
		return fmt.Errorf("run meta-gate: %w", err)
	}
	return nil
}

// ShouldSkipVersionCheck reports whether the given meta-gate subcommand args
// are pure introspection commands that should bypass the minimum version gate.
func ShouldSkipVersionCheck(args []string) bool {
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

// VerifyMinVersion ensures binary reports a semantic version >= the configured
// minimum version floor.
func VerifyMinVersion(ctx context.Context, binary, envBin, envMinVersion, defaultMinVersion string) error {
	minRaw := strings.TrimSpace(os.Getenv(envMinVersion))
	if minRaw == "" {
		minRaw = defaultMinVersion
	}
	minVer, err := parseSemver(minRaw)
	if err != nil {
		return fmt.Errorf("invalid %s=%q: %w", envMinVersion, minRaw, err)
	}
	out, err := exec.CommandContext(ctx, binary, "--version").CombinedOutput()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("run meta-gate (%s=%q): %w (install GroepOnline/chefgroep-meta-harness or set %s)", envBin, binary, err, envBin)
		}
		return fmt.Errorf("check meta-gate version (%s --version): %w (output: %q; upgrade GroepOnline/chefgroep-meta-harness to >= %s)", binary, err, strings.TrimSpace(string(out)), minRaw)
	}
	gotVer, gotRaw, err := parseVersionOutput(string(out))
	if err != nil {
		return fmt.Errorf("parse meta-gate version from %q: %w (upgrade GroepOnline/chefgroep-meta-harness to >= %s)", strings.TrimSpace(string(out)), err, minRaw)
	}
	if compareSemver(gotVer, minVer) < 0 {
		return fmt.Errorf("meta-gate %s is below minimum required %s (upgrade GroepOnline/chefgroep-meta-harness on this runner/host or set %s)", gotRaw, minRaw, envBin)
	}
	return nil
}

type semver struct {
	core [3]int
	pre  string
}

func parseVersionOutput(raw string) (semver, string, error) {
	for token := range strings.FieldsSeq(raw) {
		v, err := parseSemver(token)
		if err == nil {
			return v, token, nil
		}
	}
	return semver{}, "", errors.New("no semantic version found")
}

func parseSemver(raw string) (semver, error) {
	s := strings.TrimSpace(raw)
	s = strings.TrimPrefix(s, "v")
	if idx := strings.IndexByte(s, '+'); idx >= 0 {
		if idx == len(s)-1 {
			return semver{}, fmt.Errorf("empty build metadata in %q", raw)
		}
		s = s[:idx]
	}
	var pre string
	if idx := strings.IndexByte(s, '-'); idx >= 0 {
		pre = s[idx+1:]
		if pre == "" {
			return semver{}, fmt.Errorf("empty prerelease identifier in %q", raw)
		}
		s = s[:idx]
	}
	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return semver{}, fmt.Errorf("expected major.minor.patch, got %q", raw)
	}
	var core [3]int
	for i, p := range parts {
		if p == "" {
			return semver{}, fmt.Errorf("empty version component in %q", raw)
		}
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 {
			return semver{}, fmt.Errorf("invalid version component %q in %q", p, raw)
		}
		core[i] = n
	}
	return semver{core: core, pre: pre}, nil
}

func compareSemver(a, b semver) int {
	for i := range a.core {
		if a.core[i] < b.core[i] {
			return -1
		}
		if a.core[i] > b.core[i] {
			return 1
		}
	}
	switch {
	case a.pre == b.pre:
		return 0
	case a.pre == "":
		return 1
	case b.pre == "":
		return -1
	default:
		return strings.Compare(a.pre, b.pre)
	}
}

// SignalExitCode maps a signal-terminated exec.ExitError to its POSIX 128+sig
// exit code, falling back to 1 when signal details are unavailable.
func SignalExitCode(exit *exec.ExitError) int {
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
