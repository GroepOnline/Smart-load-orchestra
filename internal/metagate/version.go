// Package metagate enforces minimum meta-gate binary version compatibility.
package metagate

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"syscall"

	"golang.org/x/mod/semver"
)

const (
	// EnvBin overrides the path to the meta-gate executable.
	EnvBin = "CHEF_META_GATE_BIN"
	// EnvMinVersion overrides the minimum required meta-gate semantic version.
	EnvMinVersion = "CHEF_META_GATE_MIN_VERSION"
	// DefaultMinVersion is the default minimum required meta-gate version.
	DefaultMinVersion = "v0.7.10"
)

// ResolveBinary locates the meta-gate executable from EnvBin or PATH.
func ResolveBinary() (string, error) {
	if binary := os.Getenv(EnvBin); binary != "" {
		return binary, nil
	}
	found, err := exec.LookPath("meta-gate")
	if err != nil {
		if errors.Is(err, exec.ErrNotFound) {
			return "", fmt.Errorf("meta-gate not found on PATH (install GroepOnline/chefgroep-meta-harness or set %s)", EnvBin)
		}
		return "", fmt.Errorf("resolve meta-gate on PATH: %w (install GroepOnline/chefgroep-meta-harness or set %s)", err, EnvBin)
	}
	return found, nil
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
func VerifyMinVersion(ctx context.Context, binary string) error {
	minRaw := strings.TrimSpace(os.Getenv(EnvMinVersion))
	if minRaw == "" {
		minRaw = DefaultMinVersion
	}
	minVer, err := parseSemver(minRaw)
	if err != nil {
		return fmt.Errorf("invalid %s=%q: %w", EnvMinVersion, minRaw, err)
	}
	out, err := exec.CommandContext(ctx, binary, "--version").CombinedOutput()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, exec.ErrNotFound) {
			return fmt.Errorf("run meta-gate (%s=%q): %w (install GroepOnline/chefgroep-meta-harness or set %s)", EnvBin, binary, err, EnvBin)
		}
		return fmt.Errorf("check meta-gate version (%s --version): %w (output: %q; upgrade GroepOnline/chefgroep-meta-harness to >= %s)", binary, err, strings.TrimSpace(string(out)), minRaw)
	}
	gotVer, gotRaw, err := parseVersionOutput(string(out))
	if err != nil {
		return fmt.Errorf("parse meta-gate version from %q: %w (upgrade GroepOnline/chefgroep-meta-harness to >= %s)", strings.TrimSpace(string(out)), err, minRaw)
	}
	if semver.Compare(gotVer, minVer) < 0 {
		return fmt.Errorf("meta-gate %s is below minimum required %s (upgrade GroepOnline/chefgroep-meta-harness on this runner/host or set %s)", gotRaw, minRaw, EnvBin)
	}
	return nil
}

func parseVersionOutput(raw string) (string, string, error) {
	// The harness reports "meta-gate <version>". Never accept an unrelated
	// version from a banner or diagnostic as proof of compatibility.
	fields := strings.Fields(raw)
	if len(fields) == 2 && fields[0] == "meta-gate" {
		fields = fields[1:]
	}
	if len(fields) != 1 {
		return "", "", errors.New("expected meta-gate version")
	}
	version, err := parseSemver(fields[0])
	return version, fields[0], err
}

func parseSemver(raw string) (string, error) {
	version := "v" + strings.TrimPrefix(raw, "v")
	// x/mod also accepts shortened versions such as v1 and v1.2.
	core, _, _ := strings.Cut(version, "-")
	core, _, _ = strings.Cut(core, "+")
	if strings.Count(core, ".") != 2 || !semver.IsValid(version) {
		return "", fmt.Errorf("expected major.minor.patch, got %q", raw)
	}
	return version, nil
}

// SignalExitCode returns the POSIX 128+signal exit code for a signal-terminated
// subprocess, or 1 if no signal information is available.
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
