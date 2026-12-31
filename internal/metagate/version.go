// Package metagate enforces minimum meta-gate binary version compatibility.
package metagate

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
)

const (
	// EnvBin overrides the path to the meta-gate executable.
	EnvBin = "CHEF_META_GATE_BIN"
	// EnvMinVersion overrides the minimum required meta-gate semantic version.
	EnvMinVersion = "CHEF_META_GATE_MIN_VERSION"
	// DefaultMinVersion is the default minimum required meta-gate version.
	DefaultMinVersion = "v0.7.10"
)

type semver struct {
	major      int
	minor      int
	patch      int
	prerelease string
}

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
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("run meta-gate (%s=%q): %w (install GroepOnline/chefgroep-meta-harness or set %s)", EnvBin, binary, err, EnvBin)
		}
		return fmt.Errorf("check meta-gate version (%s --version): %w (output: %q; upgrade GroepOnline/chefgroep-meta-harness to >= %s)", binary, err, strings.TrimSpace(string(out)), minRaw)
	}
	gotVer, gotRaw, err := parseVersionOutput(string(out))
	if err != nil {
		return fmt.Errorf("parse meta-gate version from %q: %w (upgrade GroepOnline/chefgroep-meta-harness to >= %s)", strings.TrimSpace(string(out)), err, minRaw)
	}
	if compareSemver(gotVer, minVer) < 0 {
		return fmt.Errorf("meta-gate %s is below minimum required %s (upgrade GroepOnline/chefgroep-meta-harness on this runner/host or set %s)", gotRaw, minRaw, EnvBin)
	}
	return nil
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
		s = s[:idx]
	}
	var pre string
	if idx := strings.IndexByte(s, '-'); idx >= 0 {
		pre = s[idx+1:]
		s = s[:idx]
	}
	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return semver{}, fmt.Errorf("expected major.minor.patch, got %q", raw)
	}
	var nums [3]int
	for i, p := range parts {
		if p == "" {
			return semver{}, fmt.Errorf("empty version component in %q", raw)
		}
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 {
			return semver{}, fmt.Errorf("invalid version component %q in %q", p, raw)
		}
		nums[i] = n
	}
	return semver{major: nums[0], minor: nums[1], patch: nums[2], prerelease: pre}, nil
}

func compareSemver(a, b semver) int {
	if a.major != b.major {
		if a.major < b.major {
			return -1
		}
		return 1
	}
	if a.minor != b.minor {
		if a.minor < b.minor {
			return -1
		}
		return 1
	}
	if a.patch != b.patch {
		if a.patch < b.patch {
			return -1
		}
		return 1
	}
	if a.prerelease == b.prerelease {
		return 0
	}
	if a.prerelease == "" {
		return 1
	}
	if b.prerelease == "" {
		return -1
	}
	return strings.Compare(a.prerelease, b.prerelease)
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
