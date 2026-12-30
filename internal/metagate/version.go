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
)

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

func parseVersionOutput(raw string) ([3]int, string, error) {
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
