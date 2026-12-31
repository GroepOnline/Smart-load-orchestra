// Package metagate resolves, verifies, and invokes the shared ChefGroep
// meta-gate binary with fail-closed minimum version enforcement.
package metagate

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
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
	if raw := os.Getenv(envBin); raw != "" {
		if strings.ContainsAny(raw, "\x00\r\n") {
			return "", fmt.Errorf("invalid %s=%q: contains control characters", envBin, raw)
		}
		cleaned := filepath.Clean(raw)
		found, err := exec.LookPath(cleaned)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) || errors.Is(err, exec.ErrNotFound) {
				return "", fmt.Errorf("run meta-gate (%s=%q): %w (install GroepOnline/chefgroep-meta-harness or set %s)", envBin, cleaned, err, envBin)
			}
			return "", fmt.Errorf("resolve meta-gate (%s=%q): %w (install GroepOnline/chefgroep-meta-harness or set %s)", envBin, cleaned, err, envBin)
		}
		return found, nil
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
	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, binary, "--version") //nolint:gosec // CLI probes operator-configured meta-gate binary without a shell
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("run meta-gate (%s=%q): %w (install GroepOnline/chefgroep-meta-harness or set %s)", envBin, binary, err, envBin)
		}
		diag := strings.TrimSpace(stderr.String())
		if outStr := strings.TrimSpace(stdout.String()); outStr != "" {
			if diag != "" {
				diag = outStr + "\n" + diag
			} else {
				diag = outStr
			}
		}
		return fmt.Errorf("check meta-gate version (%s --version): %w (output: %q; upgrade GroepOnline/chefgroep-meta-harness to >= %s)", binary, err, diag, minRaw)
	}
	versionOut := stdout.String()
	if strings.TrimSpace(versionOut) == "" {
		versionOut = stderr.String()
	}
	gotVer, gotRaw, err := parseVersionOutput(versionOut)
	if err != nil {
		return fmt.Errorf("parse meta-gate version from %q: %w (upgrade GroepOnline/chefgroep-meta-harness to >= %s)", strings.TrimSpace(versionOut), err, minRaw)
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
	var nonEmptyLines [][]string
	for line := range strings.SplitSeq(raw, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		nonEmptyLines = append(nonEmptyLines, fields)
		if strings.EqualFold(fields[0], "meta-gate") {
			for _, token := range fields[1:] {
				if v, err := parseSemver(token); err == nil {
					return v, token, nil
				}
			}
		}
	}
	for _, fields := range nonEmptyLines {
		if len(fields) == 1 {
			if v, err := parseSemver(fields[0]); err == nil {
				return v, fields[0], nil
			}
		}
	}
	if len(nonEmptyLines) == 1 {
		for _, token := range nonEmptyLines[0] {
			if v, err := parseSemver(token); err == nil {
				return v, token, nil
			}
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
		if c := cmp.Compare(a.core[i], b.core[i]); c != 0 {
			return c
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
		return comparePrerelease(a.pre, b.pre)
	}
}

func comparePrerelease(a, b string) int {
	aParts := strings.Split(a, ".")
	bParts := strings.Split(b, ".")
	for i := 0; i < len(aParts) && i < len(bParts); i++ {
		if aParts[i] == bParts[i] {
			continue
		}
		aNum := isDigits(aParts[i])
		bNum := isDigits(bParts[i])
		switch {
		case aNum && bNum:
			if c := compareDigits(aParts[i], bParts[i]); c != 0 {
				return c
			}
		case aNum:
			return -1
		case bNum:
			return 1
		default:
			return strings.Compare(aParts[i], bParts[i])
		}
	}
	return cmp.Compare(len(aParts), len(bParts))
}

func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func compareDigits(a, b string) int {
	a = strings.TrimLeft(a, "0")
	b = strings.TrimLeft(b, "0")
	if c := cmp.Compare(len(a), len(b)); c != 0 {
		return c
	}
	return strings.Compare(a, b)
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
