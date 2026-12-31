package metagate

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestSignalExitCodeFallback(t *testing.T) {
	if got := SignalExitCode(nil); got != 1 {
		t.Fatalf("SignalExitCode(nil) = %d; want 1", got)
	}
	if got := SignalExitCode(&exec.ExitError{}); got != 1 {
		t.Fatalf("SignalExitCode(empty ExitError) = %d; want 1", got)
	}
}

func TestVerifyMinVersion(t *testing.T) {
	for _, tc := range []struct {
		name, floor, output, wantErr string
	}{
		{"build metadata", "", "meta-gate v0.7.10+ci.42", ""},
		{"bare version", "", "0.7.10", ""},
		{"release candidate", "", "meta-gate v0.7.10-rc.1", "below minimum"},
		{"numeric prerelease", "v0.7.10-rc.10", "meta-gate v0.7.10-rc.2", "below minimum"},
		{"empty suffix", "", "meta-gate v0.7.10-", "parse meta-gate version"},
		{"invalid metadata", "", "meta-gate v0.7.10+", "parse meta-gate version"},
		{"unrelated version", "", "2026.12.31 meta-gate v0.7.9", "parse meta-gate version"},
		{"invalid minimum", "v0.7", "meta-gate v0.7.12", "invalid " + EnvMinVersion},
		{"unknown build", "", "meta-gate dev", "parse meta-gate version"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(EnvMinVersion, tc.floor)
			t.Setenv("TEST_META_VERSION", tc.output)
			bin := filepath.Join(t.TempDir(), "meta-gate")
			if err := os.WriteFile(bin, []byte("#!/bin/sh\necho \"$TEST_META_VERSION\"\n"), 0o700); err != nil {
				t.Fatal(err)
			}
			err := VerifyMinVersion(t.Context(), bin)
			if tc.wantErr == "" && err != nil {
				t.Fatal(err)
			}
			if tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("got %v, want error containing %q", err, tc.wantErr)
			}
		})
	}
}

func TestResolveBinaryAndVersionProbe(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PATH", dir)
	t.Setenv(EnvBin, "")
	t.Setenv(EnvMinVersion, "")
	if _, err := ResolveBinary(); err == nil || !strings.Contains(err.Error(), "not found on PATH") {
		t.Fatalf("missing meta-gate: %v", err)
	}
	bin := filepath.Join(dir, "meta-gate")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\necho 'meta-gate v0.7.12'\nexit 1\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	found, err := ResolveBinary()
	if err != nil || found != bin {
		t.Fatalf("resolved %q, %v; want %q", found, err, bin)
	}
	if err := VerifyMinVersion(t.Context(), found); err == nil || !strings.Contains(err.Error(), "check meta-gate version") {
		t.Fatalf("failed probe with valid output: %v", err)
	}
	t.Setenv(EnvBin, "missing-override")
	found, err = ResolveBinary()
	if err != nil || found != "missing-override" {
		t.Fatalf("unexpected override %q, %v", found, err)
	}
	if err := VerifyMinVersion(t.Context(), found); !errors.Is(err, exec.ErrNotFound) {
		t.Fatalf("missing override: %v", err)
	}
}

func TestShouldSkipVersionCheck(t *testing.T) {
	for _, args := range [][]string{nil, {"help"}, {"-h"}, {"--help"}, {"version"}, {"-v"}, {"--version"}} {
		if !ShouldSkipVersionCheck(args) {
			t.Errorf("introspection blocked: %q", args)
		}
	}
	if ShouldSkipVersionCheck([]string{"workflow-check", "--help"}) {
		t.Error("trailing flag bypassed the check")
	}
}
