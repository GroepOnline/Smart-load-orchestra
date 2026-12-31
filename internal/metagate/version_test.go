package metagate

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

func writeScript(t *testing.T, name, body string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(bin, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
		t.Fatal(err)
	}
	return bin
}

func TestShouldSkipVersionCheck(t *testing.T) {
	for _, args := range [][]string{
		nil,
		{},
		{"version"},
		{"--version"},
		{"-v"},
		{"help"},
		{"-h"},
		{"--help"},
	} {
		if !ShouldSkipVersionCheck(args) {
			t.Errorf("ShouldSkipVersionCheck(%v) = false; want true", args)
		}
	}
	for _, args := range [][]string{
		{"status"},
		{"workflow-check"},
		{"scope-check", "--base", "main"},
	} {
		if ShouldSkipVersionCheck(args) {
			t.Errorf("ShouldSkipVersionCheck(%v) = true; want false", args)
		}
	}
}

func TestParseAndCompareSemver(t *testing.T) {
	valid := []struct {
		raw  string
		want semver
	}{
		{"v0.7.10", semver{core: [3]int{0, 7, 10}}},
		{"0.7.12+build.1", semver{core: [3]int{0, 7, 12}}},
		{"v1.2.3-rc.1", semver{core: [3]int{1, 2, 3}, pre: "rc.1"}},
		{"v1.2.3-alpha.1+meta", semver{core: [3]int{1, 2, 3}, pre: "alpha.1"}},
	}
	for _, tc := range valid {
		got, err := parseSemver(tc.raw)
		if err != nil {
			t.Fatalf("parseSemver(%q) error = %v", tc.raw, err)
		}
		if got != tc.want {
			t.Errorf("parseSemver(%q) = %+v; want %+v", tc.raw, got, tc.want)
		}
	}

	for _, bad := range []string{"", "v0.7", "v0.7.10.1", "v0..10", "v0.-1.10", "v0.7.x", "v0.7.10-", "v0.7.10+"} {
		if _, err := parseSemver(bad); err == nil {
			t.Errorf("parseSemver(%q) succeeded; want error", bad)
		}
	}

	comparisons := []struct {
		a, b string
		want int
	}{
		{"v0.7.10", "v0.7.10", 0},
		{"v0.7.9", "v0.7.10", -1},
		{"v0.7.12", "v0.7.10", 1},
		{"v0.8.0", "v0.7.99", 1},
		{"v1.0.0", "v0.99.99", 1},
		{"v0.7.10-rc.1", "v0.7.10", -1},
		{"v0.7.10", "v0.7.10-rc.1", 1},
		{"v0.7.10-alpha", "v0.7.10-beta", -1},
		{"v0.7.10-rc.1", "v0.7.10-rc.1", 0},
		{"v0.7.11-rc.1", "v0.7.10", 1},
	}
	for _, tc := range comparisons {
		va, err := parseSemver(tc.a)
		if err != nil {
			t.Fatal(err)
		}
		vb, err := parseSemver(tc.b)
		if err != nil {
			t.Fatal(err)
		}
		if got := compareSemver(va, vb); got != tc.want {
			t.Errorf("compareSemver(%q, %q) = %d; want %d", tc.a, tc.b, got, tc.want)
		}
	}
}

func TestVerifyMinVersionErrors(t *testing.T) {
	ctx := context.Background()
	const envBin = "TEST_META_BIN"
	const envMin = "TEST_META_MIN"

	t.Run("invalid min version env", func(t *testing.T) {
		t.Setenv(envMin, "not-a-semver")
		err := VerifyMinVersion(ctx, "/bin/true", envBin, envMin, "v0.7.10")
		if err == nil || !strings.Contains(err.Error(), "invalid TEST_META_MIN") {
			t.Fatalf("got %v; want invalid min version error", err)
		}
	})

	t.Run("missing binary", func(t *testing.T) {
		t.Setenv(envMin, "")
		err := VerifyMinVersion(ctx, filepath.Join(t.TempDir(), "nope"), envBin, envMin, "v0.7.10")
		if !errors.Is(err, os.ErrNotExist) || !strings.Contains(err.Error(), envBin) {
			t.Fatalf("got %v; want wrapped os.ErrNotExist", err)
		}
	})

	t.Run("nonzero version probe exit", func(t *testing.T) {
		t.Setenv(envMin, "")
		bin := writeScript(t, "meta-gate", "echo broken >&2; exit 2\n")
		err := VerifyMinVersion(ctx, bin, envBin, envMin, "v0.7.10")
		if err == nil || !strings.Contains(err.Error(), "check meta-gate version") || !strings.Contains(err.Error(), "broken") {
			t.Fatalf("got %v; want check version error with output", err)
		}
	})
}

func TestResolveBinaryAndRun(t *testing.T) {
	ctx := context.Background()
	const envBin = "TEST_META_BIN"
	const envMin = "TEST_META_MIN"
	t.Setenv(envMin, "")

	t.Run("resolves from PATH", func(t *testing.T) {
		bin := writeScript(t, "meta-gate", "if [ \"$1\" = \"--version\" ]; then echo 'meta-gate v0.7.12'; exit 0; fi\necho ok\n")
		t.Setenv(envBin, "")
		t.Setenv("PATH", filepath.Dir(bin))
		got, err := ResolveBinary(envBin)
		if err != nil || got != bin {
			t.Fatalf("ResolveBinary = (%q, %v); want (%q, nil)", got, err, bin)
		}
		var out bytes.Buffer
		if err := Run(ctx, []string{"status"}, envBin, envMin, "v0.7.10", strings.NewReader(""), &out, &out); err != nil {
			t.Fatalf("Run = %v", err)
		}
		if strings.TrimSpace(out.String()) != "ok" {
			t.Fatalf("stdout = %q; want ok", out.String())
		}
	})

	t.Run("missing on PATH", func(t *testing.T) {
		t.Setenv(envBin, "")
		t.Setenv("PATH", t.TempDir())
		_, err := ResolveBinary(envBin)
		if err == nil || !strings.Contains(err.Error(), "meta-gate not found on PATH") {
			t.Fatalf("got %v; want not found error", err)
		}
	})

	t.Run("exit error and signal exit code", func(t *testing.T) {
		bin := writeScript(t, "meta-gate", "if [ \"$1\" = \"--version\" ]; then echo 'meta-gate v0.7.12'; exit 0; fi\nexit 5\n")
		t.Setenv(envBin, bin)
		err := Run(ctx, []string{"status"}, envBin, envMin, "v0.7.10", nil, nil, nil)
		var exitErr *ExitError
		if !errors.As(err, &exitErr) || exitErr.Code != 5 || !exitErr.Silent || exitErr.Error() != "meta-gate exited with status 5" {
			t.Fatalf("got %v; want ExitError(5)", err)
		}

		sigBin := writeScript(t, "meta-gate", "if [ \"$1\" = \"--version\" ]; then echo 'meta-gate v0.7.12'; exit 0; fi\nkill -KILL $$\n")
		t.Setenv(envBin, sigBin)
		err = Run(ctx, []string{"status"}, envBin, envMin, "v0.7.10", nil, nil, nil)
		exitErr = nil
		if !errors.As(err, &exitErr) || exitErr.Code != 128+int(syscall.SIGKILL) || exitErr.Silent {
			t.Fatalf("got %v; want signal ExitError", err)
		}
		if code := SignalExitCode(nil); code != 1 {
			t.Fatalf("SignalExitCode(nil) = %d; want 1", code)
		}
		if code := SignalExitCode(&exec.ExitError{}); code != 1 {
			t.Fatalf("SignalExitCode(empty) = %d; want 1", code)
		}
	})

	t.Run("missing binary on introspection command", func(t *testing.T) {
		t.Setenv(envBin, filepath.Join(t.TempDir(), "missing"))
		err := Run(ctx, []string{"--version"}, envBin, envMin, "v0.7.10", nil, nil, nil)
		if !errors.Is(err, os.ErrNotExist) || !strings.Contains(err.Error(), "install GroepOnline/chefgroep-meta-harness") {
			t.Fatalf("got %v; want wrapped os.ErrNotExist", err)
		}
	})
}
