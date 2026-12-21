package harness

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func TestBuildGoBinaryReusesPrebuiltBinaryFromEnv(t *testing.T) {
	binDir := t.TempDir()
	prebuilt := filepath.Join(binDir, "chef-server")
	if err := os.WriteFile(prebuilt, []byte("#!/bin/sh\necho prebuilt\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	t.Setenv(integrationBinDirEnv, binDir)
	// A bogus package path proves go build is never invoked when SLO_INTEGRATION_BIN_DIR is set.
	got := buildGoBinary(t, "chef-server", "./cmd/does-not-exist")
	if got != prebuilt {
		t.Fatalf("expected prebuilt binary path %q, got %q", prebuilt, got)
	}
}

func TestResolveOrBuildGoBinaryFailsFastOnInvalidPrebuiltDir(t *testing.T) {
	t.Run("missing binary", func(t *testing.T) {
		binDir := t.TempDir()
		t.Setenv(integrationBinDirEnv, binDir)

		_, err := resolveOrBuildGoBinary(repoRoot(t), "chef-server", "./cmd/chef-server", t.TempDir, &sync.Map{})
		if err == nil || !strings.Contains(err.Error(), integrationBinDirEnv) {
			t.Fatalf("expected %s missing-binary error, got %v", integrationBinDirEnv, err)
		}
	})

	t.Run("non-executable binary", func(t *testing.T) {
		binDir := t.TempDir()
		path := filepath.Join(binDir, "chef-runner")
		if err := os.WriteFile(path, []byte("not-executable"), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Setenv(integrationBinDirEnv, binDir)

		_, err := resolveOrBuildGoBinary(repoRoot(t), "chef-runner", "./cmd/chef-runner", t.TempDir, &sync.Map{})
		if err == nil || !strings.Contains(err.Error(), "not executable") {
			t.Fatalf("expected non-executable error, got %v", err)
		}
	})

	t.Run("directory instead of regular file", func(t *testing.T) {
		binDir := t.TempDir()
		dirPath := filepath.Join(binDir, "chef-cli")
		if err := os.Mkdir(dirPath, 0o755); err != nil {
			t.Fatal(err)
		}
		t.Setenv(integrationBinDirEnv, binDir)

		_, err := resolveOrBuildGoBinary(repoRoot(t), "chef-cli", "./cmd/chef-cli", t.TempDir, &sync.Map{})
		if err == nil || !strings.Contains(err.Error(), "not a regular file") {
			t.Fatalf("expected not-a-regular-file error, got %v", err)
		}
	})
}

func TestParseIntegrationBuildTimeout(t *testing.T) {
	t.Parallel()

	t.Run("default when empty", func(t *testing.T) {
		t.Parallel()
		got, err := parseIntegrationBuildTimeout("")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != defaultIntegrationBuildTimeout {
			t.Fatalf("expected default %s, got %s", defaultIntegrationBuildTimeout, got)
		}
	})

	t.Run("valid custom duration", func(t *testing.T) {
		t.Parallel()
		got, err := parseIntegrationBuildTimeout(" 3m30s ")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != 3*time.Minute+30*time.Second {
			t.Fatalf("expected 3m30s, got %s", got)
		}
	})

	for _, tc := range []struct {
		name string
		raw  string
		want string
	}{
		{name: "invalid syntax", raw: "forever", want: integrationBuildTimeoutEnv},
		{name: "zero duration", raw: "0s", want: "positive"},
		{name: "negative duration", raw: "-5s", want: "positive"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := parseIntegrationBuildTimeout(tc.raw)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected error containing %q for %q, got %v", tc.want, tc.raw, err)
			}
		})
	}
}

func TestResolveOrBuildGoBinaryRejectsInvalidTimeoutEnv(t *testing.T) {
	t.Setenv(integrationBinDirEnv, "")
	t.Setenv(integrationBuildTimeoutEnv, "-1m")

	_, err := resolveOrBuildGoBinary(repoRoot(t), "chef-server", "./cmd/chef-server", t.TempDir, &sync.Map{})
	if err == nil || !strings.Contains(err.Error(), integrationBuildTimeoutEnv) {
		t.Fatalf("expected %s validation error, got %v", integrationBuildTimeoutEnv, err)
	}
}

func TestEnvWithOverride(t *testing.T) {
	t.Parallel()

	env := envWithOverride([]string{"PATH=/usr/bin", "CGO_ENABLED=1", "HOME=/tmp"}, "CGO_ENABLED", "0")
	count := 0
	for _, entry := range env {
		if strings.HasPrefix(entry, "CGO_ENABLED=") {
			count++
			if entry != "CGO_ENABLED=0" {
				t.Fatalf("expected CGO_ENABLED=0, got %q", entry)
			}
		}
	}
	if count != 1 {
		t.Fatalf("expected exactly 1 CGO_ENABLED entry, got %d (%v)", count, env)
	}
}

func TestRunCommandWithGroupCleanupKillsChildProcessesOnTimeout(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	pidFile := filepath.Join(dir, "child.pid")
	script := "sleep 30 & echo $! > " + pidFile + "; wait"

	_, err := runCommandWithGroupCleanup(200*time.Millisecond, dir, nil, "sh", "-c", script)
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("expected timeout error, got %v", err)
	}

	rawPID, readErr := os.ReadFile(pidFile)
	if readErr != nil {
		t.Fatalf("read child pid file: %v", readErr)
	}
	childPID, convErr := strconv.Atoi(strings.TrimSpace(string(rawPID)))
	if convErr != nil || childPID <= 0 {
		t.Fatalf("invalid child pid %q: %v", string(rawPID), convErr)
	}

	// Poll briefly to allow the kernel to reap the killed background child.
	deadline := time.Now().Add(2 * time.Second)
	for {
		sigErr := syscall.Kill(childPID, 0)
		if errors.Is(sigErr, syscall.ESRCH) {
			return
		}
		if time.Now().After(deadline) {
			_ = syscall.Kill(childPID, syscall.SIGKILL)
			t.Fatalf("orphan child process %d survived process-group timeout cleanup (kill(0)=%v)", childPID, sigErr)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestResolveOrBuildGoBinaryFallbackBuildAndCache(t *testing.T) {
	modDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(modDir, "go.mod"), []byte("module example.com/tinybin\n\ngo 1.24\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(modDir, "main.go"), []byte("package main\nimport \"fmt\"\nfunc main() { fmt.Println(\"ok\") }\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	t.Setenv(integrationBinDirEnv, "")
	t.Setenv(integrationBuildTimeoutEnv, "2m")

	cache := &sync.Map{}
	firstBin, err := resolveOrBuildGoBinary(modDir, "tinybin", ".", t.TempDir, cache)
	if err != nil {
		t.Fatalf("first fallback build failed: %v", err)
	}
	out, err := exec.CommandContext(t.Context(), firstBin).CombinedOutput()
	if err != nil {
		t.Fatalf("run built binary: %v\n%s", err, out)
	}
	if strings.TrimSpace(string(out)) != "ok" {
		t.Fatalf("expected binary output \"ok\", got %q", string(out))
	}

	// Remove source to prove the second call reuses the in-process cache without rebuilding.
	if err := os.Remove(filepath.Join(modDir, "main.go")); err != nil {
		t.Fatal(err)
	}
	secondBin, err := resolveOrBuildGoBinary(modDir, "tinybin", ".", t.TempDir, cache)
	if err != nil {
		t.Fatalf("cached fallback build failed: %v", err)
	}
	if secondBin == firstBin {
		t.Fatalf("expected distinct temp binary path per call, both were %q", firstBin)
	}
}
