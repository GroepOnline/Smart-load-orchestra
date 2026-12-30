package harness

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

const (
	integrationBinDirEnv           = "SLO_INTEGRATION_BIN_DIR"
	integrationBuildTimeoutEnv     = "SLO_INTEGRATION_BUILD_TIMEOUT"
	defaultIntegrationBuildTimeout = 8 * time.Minute
	buildCancelWaitDelay           = 3 * time.Second
)

type cachedGoBinary struct {
	once sync.Once
	data []byte
	err  error
}

var goBinaryBuilds sync.Map

func repoRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("harness source path unavailable")
	}
	root, err := filepath.Abs(filepath.Join(filepath.Dir(file), "../../.."))
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func buildGoBinary(t *testing.T, name, pkg string) string {
	t.Helper()
	bin, err := resolveOrBuildGoBinary(repoRoot(t), name, pkg, t.TempDir, &goBinaryBuilds)
	if err != nil {
		t.Fatal(err)
	}
	return bin
}

func resolveOrBuildGoBinary(root, name, pkg string, makeTempDir func() string, cache *sync.Map) (string, error) {
	if binDir := strings.TrimSpace(os.Getenv(integrationBinDirEnv)); binDir != "" {
		return resolvePrebuiltBinary(binDir, name)
	}

	timeout, err := parseIntegrationBuildTimeout(os.Getenv(integrationBuildTimeoutEnv))
	if err != nil {
		return "", err
	}

	cached, _ := cache.LoadOrStore(root+" "+pkg, &cachedGoBinary{})
	build := cached.(*cachedGoBinary)
	build.once.Do(func() {
		build.data, build.err = compileGoBinary(root, name, pkg, timeout)
	})
	if build.err != nil {
		return "", build.err
	}

	bin := filepath.Join(makeTempDir(), name)
	if err := os.WriteFile(bin, build.data, 0o700); err != nil { //nolint:gosec // test binary requires execute bit
		return "", fmt.Errorf("write cached %s: %w", pkg, err)
	}
	return bin, nil
}

func resolvePrebuiltBinary(binDir, name string) (string, error) {
	candidate := filepath.Join(binDir, name)
	absPath, err := filepath.Abs(candidate)
	if err != nil {
		return "", fmt.Errorf("%s: resolve %q: %w", integrationBinDirEnv, candidate, err)
	}
	info, err := os.Stat(absPath) //nolint:gosec // integration test harness stats built binary path
	if err != nil {
		return "", fmt.Errorf("%s: prebuilt binary %q unavailable: %w", integrationBinDirEnv, absPath, err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("%s: prebuilt binary %q is not a regular file (mode %s)", integrationBinDirEnv, absPath, info.Mode())
	}
	if info.Mode().Perm()&0o111 == 0 {
		return "", fmt.Errorf("%s: prebuilt binary %q is not executable (mode %04o)", integrationBinDirEnv, absPath, info.Mode().Perm())
	}
	return absPath, nil
}

func parseIntegrationBuildTimeout(raw string) (time.Duration, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return defaultIntegrationBuildTimeout, nil
	}
	d, err := time.ParseDuration(trimmed)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", integrationBuildTimeoutEnv, trimmed, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("invalid %s %q: duration must be positive", integrationBuildTimeoutEnv, trimmed)
	}
	return d, nil
}

func envWithOverride(base []string, key, value string) []string {
	prefix := key + "="
	out := make([]string, 0, len(base)+1)
	for _, entry := range base {
		if strings.HasPrefix(entry, prefix) {
			continue
		}
		out = append(out, entry)
	}
	return append(out, prefix+value)
}

func compileGoBinary(root, name, pkg string, timeout time.Duration) ([]byte, error) {
	tmp, err := os.MkdirTemp("", "slo-go-build-*")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(tmp) }()

	out := filepath.Join(tmp, name)
	env := envWithOverride(os.Environ(), "CGO_ENABLED", "0")
	output, err := runCommandWithGroupCleanup(timeout, root, env, "go", "build", "-o", out, pkg)
	if err != nil {
		return nil, fmt.Errorf("build %s: %w\n%s", pkg, err, output)
	}
	data, err := os.ReadFile(out) //nolint:gosec // test harness reads test fixture or log file
	if err != nil {
		return nil, fmt.Errorf("read built %s: %w", pkg, err)
	}
	return data, nil
}

func runCommandWithGroupCleanup(timeout time.Duration, dir string, env []string, name string, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, name, args...) //nolint:gosec // integration test harness launches test binary
	cmd.Dir = dir
	if len(env) > 0 {
		cmd.Env = env
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil || cmd.Process.Pid <= 0 {
			return nil
		}
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return nil
		}
		return err
	}
	cmd.WaitDelay = buildCancelWaitDelay

	output, err := cmd.CombinedOutput()
	if err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return output, fmt.Errorf("timed out after %s: %w", timeout, err)
	}
	return output, err
}
