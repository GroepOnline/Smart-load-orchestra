package runtime

import (
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

func TestApplyRunnerEnvBindingsPrecedenceAndErrors(t *testing.T) {
	t.Setenv("CHEF_RUNNER_CPU_MILLIS", "6000")
	t.Setenv("CHEF_RUNNER_REQUEST_TIMEOUT", "7s")
	t.Setenv("CHEF_RUNNER_DERIVE_JOB_COMMAND", "true")
	t.Setenv("CHEF_RUNNER_TIMERS_FILE", "/etc/chef-runner/platform-policy.json")

	fs := flag.NewFlagSet("chef-runner", flag.ContinueOnError)
	cpu := fs.Int64("cpu-millis", 0, "")
	reqTO := fs.Duration("request-timeout", 0, "")
	derive := fs.Bool("derive-job-command", false, "")
	timersFile := fs.String("timers-file", "", "")
	timersJSON := fs.String("timers-json", "", "")
	if err := fs.Parse([]string{"--timers-json", `{"heartbeat_interval_ms":1000}`}); err != nil {
		t.Fatal(err)
	}

	state, err := ApplyRunnerEnvBindings(fs)
	if err != nil {
		t.Fatalf("ApplyRunnerEnvBindings: %v", err)
	}
	if *cpu != 6000 || !state.IsProvided("cpu-millis") {
		t.Errorf("cpu = %d (provided=%v); want 6000", *cpu, state.IsProvided("cpu-millis"))
	}
	if *reqTO != 7*time.Second {
		t.Errorf("request-timeout = %v; want 7s", *reqTO)
	}
	if !*derive {
		t.Errorf("derive-job-command = false; want true")
	}
	if *timersFile != "" || *timersJSON == "" {
		t.Errorf("timersFile=%q timersJSON=%q; explicit --timers-json must suppress CHEF_RUNNER_TIMERS_FILE", *timersFile, *timersJSON)
	}

	// Invalid duration env fails fast naming the variable.
	t.Setenv("CHEF_RUNNER_REQUEST_TIMEOUT", "not-a-duration")
	fs2 := flag.NewFlagSet("chef-runner", flag.ContinueOnError)
	_ = fs2.Duration("request-timeout", 0, "")
	if err := fs2.Parse(nil); err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyRunnerEnvBindings(fs2); err == nil || !strings.Contains(err.Error(), "CHEF_RUNNER_REQUEST_TIMEOUT") {
		t.Fatalf("err = %v; want error naming CHEF_RUNNER_REQUEST_TIMEOUT", err)
	}
}

func TestWriteEnrollEnvFilePermissionsAndSecretRedaction(t *testing.T) {
	t.Setenv(auth.EnvAuthClientSecret, "top-secret-must-not-leak")
	t.Setenv(auth.EnvAuthToken, "bearer-secret-must-not-leak")

	dir := t.TempDir()
	outPath := filepath.Join(dir, "chef-runner.env")
	err := WriteEnrollEnvFile(outPath, EnrollEnvFileSpec{
		Endpoints:         []string{"https://node1.example.internal", "https://node2.example.internal"},
		SystemID:          "sys_01JTEST",
		Capacity:          Capacity{CPUMillis: 4000, MemoryBytes: 8589934592, DiskBytes: 42949672960},
		AvailableSlots:    2,
		OAuthTokenURL:     "https://auth.example.internal/oauth/token",
		OAuthClientID:     "runner-1",
		OAuthMethod:       "client_credentials",
		OAuthSecretFile:   "/etc/chef-runner/client-secret",
		GitBaseURL:        "https://git.example.internal",
		RepoMaterializeMS: 120000,
		ToolchainProbeMS:  10000,
	})
	if err != nil {
		t.Fatalf("WriteEnrollEnvFile: %v", err)
	}

	info, err := os.Stat(outPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o640 {
		t.Fatalf("mode = %04o; want 0640", info.Mode().Perm())
	}
	raw, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	for _, want := range []string{
		"CHEF_RUNNER_SYSTEM_ID=sys_01JTEST",
		"CHEF_RUNNER_NODE_ENDPOINTS=https://node1.example.internal,https://node2.example.internal",
		"CHEF_AUTH_CLIENT_SECRET_FILE=/etc/chef-runner/client-secret",
		"CHEF_RUNNER_GIT_BASE_URL=https://git.example.internal",
		"CHEF_RUNNER_REPO_MATERIALIZE_TIMEOUT_MS=120000",
		"CHEF_RUNNER_TOOLCHAIN_PROBE_TIMEOUT_MS=10000",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("missing %q in:\n%s", want, text)
		}
	}
	for _, forbidden := range []string{"top-secret-must-not-leak", "bearer-secret-must-not-leak"} {
		if strings.Contains(text, forbidden) {
			t.Errorf("leaked secret %q in:\n%s", forbidden, text)
		}
	}

	if err := ValidateEnvFilePath("bad\npath"); err == nil {
		t.Fatal("expected control character path validation error")
	}
	if err := WriteEnrollEnvFile(outPath, EnrollEnvFileSpec{}); err == nil {
		t.Fatal("expected error when SystemID is empty")
	}
}
