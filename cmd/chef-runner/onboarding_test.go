package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestHelpGroupsAllRegisteredFlagsAndExamples(t *testing.T) {
	code, _, errOut := runCLI(t, "--help")
	if code != 0 {
		t.Fatalf("code=%d; want 0", code)
	}

	// Build a FlagSet matching run() to verify every registered flag appears in grouped usage.
	fs := flag.NewFlagSet("chef-runner", flag.ContinueOnError)
	fs.SetOutput(&bytes.Buffer{})
	fs.Bool("version", false, "")
	fs.Bool("check-psi", false, "")
	fs.Bool("validate-timers", false, "")
	fs.String("run-attempt", "", "")
	fs.Bool("run-next", false, "")
	fs.Bool("daemon", false, "")
	_ = registerEnrollFlags(fs)
	_ = registerArtifactFlags(fs)
	fs.Bool("derive-job-command", false, "")
	fs.String("workspace-root", "", "")
	fs.String("git-base-url", "", "")
	fs.String("git-ca-file", "", "")
	fs.Int64("repo-materialize-timeout-ms", 0, "")
	fs.Int64("toolchain-probe-timeout-ms", 0, "")
	fs.String("exec-env-allow", "", "")
	fs.String("psi-root", "", "")
	fs.String("timers-json", "", "")
	fs.String("timers-file", "", "")
	fs.Int64("heartbeat-interval-ms", 0, "")
	fs.Int64("accept-ttl-ms", 0, "")
	fs.Int64("running-lease-ttl-ms", 0, "")
	fs.Int64("reaper-interval-ms", 0, "")
	fs.Int64("failover-budget-ms", 0, "")
	fs.Int64("self-fence-margin-ms", 0, "")
	fs.Int64("output-drain-timeout-ms", 0, "")
	fs.Int64("offline-log-buffer-bytes", 0, "")
	fs.Int64("node-max-response-bytes", 0, "")
	fs.String("node-endpoints", "", "")
	fs.String("system-id", "", "")
	fs.String("token-file", "", "")
	fs.String("oauth-token-url", "", "")
	fs.String("oauth-client-id", "", "")
	fs.String("oauth-client-secret-file", "", "")
	fs.String("oauth-private-key-file", "", "")
	fs.String("oauth-private-key-id", "", "")
	fs.String("oauth-auth-method", "", "")
	fs.String("oauth-resource", "", "")
	fs.String("oauth-scope", "", "")
	fs.Int64("cpu-millis", 0, "")
	fs.Int64("memory-bytes", 0, "")
	fs.Int64("disk-bytes", 0, "")
	fs.Int64("available-slots", 0, "")

	for _, section := range []string{
		"Usage of chef-runner:",
		"Actions:",
		"Control plane and authentication:",
		"Timers policy (Class-C):",
		"Host capacity:",
		"Job derivation:",
		"Artifacts:",
		"Enrollment (--enroll):",
		"Diagnostics (--check-psi):",
		"Examples:",
		"configs/bootstrap/platform-policy.json",
		"chef-runner --enroll",
		"chef-runner --validate-timers",
		"chef-runner --daemon",
		"--derive-job-command",
	} {
		if !strings.Contains(errOut, section) {
			t.Errorf("help output missing %q:\n%s", section, errOut)
		}
	}

	if strings.Contains(errOut, "Other flags:") {
		t.Errorf("help output contains ungrouped 'Other flags:' section:\n%s", errOut)
	}

	fs.VisitAll(func(f *flag.Flag) {
		needle := "--" + f.Name
		if !strings.Contains(errOut, needle) {
			t.Errorf("help output missing registered flag %s", needle)
		}
	})
}

func TestDaemonAggregatesAllMissingStartupRequirements(t *testing.T) {
	isolateRunnerAuthEnv(t)

	code, _, errOut := runCLI(t, "--daemon")
	if code != 2 {
		t.Fatalf("code=%d; want 2 (stderr=%q)", code, errOut)
	}

	for _, want := range []string{
		"execution command is required",
		"timers source required",
		"--node-endpoints is required",
		"--system-id is required",
		"--token-file",
		"--cpu-millis must be >= 1",
		"--memory-bytes must be >= 1",
	} {
		if !strings.Contains(errOut, want) {
			t.Errorf("aggregated daemon stderr missing %q:\n%s", want, errOut)
		}
	}
}

func TestDaemonDeriveModeAggregatesAllViolationsInOnePass(t *testing.T) {
	isolateRunnerAuthEnv(t)

	code, _, errOut := runCLI(t,
		"--daemon",
		"--derive-job-command",
		"--disk-bytes", "-1",
		"--available-slots", "-2",
		"--artifact-max-files", "-1",
	)
	if code != 2 {
		t.Fatalf("code=%d; want 2 (stderr=%q)", code, errOut)
	}

	for _, want := range []string{
		"timers source required",
		"--node-endpoints is required",
		"--system-id is required",
		"--token-file",
		"--cpu-millis must be >= 1",
		"--memory-bytes must be >= 1",
		"--disk-bytes must be >= 0",
		"--available-slots must be >= 0",
		"--workspace-root",
		"--artifact-max-files",
	} {
		if !strings.Contains(errOut, want) {
			t.Errorf("aggregated derive daemon stderr missing %q:\n%s", want, errOut)
		}
	}
}

func TestRunAttemptAggregatesStartupViolations(t *testing.T) {
	isolateRunnerAuthEnv(t)

	code, _, errOut := runCLI(t, "--run-attempt", "att_1", "--timers-json", `{"heartbeat_interval_ms":0}`)
	if code != 2 {
		t.Fatalf("code=%d; want 2 (stderr=%q)", code, errOut)
	}

	for _, want := range []string{
		"execution command is required",
		"heartbeat_interval_ms",
		"--node-endpoints is required",
		"--system-id is required",
		"--cpu-millis must be >= 1",
		"--memory-bytes must be >= 1",
	} {
		if !strings.Contains(errOut, want) {
			t.Errorf("aggregated run-attempt stderr missing %q:\n%s", want, errOut)
		}
	}
}

func TestValidateTimersBootstrapPlatformPolicy(t *testing.T) {
	policyPath := filepath.Join("..", "..", "configs", "bootstrap", "platform-policy.json")
	if _, err := os.Stat(policyPath); err != nil {
		t.Fatalf("bootstrap platform-policy.json missing: %v", err)
	}

	code, out, errOut := runCLI(t, "--validate-timers", "--timers-file", policyPath)
	if code != 0 {
		t.Fatalf("code=%d out=%q err=%q; want 0", code, out, errOut)
	}
	var report struct {
		Valid  bool   `json:"valid"`
		Source string `json:"source"`
	}
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("unmarshal report: %v (%q)", err, out)
	}
	if !report.Valid || report.Source != "json" {
		t.Fatalf("report = %+v; want valid=true source=json", report)
	}
}
