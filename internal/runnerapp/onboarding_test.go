package runnerapp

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

	fs, _ := newRunnerFlagSet(&bytes.Buffer{})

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

	groupedFlags, _, hasExamples := strings.Cut(errOut, "\nExamples:\n")
	if !hasExamples {
		t.Fatalf("help output missing Examples section separator:\n%s", errOut)
	}

	if strings.Contains(groupedFlags, "Other flags:") {
		t.Errorf("help output contains ungrouped 'Other flags:' section:\n%s", errOut)
	}

	fs.VisitAll(func(f *flag.Flag) {
		if !hasGroupedFlagEntry(groupedFlags, f.Name) {
			t.Errorf("help output missing grouped flag entry for --%s before Examples:\n%s", f.Name, groupedFlags)
		}
	})
}

func hasGroupedFlagEntry(groupedFlags, name string) bool {
	prefix := "  --" + name
	for line := range strings.SplitSeq(groupedFlags, "\n") {
		if !strings.HasPrefix(line, prefix) {
			continue
		}
		rest := line[len(prefix):]
		if rest == "" || rest[0] == ' ' || rest[0] == '\t' {
			return true
		}
	}
	return false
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
	rawPolicy, err := os.ReadFile(policyPath)
	if err != nil {
		t.Fatalf("read bootstrap policy: %v", err)
	}
	decoded, err := decodeTimersPolicy(rawPolicy)
	if err != nil {
		t.Fatalf("decodeTimersPolicy: %v", err)
	}
	if decoded.ArtifactUploadTimeoutMs <= 0 {
		t.Fatalf("decoded ArtifactUploadTimeoutMs = %d; want > 0 from bootstrap platform-policy.json", decoded.ArtifactUploadTimeoutMs)
	}
}
