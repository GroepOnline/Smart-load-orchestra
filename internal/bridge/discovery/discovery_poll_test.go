package discovery

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	bridgecontrol "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDiscoveryPollLoopBoundedCycles(t *testing.T) {
	t.Parallel()
	calls := 0
	runner := func(context.Context) (dispatchDiscoveryReport, int, error) {
		calls++
		return dispatchDiscoveryReport{
			Kind:               "chef.bridge.discovery_admission",
			SchemaVersion:      "1.0",
			CandidatesSeen:     1,
			CandidatesEligible: 1,
			Items:              []discoveryAdmissionItem{},
		}, 0, nil
	}
	var out bytes.Buffer
	code := runDiscoveryPollLoop(context.Background(), discoveryPollConfig{
		interval:               time.Second,
		maxCycles:              2,
		maxConsecutiveFailures: 1,
		now:                    time.Now,
		wait: func(context.Context, time.Duration) error {
			return nil
		},
	}, runner, &out)
	if code != 0 || calls != 2 {
		t.Fatalf("code=%d calls=%d output=%s", code, calls, out.String())
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("cycle lines=%d output=%s", len(lines), out.String())
	}
	for index, line := range lines {
		var report discoveryPollCycleReport
		if err := json.Unmarshal([]byte(line), &report); err != nil {
			t.Fatalf("decode cycle %d: %v", index+1, err)
		}
		if report.Kind != "chef.bridge.discovery_poll_cycle" || report.SchemaVersion != "1.0" || report.Cycle != index+1 || report.Result != discoveryPollResultCompleted || report.Admission == nil || report.Admission.CandidatesSeen != 1 {
			t.Fatalf("cycle %d report=%+v", index+1, report)
		}
	}
}

func TestDiscoveryPollLoopFailureThresholdAndReset(t *testing.T) {
	t.Parallel()
	t.Run("fatal consecutive failure", func(t *testing.T) {
		t.Parallel()
		calls := 0
		runner := func(context.Context) (dispatchDiscoveryReport, int, error) {
			calls++
			return dispatchDiscoveryReport{}, 0, errors.New("discovery unavailable")
		}
		var out bytes.Buffer
		code := runDiscoveryPollLoop(context.Background(), discoveryPollConfig{
			interval:               time.Second,
			maxCycles:              3,
			maxConsecutiveFailures: 1,
			now:                    time.Now,
			wait: func(context.Context, time.Duration) error {
				return nil
			},
		}, runner, &out)
		if code == 0 || calls != 1 || strings.Count(strings.TrimSpace(out.String()), "\n") != 0 {
			t.Fatalf("code=%d calls=%d output=%s", code, calls, out.String())
		}
		var report discoveryPollCycleReport
		if err := json.Unmarshal(bytes.TrimSpace(out.Bytes()), &report); err != nil {
			t.Fatal(err)
		}
		if report.Result != discoveryPollResultDiscoveryError || report.ConsecutiveFailures != 1 || report.Error != "discovery unavailable" || report.Admission != nil {
			t.Fatalf("report=%+v", report)
		}
	})
	t.Run("failure resets after success but finite run stays nonzero", func(t *testing.T) {
		t.Parallel()
		calls := 0
		runner := func(context.Context) (dispatchDiscoveryReport, int, error) {
			calls++
			if calls == 1 {
				return dispatchDiscoveryReport{}, 1, nil
			}
			return dispatchDiscoveryReport{Kind: "chef.bridge.discovery_admission", SchemaVersion: "1.0"}, 0, nil
		}
		var out bytes.Buffer
		code := runDiscoveryPollLoop(context.Background(), discoveryPollConfig{
			interval:               time.Second,
			maxCycles:              2,
			maxConsecutiveFailures: 2,
			now:                    time.Now,
			wait: func(context.Context, time.Duration) error {
				return nil
			},
		}, runner, &out)
		if code == 0 || calls != 2 {
			t.Fatalf("code=%d calls=%d output=%s", code, calls, out.String())
		}
		lines := strings.Split(strings.TrimSpace(out.String()), "\n")
		var first, second discoveryPollCycleReport
		if err := json.Unmarshal([]byte(lines[0]), &first); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(lines[1]), &second); err != nil {
			t.Fatal(err)
		}
		if first.Result != discoveryPollResultAdmissionError || first.ConsecutiveFailures != 1 || second.Result != discoveryPollResultCompleted || second.ConsecutiveFailures != 0 {
			t.Fatalf("first=%+v second=%+v", first, second)
		}
	})
}

func TestDiscoveryPollLoopInterruptedUnlimitedRunIgnoresRecoveredFailure(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	runner := func(context.Context) (dispatchDiscoveryReport, int, error) {
		calls++
		if calls == 1 {
			return dispatchDiscoveryReport{}, 1, nil
		}
		return dispatchDiscoveryReport{Kind: "chef.bridge.discovery_admission", SchemaVersion: "1.0"}, 0, nil
	}
	var out bytes.Buffer
	code := runDiscoveryPollLoop(ctx, discoveryPollConfig{
		interval:               time.Second,
		maxCycles:              0,
		maxConsecutiveFailures: 2,
		now:                    time.Now,
		wait: func(context.Context, time.Duration) error {
			if calls == 2 {
				cancel()
			}
			return nil
		},
	}, runner, &out)
	if code != 0 || calls != 2 {
		t.Fatalf("code=%d calls=%d output=%s", code, calls, out.String())
	}
}

func writeDiscoveryCommandFixture(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "discovery-command")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func writeDiscoveryReportCommandFixture(t *testing.T, reportPath string) string {
	t.Helper()
	quoted := "'" + strings.ReplaceAll(reportPath, "'", "'\"'\"'") + "'"
	return writeDiscoveryCommandFixture(t, "#!/bin/sh\nexec cat "+quoted+"\n")
}

func setPollDiscoveryFlag(args []string, flagName, value string) []string {
	out := append([]string(nil), args...)
	for i := range out {
		if out[i] == flagName && i+1 < len(out) {
			out[i+1] = value
			return out
		}
	}
	return append(out, flagName, value)
}

func TestExecuteDiscoveryCommandContract(t *testing.T) {
	reportPath := filepath.Join(t.TempDir(), "discovery.json")
	if err := os.WriteFile(reportPath, []byte(discoveryReportJSON()), 0o600); err != nil {
		t.Fatal(err)
	}
	command := writeDiscoveryReportCommandFixture(t, reportPath)
	report, err := executeDiscoveryCommand(context.Background(), command)
	if err != nil {
		t.Fatal(err)
	}
	if report.Mode != ciRunnersDiscoveryMode || len(report.Repositories) != 1 {
		t.Fatalf("report=%+v", report)
	}
}

func TestExecuteDiscoveryCommandFailClosedBoundaries(t *testing.T) {
	t.Run("stderr is not evidence or leaked", func(t *testing.T) {
		secretMarker := "stderr-secret-marker"
		command := writeDiscoveryCommandFixture(t, "#!/bin/sh\nprintf '%s\\n' '"+secretMarker+"' >&2\nexit 7\n")
		_, err := executeDiscoveryCommand(context.Background(), command)
		if err == nil || strings.Contains(err.Error(), secretMarker) || !strings.Contains(err.Error(), "discovery command failed") {
			t.Fatalf("err=%v", err)
		}
	})
	t.Run("parseable report behind nonzero exit remains strict failure", func(t *testing.T) {
		reportPath := filepath.Join(t.TempDir(), "discovery.json")
		if err := os.WriteFile(reportPath, []byte(discoveryReportJSON()), 0o600); err != nil {
			t.Fatal(err)
		}
		command := writeDiscoveryCommandFixture(t, "#!/bin/sh\ncat "+reportPath+"\nexit 7\n")
		report, err := executeDiscoveryCommand(context.Background(), command)
		if err == nil || !strings.Contains(err.Error(), "discovery command failed") {
			t.Fatalf("report=%v err=%v", report, err)
		}
		if report != nil {
			t.Fatalf("nonzero discovery exit returned report evidence: %+v", report)
		}
	})
	t.Run("malformed stdout rejected", func(t *testing.T) {
		command := writeDiscoveryCommandFixture(t, "#!/bin/sh\nprintf '{not-json'\n")
		_, err := executeDiscoveryCommand(context.Background(), command)
		if err == nil || !strings.Contains(err.Error(), "parse discovery command output") {
			t.Fatalf("err=%v", err)
		}
	})
	t.Run("bounded stdout rejected", func(t *testing.T) {
		command := writeDiscoveryCommandFixture(t, "#!/bin/sh\nhead -c 9000000 /dev/zero | tr '\\000' ' '\n")
		_, err := executeDiscoveryCommand(context.Background(), command)
		if err == nil || !strings.Contains(err.Error(), "bounded report size") {
			t.Fatalf("err=%v", err)
		}
	})
	t.Run("timeout rejected", func(t *testing.T) {
		command := writeDiscoveryCommandFixture(t, "#!/bin/sh\nexec sleep 60\n")
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		_, err := executeDiscoveryCommand(ctx, command)
		if err == nil || !strings.Contains(err.Error(), "bounded timeout") {
			t.Fatalf("err=%v", err)
		}
	})
	t.Run("expired deadline fails closed before start", func(t *testing.T) {
		command := writeDiscoveryCommandFixture(t, "#!/bin/sh\nexit 0\n")
		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer cancel()
		_, err := executeDiscoveryCommand(ctx, command)
		if err == nil || !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "bounded timeout") {
			t.Fatalf("err=%v", err)
		}
	})
}

func TestWaitDiscoveryPollInterval(t *testing.T) {
	t.Parallel()
	if err := waitDiscoveryPollInterval(context.Background(), time.Millisecond); err != nil {
		t.Fatalf("wait err=%v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := waitDiscoveryPollInterval(ctx, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled wait err=%v", err)
	}
}

func pollDiscoveryRequiredArgs(command, policy, inventory, tokenFile string) []string {
	return []string{
		"--policy", policy,
		"--discovery-command", command,
		"--github-api-url", "http://127.0.0.1",
		"--github-token-file", tokenFile,
		"--route-inventory", inventory,
		"--classifier-command", command,
		"--interval", "1ms",
		"--discovery-timeout", "1s",
		"--max-consecutive-failures", "1",
		"--endpoint", "http://127.0.0.1:1",
	}
}

func TestParsePollDiscoveryOptionsBoundaries(t *testing.T) {
	args := pollDiscoveryRequiredArgs("/opt/ci-runners/discovery-wrapper", "policy.json", "workflow-routing.json", "github-token")
	opts, code := parsePollDiscoveryOptions(args, io.Discard)
	if code != -1 {
		t.Fatalf("happy path code=%d", code)
	}
	if opts.policyPath != "policy.json" || opts.target != "http://127.0.0.1:1/v1/control/jobs" || opts.interval != time.Millisecond || opts.discoveryTimeout != time.Second || opts.controlTimeout != 30*time.Second || opts.maxCycles != 0 || opts.maxConsecutiveFailures != 1 {
		t.Fatalf("opts=%+v", opts)
	}
	tests := []struct {
		name   string
		mutate func([]string) []string
		want   string
	}{
		{"missing endpoint", func(in []string) []string { return in[:len(in)-2] }, "endpoint is required"},
		{"unexpected positional", func(in []string) []string { return append(in, "unexpected") }, "unexpected arguments"},
		{"insecure github api", func(in []string) []string {
			in[5] = "http://github.example"
			return in
		}, "must use https"},
		{"zero interval", func(in []string) []string {
			in[13] = "0s"
			return in
		}, "--interval must be positive"},
		{"negative max cycles", func(in []string) []string { return append(in, "--max-cycles", "-1") }, "--max-cycles must not be negative"},
		{"missing failure threshold", func(in []string) []string {
			in[17] = "0"
			return in
		}, "--max-consecutive-failures must be positive"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stderr bytes.Buffer
			_, code := parsePollDiscoveryOptions(tt.mutate(append([]string(nil), args...)), &stderr)
			if code != 1 || !strings.Contains(stderr.String(), tt.want) {
				t.Fatalf("code=%d stderr=%q want %q", code, stderr.String(), tt.want)
			}
		})
	}
}

func TestCmdPollDiscoveryReconcilesAbsentExactPullRequestJob(t *testing.T) {
	reportJSON, err := json.Marshal(reconciliationDiscoveryReport())
	if err != nil {
		t.Fatal(err)
	}
	reportPath := filepath.Join(t.TempDir(), "discovery.json")
	if err := os.WriteFile(reportPath, reportJSON, 0o600); err != nil {
		t.Fatal(err)
	}
	command := writeDiscoveryReportCommandFixture(t, reportPath)
	active := reconciliationTestJob(t, "KA", "queued", 7)
	server, control := newCancellationControlServer(t, active)
	defer server.Close()
	inventory := strings.Replace(validRouteInventoryFixture(), "GroepOnline/example", "org/repo", 1)
	tokenFile := writeFile(t, "github-token", "github-read-token\n")
	args := pollDiscoveryRequiredArgs(command, directPolicyPath(t), writeRouteInventoryFixture(t, inventory), tokenFile)
	args = setPollDiscoveryFlag(args, "--discovery-timeout", "10s")
	args = setPollDiscoveryFlag(args, "--control-timeout", "10s")
	args = setPollDiscoveryFlag(args, "--max-cycles", "1")
	args = setPollDiscoveryFlag(args, "--endpoint", server.URL)
	var stdout, stderr bytes.Buffer
	code := CmdPollDiscovery(args, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("code=%d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	var cycle discoveryPollCycleReport
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &cycle); err != nil {
		t.Fatal(err)
	}
	if cycle.Result != discoveryPollResultCompleted || cycle.Admission == nil || cycle.Admission.Reconciliation == nil {
		t.Fatalf("cycle=%+v", cycle)
	}
	reconciliation := cycle.Admission.Reconciliation
	if reconciliation.Scanned != 1 || reconciliation.Matched != 1 || reconciliation.Cancelled != 1 || len(reconciliation.JobIDs) != 1 {
		t.Fatalf("reconciliation=%+v", reconciliation)
	}
	if control.jobs[active.ID].State != "cancelled" {
		t.Fatalf("job=%+v", control.jobs[active.ID])
	}
}

func TestCmdPollDiscoveryEmitsMachineReadableAdmissionFailure(t *testing.T) {
	reportPath := filepath.Join(t.TempDir(), "discovery.json")
	if err := os.WriteFile(reportPath, []byte(discoveryReportJSON()), 0o600); err != nil {
		t.Fatal(err)
	}
	command := writeDiscoveryReportCommandFixture(t, reportPath)
	failingControl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, `{"error":{"code":"ERR_UNAVAILABLE"}}`, http.StatusServiceUnavailable)
	}))
	defer failingControl.Close()
	inventory := strings.Replace(validRouteInventoryFixture(), "GroepOnline/example", "org/repo", 1)
	tokenFile := writeFile(t, "github-token", "github-read-token\n")
	args := pollDiscoveryRequiredArgs(command, directPolicyPath(t), writeRouteInventoryFixture(t, inventory), tokenFile)
	args = setPollDiscoveryFlag(args, "--discovery-timeout", "10s")
	args = setPollDiscoveryFlag(args, "--control-timeout", "10s")
	args = setPollDiscoveryFlag(args, "--max-cycles", "1")
	args = setPollDiscoveryFlag(args, "--endpoint", failingControl.URL)
	var stdout, stderr bytes.Buffer
	code := CmdPollDiscovery(args, &stdout, &stderr)
	if code == 0 {
		t.Fatalf("unexpected success stdout=%s stderr=%s", stdout.String(), stderr.String())
	}
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("lines=%d stdout=%s", len(lines), stdout.String())
	}
	var report discoveryPollCycleReport
	if err := json.Unmarshal([]byte(lines[0]), &report); err != nil {
		t.Fatal(err)
	}
	if report.Result != discoveryPollResultAdmissionError || report.ConsecutiveFailures != 1 || report.Admission == nil || len(report.Admission.Items) != 0 {
		t.Fatalf("report=%+v stdout=%s", report, stdout.String())
	}
	if report.Admission.Reconciliation == nil || report.Admission.Reconciliation.Error == "" {
		t.Fatalf("reconciliation=%+v stdout=%s", report.Admission.Reconciliation, stdout.String())
	}
}

func TestCmdPollDiscoveryEnforcesBoundedDiscoveryTimeout(t *testing.T) {
	command := writeDiscoveryCommandFixture(t, "#!/bin/sh\nexec sleep 60\n")
	inventory := strings.Replace(validRouteInventoryFixture(), "GroepOnline/example", "org/repo", 1)
	tokenFile := writeFile(t, "github-token", "github-read-token\n")
	args := pollDiscoveryRequiredArgs(command, directPolicyPath(t), writeRouteInventoryFixture(t, inventory), tokenFile)
	args = setPollDiscoveryFlag(args, "--discovery-timeout", "50ms")
	args = setPollDiscoveryFlag(args, "--control-timeout", "10s")
	args = setPollDiscoveryFlag(args, "--max-cycles", "1")
	var stdout, stderr bytes.Buffer
	code := CmdPollDiscovery(args, &stdout, &stderr)
	if code == 0 {
		t.Fatalf("unexpected success stdout=%s stderr=%s", stdout.String(), stderr.String())
	}
	var report discoveryPollCycleReport
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &report); err != nil {
		t.Fatalf("decode cycle report: %v stdout=%s", err, stdout.String())
	}
	if report.Result != discoveryPollResultDiscoveryError || report.ConsecutiveFailures != 1 || report.Admission != nil {
		t.Fatalf("report=%+v stdout=%s", report, stdout.String())
	}
	if !strings.Contains(report.Error, "discovery command exceeded its bounded timeout") {
		t.Fatalf("report.Error=%q, want bounded timeout", report.Error)
	}
}

func TestCredentialScrubbedEnvScrubsCredentials(t *testing.T) {
	got := bridgecontrol.CredentialScrubbedEnv([]string{
		"PATH=/usr/bin",
		"HOME=/home/operator",
		"SSL_CERT_FILE=/etc/ssl/cert.pem",
		"CHEF_AUTH_TOKEN=control-write",
		"GH_TOKEN=github-read",
		"GITHUB_TOKEN=github-read",
		"AWS_ACCESS_KEY_ID=cloud-key",
		"LINEAR_API_KEY=api-key",
		"OPERATOR_PASSWORD=password",
		"CUSTOM_SECRET=secret",
		"OAUTH_CREDENTIAL=credential",
	})
	want := []string{"PATH=/usr/bin", "HOME=/home/operator", "SSL_CERT_FILE=/etc/ssl/cert.pem"}
	if strings.Join(got, "\x00") != strings.Join(want, "\x00") {
		t.Fatalf("env=%q want %q", got, want)
	}
}

func TestValidateDiscoveryCommandPathBoundary(t *testing.T) {
	if err := validateDiscoveryCommandPath("relative-command"); err == nil {
		t.Fatal("relative discovery command accepted")
	}
	if err := validateDiscoveryCommandPath(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("missing discovery command accepted")
	}
}
