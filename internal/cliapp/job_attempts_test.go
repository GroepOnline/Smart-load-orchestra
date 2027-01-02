package cliapp

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestJobAttemptsCommand(t *testing.T) {
	isolateEnv(t)
	var gotPath, gotQuery string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"items":[{"id":"att_01"},{"id":"att_02"}],"next_cursor":"att_02"}`)
	}))
	defer server.Close()

	out, _, err := runCLI(t, []string{
		"job", "--endpoint", server.URL, "attempts", "job_01", "--cursor", "att_00",
	}, "")
	if err != nil {
		t.Fatalf("job attempts: %v", err)
	}
	if gotPath != "/v1/telemetry/jobs/job_01/attempts" || gotQuery != "cursor=att_00" {
		t.Fatalf("unexpected request path=%q query=%q", gotPath, gotQuery)
	}
	if !strings.Contains(out, "att_02") || !strings.Contains(out, "Next cursor: att_02") {
		t.Fatalf("unexpected table output: %s", out)
	}

	jsonOut, _, err := runCLI(t, []string{
		"job", "--endpoint", server.URL, "attempts", "job_01", "--cursor", "att_00", "--json",
	}, "")
	if err != nil {
		t.Fatalf("job attempts --json: %v", err)
	}
	if !strings.Contains(jsonOut, `"att_02"`) {
		t.Fatalf("unexpected json output: %s", jsonOut)
	}

	if _, _, err := runCLI(t, []string{"job", "attempts", "--endpoint", server.URL}, ""); err == nil || !strings.Contains(err.Error(), "requires exactly one job id") {
		t.Fatalf("missing job id err=%v", err)
	}
}

func TestLogsCommandResolvesLatestAttemptFromJobFlag(t *testing.T) {
	isolateEnv(t)
	var seenPaths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenPaths = append(seenPaths, r.URL.RequestURI())
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/telemetry/jobs/job_42/attempts":
			if r.URL.Query().Get("cursor") == "" {
				_, _ = io.WriteString(w, `{"items":[{"id":"att_01"}],"next_cursor":"att_01"}`)
				return
			}
			_, _ = io.WriteString(w, `{"items":[{"id":"att_02"}]}`)
		case "/v1/telemetry/attempts/att_02/logs":
			_, _ = io.WriteString(w, `{"items":[{"offset":0,"message":"hello from att_02"}]}`)
		case "/v1/telemetry/jobs/job_empty/attempts":
			_, _ = io.WriteString(w, `{"items":[]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	out, _, err := runCLI(t, []string{"logs", "--endpoint", server.URL, "--job", "job_42"}, "")
	if err != nil {
		t.Fatalf("logs --job: %v", err)
	}
	if !strings.Contains(out, "hello from att_02") {
		t.Fatalf("unexpected logs output: %s", out)
	}
	if len(seenPaths) != 3 || seenPaths[2] != "/v1/telemetry/attempts/att_02/logs" {
		t.Fatalf("unexpected request sequence: %v", seenPaths)
	}

	// Reject ambiguous invocation supplying both positional attempt ID and --job.
	if _, _, err := runCLI(t, []string{"logs", "--endpoint", server.URL, "--job", "job_42", "att_01"}, ""); err == nil || !strings.Contains(err.Error(), "cannot combine") {
		t.Fatalf("expected conflict error for positional + --job, got %v", err)
	}

	// Actionable error when job has no attempts yet.
	if _, _, err := runCLI(t, []string{"logs", "--endpoint", server.URL, "--job", "job_empty"}, ""); err == nil || !strings.Contains(err.Error(), "has no attempts yet") {
		t.Fatalf("expected no-attempts error, got %v", err)
	}
}

func TestArtifactsListAndDownloadResolveJobFlag(t *testing.T) {
	isolateEnv(t)
	var serverURL string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/telemetry/jobs/job_99/attempts":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"items":[{"id":"att_old"},{"id":"att_latest"}]}`)
		case "/v1/telemetry/jobs/job_empty/attempts":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"items":[]}`)
		case "/v1/telemetry/attempts/att_latest/artifacts":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"items":[{"artifact_path":"reports/junit.xml","storage_key":"k1","job_id":"job_99","tenant_id":"t1","trust_tier":"trusted","recorded_at":"2026-01-01T00:00:00Z"}]}`)
		case "/v1/telemetry/attempts/att_latest/artifacts/download":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"artifact_path":"reports/junit.xml","url":"`+serverURL+`/blob/junit.xml","expires_at":"2026-01-01T01:00:00Z"}`)
		case "/blob/junit.xml":
			_, _ = io.WriteString(w, `<testsuite tests="1"/>`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	serverURL = server.URL

	// artifacts list --job
	out, _, err := runCLI(t, []string{"artifacts", "list", "--endpoint", server.URL, "--job", "job_99"}, "")
	if err != nil {
		t.Fatalf("artifacts list --job: %v", err)
	}
	if !strings.Contains(out, "reports/junit.xml") {
		t.Fatalf("unexpected artifacts list output: %s", out)
	}

	// artifacts download --job (leading --job before subcommand also works)
	tmpDir := t.TempDir()
	out, _, err = runCLI(t, []string{"artifacts", "--job", "job_99", "download", "--endpoint", server.URL, "--output", tmpDir}, "")
	if err != nil {
		t.Fatalf("artifacts download --job: %v", err)
	}
	var report artifactDownloadReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("decode download report: %v", err)
	}
	if report.AttemptID != "att_latest" || len(report.Items) != 1 {
		t.Fatalf("unexpected download report: %+v", report)
	}
	data, err := os.ReadFile(filepath.Join(tmpDir, "reports", "junit.xml"))
	if err != nil || string(data) != `<testsuite tests="1"/>` {
		t.Fatalf("downloaded file mismatch: err=%v data=%q", err, string(data))
	}

	// Reject ambiguous positional + --job for both list and download.
	if _, _, err := runCLI(t, []string{"artifacts", "list", "--endpoint", server.URL, "--job", "job_99", "att_old"}, ""); err == nil || !strings.Contains(err.Error(), "cannot combine") {
		t.Fatalf("artifacts list conflict err=%v", err)
	}
	if _, _, err := runCLI(t, []string{"artifacts", "download", "--endpoint", server.URL, "--job", "job_99", "att_old"}, ""); err == nil || !strings.Contains(err.Error(), "cannot combine") {
		t.Fatalf("artifacts download conflict err=%v", err)
	}

	// Actionable error when job has no attempts yet.
	if _, _, err := runCLI(t, []string{"artifacts", "list", "--endpoint", server.URL, "--job", "job_empty"}, ""); err == nil || !strings.Contains(err.Error(), "has no attempts yet") {
		t.Fatalf("artifacts list no-attempts err=%v", err)
	}
	if _, _, err := runCLI(t, []string{"artifacts", "download", "--endpoint", server.URL, "--job", "job_empty"}, ""); err == nil || !strings.Contains(err.Error(), "has no attempts yet") {
		t.Fatalf("artifacts download no-attempts err=%v", err)
	}
}

func TestJobAttemptsTelemetryEndpointRouting(t *testing.T) {
	isolateEnv(t)
	controlHits := 0
	telemetryHits := 0
	controlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		controlHits++
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"title":"not found"}`)
	}))
	defer controlSrv.Close()
	telemetrySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		telemetryHits++
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/telemetry/jobs/job_77/attempts":
			_, _ = io.WriteString(w, `{"items":[{"id":"att_77"}]}`)
		case "/v1/telemetry/attempts/att_77/logs":
			_, _ = io.WriteString(w, `{"items":[{"offset":0,"message":"ok"}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer telemetrySrv.Close()

	// CHEF_TELEMETRY_ENDPOINT wins over CHEF_CONTROL_ENDPOINT for job attempts and logs --job.
	t.Setenv(envControlEndpoint, controlSrv.URL)
	t.Setenv(envTelemetryEndpoint, telemetrySrv.URL)
	if _, _, err := runCLI(t, []string{"job", "attempts", "job_77"}, ""); err != nil {
		t.Fatalf("job attempts with telemetry env: %v", err)
	}
	if _, _, err := runCLI(t, []string{"logs", "--job", "job_77"}, ""); err != nil {
		t.Fatalf("logs --job with telemetry env: %v", err)
	}
	if telemetryHits != 3 || controlHits != 0 {
		t.Fatalf("hits telemetry=%d control=%d; want 3, 0", telemetryHits, controlHits)
	}

	// Fallback to CHEF_CONTROL_ENDPOINT annotates 404 with split-plane hint.
	t.Setenv(envTelemetryEndpoint, "")
	if _, _, err := runCLI(t, []string{"job", "attempts", "job_77"}, ""); err == nil || !strings.Contains(err.Error(), telemetry404Hint) {
		t.Fatalf("expected telemetry 404 hint on job attempts fallback, got %v", err)
	}
	if _, _, err := runCLI(t, []string{"logs", "--job", "job_77"}, ""); err == nil || !strings.Contains(err.Error(), telemetry404Hint) {
		t.Fatalf("expected telemetry 404 hint on logs --job fallback, got %v", err)
	}
}

func TestJobHelpListsBulkAndRetryOverrideFlags(t *testing.T) {
	isolateEnv(t)
	for _, args := range [][]string{
		{"job", "--help"},
		{"job", "-h"},
		{"job", "help"},
	} {
		out, errOut, err := runCLI(t, args, "")
		if err != nil {
			t.Fatalf("%v err = %v; want nil", args, err)
		}
		if errOut != "" {
			t.Fatalf("%v stderr = %q; want empty", args, errOut)
		}
		for _, want := range []string{
			"chef-cli job <jobId>",
			"chef-cli job list",
			"chef-cli job attempts <jobId>",
			"chef-cli job cancel <jobId>",
			"chef-cli job retry <jobId>",
			"--ids",
			"--state",
			"--tenant-id",
			"--repository-id",
			"--pool-id",
			"--cursor",
			"--limit",
			"--reason",
			"--yes",
			"--dry-run",
			"--profile-id",
			"--priority",
			"--cpu-millis",
			"--memory-bytes",
			"--disk-bytes",
			"--budget-id",
		} {
			if !strings.Contains(out, want) {
				t.Errorf("%v stdout missing %q:\n%s", args, want, out)
			}
		}
	}
}
