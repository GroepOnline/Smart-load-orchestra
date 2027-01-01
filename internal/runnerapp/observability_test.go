package runnerapp

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRunnerObservabilityBootstrapValidationAndDisabled(t *testing.T) {
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "token.txt")
	if err := os.WriteFile(tokenFile, []byte("test-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	baseArgs := []string{
		"--run-attempt", "att_01TEST",
		"--node-endpoints", "http://127.0.0.1:1",
		"--system-id", "sys_test",
		"--token-file", tokenFile,
		"--cpu-millis", "1000",
		"--memory-bytes", "1048576",
		"--disk-bytes", "1048576",
		"--available-slots", "1",
		"--heartbeat-interval-ms", "100",
		"--accept-ttl-ms", "500",
		"--running-lease-ttl-ms", "1000",
		"--reaper-interval-ms", "100",
		"--failover-budget-ms", "200",
		"--self-fence-margin-ms", "50",
		"--output-drain-timeout-ms", "100",
		"--offline-log-buffer-bytes", "4096",
		"--node-max-response-bytes", "65536",
		"--", "true",
	}

	t.Run("rejects invalid OTLP config fail-closed", func(t *testing.T) {
		t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4318")
		t.Setenv("CHEF_OTLP_EXPORT_TIMEOUT_MS", "0")
		t.Setenv("SENTRY_DSN", "")

		var stdout, stderr bytes.Buffer
		code := run(baseArgs, strings.NewReader(""), &stdout, &stderr)
		if code != 2 {
			t.Fatalf("code = %d; want 2; stderr=%s", code, stderr.String())
		}
		if !strings.Contains(stderr.String(), "observability:") {
			t.Fatalf("expected observability error on stderr, got: %s", stderr.String())
		}
	})

	t.Run("initializes cleanly when Sentry and OTLP are configured", func(t *testing.T) {
		collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer collector.Close()

		t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", collector.URL)
		t.Setenv("CHEF_OTLP_EXPORT_TIMEOUT_MS", "1000")
		t.Setenv("SENTRY_DSN", strings.Replace(collector.URL, "http://", "http://public@", 1)+"/1")
		t.Setenv("CHEF_SENTRY_HTTP_TIMEOUT_MS", "1000")
		t.Setenv("CHEF_SENTRY_FLUSH_TIMEOUT_MS", "1000")

		var stdout, stderr bytes.Buffer
		code := run(baseArgs, strings.NewReader(""), &stdout, &stderr)
		// Fails at attempt execution against closed port 1 (exit 1), NOT observability init (exit 2).
		if code != 1 {
			t.Fatalf("code = %d; want 1; stderr=%s", code, stderr.String())
		}
		if strings.Contains(stderr.String(), "observability:") {
			t.Fatalf("unexpected observability init error: %s", stderr.String())
		}
	})
}
