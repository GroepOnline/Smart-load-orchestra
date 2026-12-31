package direct

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCmdServeWebhookObservabilityDisabledAndInvalidConfig(t *testing.T) {
	policyFile := canaryPolicyPath(t, "shadow", 100)
	secretFile := writeFile(t, "secret.txt", "webhook-secret")

	t.Run("rejects invalid OTLP config fail-closed", func(t *testing.T) {
		t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4318")
		t.Setenv("CHEF_OTLP_EXPORT_TIMEOUT_MS", "0")
		t.Setenv("SENTRY_DSN", "")

		var stdout, stderr bytes.Buffer
		code := CmdServeWebhook([]string{
			"--listen", "127.0.0.1:0",
			"--path", "/github/workflow_job",
			"--policy", policyFile,
			"--webhook-secret-file", secretFile,
			"--endpoint", "https://control.example",
			"--read-timeout", "1s",
			"--write-timeout", "1s",
			"--idle-timeout", "5s",
			"--control-timeout", "1s",
			"--shutdown-timeout", "1s",
		}, &stdout, &stderr)
		if code != 1 {
			t.Fatalf("code = %d; want 1", code)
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
		// Invalid listen address fails after observability initializes cleanly.
		code := CmdServeWebhook([]string{
			"--listen", "invalid-listen-addr",
			"--path", "/github/workflow_job",
			"--policy", policyFile,
			"--webhook-secret-file", secretFile,
			"--endpoint", "https://control.example",
			"--read-timeout", "1s",
			"--write-timeout", "1s",
			"--idle-timeout", "5s",
			"--control-timeout", "1s",
			"--shutdown-timeout", "1s",
		}, &stdout, &stderr)
		if code != 1 {
			t.Fatalf("code = %d; want 1", code)
		}
		if !strings.Contains(stderr.String(), "listen:") {
			t.Fatalf("expected listen failure after clean observability init, got: %s", stderr.String())
		}
	})
}
