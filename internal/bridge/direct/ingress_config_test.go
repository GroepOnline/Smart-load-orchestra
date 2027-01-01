package direct

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParseServeWebhookOptionsFromConfig(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "bridge-webhook.json")
	cfg := ServeWebhookConfig{
		SchemaVersion:     1,
		Listen:            "127.0.0.1:0",
		Path:              "/github/workflow_job",
		Policy:            filepath.Join(dir, "canary-policy.json"),
		WebhookSecretFile: filepath.Join(dir, "webhook.secret"),
		Endpoint:          "http://127.0.0.1:8080",
		ReadTimeoutMs:     5000,
		WriteTimeoutMs:    6000,
		IdleTimeoutMs:     30000,
		ControlTimeoutMs:  7000,
		ShutdownTimeoutMs: 4000,
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfgPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	var stderr bytes.Buffer
	opts, code := parseServeWebhookOptions([]string{"--config", cfgPath}, &stderr)
	if code != -1 {
		t.Fatalf("expected parse success (-1), got code=%d stderr=%s", code, stderr.String())
	}
	if opts.listen != "127.0.0.1:0" || opts.path != "/github/workflow_job" {
		t.Fatalf("unexpected listen/path: %+v", opts)
	}
	if opts.readTimeout != 5*time.Second || opts.controlTimeout != 7*time.Second || opts.shutdownTimeout != 4*time.Second {
		t.Fatalf("unexpected timeouts: %+v", opts)
	}
	if !strings.HasSuffix(opts.target, "/v1/control/jobs") {
		t.Fatalf("unexpected target: %s", opts.target)
	}

	// Explicit CLI flags override config file values.
	stderr.Reset()
	opts2, code2 := parseServeWebhookOptions([]string{"--config", cfgPath, "--listen", "127.0.0.1:9999", "--read-timeout", "2s"}, &stderr)
	if code2 != -1 {
		t.Fatalf("expected override parse success, got code=%d stderr=%s", code2, stderr.String())
	}
	if opts2.listen != "127.0.0.1:9999" || opts2.readTimeout != 2*time.Second {
		t.Fatalf("override failed: %+v", opts2)
	}

	// CHEF_BRIDGE_CONFIG env var loads config when --config is omitted.
	t.Setenv(EnvBridgeConfig, cfgPath)
	stderr.Reset()
	opts3, code3 := parseServeWebhookOptions(nil, &stderr)
	if code3 != -1 || opts3.listen != "127.0.0.1:0" {
		t.Fatalf("env config failed: code=%d opts=%+v stderr=%s", code3, opts3, stderr.String())
	}

	// Reject unknown fields and unsupported schema_version.
	badPath := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(badPath, []byte(`{"schema_version":2,"listen":"127.0.0.1:0"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	stderr.Reset()
	if _, code := parseServeWebhookOptions([]string{"--config", badPath}, &stderr); code != 1 {
		t.Fatalf("expected failure for schema_version=2, got code=%d", code)
	}
	if err := os.WriteFile(badPath, []byte(`{"schema_version":1,"unknown_field":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	stderr.Reset()
	if _, code := parseServeWebhookOptions([]string{"--config", badPath}, &stderr); code != 1 {
		t.Fatalf("expected failure for unknown_field, got code=%d", code)
	}
}
