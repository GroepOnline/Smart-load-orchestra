package direct

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
)

func TestLoadWebhookFileConfigAndPrecedence(t *testing.T) {
	dir := t.TempDir()
	secretPath := filepath.Join(dir, "webhook.secret")
	if err := os.WriteFile(secretPath, []byte("super-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(dir, "bridge-webhook.json")
	cfgJSON := `{
  "schema_version": 1,
  "listen": "127.0.0.1:9090",
  "path": "/github/workflow_job",
  "policy_path": "canary-policy.json",
  "webhook_secret_file": "webhook.secret",
  "endpoint": "http://127.0.0.1:8080",
  "read_timeout_ms": 4000,
  "write_timeout_ms": 6000,
  "idle_timeout_ms": 45000,
  "control_timeout_ms": 12000,
  "shutdown_timeout_ms": 8000
}`
	if err := os.WriteFile(cfgPath, []byte(cfgJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	var stderr bytes.Buffer
	opts, code := parseServeWebhookOptions([]string{"--config", cfgPath}, &stderr)
	if code != -1 {
		t.Fatalf("parseServeWebhookOptions(--config) code=%d stderr=%s", code, stderr.String())
	}
	if opts.listen != "127.0.0.1:9090" || opts.path != "/github/workflow_job" ||
		opts.policyPath != filepath.Join(dir, "canary-policy.json") ||
		opts.secretFile != secretPath ||
		opts.readTimeout != 4*time.Second || opts.writeTimeout != 6*time.Second ||
		opts.idleTimeout != 45*time.Second || opts.controlTimeout != 12*time.Second ||
		opts.shutdownTimeout != 8*time.Second || opts.target != "http://127.0.0.1:8080/v1/control/jobs" {
		t.Fatalf("unexpected opts from --config: %+v", opts)
	}

	// CLI flags must override --config file values.
	stderr.Reset()
	overrideOpts, code := parseServeWebhookOptions([]string{
		"--config", cfgPath,
		"--listen", "127.0.0.1:9999",
		"--read-timeout", "9s",
		"--endpoint", "http://127.0.0.1:7070",
	}, &stderr)
	if code != -1 {
		t.Fatalf("parseServeWebhookOptions(override) code=%d stderr=%s", code, stderr.String())
	}
	if overrideOpts.listen != "127.0.0.1:9999" || overrideOpts.readTimeout != 9*time.Second ||
		overrideOpts.writeTimeout != 6*time.Second || overrideOpts.target != "http://127.0.0.1:7070/v1/control/jobs" {
		t.Fatalf("CLI override precedence failed: %+v", overrideOpts)
	}

	// CHEF_BRIDGE_CONFIG env var works when --config is omitted.
	t.Setenv(EnvBridgeConfig, cfgPath)
	stderr.Reset()
	envOpts, code := parseServeWebhookOptions(nil, &stderr)
	if code != -1 || envOpts.listen != "127.0.0.1:9090" {
		t.Fatalf("env config failed: code=%d opts=%+v stderr=%s", code, envOpts, stderr.String())
	}
}

func TestLoadWebhookFileConfigRejectsInvalid(t *testing.T) {
	dir := t.TempDir()
	cases := []struct {
		name    string
		content string
		want    string
	}{
		{"unknown field", `{"schema_version":1,"listen":"127.0.0.1:8081","path":"/hook","policy_path":"p.json","read_timeout_ms":1,"write_timeout_ms":1,"idle_timeout_ms":1,"control_timeout_ms":1,"shutdown_timeout_ms":1,"extra":true}`, "unknown field"},
		{"bad schema version", `{"schema_version":2,"listen":"127.0.0.1:8081","path":"/hook","policy_path":"p.json","read_timeout_ms":1,"write_timeout_ms":1,"idle_timeout_ms":1,"control_timeout_ms":1,"shutdown_timeout_ms":1}`, "schema_version"},
		{"non-positive timeout", `{"schema_version":1,"listen":"127.0.0.1:8081","path":"/hook","policy_path":"p.json","read_timeout_ms":0,"write_timeout_ms":1,"idle_timeout_ms":1,"control_timeout_ms":1,"shutdown_timeout_ms":1}`, "read_timeout_ms"},
		{"bad path", `{"schema_version":1,"listen":"127.0.0.1:8081","path":"/healthz","policy_path":"p.json","read_timeout_ms":1,"write_timeout_ms":1,"idle_timeout_ms":1,"control_timeout_ms":1,"shutdown_timeout_ms":1}`, "path must be"},
		{"trailing json", `{"schema_version":1,"listen":"127.0.0.1:8081","path":"/hook","policy_path":"p.json","read_timeout_ms":1,"write_timeout_ms":1,"idle_timeout_ms":1,"control_timeout_ms":1,"shutdown_timeout_ms":1} {}`, "trailing data"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(dir, strings.ReplaceAll(tc.name, " ", "_")+".json")
			if err := os.WriteFile(p, []byte(tc.content), 0o600); err != nil {
				t.Fatal(err)
			}
			_, err := LoadWebhookFileConfig(p)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("LoadWebhookFileConfig(%s) err=%v, want %q", tc.name, err, tc.want)
			}
		})
	}
}

func TestCmdInitGeneratesValidFilesAndFeedsServeWebhook(t *testing.T) {
	dir := t.TempDir()
	secretPath := filepath.Join(dir, "secret.txt")
	if err := os.WriteFile(secretPath, []byte("hmac-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	code := CmdInit([]string{
		"--repo", "GroepOnline/example-service",
		"--labels", "self-hosted, linux, self-hosted",
		"--out-dir", dir,
		"--webhook-secret-file", secretPath,
		"--endpoint", "http://127.0.0.1:8080",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("CmdInit code=%d stderr=%s", code, stderr.String())
	}

	policyPath := filepath.Join(dir, "canary-policy.json")
	configPath := filepath.Join(dir, "bridge-webhook.json")

	pol, err := bridgepolicy.LoadCanaryPolicy(policyPath)
	if err != nil {
		t.Fatalf("generated canary policy invalid: %v", err)
	}
	if len(pol.Selectors) != 1 || pol.Selectors[0].Name != "GroepOnline-example-service" ||
		len(pol.Selectors[0].Repos) != 1 || pol.Selectors[0].Repos[0] != "GroepOnline/example-service" ||
		len(pol.Selectors[0].Labels) != 2 {
		t.Fatalf("unexpected generated selector: %+v", pol.Selectors)
	}

	stderr.Reset()
	opts, parseCode := parseServeWebhookOptions([]string{"--config", configPath}, &stderr)
	if parseCode != -1 {
		t.Fatalf("parseServeWebhookOptions with generated config failed: code=%d stderr=%s", parseCode, stderr.String())
	}
	if opts.policyPath != policyPath || opts.readTimeout <= 0 || opts.shutdownTimeout <= 0 {
		t.Fatalf("unexpected parsed opts from generated config: %+v", opts)
	}

	// Refuses to overwrite without --force.
	stderr.Reset()
	if code := CmdInit([]string{"--repo", "GroepOnline/example-service", "--labels", "linux", "--out-dir", dir}, &stdout, &stderr); code != 1 || !strings.Contains(stderr.String(), "--force") {
		t.Fatalf("expected overwrite refusal, got code=%d stderr=%s", code, stderr.String())
	}

	// Succeeds with --force.
	stderr.Reset()
	if code := CmdInit([]string{"--repo", "GroepOnline/example-service", "--labels", "linux", "--out-dir", dir, "--force"}, &stdout, &stderr); code != 0 {
		t.Fatalf("expected --force overwrite to succeed, got code=%d stderr=%s", code, stderr.String())
	}
}

func TestCmdInitValidationErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"missing repo", []string{"--labels", "linux"}, "--repo"},
		{"bad repo format", []string{"--repo", "not-a-slug", "--labels", "linux"}, "--repo"},
		{"missing labels", []string{"--repo", "org/repo"}, "--labels"},
		{"extra positional", []string{"--repo", "org/repo", "--labels", "linux", "extra"}, "unexpected arguments"},
		{"help", []string{"-h"}, "Usage"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out, errb bytes.Buffer
			code := CmdInit(tc.args, &out, &errb)
			wantCode := 1
			if tc.name == "help" {
				wantCode = 0
			}
			if code != wantCode || !strings.Contains(out.String()+errb.String(), tc.want) {
				t.Fatalf("CmdInit(%s) code=%d out=%q err=%q, want code=%d substr=%q", tc.name, code, out.String(), errb.String(), wantCode, tc.want)
			}
		})
	}
}
