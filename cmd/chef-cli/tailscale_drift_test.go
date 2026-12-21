package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/tailscaledrift"
)

func TestTailscaleDriftCLIAndInsightPipeline(t *testing.T) {
	isolateEnv(t)
	setVersion(t, "1.4.0")

	dir := t.TempDir()
	desiredPath := filepath.Join(dir, "desired.hujson")
	if err := os.WriteFile(desiredPath, []byte(`{"grants":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	planPath := filepath.Join(dir, "plan.json")
	if err := os.WriteFile(planPath, []byte(`{"contract":"tailscale-plan-v1","etag":"\"v1\"","policyDigest":"stale"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/tailscale/devices":
			_, _ = w.Write([]byte(`{"devices":[{"id":"n1","hostname":"chefgroep-1","name":"chefgroep-1.tail86a8f2.ts.net","os":"linux","online":true,"updateAvailable":true,"keyExpiryDisabled":false,"expires":"2027-01-28T00:00:00Z","tags":["tag:ci-worker"]}]}`))
		case "/v1/tailscale/policy":
			_, _ = w.Write([]byte(`{"policy":"{\"grants\":[{\"dst\":[\"joep-ubuntu-retired\"]}]}","etag":"\"v2\""}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	t.Setenv("TS_TEST_TOKEN", "scoped-read-token")
	stdout, stderr, err := runCLI(t, []string{
		"tailscale-drift",
		"--auth-origin", srv.URL,
		"--token-env", "TS_TEST_TOKEN",
		"--desired-policy", desiredPath,
		"--plan", planPath,
	}, "")
	if err != nil {
		t.Fatalf("tailscale-drift failed: %v (stderr=%s)", err, stderr)
	}
	var report tailscaledrift.Report
	if err := json.Unmarshal([]byte(stdout), &report); err != nil {
		t.Fatalf("unmarshal report: %v\n%s", err, stdout)
	}
	if report.Summary.TotalFindings != 3 {
		t.Fatalf("TotalFindings = %d; want 3 (update + key_expiry + policy)", report.Summary.TotalFindings)
	}
	if !strings.Contains(stderr, "chef-cli tailscale-drift:") {
		t.Errorf("missing summary stderr line: %q", stderr)
	}

	// Pipe stdout directly into `chef-cli insight` (dry-run) to verify end-to-end compatibility.
	insightOut, _, err := runCLI(t, []string{"insight", "--repo", "GroepOnline/Smart-load-orchestra"}, stdout)
	if err != nil {
		t.Fatalf("chef-cli insight failed on tailscale-drift output: %v", err)
	}
	var sum summary
	if err := json.Unmarshal([]byte(insightOut), &sum); err != nil {
		t.Fatalf("decode insight summary: %v\n%s", err, insightOut)
	}
	if sum.Events != 3 || sum.Insights != 3 || sum.Created != 3 {
		t.Fatalf("unexpected insight summary: %+v", sum)
	}

	// Verify --fail-on-drift returns non-zero when findings exist.
	if _, _, err := runCLI(t, []string{
		"tailscale-drift",
		"--auth-origin", srv.URL,
		"--token-env", "TS_TEST_TOKEN",
		"--fail-on-drift",
	}, ""); err == nil {
		t.Fatal("expected error with --fail-on-drift when findings exist")
	}
}

func TestTailscaleDriftValidationErrors(t *testing.T) {
	isolateEnv(t)
	if _, _, err := runCLI(t, []string{"tailscale-drift", "-h"}, ""); err != nil {
		t.Errorf("tailscale-drift -h = %v; want nil", err)
	}
	if _, _, err := runCLI(t, []string{"tailscale-drift", "--auth-origin", "https://auth.example.test"}, ""); err == nil {
		t.Error("expected error when token env is unset")
	}
	t.Setenv(envAuthToken, "tok")
	if _, _, err := runCLI(t, []string{"tailscale-drift", "--auth-origin", "https://auth.example.test", "--expiry-warn-days", "0"}, ""); err == nil {
		t.Error("expected error for non-positive --expiry-warn-days")
	}
	if _, _, err := runCLI(t, []string{"tailscale-drift", "--auth-origin", "https://auth.example.test", "extra"}, ""); err == nil {
		t.Error("expected error for unexpected positional args")
	}
}
