package cliapp

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const sampleJobDiagnosticsJSON = `{
  "job_id": "job_01",
  "revision": 4,
  "state": "failed",
  "pool_id": "polp_01",
  "profile_id": "prf_01",
  "priority": 50,
  "created_at": "2026-01-01T00:00:00Z",
  "updated_at": "2026-01-01T00:05:00Z",
  "latest_attempt_id": "att_02",
  "cache_store_id": "csh_01",
  "service_refs": ["postgres"],
  "services": [{"name": "postgres", "image": "postgres@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "ports": [5432]}],
  "depends_on": [{"job_id": "job_up", "output_inputs": [{"key": "sha", "env": "UPSTREAM_SHA", "needs_job_id": "build", "required": true}]}],
  "outputs": {"result": "err"},
  "resolved_outputs": {"env": {"UPSTREAM_SHA": "deadbeef"}, "needs": {"build.sha": "deadbeef"}},
  "attempts": [{
    "id": "att_02",
    "revision": 2,
    "system_id": "sys_01",
    "state": "failed",
    "handoff_mode": "jit_ephemeral",
    "isolation_class": "moby-rootless",
    "created_at": "2026-01-01T00:01:00Z",
    "updated_at": "2026-01-01T00:05:00Z",
    "measured_duration_ms": 1250,
    "cache_telemetry": {"hits": 8, "misses": 2, "remote_hits": 4, "remote_misses": 1, "remote_download_bytes": 2048, "remote_upload_bytes": 512, "remote_latency_ms": 30},
    "outputs": {"step": "failed"}
  }],
  "latest_attempt_logs": [{"offset": 10, "message": "build failed: exit status 1"}],
  "log_tail_truncated": true,
  "outputs_truncated": false
}`

func TestJobInspectTableAndJSON(t *testing.T) {
	isolateEnv(t)
	var gotPath, gotQuery string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, sampleJobDiagnosticsJSON)
	}))
	defer server.Close()

	// Human-readable table summary view.
	out, _, err := runCLI(t, []string{"job", "inspect", "job_01", "--log-tail-lines", "50", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("job inspect table: %v", err)
	}
	if gotPath != "/v1/telemetry/jobs/job_01/diagnostics" || gotQuery != "log_tail_lines=50" {
		t.Fatalf("unexpected request path=%q query=%q", gotPath, gotQuery)
	}
	for _, want := range []string{
		"job_01", "csh_01", "SIDECARS", "postgres", "ports=[5432]",
		"DAG OUTPUT BINDINGS", "job_up.sha -> env:UPSTREAM_SHA, needs:build, required",
		"resolved.env.UPSTREAM_SHA = deadbeef", "80% (8/10 local, 4/5 remote)",
		"LATEST ATTEMPT LOGS (tail truncated)", "[10] build failed: exit status 1",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected %q in output:\n%s", want, out)
		}
	}

	// Valid --json output.
	jsonOut, _, err := runCLI(t, []string{"job", "--endpoint", server.URL, "inspect", "job_01", "--json"}, "")
	if err != nil {
		t.Fatalf("job inspect --json: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(jsonOut), &parsed); err != nil {
		t.Fatalf("invalid --json output: %v\n%s", err, jsonOut)
	}
	if parsed["job_id"] != "job_01" || parsed["cache_store_id"] != "csh_01" {
		t.Fatalf("unexpected parsed json: %+v", parsed)
	}
}

func TestJobInspectValidationErrors(t *testing.T) {
	isolateEnv(t)
	if _, _, err := runCLI(t, []string{"job", "inspect", "--endpoint", "http://127.0.0.1:1"}, ""); err == nil || !strings.Contains(err.Error(), "requires exactly one job id") {
		t.Fatalf("expected missing job id error, got %v", err)
	}
	if _, _, err := runCLI(t, []string{"job", "inspect", "job_01", "--log-tail-lines", "500", "--endpoint", "http://127.0.0.1:1"}, ""); err == nil || !strings.Contains(err.Error(), "must be in [0, 200]") {
		t.Fatalf("expected bounds error, got %v", err)
	}
}
