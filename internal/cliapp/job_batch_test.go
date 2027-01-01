package cliapp

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestJobBatchCommandMatrixPayloadStdinAndIdempotencyKey(t *testing.T) {
	var gotMethod, gotPath, gotQuery, gotIdem string
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
		gotIdem = r.Header.Get("Idempotency-Key")
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &gotBody)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"items":[{"key":"test[go=1.26,os=linux]","job":{"id":"job_01J00000000000000000000001","state":"queued"}}]}`))
	}))
	defer srv.Close()

	input := `{
		"items": [
			{
				"key": "test",
				"matrix": {
					"dimensions": {"os": ["linux"], "go": ["1.26"]},
					"fail_fast": true,
					"max_parallel": 2
				},
				"job": {
					"tenant_id": "t1",
					"pool_id": "polp_01J00000000000000000000001",
					"source_id": "src_01J00000000000000000000001",
					"profile_id": "prf_01J00000000000000000000001",
					"trust_tier": "standard",
					"handoff_mode": "jit_ephemeral",
					"estimated_units": 1
				}
			}
		]
	}`

	var stdout, stderr bytes.Buffer
	err := run([]string{
		"job", "batch",
		"--endpoint", srv.URL,
		"-f", "-",
		"--idempotency-key", "cli-matrix-batch-1",
	}, strings.NewReader(input), &stdout, &stderr)
	if err != nil {
		t.Fatalf("job batch err=%v stderr=%s", err, stderr.String())
	}
	if gotMethod != http.MethodPost || gotPath != "/v1/control/jobs/batch" || gotQuery != "" || gotIdem != "cli-matrix-batch-1" {
		t.Fatalf("request = (%s %s?%s idem=%q)", gotMethod, gotPath, gotQuery, gotIdem)
	}
	items, ok := gotBody["items"].([]any)
	if !ok || len(items) != 1 {
		t.Fatalf("sent items = %#v, want 1 item", gotBody["items"])
	}
	if !strings.Contains(stdout.String(), "test[go=1.26,os=linux]") {
		t.Fatalf("stdout = %q, want expanded matrix key", stdout.String())
	}
}

func TestJobBatchCommandDryRunAndFile(t *testing.T) {
	var gotQuery, gotIdem string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.RawQuery
		gotIdem = r.Header.Get("Idempotency-Key")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"items":[]}`))
	}))
	defer srv.Close()

	dir := t.TempDir()
	path := filepath.Join(dir, "batch.json")
	if err := os.WriteFile(path, []byte(`{"items":[{"key":"a","job":{"tenant_id":"t1"}}]}`), 0o600); err != nil {
		t.Fatalf("write batch.json: %v", err)
	}

	var stdout, stderr bytes.Buffer
	err := run([]string{
		"job", "batch",
		"--endpoint", srv.URL,
		"--file", path,
		"--dry-run",
		"--expected-dispatch-mode", "live",
	}, strings.NewReader(""), &stdout, &stderr)
	if err != nil {
		t.Fatalf("job batch --dry-run err=%v stderr=%s", err, stderr.String())
	}
	if !strings.Contains(gotQuery, "dry_run=true") || !strings.Contains(gotQuery, "expected_dispatch_mode=live") {
		t.Fatalf("query = %q, want dry_run=true and expected_dispatch_mode=live", gotQuery)
	}
	if gotIdem == "" {
		t.Fatal("expected auto-generated Idempotency-Key header")
	}
}

func TestJobBatchCommandValidationErrors(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if err := run([]string{"job", "batch", "--endpoint", "http://127.0.0.1:1"}, strings.NewReader(""), &stdout, &stderr); err == nil || !strings.Contains(err.Error(), "--file") {
		t.Fatalf("missing --file err = %v, want --file error", err)
	}
	if err := run([]string{"job", "batch", "--endpoint", "http://127.0.0.1:1", "-f", "-"}, strings.NewReader(`{"items":[]}`), &stdout, &stderr); err == nil || !strings.Contains(err.Error(), "non-empty items") {
		t.Fatalf("empty items err = %v, want non-empty items error", err)
	}
}
