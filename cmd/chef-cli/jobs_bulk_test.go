package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestJobBulkCancelAndRetryCommands(t *testing.T) {
	isolateEnv(t)
	type captured struct {
		method      string
		path        string
		query       string
		key         string
		contentType string
		body        cliBulkJobRequest
	}
	var (
		mu  sync.Mutex
		got captured
	)
	lastReq := func() captured {
		mu.Lock()
		defer mu.Unlock()
		return got
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var decoded cliBulkJobRequest
		_ = json.Unmarshal(raw, &decoded)
		mu.Lock()
		got = captured{
			method:      r.Method,
			path:        r.URL.Path,
			query:       r.URL.RawQuery,
			key:         r.Header.Get("Idempotency-Key"),
			contentType: r.Header.Get("Content-Type"),
			body:        decoded,
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"action":"cancel","dry_run":true,"requested":2,"matched":2,"succeeded":2,"already_inactive":0,"skipped":0,"failed":0,"truncated":false,"results":[]}`)
	}))
	defer server.Close()

	// Filter dry-run does not require --yes.
	out, _, err := runCLI(t, []string{
		"job", "cancel",
		"--pool-id", "pool-eu-1",
		"--state", "running",
		"--limit", "25",
		"--dry-run",
		"--endpoint", server.URL,
	}, "")
	if err != nil {
		t.Fatalf("bulk cancel filter dry-run: %v", err)
	}
	if !strings.Contains(out, `"succeeded":2`) {
		t.Fatalf("unexpected output: %q", out)
	}
	req := lastReq()
	if req.method != http.MethodPost || req.path != "/v1/control/jobs/bulk/cancel" || req.query != "dry_run=true" || req.contentType != "application/json" {
		t.Fatalf("unexpected bulk cancel request: %+v", req)
	}
	if req.body.Filter == nil || req.body.Filter.PoolID != "pool-eu-1" || req.body.Filter.State != "running" || req.body.Limit != 25 {
		t.Fatalf("unexpected bulk cancel filter body: %+v", req.body)
	}
	if !strings.HasPrefix(req.key, "cli-bulk-cancel-") {
		t.Fatalf("unexpected default bulk cancel key: %q", req.key)
	}
	firstKey := req.key

	// Re-running the same bulk cancel derives the exact same deterministic key.
	if _, _, err := runCLI(t, []string{
		"job", "cancel",
		"--pool-id", "pool-eu-1",
		"--state", "running",
		"--limit", "25",
		"--dry-run",
		"--endpoint", server.URL,
	}, ""); err != nil {
		t.Fatalf("repeat bulk cancel filter dry-run: %v", err)
	}
	if req = lastReq(); req.key != firstKey {
		t.Fatalf("second bulk cancel key = %q; want %q", req.key, firstKey)
	}

	// Filter mutation with --yes and --reason succeeds.
	if _, _, err := runCLI(t, []string{
		"job", "cancel",
		"--pool-id", "pool-eu-1",
		"--tenant-id", "tenant-1",
		"--repository-id", "99",
		"--cursor", "job_01",
		"--reason", "pool incident",
		"--yes",
		"--idempotency-key", "bulk-k1",
		"--endpoint", server.URL,
	}, ""); err != nil {
		t.Fatalf("bulk cancel filter --yes: %v", err)
	}
	req = lastReq()
	if req.path != "/v1/control/jobs/bulk/cancel" || req.query != "" || req.key != "bulk-k1" {
		t.Fatalf("unexpected bulk cancel --yes request: %+v", req)
	}
	if req.body.Filter == nil || req.body.Filter.TenantID != "tenant-1" || req.body.Filter.RepositoryID != 99 || req.body.Cursor != "job_01" || req.body.Reason != "pool incident" {
		t.Fatalf("unexpected bulk cancel --yes body: %+v", req.body)
	}

	// Explicit --ids retry with --expected-dispatch-mode.
	if _, _, err := runCLI(t, []string{
		"job", "retry",
		"--ids", "job_02,job_01",
		"--ids", "job_01",
		"--expected-dispatch-mode", "live",
		"--reason", "fix deployed",
		"--endpoint", server.URL,
	}, ""); err != nil {
		t.Fatalf("bulk retry --ids: %v", err)
	}
	req = lastReq()
	if req.path != "/v1/control/jobs/bulk/retry" || req.query != "expected_dispatch_mode=live" || !strings.HasPrefix(req.key, "cli-bulk-retry-") {
		t.Fatalf("unexpected bulk retry request: %+v", req)
	}
	if len(req.body.JobIDs) != 2 || req.body.JobIDs[0] != "job_01" || req.body.JobIDs[1] != "job_02" || req.body.Reason != "fix deployed" {
		t.Fatalf("unexpected bulk retry body: %+v", req.body)
	}

	// Leading bulk flags before action subcommand still dispatch cleanly.
	if _, _, err := runCLI(t, []string{
		"job", "--endpoint", server.URL, "--ids", "job_01", "cancel",
	}, ""); err != nil {
		t.Fatalf("leading --ids bulk cancel: %v", err)
	}
	if req = lastReq(); req.path != "/v1/control/jobs/bulk/cancel" || len(req.body.JobIDs) != 1 || req.body.JobIDs[0] != "job_01" {
		t.Fatalf("unexpected leading-flag bulk cancel request: %+v", req)
	}

	// Multi-byte UTF-8 --reason up to 512 runes (> 512 bytes) is accepted.
	utf8Reason := strings.Repeat("é", 512)
	if _, _, err := runCLI(t, []string{
		"job", "cancel",
		"--ids", "job_01",
		"--reason", utf8Reason,
		"--endpoint", server.URL,
	}, ""); err != nil {
		t.Fatalf("bulk cancel with 512-rune UTF-8 reason: %v", err)
	}
	if req = lastReq(); req.body.Reason != utf8Reason {
		t.Fatalf("UTF-8 reason length = %d; want %d", len(req.body.Reason), len(utf8Reason))
	}
}

func TestJobBulkValidationRefusesUnsafeOrInvalidInvocations(t *testing.T) {
	isolateEnv(t)
	noRequestServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected HTTP request during bulk CLI validation: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer noRequestServer.Close()

	for _, tc := range []struct {
		args []string
		want string
	}{
		{
			args: []string{"job", "cancel", "--pool-id", "pool-1", "--endpoint", noRequestServer.URL},
			want: "requires --yes or --dry-run",
		},
		{
			args: []string{"job", "retry", "--state", "failed", "--endpoint", noRequestServer.URL},
			want: "requires --yes or --dry-run",
		},
		{
			args: []string{"job", "cancel", "job_01", "--ids", "job_02", "--endpoint", noRequestServer.URL},
			want: "cannot combine positional job id with bulk flags",
		},
		{
			args: []string{"job", "cancel", "--ids", "job_01", "--pool-id", "pool-1", "--yes", "--endpoint", noRequestServer.URL},
			want: "either --ids or filter flags, not both",
		},
		{
			args: []string{"job", "cancel", "--reason", "oops", "--endpoint", noRequestServer.URL},
			want: "requires a job id, --ids, or at least one filter flag",
		},
		{
			args: []string{"job", "cancel", "--ids", "job_01", "--cursor", "job_01", "--endpoint", noRequestServer.URL},
			want: "--cursor is only supported with filter flags",
		},
		{
			args: []string{"job", "cancel", "--pool-id", "pool-1", "--limit", "0", "--dry-run", "--endpoint", noRequestServer.URL},
			want: "--limit must be at least 1",
		},
		{
			args: []string{"job", "cancel", "--state", "bogus", "--dry-run", "--endpoint", noRequestServer.URL},
			want: "invalid --state",
		},
		{
			args: []string{"job", "cancel", "--repository-id", "0", "--dry-run", "--endpoint", noRequestServer.URL},
			want: "--repository-id must be a positive integer",
		},
		{
			args: []string{"job", "cancel", "--ids", "../bad", "--endpoint", noRequestServer.URL},
			want: `invalid job id "../bad"`,
		},
		{
			args: []string{"job", "cancel", "--ids", "job_01", "--reason", strings.Repeat("é", 513), "--endpoint", noRequestServer.URL},
			want: "--reason must be at most 512 characters",
		},
	} {
		_, _, err := runCLI(t, tc.args, "")
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v err = %v; want error containing %q", tc.args, err, tc.want)
		}
	}
}
