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
		body        bulkJobCLIRequest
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
		var parsed bulkJobCLIRequest
		_ = json.Unmarshal(raw, &parsed)
		mu.Lock()
		got = captured{
			method:      r.Method,
			path:        r.URL.Path,
			query:       r.URL.RawQuery,
			key:         r.Header.Get("Idempotency-Key"),
			contentType: r.Header.Get("Content-Type"),
			body:        parsed,
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"dry_run":false,"requested":2,"matched":2,"succeeded":2,"failed":0,"truncated":false,"results":[]}`)
	}))
	defer server.Close()

	// Filter dry-run does NOT require --yes.
	out, _, err := runCLI(t, []string{
		"job", "cancel", "--pool-id", "pool-eu-1", "--state", "running", "--dry-run", "--limit", "25", "--reason", "degraded pool", "--endpoint", server.URL,
	}, "")
	if err != nil {
		t.Fatalf("bulk cancel dry-run: %v", err)
	}
	if !strings.Contains(out, `"succeeded":2`) {
		t.Fatalf("unexpected output: %q", out)
	}
	req := lastReq()
	if req.method != http.MethodPost || req.path != "/v1/control/jobs/bulk/cancel" || req.query != "dry_run=true" || req.contentType != "application/json" {
		t.Fatalf("unexpected dry-run request: %+v", req)
	}
	if req.body.Filter == nil || *req.body.Filter.PoolID != "pool-eu-1" || *req.body.Filter.State != "running" || req.body.Limit != 25 || req.body.Reason != "degraded pool" {
		t.Fatalf("unexpected dry-run body: %+v", req.body)
	}
	if !strings.HasPrefix(req.key, "cli-bulk-cancel-") {
		t.Fatalf("key = %q; want cli-bulk-cancel-*", req.key)
	}
	dryKey := req.key

	// Filter live cancel with --yes and deterministic key check.
	if _, _, err := runCLI(t, []string{
		"job", "cancel", "--pool-id", "pool-eu-1", "--state", "running", "--yes", "--reason", "degraded pool", "--endpoint", server.URL,
	}, ""); err != nil {
		t.Fatalf("bulk cancel live: %v", err)
	}
	req = lastReq()
	if req.query != "" || req.key == dryKey || !strings.HasPrefix(req.key, "cli-bulk-cancel-") {
		t.Fatalf("live cancel request = %+v (dryKey=%q)", req, dryKey)
	}
	liveKey := req.key
	if _, _, err := runCLI(t, []string{
		"job", "cancel", "--pool-id", "pool-eu-1", "--state", "running", "--yes", "--reason", "degraded pool", "--endpoint", server.URL,
	}, ""); err != nil {
		t.Fatalf("second bulk cancel live: %v", err)
	}
	if req = lastReq(); req.key != liveKey {
		t.Fatalf("deterministic bulk cancel key drifted: got %q want %q", req.key, liveKey)
	}

	// Explicit --ids retry (comma-separated and repeated) with expected-dispatch-mode.
	if _, _, err := runCLI(t, []string{
		"job", "retry", "--ids", "job_01,job_02", "--ids", "job_03", "--expected-dispatch-mode", "live", "--idempotency-key", "bulk-retry-k1", "--endpoint", server.URL,
	}, ""); err != nil {
		t.Fatalf("bulk retry --ids: %v", err)
	}
	req = lastReq()
	if req.path != "/v1/control/jobs/bulk/retry" || req.query != "expected_dispatch_mode=live" || req.key != "bulk-retry-k1" {
		t.Fatalf("bulk retry request = %+v", req)
	}
	if len(req.body.JobIDs) != 3 || req.body.JobIDs[0] != "job_01" || req.body.JobIDs[2] != "job_03" {
		t.Fatalf("bulk retry job_ids = %+v", req.body.JobIDs)
	}

	// Filter retry with repository-id, tenant-id, cursor, and leading --reason before subcommand.
	if _, _, err := runCLI(t, []string{
		"job", "--reason", "post-fix", "retry", "--repository-id", "42", "--tenant-id", "t-1", "--cursor", "job_00", "--yes", "--endpoint", server.URL,
	}, ""); err != nil {
		t.Fatalf("bulk retry filter: %v", err)
	}
	req = lastReq()
	if req.path != "/v1/control/jobs/bulk/retry" || req.body.Filter == nil || *req.body.Filter.RepositoryID != 42 ||
		*req.body.Filter.TenantID != "t-1" || req.body.Cursor != "job_00" || req.body.Reason != "post-fix" || !strings.HasPrefix(req.key, "cli-bulk-retry-") {
		t.Fatalf("bulk retry filter request = %+v", req)
	}
}

func TestJobBulkValidationRejectsUnsafeAndInvalidCombinations(t *testing.T) {
	isolateEnv(t)
	noRequestServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected HTTP request during CLI validation: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer noRequestServer.Close()

	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"job", "cancel", "--pool-id", "pool-1", "--endpoint", noRequestServer.URL}, "requires --yes"},
		{[]string{"job", "retry", "--repository-id", "42", "--endpoint", noRequestServer.URL}, "requires --yes"},
		{[]string{"job", "cancel", "--ids", "job_01", "--pool-id", "pool-1", "--yes", "--endpoint", noRequestServer.URL}, "either --ids or filter flags"},
		{[]string{"job", "cancel", "job_01", "--ids", "job_02", "--endpoint", noRequestServer.URL}, "does not accept positional arguments"},
		{[]string{"job", "cancel", "--yes", "--endpoint", noRequestServer.URL}, "bulk flags require --ids or at least one filter"},
		{[]string{"job", "cancel", "--ids", "job_01", "--cursor", "job_00", "--endpoint", noRequestServer.URL}, "--cursor is only supported with filter"},
		{[]string{"job", "cancel", "--ids", "../bad", "--endpoint", noRequestServer.URL}, "invalid job id"},
		{[]string{"job", "cancel", "--state", "bogus", "--dry-run", "--endpoint", noRequestServer.URL}, "invalid --state"},
		{[]string{"job", "cancel", "--repository-id", "0", "--dry-run", "--endpoint", noRequestServer.URL}, "--repository-id must be a positive integer"},
		{[]string{"job", "cancel", "--pool-id", "   ", "--dry-run", "--endpoint", noRequestServer.URL}, "--pool-id must not be empty"},
		{[]string{"job", "cancel", "--tenant-id", "   ", "--dry-run", "--endpoint", noRequestServer.URL}, "--tenant-id must not be empty"},
		{[]string{"job", "cancel", "--ids", "job_01", "--limit", "0", "--endpoint", noRequestServer.URL}, "--limit must be at least 1"},
	} {
		_, _, err := runCLI(t, tc.args, "")
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v err = %v; want error containing %q", tc.args, err, tc.want)
		}
	}

	// Transport error with generated bulk retry key includes replay hint.
	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := closed.URL
	closed.Close()
	if _, _, err := runCLI(t, []string{"job", "retry", "--ids", "job_01", "--endpoint", closedURL}, ""); err == nil || !strings.Contains(err.Error(), "--idempotency-key cli-bulk-retry-") {
		t.Fatalf("bulk retry transport err = %v; want --idempotency-key cli-bulk-retry-* hint", err)
	}
}
