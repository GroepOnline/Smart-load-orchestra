package cliapp

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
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
		action := "cancel"
		if strings.HasSuffix(r.URL.Path, "/retry") {
			action = "retry"
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"action":"`+action+`","dry_run":true,"requested":2,"matched":2,"succeeded":2,"already_inactive":0,"skipped":0,"failed":0,"truncated":false,"results":[]}`)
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

func TestJobBulkReportPartialFailureAndSuccessExitCodes(t *testing.T) {
	isolateEnv(t)
	var (
		mu       sync.Mutex
		respBody string
	)
	setResp := func(body string) {
		mu.Lock()
		respBody = body
		mu.Unlock()
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		body := respBody
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, body)
	}))
	defer server.Close()

	// Bulk cancel and bulk retry write raw JSON to stdout and exit non-zero when failed > 0.
	for _, action := range []string{"cancel", "retry"} {
		payload := `{"action":"` + action + `","dry_run":false,"requested":2,"matched":2,"succeeded":1,"already_inactive":0,"skipped":0,"failed":1,"truncated":true,"next_cursor":"job_02","results":[{"job_id":"job_01","status":"succeeded"},{"job_id":"job_02","status":"failed","error_detail":"conflict"}]}`
		setResp(payload)
		out, _, err := runCLI(t, []string{"job", action, "--ids", "job_01,job_02", "--endpoint", server.URL}, "")
		if err == nil {
			t.Fatalf("bulk %s with failed=1: got nil error, want non-zero error", action)
		}
		if strings.TrimSpace(out) != payload {
			t.Fatalf("bulk %s stdout = %q; want exact JSON %q", action, strings.TrimSpace(out), payload)
		}
		if !strings.Contains(err.Error(), "bulk job "+action+": 1 of 2 jobs failed") {
			t.Fatalf("bulk %s error = %v; want failure summary", action, err)
		}
		if !strings.Contains(err.Error(), "--cursor job_02") {
			t.Fatalf("bulk %s error = %v; want truncated --cursor hint", action, err)
		}
		if strings.Contains(err.Error(), "retry safely with --idempotency-key") {
			t.Fatalf("bulk %s partial failure unexpectedly included replay hint: %v", action, err)
		}
	}

	// Bulk cancel and bulk retry exit 0 when failed == 0, including skipped > 0 and already_inactive > 0.
	for _, action := range []string{"cancel", "retry"} {
		payload := `{"action":"` + action + `","dry_run":false,"requested":3,"matched":3,"succeeded":1,"already_inactive":1,"skipped":1,"failed":0,"truncated":false,"results":[]}`
		setResp(payload)
		out, errOut, err := runCLI(t, []string{"job", action, "--ids", "job_01,job_02,job_03", "--endpoint", server.URL}, "")
		if err != nil {
			t.Fatalf("bulk %s with failed=0 (skipped=1, already_inactive=1): %v", action, err)
		}
		if strings.TrimSpace(out) != payload {
			t.Fatalf("bulk %s stdout = %q; want %q", action, strings.TrimSpace(out), payload)
		}
		if errOut != "" {
			t.Fatalf("bulk %s stderr = %q; want empty when not truncated", action, errOut)
		}
	}

	// Truncated report with failed == 0 exits 0 and writes a concise resume note to stderr.
	truncPayload := `{"action":"cancel","dry_run":false,"requested":2,"matched":2,"succeeded":2,"already_inactive":0,"skipped":0,"failed":0,"truncated":true,"next_cursor":"job_99","results":[]}`
	setResp(truncPayload)
	out, errOut, err := runCLI(t, []string{"job", "cancel", "--pool-id", "pool-1", "--yes", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("truncated bulk cancel with failed=0: %v", err)
	}
	if strings.TrimSpace(out) != truncPayload {
		t.Fatalf("truncated bulk cancel stdout = %q; want %q", strings.TrimSpace(out), truncPayload)
	}
	if !strings.Contains(errOut, "truncated") || !strings.Contains(errOut, "--cursor job_99") {
		t.Fatalf("truncated bulk cancel stderr = %q; want resume cursor note", errOut)
	}

	// Truncated report with failed == 0 and no next_cursor fails non-zero with generated key hint.
	truncNoCursorPayload := `{"action":"retry","dry_run":false,"requested":2,"matched":2,"succeeded":2,"already_inactive":0,"skipped":0,"failed":0,"truncated":true,"results":[]}`
	setResp(truncNoCursorPayload)
	out, _, err = runCLI(t, []string{"job", "retry", "--pool-id", "pool-1", "--yes", "--endpoint", server.URL}, "")
	if err == nil || !strings.Contains(err.Error(), "truncated without a resume cursor") || !strings.Contains(err.Error(), "retry safely with --idempotency-key cli-bulk-retry-") {
		t.Fatalf("truncated without cursor err = %v; want error with replay hint", err)
	}
	if strings.TrimSpace(out) != truncNoCursorPayload {
		t.Fatalf("truncated without cursor stdout = %q; want %q", strings.TrimSpace(out), truncNoCursorPayload)
	}

	// Explicit --ids with nonexistent + failing job IDs uses Requested (4), not Matched (2), as denominator,
	// and preserves the truncated-without-cursor warning on the failure path.
	nonexistentPayload := `{"action":"retry","dry_run":false,"requested":4,"matched":2,"succeeded":0,"already_inactive":0,"skipped":0,"failed":4,"truncated":true,"results":[{"job_id":"job_01","status":"failed","error_detail":"conflict"},{"job_id":"job_02","status":"failed","error_detail":"conflict"},{"job_id":"job_missing_1","status":"failed","error_detail":"not found"},{"job_id":"job_missing_2","status":"failed","error_detail":"not found"}]}`
	setResp(nonexistentPayload)
	out, _, err = runCLI(t, []string{"job", "retry", "--ids", "job_01,job_02,job_missing_1,job_missing_2", "--endpoint", server.URL}, "")
	if err == nil || !strings.Contains(err.Error(), "bulk job retry: 4 of 4 jobs failed") || !strings.Contains(err.Error(), "truncated without a resume cursor") {
		t.Fatalf("explicit --ids nonexistent+failing err = %v; want '4 of 4 jobs failed' and truncated warning", err)
	}
	if strings.TrimSpace(out) != nonexistentPayload {
		t.Fatalf("explicit --ids nonexistent+failing stdout = %q; want %q", strings.TrimSpace(out), nonexistentPayload)
	}
}

func TestJobBulkMalformedHTTP200PreservesIdempotencyKeyHint(t *testing.T) {
	isolateEnv(t)
	var (
		mu       sync.Mutex
		respBody string
		lastKey  string
	)
	getLastKey := func() string {
		mu.Lock()
		defer mu.Unlock()
		return lastKey
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		body := respBody
		lastKey = r.Header.Get("Idempotency-Key")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, body)
	}))
	defer server.Close()

	for _, malformed := range []string{
		`{"failed":`,
		`null`,
		`[]`,
		`{}`,
		`{"error":"gateway"}`,
		`{"action":"retry","dry_run":false,"requested":1,"matched":1,"succeeded":1,"already_inactive":0,"skipped":0,"failed":null,"truncated":false,"results":[]}`,
		`{"action":"retry","dry_run":false,"requested":1,"matched":1,"succeeded":1,"already_inactive":0,"skipped":0,"failed":0,"truncated":false,"results":null}`,
		`{"action":"cancel","dry_run":false,"requested":1,"matched":1,"succeeded":1,"already_inactive":0,"skipped":0,"failed":0,"truncated":false,"results":[]}`,
		`{"action":"retry","dry_run":false,"requested":1,"matched":1,"succeeded":1,"already_inactive":0,"skipped":0,"failed":-1,"truncated":false,"results":[]}`,
	} {
		mu.Lock()
		respBody = malformed
		mu.Unlock()

		// Non-dry-run with generated key writes raw body to stdout, exits non-zero, and preserves generated key.
		out, _, err := runCLI(t, []string{"job", "retry", "--ids", "job_01", "--endpoint", server.URL}, "")
		wantHint := "retry safely with --idempotency-key " + getLastKey()
		if err == nil || !strings.Contains(err.Error(), "decode bulk retry report") || !strings.Contains(err.Error(), wantHint) {
			t.Fatalf("malformed %q err = %v; want decode error with %q", malformed, err, wantHint)
		}
		if strings.TrimSpace(out) != malformed {
			t.Fatalf("malformed %q stdout = %q; want raw body written before error", malformed, strings.TrimSpace(out))
		}

		// --dry-run omits replay hint even on malformed JSON.
		_, _, err = runCLI(t, []string{"job", "retry", "--ids", "job_01", "--dry-run", "--endpoint", server.URL}, "")
		if err == nil || !strings.Contains(err.Error(), "decode bulk retry report") || strings.Contains(err.Error(), "retry safely") {
			t.Fatalf("dry-run malformed %q err = %v; want decode error without replay hint", malformed, err)
		}

		// Explicit --idempotency-key omits generated replay hint.
		_, _, err = runCLI(t, []string{"job", "retry", "--ids", "job_01", "--idempotency-key", "explicit-k1", "--endpoint", server.URL}, "")
		if err == nil || !strings.Contains(err.Error(), "decode bulk retry report") || strings.Contains(err.Error(), "retry safely") {
			t.Fatalf("explicit-key malformed %q err = %v; want decode error without replay hint", malformed, err)
		}
	}
}

func TestJobActionKeyHintsOnRetryableStatusDryRunAndWriteErrors(t *testing.T) {
	isolateEnv(t)
	var (
		mu         sync.Mutex
		statusCode int
		lastKey    string
	)
	getLastKey := func() string {
		mu.Lock()
		defer mu.Unlock()
		return lastKey
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		code := statusCode
		lastKey = r.Header.Get("Idempotency-Key")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		if code >= 200 && code < 300 {
			_, _ = io.WriteString(w, `{"action":"retry","dry_run":false,"requested":1,"matched":1,"succeeded":1,"already_inactive":0,"skipped":0,"failed":0,"truncated":false,"results":[]}`)
			return
		}
		_, _ = io.WriteString(w, `{"title":"Error","detail":"status test"}`)
	}))
	defer server.Close()

	// Retryable HTTP 408, 429, and 5xx preserve generated --idempotency-key on non-dry-run,
	// and omit the hint on --dry-run.
	for _, code := range []int{http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusServiceUnavailable} {
		mu.Lock()
		statusCode = code
		mu.Unlock()

		_, _, err := runCLI(t, []string{"job", "retry", "--ids", "job_01", "--endpoint", server.URL}, "")
		wantHint := "retry safely with --idempotency-key " + getLastKey()
		if err == nil || !strings.Contains(err.Error(), strconv.Itoa(code)) || !strings.Contains(err.Error(), wantHint) {
			t.Errorf("bulk retry status %d err = %v; want %d with %q", code, err, code, wantHint)
		}

		_, _, err = runCLI(t, []string{"job", "retry", "job_01", "--endpoint", server.URL}, "")
		wantHint = "retry safely with --idempotency-key " + getLastKey()
		if err == nil || !strings.Contains(err.Error(), strconv.Itoa(code)) || !strings.Contains(err.Error(), wantHint) {
			t.Errorf("single retry status %d err = %v; want %d with %q", code, err, code, wantHint)
		}

		_, _, err = runCLI(t, []string{"job", "retry", "--ids", "job_01", "--dry-run", "--endpoint", server.URL}, "")
		if err == nil || !strings.Contains(err.Error(), strconv.Itoa(code)) || strings.Contains(err.Error(), "retry safely") {
			t.Errorf("dry-run bulk retry status %d err = %v; want %d without replay hint", code, err, code)
		}
	}

	// Non-retryable 4xx responses omit the generated --idempotency-key hint.
	for _, code := range []int{
		http.StatusBadRequest,
		http.StatusForbidden,
		http.StatusNotFound,
		http.StatusConflict,
		http.StatusPreconditionFailed,
		http.StatusUnprocessableEntity,
	} {
		mu.Lock()
		statusCode = code
		mu.Unlock()

		_, _, err := runCLI(t, []string{"job", "retry", "--ids", "job_01", "--endpoint", server.URL}, "")
		if err == nil || !strings.Contains(err.Error(), strconv.Itoa(code)) {
			t.Errorf("status %d err = %v; want error containing %d", code, err, code)
		}
		if strings.Contains(err.Error(), "retry safely") || strings.Contains(err.Error(), "--idempotency-key") {
			t.Errorf("status %d unexpectedly included replay hint: %v", code, err)
		}
	}

	// Stdout write error on HTTP 200 preserves generated key on non-dry-run and omits it on --dry-run.
	mu.Lock()
	statusCode = http.StatusOK
	mu.Unlock()
	errStdoutWrite := errors.New("stdout broken pipe")
	var stderr bytes.Buffer
	err := run(
		[]string{"job", "retry", "--ids", "job_01", "--endpoint", server.URL},
		strings.NewReader(""),
		failingWriter{err: errStdoutWrite},
		&stderr,
	)
	wantHint := "retry safely with --idempotency-key " + getLastKey()
	if !errors.Is(err, errStdoutWrite) || !strings.Contains(err.Error(), wantHint) {
		t.Fatalf("stdout write error = %v; want wrapped %v with %q", err, errStdoutWrite, wantHint)
	}

	stderr.Reset()
	err = run(
		[]string{"job", "retry", "--ids", "job_01", "--dry-run", "--endpoint", server.URL},
		strings.NewReader(""),
		failingWriter{err: errStdoutWrite},
		&stderr,
	)
	if !errors.Is(err, errStdoutWrite) || strings.Contains(err.Error(), "retry safely") {
		t.Fatalf("dry-run stdout write error = %v; want wrapped %v without replay hint", err, errStdoutWrite)
	}

	// Transport error preserves generated key on non-dry-run and omits it on --dry-run.
	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := closed.URL
	closed.Close()
	if _, _, err := runCLI(t, []string{"job", "retry", "--ids", "job_01", "--endpoint", closedURL}, ""); err == nil || !strings.Contains(err.Error(), "retry safely with --idempotency-key cli-bulk-retry-") {
		t.Fatalf("transport error = %v; want generated key hint", err)
	}
	if _, _, err := runCLI(t, []string{"job", "retry", "--ids", "job_01", "--dry-run", "--endpoint", closedURL}, ""); err == nil || strings.Contains(err.Error(), "retry safely") {
		t.Fatalf("dry-run transport error = %v; want error without replay hint", err)
	}
}
