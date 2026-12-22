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

func TestOperabilityReadCommands(t *testing.T) {
	isolateEnv(t)
	seen := map[string]int{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen[r.Method+" "+r.URL.Path]++
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"path":"`+r.URL.Path+`"}`)
	}))
	defer server.Close()
	for _, tc := range []struct {
		args []string
		path string
	}{
		{[]string{"health"}, "/healthz"},
		{[]string{"ready"}, "/readyz"},
		{[]string{"job", "job_01"}, "/v1/control/jobs/job_01"},
		{[]string{"attempt", "att_01"}, "/v1/telemetry/attempts/att_01"},
		{[]string{"system", "sys_01"}, "/v1/control/systems/sys_01"},
		{[]string{"enrollment", "reg_01"}, "/v1/control/registrations/reg_01"},
		{[]string{"logs", "att_01"}, "/v1/telemetry/attempts/att_01/logs"},
		{[]string{"export-config"}, "/v1/control/config/export"},
	} {
		args := append(append([]string{}, tc.args...), "--endpoint", server.URL)
		out, _, err := runCLI(t, args, "")
		if err != nil {
			t.Errorf("%v: %v", tc.args, err)
			continue
		}
		if !strings.Contains(out, tc.path) {
			t.Errorf("%v output %q missing %s", tc.args, out, tc.path)
		}
		if seen["GET "+tc.path] != 1 {
			t.Errorf("%v made %d GETs to %s", tc.args, seen["GET "+tc.path], tc.path)
		}
	}
}

func TestOperabilityRejectsUnsafeIDs(t *testing.T) {
	isolateEnv(t)
	for _, args := range [][]string{
		{"job", "../policy"},
		{"job", "cancel", "../policy"},
		{"job", "retry", "job/01"},
		{"system", "sys/01"},
		{"enrollment", ""},
		{"logs", "att?x"},
	} {
		if _, _, err := runCLI(t, append(args, "--endpoint", "http://127.0.0.1:1"), ""); err == nil {
			t.Errorf("%v succeeded; want unsafe id rejection", args)
		}
	}
}

func TestJobCancelAndRetryCommands(t *testing.T) {
	isolateEnv(t)
	type captured struct {
		method string
		path   string
		query  string
		key    string
		ua     string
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
		mu.Lock()
		got = captured{
			method: r.Method,
			path:   r.URL.Path,
			query:  r.URL.RawQuery,
			key:    r.Header.Get("Idempotency-Key"),
			ua:     r.Header.Get("User-Agent"),
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/retry") {
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"id":"job_02","state":"queued","retry_of_job_id":"job_01"}`)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"id":"job_01","state":"cancelled"}`)
	}))
	defer server.Close()

	out, _, err := runCLI(t, []string{
		"job", "cancel", "job_01", "--endpoint", server.URL, "--idempotency-key", "cancel-k1", "--dry-run",
	}, "")
	if err != nil {
		t.Fatalf("job cancel: %v", err)
	}
	if !strings.Contains(out, `"state":"cancelled"`) {
		t.Fatalf("job cancel output = %q", out)
	}
	req := lastReq()
	if req.method != http.MethodPost || req.path != "/v1/control/jobs/job_01/cancel" || req.query != "dry_run=true" || req.key != "cancel-k1" {
		t.Fatalf("unexpected cancel request: %+v", req)
	}
	if !strings.HasPrefix(req.ua, "chefgroep-exec-cli/") {
		t.Fatalf("User-Agent = %q; want chefgroep-exec-cli/*", req.ua)
	}

	out, _, err = runCLI(t, []string{
		"job", "retry", "job_01", "--endpoint", server.URL, "--idempotency-key", "retry-k1", "--dry-run", "--expected-dispatch-mode", "live",
	}, "")
	if err != nil {
		t.Fatalf("job retry: %v", err)
	}
	if !strings.Contains(out, `"retry_of_job_id":"job_01"`) {
		t.Fatalf("job retry output = %q", out)
	}
	req = lastReq()
	if req.method != http.MethodPost || req.path != "/v1/control/jobs/job_01/retry" || req.key != "retry-k1" {
		t.Fatalf("unexpected retry request: %+v", req)
	}
	if req.query != "dry_run=true&expected_dispatch_mode=live" {
		t.Fatalf("retry query = %q; want dry_run=true&expected_dispatch_mode=live", req.query)
	}

	// Leading flags before cancel/retry still dispatch to the action subcommand.
	if _, _, err := runCLI(t, []string{"job", "--endpoint", server.URL, "cancel", "job_01"}, ""); err != nil {
		t.Fatalf("job cancel with leading --endpoint: %v", err)
	}
	req = lastReq()
	if req.method != http.MethodPost || req.path != "/v1/control/jobs/job_01/cancel" || !strings.HasPrefix(req.key, "cli-cancel-") {
		t.Fatalf("leading-flag cancel request = %+v", req)
	}
	firstDefaultCancelKey := req.key

	// Re-running job cancel without --idempotency-key derives the same key so
	// retries after a timeout/dropped connection are deduplicated server-side.
	if _, _, err := runCLI(t, []string{"job", "cancel", "job_01", "--endpoint", server.URL}, ""); err != nil {
		t.Fatalf("second default job cancel: %v", err)
	}
	if req = lastReq(); req.key != firstDefaultCancelKey {
		t.Fatalf("second default cancel key = %q; want deterministic %q", req.key, firstDefaultCancelKey)
	}

	// Distinct cancel parameters (--dry-run or different job id) derive distinct keys.
	if _, _, err := runCLI(t, []string{"job", "cancel", "job_01", "--dry-run", "--endpoint", server.URL}, ""); err != nil {
		t.Fatalf("dry-run default job cancel: %v", err)
	}
	if req = lastReq(); req.key == firstDefaultCancelKey || !strings.HasPrefix(req.key, "cli-cancel-") {
		t.Fatalf("dry-run cancel key = %q; want distinct cli-cancel-* key from %q", req.key, firstDefaultCancelKey)
	}
	if _, _, err := runCLI(t, []string{"job", "cancel", "job_02", "--endpoint", server.URL}, ""); err != nil {
		t.Fatalf("other-job default job cancel: %v", err)
	}
	if req = lastReq(); req.key == firstDefaultCancelKey || !strings.HasPrefix(req.key, "cli-cancel-") {
		t.Fatalf("other-job cancel key = %q; want distinct cli-cancel-* key from %q", req.key, firstDefaultCancelKey)
	}

	if _, _, err := runCLI(t, []string{"job", "--endpoint=" + server.URL, "--dry-run", "retry", "job_01"}, ""); err != nil {
		t.Fatalf("job retry with leading flags: %v", err)
	}
	req = lastReq()
	if req.method != http.MethodPost || req.path != "/v1/control/jobs/job_01/retry" || req.query != "dry_run=true" || !strings.HasPrefix(req.key, "cli-retry-") {
		t.Fatalf("leading-flag retry request = %+v", req)
	}
}

func TestJobActionValidationAndErrors(t *testing.T) {
	isolateEnv(t)
	t.Setenv(envAuthToken, "super-secret-bearer")
	noRequestServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected HTTP request during CLI validation: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer noRequestServer.Close()

	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"job", "cancel", "--endpoint", noRequestServer.URL}, "job cancel requires exactly one job id"},
		{[]string{"job", "--endpoint", noRequestServer.URL, "retry"}, "job retry requires exactly one job id"},
		{[]string{"job", "cancel", "job_01", "extra", "--endpoint", noRequestServer.URL}, "job cancel requires exactly one job id"},
		{[]string{"job", "retry", "job_01", "extra", "--endpoint", noRequestServer.URL}, "job retry requires exactly one job id"},
		{[]string{"job", "cancel", "job_01", "--idempotency-key", "", "--endpoint", noRequestServer.URL}, "invalid --idempotency-key"},
		{[]string{"job", "cancel", "job_01", "--idempotency-key", "   ", "--endpoint", noRequestServer.URL}, "invalid --idempotency-key"},
		{[]string{"job", "cancel", "job_01", "--idempotency-key", "bad\nkey", "--endpoint", noRequestServer.URL}, "invalid --idempotency-key"},
		{[]string{"job", "retry", "job_01", "--expected-dispatch-mode", "bogus", "--endpoint", noRequestServer.URL}, "invalid --expected-dispatch-mode"},
	} {
		_, _, err := runCLI(t, tc.args, "")
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v err = %v; want error containing %q", tc.args, err, tc.want)
		}
	}

	// Transport failures with auto-generated keys report the generated key for safe replay.
	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := closed.URL
	closed.Close()
	if _, _, err := runCLI(t, []string{"job", "retry", "job_01", "--endpoint", closedURL}, ""); err == nil || !strings.Contains(err.Error(), "--idempotency-key cli-retry-") {
		t.Fatalf("transport error = %v; want generated --idempotency-key hint", err)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = io.WriteString(w, `{"title":"Conflict","detail":"job is active super-secret-bearer"}`)
	}))
	defer server.Close()
	if _, _, err := runCLI(t, []string{"job", "retry", "job_01", "--endpoint", server.URL}, ""); err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("job retry conflict err = %v; want 409 error", err)
	}
	_, _, err := runCLI(t, []string{"job", "cancel", "job_01", "--endpoint", server.URL}, "")
	if err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("job cancel conflict err = %v; want 409 error", err)
	}
	if strings.Contains(err.Error(), "super-secret-bearer") || !strings.Contains(err.Error(), "[REDACTED]") {
		t.Fatalf("job cancel error did not redact bearer token: %v", err)
	}
}

func TestJobHelpAndPositionalUsage(t *testing.T) {
	isolateEnv(t)

	for _, args := range [][]string{
		{"job", "--help"},
		{"job", "-h"},
		{"job", "help"},
		{"job", "--endpoint", "http://127.0.0.1:1", "--help"},
	} {
		_, stderr, err := runCLI(t, args, "")
		if err != nil {
			t.Fatalf("%v returned error %v; want nil", args, err)
		}
		for _, want := range []string{
			"Usage:",
			"chef-cli job <job-id>",
			"chef-cli job list",
			"chef-cli job submit --file",
			"chef-cli job watch <job-id>",
			"chef-cli job cancel <job-id>",
			"chef-cli job retry <job-id>",
			"Subcommands:",
			"--endpoint",
		} {
			if !strings.Contains(stderr, want) {
				t.Errorf("%v help output missing %q:\n%s", args, want, stderr)
			}
		}
	}

	// "--" allows inspecting a job whose literal ID is "help".
	var seenPath string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenPath = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"help"}`)
	}))
	defer server.Close()
	if _, _, err := runCLI(t, []string{"job", "--endpoint", server.URL, "--", "help"}, ""); err != nil {
		t.Fatalf("job -- help failed: %v", err)
	}
	if seenPath != "/v1/control/jobs/help" {
		t.Fatalf("job -- help path = %q; want /v1/control/jobs/help", seenPath)
	}

	for _, tc := range []struct {
		args      []string
		wantUsage string
		wantFlag  string
	}{
		{[]string{"job", "cancel", "--help"}, "chef-cli job cancel <job-id>", "--idempotency-key"},
		{[]string{"job", "retry", "--help"}, "chef-cli job retry <job-id>", "--expected-dispatch-mode"},
		{[]string{"job", "submit", "--help"}, "chef-cli job submit --file", "--watch"},
		{[]string{"job", "watch", "--help"}, "chef-cli job watch <job-id>", "--timeout"},
		{[]string{"job", "list", "--help"}, "chef-cli job list", "--state"},
		{[]string{"apply", "--help"}, "chef-cli apply <resource-path>", "--file"},
		{[]string{"validate", "--help"}, "chef-cli validate <instance-file>", "--schema"},
		{[]string{"validate-bootstrap", "--help"}, "chef-cli validate-bootstrap <bootstrap-dir>", "--schemas"},
		{[]string{"attempt", "--help"}, "chef-cli attempt <id>", "--endpoint"},
		{[]string{"enrollment", "--help"}, "chef-cli enrollment <id>", "--endpoint"},
	} {
		_, stderr, err := runCLI(t, tc.args, "")
		if err != nil {
			t.Errorf("%v returned error %v; want nil", tc.args, err)
			continue
		}
		usageIdx := strings.Index(stderr, tc.wantUsage)
		flagIdx := strings.Index(stderr, tc.wantFlag)
		if usageIdx < 0 || flagIdx < 0 || usageIdx >= flagIdx {
			t.Errorf("%v help should print %q before %q:\n%s", tc.args, tc.wantUsage, tc.wantFlag, stderr)
		}
	}
}

func TestJobRetryReplayHintsByHTTPStatus(t *testing.T) {
	isolateEnv(t)

	retryableStatuses := []int{
		http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout,
	}
	for _, status := range retryableStatuses {
		var (
			mu      sync.Mutex
			lastKey string
		)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			lastKey = r.Header.Get("Idempotency-Key")
			mu.Unlock()
			w.Header().Set("Content-Type", "application/problem+json")
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"type":     "about:blank",
				"title":    http.StatusText(status),
				"status":   status,
				"code":     "ERR_TRANSIENT",
				"detail":   "control plane temporarily overloaded",
				"instance": "/v1/control/jobs/job_01/retry",
			})
		}))

		_, _, err := runCLI(t, []string{"job", "retry", "job_01", "--endpoint", server.URL}, "")
		mu.Lock()
		sentKey := lastKey
		mu.Unlock()
		if err == nil {
			server.Close()
			t.Fatalf("HTTP %d succeeded; want error", status)
		}
		if !strings.HasPrefix(sentKey, "cli-retry-") {
			server.Close()
			t.Fatalf("HTTP %d Idempotency-Key = %q; want cli-retry-*", status, sentKey)
		}
		wantHint := "(retry safely with --idempotency-key " + sentKey + ")"
		if !strings.Contains(err.Error(), wantHint) {
			t.Errorf("HTTP %d error = %q; want replay hint %q", status, err.Error(), wantHint)
		}
		if !strings.Contains(err.Error(), "[ERR_TRANSIENT]") {
			t.Errorf("HTTP %d error = %q; want formatted RFC 9457 code", status, err.Error())
		}

		// Explicit key omits the generated-key replay hint.
		_, _, err = runCLI(t, []string{"job", "retry", "job_01", "--idempotency-key", "explicit-retry-k1", "--endpoint", server.URL}, "")
		server.Close()
		if err == nil || strings.Contains(err.Error(), "retry safely") {
			t.Errorf("HTTP %d with explicit key = %v; want error without replay hint", status, err)
		}
	}

	nonRetryableStatuses := []int{
		http.StatusBadRequest,
		http.StatusNotFound,
		http.StatusConflict,
	}
	for _, status := range nonRetryableStatuses {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/problem+json")
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"type":     "about:blank",
				"title":    http.StatusText(status),
				"status":   status,
				"code":     "ERR_REJECTED",
				"detail":   "request rejected",
				"instance": "/v1/control/jobs/job_01/retry",
			})
		}))
		_, _, err := runCLI(t, []string{"job", "retry", "job_01", "--endpoint", server.URL}, "")
		server.Close()
		if err == nil {
			t.Fatalf("HTTP %d succeeded; want error", status)
		}
		if strings.Contains(err.Error(), "--idempotency-key cli-retry-") || strings.Contains(err.Error(), "retry safely") {
			t.Errorf("HTTP %d error = %q; want no replay hint on non-retryable 4xx", status, err.Error())
		}
	}
}
