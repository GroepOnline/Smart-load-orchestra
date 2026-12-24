package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestApprovalListAndInspect(t *testing.T) {
	isolateEnv(t)
	type captured struct {
		method string
		path   string
		query  string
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
			ua:     r.Header.Get("User-Agent"),
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1/control/approvals" {
			_, _ = io.WriteString(w, `{"items":[{"id":"apr_01J00000000000000000000001"}],"next_cursor":"cur_2"}`)
			return
		}
		_, _ = io.WriteString(w, `{"id":"`+strings.TrimPrefix(r.URL.Path, "/v1/control/approvals/")+`"}`)
	}))
	defer server.Close()

	// approval list without cursor
	out, _, err := runCLI(t, []string{"approval", "list", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("approval list: %v", err)
	}
	if !strings.Contains(out, `"apr_01J00000000000000000000001"`) {
		t.Fatalf("approval list output = %q", out)
	}
	req := lastReq()
	if req.method != http.MethodGet || req.path != "/v1/control/approvals" || req.query != "" {
		t.Fatalf("unexpected list request: %+v", req)
	}
	if !strings.HasPrefix(req.ua, "chefgroep-exec-cli/") {
		t.Fatalf("User-Agent = %q; want chefgroep-exec-cli/*", req.ua)
	}

	// approval list with --cursor and leading --endpoint
	out, _, err = runCLI(t, []string{"approval", "--endpoint", server.URL, "list", "--cursor", "cur+2/next"}, "")
	if err != nil {
		t.Fatalf("approval list with cursor: %v", err)
	}
	if !strings.Contains(out, `"next_cursor":"cur_2"`) {
		t.Fatalf("approval list cursor output = %q", out)
	}
	req = lastReq()
	if req.method != http.MethodGet || req.path != "/v1/control/approvals" || req.query != "cursor=cur%2B2%2Fnext" {
		t.Fatalf("unexpected cursor list request: %+v", req)
	}

	// approval get <id>
	out, _, err = runCLI(t, []string{"approval", "get", "apr_01J00000000000000000000001", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("approval get: %v", err)
	}
	if !strings.Contains(out, `"id":"apr_01J00000000000000000000001"`) {
		t.Fatalf("approval get output = %q", out)
	}
	req = lastReq()
	if req.method != http.MethodGet || req.path != "/v1/control/approvals/apr_01J00000000000000000000001" {
		t.Fatalf("unexpected get request: %+v", req)
	}

	// approval <id> bare fallback
	out, _, err = runCLI(t, []string{"approval", "apr_01J00000000000000000000002", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("approval bare inspect: %v", err)
	}
	if !strings.Contains(out, `"id":"apr_01J00000000000000000000002"`) {
		t.Fatalf("approval bare inspect output = %q", out)
	}
	req = lastReq()
	if req.method != http.MethodGet || req.path != "/v1/control/approvals/apr_01J00000000000000000000002" {
		t.Fatalf("unexpected bare inspect request: %+v", req)
	}

	// "--" allows inspecting an approval whose ID matches a subcommand name.
	out, _, err = runCLI(t, []string{"approval", "--endpoint", server.URL, "--", "approve"}, "")
	if err != nil {
		t.Fatalf("approval -- approve: %v", err)
	}
	if !strings.Contains(out, `"id":"approve"`) {
		t.Fatalf("approval -- approve output = %q", out)
	}
	req = lastReq()
	if req.method != http.MethodGet || req.path != "/v1/control/approvals/approve" {
		t.Fatalf("unexpected -- approve request: %+v", req)
	}
}

func TestApprovalCreate(t *testing.T) {
	isolateEnv(t)
	type captured struct {
		method string
		path   string
		query  string
		key    string
		ua     string
		body   map[string]any
	}
	var (
		mu         sync.Mutex
		got        captured
		statusCode = http.StatusCreated
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var decoded map[string]any
		_ = json.Unmarshal(raw, &decoded)
		mu.Lock()
		got = captured{
			method: r.Method,
			path:   r.URL.Path,
			query:  r.URL.RawQuery,
			key:    r.Header.Get("Idempotency-Key"),
			ua:     r.Header.Get("User-Agent"),
			body:   decoded,
		}
		code := statusCode
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		if code == http.StatusCreated {
			_, _ = io.WriteString(w, `{"id":"apr_01J00000000000000000000003","status":"pending","revision":1}`)
			return
		}
		_, _ = io.WriteString(w, `{"title":"Service Unavailable","status":503}`)
	}))
	defer server.Close()

	// Generated Idempotency-Key
	out, _, err := runCLI(t, []string{
		"approval", "create",
		"--endpoint", server.URL,
		"--action", "deploy:prod",
		"--resource-id", "deploy:prod:api",
	}, "")
	if err != nil {
		t.Fatalf("approval create: %v", err)
	}
	if !strings.Contains(out, `"status":"pending"`) {
		t.Fatalf("approval create output = %q", out)
	}
	mu.Lock()
	req := got
	mu.Unlock()
	if req.method != http.MethodPost || req.path != "/v1/control/approvals" || req.query != "" {
		t.Fatalf("unexpected create request: %+v", req)
	}
	if !strings.HasPrefix(req.key, "cli-approval-create-") {
		t.Fatalf("Idempotency-Key = %q; want cli-approval-create-*", req.key)
	}
	if req.body["action"] != "deploy:prod" || req.body["resource_id"] != "deploy:prod:api" || req.body["status"] != "pending" {
		t.Fatalf("unexpected create body: %#v", req.body)
	}

	// Explicit Idempotency-Key and --dry-run
	_, _, err = runCLI(t, []string{
		"approval", "--endpoint", server.URL, "create",
		"--action", "systems:delete",
		"--resource-id", "sys_01",
		"--idempotency-key", "custom-key-1",
		"--dry-run",
	}, "")
	if err != nil {
		t.Fatalf("approval create dry-run: %v", err)
	}
	mu.Lock()
	req = got
	mu.Unlock()
	if req.query != "dry_run=true" || req.key != "custom-key-1" {
		t.Fatalf("unexpected dry-run create request: %+v", req)
	}
	if req.body["action"] != "systems:delete" || req.body["resource_id"] != "sys_01" {
		t.Fatalf("unexpected dry-run create body: %#v", req.body)
	}

	// Server error with generated key appends replay hint
	mu.Lock()
	statusCode = http.StatusServiceUnavailable
	mu.Unlock()
	_, _, err = runCLI(t, []string{
		"approval", "create",
		"--endpoint", server.URL,
		"--action", "dlq:replay",
		"--resource-id", "dlq:evt_1",
	}, "")
	if err == nil {
		t.Fatal("expected error on 503 response")
	}
	if !strings.Contains(err.Error(), "retry safely with --idempotency-key cli-approval-create-") {
		t.Fatalf("error missing generated key replay hint: %v", err)
	}

	// Server error with explicit key does NOT append generated key hint
	_, _, err = runCLI(t, []string{
		"approval", "create",
		"--endpoint", server.URL,
		"--action", "budgets:increase",
		"--resource-id", "bgt_01",
		"--idempotency-key", "explicit-key-2",
	}, "")
	if err == nil {
		t.Fatal("expected error on 503 response")
	}
	if strings.Contains(err.Error(), "retry safely with --idempotency-key") {
		t.Fatalf("unexpected replay hint for explicit key: %v", err)
	}
}

func TestApprovalApproveAndReject(t *testing.T) {
	isolateEnv(t)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	stored := domain.Approval{
		Envelope: domain.Envelope{
			ID:            "apr_01J00000000000000000000009",
			SchemaVersion: domain.SchemaV1,
			Revision:      2,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		Action:     domain.ApprovalSystemsDelete,
		ResourceID: "sys_01J00000000000000000000001",
		Status:     domain.ApprovalPending,
	}

	type putCapture struct {
		path    string
		query   string
		ifMatch string
		body    domain.Approval
	}
	var (
		mu       sync.Mutex
		puts     []putCapture
		putCount int
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodGet:
			w.Header().Set("ETag", `"rev-2"`)
			_ = json.NewEncoder(w).Encode(stored)
		case http.MethodPut:
			var body domain.Approval
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mu.Lock()
			putCount++
			puts = append(puts, putCapture{
				path:    r.URL.Path,
				query:   r.URL.RawQuery,
				ifMatch: r.Header.Get("If-Match"),
				body:    body,
			})
			mu.Unlock()
			resp := body
			resp.Revision = stored.Revision + 1
			reviewer := "ops-reviewer"
			resp.Reviewer = &reviewer
			w.Header().Set("ETag", `"rev-3"`)
			_ = json.NewEncoder(w).Encode(resp)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	defer server.Close()

	// approve with automatic If-Match derived from fetched revision and interactive "y" confirmation
	out, errOut, err := runCLI(t, []string{"approval", "approve", stored.ID, "--endpoint", server.URL}, "y\n")
	if err != nil {
		t.Fatalf("approval approve: %v", err)
	}
	if !strings.Contains(out, `"status":"approved"`) {
		t.Fatalf("approval approve output = %q", out)
	}
	for _, want := range []string{stored.ID, string(stored.Action), stored.ResourceID, string(stored.Status), "rev-2", "[y/N]"} {
		if !strings.Contains(errOut, want) {
			t.Fatalf("approval approve stderr missing %q:\n%s", want, errOut)
		}
	}
	mu.Lock()
	first := puts[0]
	mu.Unlock()
	if first.path != "/v1/control/approvals/"+stored.ID || first.query != "" || first.ifMatch != `"rev-2"` {
		t.Fatalf("unexpected approve PUT: %+v", first)
	}
	if first.body.Status != domain.ApprovalApproved || first.body.Action != stored.Action || first.body.ResourceID != stored.ResourceID {
		t.Fatalf("approve PUT mutated immutable fields or wrong status: %+v", first.body)
	}

	// approve with --yes prints summary to stderr and skips confirmation prompt
	out, errOut, err = runCLI(t, []string{"approval", "approve", stored.ID, "--endpoint", server.URL, "--yes"}, "")
	if err != nil {
		t.Fatalf("approval approve --yes: %v", err)
	}
	if !strings.Contains(out, `"status":"approved"`) {
		t.Fatalf("approval approve --yes output = %q", out)
	}
	if !strings.Contains(errOut, stored.ResourceID) || strings.Contains(errOut, "[y/N]") {
		t.Fatalf("approval approve --yes stderr = %q; want summary without prompt", errOut)
	}

	// interactive decline ("n") and empty stdin abort before sending PUT
	for _, input := range []string{"n\n", ""} {
		_, errOut, err = runCLI(t, []string{"approval", "approve", stored.ID, "--endpoint", server.URL}, input)
		if err == nil || !strings.Contains(err.Error(), "aborted by operator") {
			t.Fatalf("approval approve with stdin %q = %v; want aborted error", input, err)
		}
		if !strings.Contains(errOut, stored.ID) || !strings.Contains(errOut, "[y/N]") {
			t.Fatalf("aborted approve stderr = %q; want summary and prompt", errOut)
		}
	}

	// reject with matching explicit --if-match and --dry-run (and leading flags) skips prompt
	out, errOut, err = runCLI(t, []string{
		"approval", "--endpoint", server.URL, "--dry-run",
		"reject", "--if-match", "rev-2", stored.ID,
	}, "")
	if err != nil {
		t.Fatalf("approval reject: %v", err)
	}
	if !strings.Contains(out, `"status":"rejected"`) {
		t.Fatalf("approval reject output = %q", out)
	}
	if !strings.Contains(errOut, stored.ID) || strings.Contains(errOut, "[y/N]") {
		t.Fatalf("approval reject --dry-run stderr = %q; want summary without prompt", errOut)
	}
	mu.Lock()
	second := puts[2]
	mu.Unlock()
	if second.path != "/v1/control/approvals/"+stored.ID || second.query != "dry_run=true" || second.ifMatch != `"rev-2"` {
		t.Fatalf("unexpected reject PUT: %+v", second)
	}
	if second.body.Status != domain.ApprovalRejected || second.body.Action != stored.Action || second.body.ResourceID != stored.ResourceID {
		t.Fatalf("reject PUT mutated immutable fields or wrong status: %+v", second.body)
	}

	// Mismatched explicit --if-match aborts before sending PUT
	_, _, err = runCLI(t, []string{
		"approval", "approve", stored.ID,
		"--endpoint", server.URL,
		"--if-match", "rev-1",
		"--yes",
	}, "")
	if err == nil || !strings.Contains(err.Error(), "revision mismatch") {
		t.Fatalf("expected revision mismatch error, got: %v", err)
	}
	mu.Lock()
	gotCount := putCount
	mu.Unlock()
	if gotCount != 3 {
		t.Fatalf("unexpected PUT count=%d; want 3", gotCount)
	}
}

func TestApprovalHTTPErrors(t *testing.T) {
	isolateEnv(t)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	stored := domain.Approval{
		Envelope: domain.Envelope{
			ID:            "apr_01J00000000000000000000010",
			SchemaVersion: domain.SchemaV1,
			Revision:      4,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		Action:     domain.ApprovalDeployProd,
		ResourceID: "deploy:prod:web",
		Status:     domain.ApprovalPending,
	}

	cases := []struct {
		name      string
		putStatus int
		putBody   string
		wantSub   string
	}{
		{
			name:      "412 Precondition Failed",
			putStatus: http.StatusPreconditionFailed,
			putBody:   `{"title":"Precondition Failed","detail":"revision changed"}`,
			wantSub:   "412",
		},
		{
			name:      "409 Conflict",
			putStatus: http.StatusConflict,
			putBody:   `{"title":"Conflict","detail":"cannot transition from approved"}`,
			wantSub:   "409",
		},
		{
			name:      "403 Forbidden",
			putStatus: http.StatusForbidden,
			putBody:   `{"title":"Forbidden","detail":"principal lacks an approval-reviewer scope"}`,
			wantSub:   "403",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method == http.MethodGet {
					_ = json.NewEncoder(w).Encode(stored)
					return
				}
				w.WriteHeader(tc.putStatus)
				_, _ = io.WriteString(w, tc.putBody)
			}))
			defer server.Close()

			_, _, err := runCLI(t, []string{"approval", "approve", stored.ID, "--endpoint", server.URL, "--yes"}, "")
			if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("expected error containing %q, got: %v", tc.wantSub, err)
			}
		})
	}
}

func TestApprovalValidationAndHelp(t *testing.T) {
	isolateEnv(t)

	// Top-level help includes approval
	out, _, err := runCLI(t, []string{"help"}, "")
	if err != nil {
		t.Fatalf("help: %v", err)
	}
	if !strings.Contains(out, "approval") {
		t.Fatalf("usage missing approval command:\n%s", out)
	}

	// Subcommand help flags return nil
	for _, args := range [][]string{
		{"approval", "-h"},
		{"approval", "list", "-h"},
		{"approval", "get", "-h"},
		{"approval", "create", "-h"},
		{"approval", "approve", "-h"},
		{"approval", "reject", "-h"},
	} {
		if _, _, err := runCLI(t, args, ""); err != nil {
			t.Errorf("run(%v) = %v; want nil", args, err)
		}
	}

	// Invalid invocations fail without needing a live server
	invalidCases := []struct {
		name string
		args []string
	}{
		{"list extra arg", []string{"approval", "list", "extra", "--endpoint", "http://127.0.0.1:1"}},
		{"create missing action", []string{"approval", "create", "--resource-id", "sys_1", "--endpoint", "http://127.0.0.1:1"}},
		{"create invalid action", []string{"approval", "create", "--action", "bogus:op", "--resource-id", "sys_1", "--endpoint", "http://127.0.0.1:1"}},
		{"create missing resource-id", []string{"approval", "create", "--action", "deploy:prod", "--endpoint", "http://127.0.0.1:1"}},
		{"create positional arg", []string{"approval", "create", "extra", "--action", "deploy:prod", "--resource-id", "x", "--endpoint", "http://127.0.0.1:1"}},
		{"create empty idempotency-key", []string{"approval", "create", "--action", "deploy:prod", "--resource-id", "x", "--idempotency-key", "", "--endpoint", "http://127.0.0.1:1"}},
		{"approve missing id", []string{"approval", "approve", "--endpoint", "http://127.0.0.1:1"}},
		{"approve unsafe id", []string{"approval", "approve", "../escape", "--endpoint", "http://127.0.0.1:1"}},
		{"approve invalid if-match", []string{"approval", "approve", "apr_1", "--if-match", "bad", "--endpoint", "http://127.0.0.1:1"}},
		{"reject missing id", []string{"approval", "reject", "--endpoint", "http://127.0.0.1:1"}},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := runCLI(t, tc.args, ""); err == nil {
				t.Errorf("run(%v) succeeded; want error", tc.args)
			}
		})
	}

	// Missing positive revision in GET response fails before PUT
	putCalled := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			putCalled = true
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"apr_1","action":"deploy:prod","resource_id":"x","status":"pending","revision":0}`)
	}))
	defer server.Close()
	if _, _, err := runCLI(t, []string{"approval", "approve", "apr_1", "--endpoint", server.URL}, ""); err == nil || !strings.Contains(err.Error(), "positive revision") {
		t.Fatalf("expected missing positive revision error, got: %v", err)
	}
	if putCalled {
		t.Fatal("PUT should not be called when GET response has non-positive revision")
	}
}

func TestApprovalDecisionBlocksNonPendingAndConsumed(t *testing.T) {
	isolateEnv(t)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	cases := []struct {
		name    string
		verb    string
		record  domain.Approval
		wantErr string
	}{
		{
			name: "already approved",
			verb: "approve",
			record: domain.Approval{
				Envelope:   domain.Envelope{ID: "apr_01", Revision: 2, CreatedAt: now, UpdatedAt: now},
				Action:     domain.ApprovalDeployProd,
				ResourceID: "deploy:prod:api",
				Status:     domain.ApprovalApproved,
			},
			wantErr: `has status "approved"`,
		},
		{
			name: "already rejected",
			verb: "reject",
			record: domain.Approval{
				Envelope:   domain.Envelope{ID: "apr_02", Revision: 2, CreatedAt: now, UpdatedAt: now},
				Action:     domain.ApprovalDeployProd,
				ResourceID: "deploy:prod:api",
				Status:     domain.ApprovalRejected,
			},
			wantErr: `has status "rejected"`,
		},
		{
			name: "already consumed",
			verb: "approve",
			record: domain.Approval{
				Envelope:   domain.Envelope{ID: "apr_03", Revision: 3, CreatedAt: now, UpdatedAt: now},
				Action:     domain.ApprovalSystemsDelete,
				ResourceID: "sys_01",
				Status:     domain.ApprovalPending,
				Consumption: &domain.ApprovalConsumption{
					Token:      "tok_1",
					ConsumedAt: now,
				},
			},
			wantErr: "already consumed",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			putCalled := false
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPut {
					putCalled = true
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(tc.record)
			}))
			defer server.Close()

			_, _, err := runCLI(t, []string{"approval", tc.verb, tc.record.ID, "--endpoint", server.URL, "--yes"}, "")
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got: %v", tc.wantErr, err)
			}
			if putCalled {
				t.Fatal("PUT should not be called for non-pending or consumed approval")
			}
		})
	}
}

func TestApprovalCreateRetryHintFiltering(t *testing.T) {
	isolateEnv(t)

	statusCases := []struct {
		name     string
		status   int
		dryRun   bool
		wantHint bool
	}{
		{"400 bad request", http.StatusBadRequest, false, false},
		{"409 conflict", http.StatusConflict, false, false},
		{"422 unprocessable", http.StatusUnprocessableEntity, false, false},
		{"429 rate limited", http.StatusTooManyRequests, false, true},
		{"503 unavailable", http.StatusServiceUnavailable, false, true},
		{"503 dry-run", http.StatusServiceUnavailable, true, false},
		{"429 dry-run", http.StatusTooManyRequests, true, false},
	}

	for _, tc := range statusCases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, `{"title":"error"}`)
			}))
			defer server.Close()

			args := []string{
				"approval", "create",
				"--endpoint", server.URL,
				"--action", "deploy:prod",
				"--resource-id", "deploy:prod:api",
			}
			if tc.dryRun {
				args = append(args, "--dry-run")
			}
			_, _, err := runCLI(t, args, "")
			if err == nil {
				t.Fatalf("expected error for HTTP %d", tc.status)
			}
			hasHint := strings.Contains(err.Error(), "retry safely with --idempotency-key")
			if hasHint != tc.wantHint {
				t.Fatalf("hasHint=%v, want %v; err=%v", hasHint, tc.wantHint, err)
			}
		})
	}

	// Transport error: hint emitted when not dry-run, suppressed on dry-run.
	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := closed.URL
	closed.Close()

	_, _, err := runCLI(t, []string{
		"approval", "create",
		"--endpoint", closedURL,
		"--action", "deploy:prod",
		"--resource-id", "deploy:prod:api",
	}, "")
	if err == nil || !strings.Contains(err.Error(), "retry safely with --idempotency-key cli-approval-create-") {
		t.Fatalf("transport error = %v; want generated key hint", err)
	}

	_, _, err = runCLI(t, []string{
		"approval", "create",
		"--endpoint", closedURL,
		"--action", "deploy:prod",
		"--resource-id", "deploy:prod:api",
		"--dry-run",
	}, "")
	if err == nil || strings.Contains(err.Error(), "retry safely with --idempotency-key") {
		t.Fatalf("dry-run transport error = %v; want no generated key hint", err)
	}
}

func TestApprovalListFilteringTableAndCursorValidation(t *testing.T) {
	isolateEnv(t)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	items := []domain.Approval{
		{
			Envelope:   domain.Envelope{ID: "apr_01", Revision: 1, CreatedAt: now, UpdatedAt: now},
			Action:     domain.ApprovalDeployProd,
			ResourceID: "deploy:prod:api",
			Status:     domain.ApprovalPending,
		},
		{
			Envelope:   domain.Envelope{ID: "apr_02", Revision: 2, CreatedAt: now, UpdatedAt: now},
			Action:     domain.ApprovalSystemsDelete,
			ResourceID: "sys_01",
			Status:     domain.ApprovalApproved,
			Consumption: &domain.ApprovalConsumption{
				Token:      "tok_1",
				ConsumedAt: now,
			},
		},
	}

	var reqCount int
	var mu sync.Mutex
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		reqCount++
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		next := "cur_next"
		_ = json.NewEncoder(w).Encode(approvalListResponse{
			Items:      items,
			NextCursor: &next,
		})
	}))
	defer server.Close()

	// Empty --cursor and invalid --status fail before any HTTP call.
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"approval", "list", "--endpoint", server.URL, "--cursor", ""}, "--cursor must not be empty"},
		{[]string{"approval", "list", "--endpoint", server.URL, "--cursor", "   "}, "--cursor must not be empty"},
		{[]string{"approval", "list", "--endpoint", server.URL, "--status", "bogus"}, "invalid --status"},
		{[]string{"approval", "list", "--endpoint", server.URL, "--status", ""}, "invalid --status"},
	} {
		_, _, err := runCLI(t, tc.args, "")
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("run(%v) = %v; want error containing %q", tc.args, err, tc.want)
		}
	}
	mu.Lock()
	if reqCount != 0 {
		t.Fatalf("validation failures sent %d HTTP requests; want 0", reqCount)
	}
	mu.Unlock()

	// --status pending in JSON mode filters items and preserves next_cursor
	out, _, err := runCLI(t, []string{"approval", "list", "--endpoint", server.URL, "--status", "pending"}, "")
	if err != nil {
		t.Fatalf("approval list --status pending: %v", err)
	}
	var got approvalListResponse
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatalf("unmarshal filtered list JSON: %v\noutput: %s", err, out)
	}
	if len(got.Items) != 1 || got.Items[0].ID != "apr_01" {
		t.Fatalf("filtered items = %+v; want only apr_01", got.Items)
	}
	if got.NextCursor == nil || *got.NextCursor != "cur_next" {
		t.Fatalf("next_cursor = %v; want cur_next", got.NextCursor)
	}

	// --status rejected with no matches still encodes empty array []
	out, _, err = runCLI(t, []string{"approval", "list", "--endpoint", server.URL, "--status", "rejected"}, "")
	if err != nil {
		t.Fatalf("approval list --status rejected: %v", err)
	}
	if !strings.Contains(out, `"items":[]`) {
		t.Fatalf("empty filtered JSON = %q; want items:[]", out)
	}

	// --table without --status prints all records with header and consumed column
	out, _, err = runCLI(t, []string{"approval", "list", "--endpoint", server.URL, "--table"}, "")
	if err != nil {
		t.Fatalf("approval list --table: %v", err)
	}
	for _, want := range []string{"ID", "STATUS", "ACTION", "RESOURCE_ID", "REVISION", "CONSUMED", "apr_01", "rev-1", "no", "apr_02", "rev-2", "yes"} {
		if !strings.Contains(out, want) {
			t.Fatalf("table output missing %q:\n%s", want, out)
		}
	}

	// Leading --status before subcommand with --table
	out, _, err = runCLI(t, []string{"approval", "--status", "pending", "--table", "list", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("approval --status pending --table list: %v", err)
	}
	if !strings.Contains(out, "apr_01") || strings.Contains(out, "apr_02") {
		t.Fatalf("filtered table output unexpected:\n%s", out)
	}
}
