package cliapp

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
			_, _ = io.WriteString(w, `{"items":[{"id":"apr_01J00000000000000000000001","action":"deploy:prod","resource_id":"deploy:prod:api","status":"pending","revision":1}],"next_cursor":"cur_2"}`)
			return
		}
		_, _ = io.WriteString(w, `{"id":"`+strings.TrimPrefix(r.URL.Path, "/v1/control/approvals/")+`"}`)
	}))
	defer server.Close()

	// approval list without filters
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

	// approval list with --status, --limit, --cursor and leading --endpoint
	out, _, err = runCLI(t, []string{
		"approval", "--endpoint", server.URL, "list",
		"--status", "pending",
		"--limit", "25",
		"--cursor", "cur+2/next",
	}, "")
	if err != nil {
		t.Fatalf("approval list with filters: %v", err)
	}
	if !strings.Contains(out, `"next_cursor":"cur_2"`) {
		t.Fatalf("approval list filtered output = %q", out)
	}
	req = lastReq()
	if req.method != http.MethodGet || req.path != "/v1/control/approvals" || req.query != "cursor=cur%2B2%2Fnext&limit=25&status=pending" {
		t.Fatalf("unexpected filtered list request: %+v", req)
	}

	// approval list with --table renders tab-aligned table on stdout and next_cursor on stderr
	out, errOut, err := runCLI(t, []string{"approval", "list", "--status", "pending", "--table", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("approval list --table: %v", err)
	}
	for _, want := range []string{"ID", "STATUS", "ACTION", "RESOURCE_ID", "REV", "REVIEWER", "CONSUMED", "apr_01J00000000000000000000001", "pending", "deploy:prod", "deploy:prod:api", "rev-1", "no"} {
		if !strings.Contains(out, want) {
			t.Fatalf("table output missing %q:\n%s", want, out)
		}
	}
	if !strings.Contains(errOut, "next_cursor: cur_2") {
		t.Fatalf("table stderr missing next_cursor:\n%s", errOut)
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
		_, _ = io.WriteString(w, `{"title":"Error"}`)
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

	// Retryable 503 and 429 with generated key append replay hint.
	for _, code := range []int{http.StatusServiceUnavailable, http.StatusTooManyRequests} {
		mu.Lock()
		statusCode = code
		mu.Unlock()
		_, _, err = runCLI(t, []string{
			"approval", "create",
			"--endpoint", server.URL,
			"--action", "dlq:replay",
			"--resource-id", "dlq:evt_1",
		}, "")
		if err == nil {
			t.Fatalf("expected error on %d response", code)
		}
		if !strings.Contains(err.Error(), "retry safely with --idempotency-key cli-approval-create-") {
			t.Fatalf("status %d error missing generated key replay hint: %v", code, err)
		}
	}

	// Dry-run 503 suppresses replay hint even with generated key.
	mu.Lock()
	statusCode = http.StatusServiceUnavailable
	mu.Unlock()
	_, _, err = runCLI(t, []string{
		"approval", "create",
		"--endpoint", server.URL,
		"--action", "dlq:replay",
		"--resource-id", "dlq:evt_1",
		"--dry-run",
	}, "")
	if err == nil {
		t.Fatal("expected error on dry-run 503 response")
	}
	if strings.Contains(err.Error(), "retry safely with --idempotency-key") {
		t.Fatalf("dry-run error unexpectedly attached replay hint: %v", err)
	}

	// Non-retryable 4xx client errors suppress replay hint.
	for _, code := range []int{http.StatusBadRequest, http.StatusConflict, http.StatusUnprocessableEntity} {
		mu.Lock()
		statusCode = code
		mu.Unlock()
		_, _, err = runCLI(t, []string{
			"approval", "create",
			"--endpoint", server.URL,
			"--action", "dlq:replay",
			"--resource-id", "dlq:evt_1",
		}, "")
		if err == nil {
			t.Fatalf("expected error on %d response", code)
		}
		if strings.Contains(err.Error(), "retry safely with --idempotency-key") {
			t.Fatalf("4xx status %d unexpectedly attached replay hint: %v", code, err)
		}
	}

	// Server error with explicit key does NOT append generated key hint.
	mu.Lock()
	statusCode = http.StatusServiceUnavailable
	mu.Unlock()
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
		ID:            "apr_01J00000000000000000000009",
		SchemaVersion: domain.SchemaV1,
		Revision:      2,
		CreatedAt:     now,
		UpdatedAt:     now,
		Action:        domain.ApprovalSystemsDelete,
		ResourceID:    "sys_01J00000000000000000000001",
		Status:        domain.ApprovalPending,
	}

	type postCapture struct {
		path    string
		query   string
		ifMatch string
		idemKey string
		body    string
	}
	var (
		mu        sync.Mutex
		posts     []postCapture
		postCount int
		current   = stored
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodGet:
			mu.Lock()
			snap := current
			mu.Unlock()
			w.Header().Set("ETag", `"rev-2"`)
			_ = json.NewEncoder(w).Encode(snap)
		case http.MethodPost:
			raw, _ := io.ReadAll(r.Body)
			mu.Lock()
			postCount++
			posts = append(posts, postCapture{
				path:    r.URL.Path,
				query:   r.URL.RawQuery,
				ifMatch: r.Header.Get("If-Match"),
				idemKey: r.Header.Get("Idempotency-Key"),
				body:    string(raw),
			})
			resp := current
			mu.Unlock()
			resp.Revision = stored.Revision + 1
			if strings.HasSuffix(r.URL.Path, "/approve") {
				resp.Status = domain.ApprovalApproved
			} else {
				resp.Status = domain.ApprovalRejected
			}
			reviewer := "ops-reviewer"
			resp.Reviewer = &reviewer
			w.Header().Set("ETag", `"rev-3"`)
			_ = json.NewEncoder(w).Encode(resp)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	defer server.Close()

	// Interactive confirmation "n" aborts before sending POST.
	_, errOut, err := runCLI(t, []string{"approval", "approve", stored.ID, "--endpoint", server.URL}, "n\n")
	if err == nil || !strings.Contains(err.Error(), "aborted by operator") {
		t.Fatalf("expected abort error on 'n', got: %v", err)
	}
	if !strings.Contains(errOut, "Approval gate preview:") || !strings.Contains(errOut, "systems:delete") || !strings.Contains(errOut, "sys_01J00000000000000000000001") {
		t.Fatalf("stderr missing gate preview:\n%s", errOut)
	}
	mu.Lock()
	if postCount != 0 {
		t.Fatalf("aborted approve sent POST (count=%d)", postCount)
	}
	mu.Unlock()

	// Interactive confirmation "y" previews on stderr, keeps stdout valid JSON, and sends POST /approve.
	out, errOut, err := runCLI(t, []string{"approval", "approve", stored.ID, "--endpoint", server.URL}, "y\n")
	if err != nil {
		t.Fatalf("approval approve interactive: %v", err)
	}
	var decoded domain.Approval
	if err := json.Unmarshal([]byte(out), &decoded); err != nil {
		t.Fatalf("stdout is not valid JSON: %v\n%s", err, out)
	}
	if decoded.Status != domain.ApprovalApproved {
		t.Fatalf("approval approve decoded status = %q", decoded.Status)
	}
	if !strings.Contains(errOut, "Approval gate preview:") || !strings.Contains(errOut, "Approve approval") {
		t.Fatalf("stderr missing preview/prompt:\n%s", errOut)
	}
	mu.Lock()
	first := posts[0]
	mu.Unlock()
	if first.path != "/v1/control/approvals/"+stored.ID+"/approve" || first.query != "" || first.ifMatch != `"rev-2"` || !strings.HasPrefix(first.idemKey, "cli-approval-approve-") || first.body != "" {
		t.Fatalf("unexpected approve POST: %+v", first)
	}

	// --yes skips interactive confirmation prompt.
	out, errOut, err = runCLI(t, []string{"approval", "approve", stored.ID, "--yes", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("approval approve --yes: %v", err)
	}
	if !strings.Contains(out, `"status":"approved"`) {
		t.Fatalf("approval approve --yes output = %q", out)
	}
	if !strings.Contains(errOut, "Approval gate preview:") || strings.Contains(errOut, "[y/N]") {
		t.Fatalf("--yes stderr should show preview without prompt:\n%s", errOut)
	}

	// reject with matching explicit --if-match and --dry-run (skips confirmation prompt).
	out, errOut, err = runCLI(t, []string{
		"approval", "--endpoint", server.URL, "--dry-run",
		"reject", "--if-match", "rev-2", "--idempotency-key", "explicit-rej-1", stored.ID,
	}, "")
	if err != nil {
		t.Fatalf("approval reject: %v", err)
	}
	if !strings.Contains(out, `"status":"rejected"`) {
		t.Fatalf("approval reject output = %q", out)
	}
	if strings.Contains(errOut, "[y/N]") {
		t.Fatalf("--dry-run should not prompt:\n%s", errOut)
	}
	mu.Lock()
	third := posts[2]
	mu.Unlock()
	if third.path != "/v1/control/approvals/"+stored.ID+"/reject" || third.query != "dry_run=true" || third.ifMatch != `"rev-2"` || third.idemKey != "explicit-rej-1" {
		t.Fatalf("unexpected reject POST: %+v", third)
	}

	// Mismatched explicit --if-match aborts before sending POST.
	_, _, err = runCLI(t, []string{
		"approval", "approve", stored.ID,
		"--endpoint", server.URL,
		"--if-match", "rev-1",
		"--yes",
	}, "")
	if err == nil || !strings.Contains(err.Error(), "revision mismatch") {
		t.Fatalf("expected revision mismatch error, got: %v", err)
	}

	// Non-pending approval aborts before sending POST.
	mu.Lock()
	current.Status = domain.ApprovalApproved
	mu.Unlock()
	_, _, err = runCLI(t, []string{"approval", "approve", stored.ID, "--yes", "--endpoint", server.URL}, "")
	if err == nil || !strings.Contains(err.Error(), `has status "approved"`) {
		t.Fatalf("expected non-pending error, got: %v", err)
	}

	// Consumed approval aborts before sending POST.
	mu.Lock()
	current.Status = domain.ApprovalPending
	current.Consumption = &domain.ApprovalConsumption{Token: "tok", ConsumedAt: now}
	mu.Unlock()
	_, _, err = runCLI(t, []string{"approval", "approve", stored.ID, "--yes", "--endpoint", server.URL}, "")
	if err == nil || !strings.Contains(err.Error(), "already been consumed") {
		t.Fatalf("expected consumed error, got: %v", err)
	}

	mu.Lock()
	gotCount := postCount
	mu.Unlock()
	if gotCount != 3 {
		t.Fatalf("aborted/invalid checks sent unexpected POST (count=%d; want 3)", gotCount)
	}

	// Explicit --idempotency-key retry reaches the server even when GET shows
	// the gate is already approved/consumed at a newer revision, forwarding
	// the caller's --if-match so the server can replay the committed result.
	mu.Lock()
	current.Status = domain.ApprovalApproved
	current.Revision = 3
	current.Consumption = &domain.ApprovalConsumption{Token: "tok", ConsumedAt: now}
	mu.Unlock()
	out, _, err = runCLI(t, []string{
		"approval", "approve", stored.ID,
		"--endpoint", server.URL,
		"--idempotency-key", "replay-key-1",
		"--if-match", "rev-2",
		"--yes",
	}, "")
	if err != nil {
		t.Fatalf("explicit idempotency-key retry failed: %v", err)
	}
	if !strings.Contains(out, `"status":"approved"`) {
		t.Fatalf("explicit retry output = %q", out)
	}
	mu.Lock()
	if postCount != 4 {
		mu.Unlock()
		t.Fatalf("explicit retry postCount = %d; want 4", postCount)
	}
	fourth := posts[3]
	mu.Unlock()
	if fourth.path != "/v1/control/approvals/"+stored.ID+"/approve" || fourth.ifMatch != `"rev-2"` || fourth.idemKey != "replay-key-1" {
		t.Fatalf("unexpected replay POST: %+v", fourth)
	}
}

func TestApprovalHTTPErrors(t *testing.T) {
	isolateEnv(t)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	stored := domain.Approval{
		ID:            "apr_01J00000000000000000000010",
		SchemaVersion: domain.SchemaV1,
		Revision:      4,
		CreatedAt:     now,
		UpdatedAt:     now,
		Action:        domain.ApprovalDeployProd,
		ResourceID:    "deploy:prod:web",
		Status:        domain.ApprovalPending,
	}

	cases := []struct {
		name     string
		status   int
		body     string
		dryRun   bool
		wantSub  string
		wantHint bool
	}{
		{
			name:     "412 Precondition Failed suppresses hint",
			status:   http.StatusPreconditionFailed,
			body:     `{"title":"Precondition Failed","detail":"revision changed"}`,
			wantSub:  "412",
			wantHint: false,
		},
		{
			name:     "409 Conflict suppresses hint",
			status:   http.StatusConflict,
			body:     `{"title":"Conflict","detail":"cannot transition from approved"}`,
			wantSub:  "409",
			wantHint: false,
		},
		{
			name:     "403 Forbidden suppresses hint",
			status:   http.StatusForbidden,
			body:     `{"title":"Forbidden","detail":"principal lacks an approval-reviewer scope"}`,
			wantSub:  "403",
			wantHint: false,
		},
		{
			name:     "429 Too Many Requests includes hint",
			status:   http.StatusTooManyRequests,
			body:     `{"title":"Too Many Requests"}`,
			wantSub:  "429",
			wantHint: true,
		},
		{
			name:     "503 Service Unavailable includes hint",
			status:   http.StatusServiceUnavailable,
			body:     `{"title":"Service Unavailable"}`,
			wantSub:  "503",
			wantHint: true,
		},
		{
			name:     "503 on dry-run suppresses hint",
			status:   http.StatusServiceUnavailable,
			body:     `{"title":"Service Unavailable"}`,
			dryRun:   true,
			wantSub:  "503",
			wantHint: false,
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
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer server.Close()

			args := []string{"approval", "approve", stored.ID, "--yes", "--endpoint", server.URL}
			if tc.dryRun {
				args = append(args, "--dry-run")
			}
			_, _, err := runCLI(t, args, "")
			if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("expected error containing %q, got: %v", tc.wantSub, err)
			}
			hasHint := strings.Contains(err.Error(), "retry safely with --idempotency-key")
			if hasHint != tc.wantHint {
				t.Fatalf("hasHint=%v want=%v (err=%v)", hasHint, tc.wantHint, err)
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

	// Command-level help prints complete subcommand usage to stdout and returns nil.
	for _, args := range [][]string{
		{"approval", "help"},
		{"approval", "-h"},
		{"approval", "--help"},
		{"approval", "--endpoint", "http://127.0.0.1:1", "--help"},
		{"approval", "--endpoint=http://127.0.0.1:1", "-h"},
		{"approval", "--endpoint", "http://127.0.0.1:1", "help"},
	} {
		out, errOut, err := runCLI(t, args, "")
		if err != nil {
			t.Errorf("run(%v) = %v; want nil", args, err)
			continue
		}
		if errOut != "" {
			t.Errorf("run(%v) stderr = %q; want empty", args, errOut)
		}
		for _, want := range []string{
			"chef-cli approval <approvalId>",
			"chef-cli approval get",
			"chef-cli approval list [--status <pending|approved|rejected>] [--cursor <cursor>] [--limit <n>] [--table] [--endpoint <url>]",
			"chef-cli approval create",
			"chef-cli approval approve <approvalId> [--if-match <rev>] [--idempotency-key <key>] [--yes] [--dry-run] [--endpoint <url>]",
			"chef-cli approval reject <approvalId> [--if-match <rev>] [--idempotency-key <key>] [--yes] [--dry-run] [--endpoint <url>]",
			"--status",
			"--limit",
			"--table",
			"--idempotency-key",
			"--yes",
		} {
			if !strings.Contains(out, want) {
				t.Errorf("run(%v) stdout missing %q:\n%s", args, want, out)
			}
		}
	}

	// Empty arguments print usage to stderr and return a nonzero error.
	if out, errOut, err := runCLI(t, []string{"approval"}, ""); err == nil || out != "" || !strings.Contains(errOut, "chef-cli approval list") {
		t.Fatalf("run(approval) = out:%q stderr:%q err:%v; want usage on stderr and error", out, errOut, err)
	}

	// Subcommand-level help flags return nil.
	for _, args := range [][]string{
		{"approval", "list", "--help"},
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
		{"list invalid status", []string{"approval", "list", "--status", "bogus", "--endpoint", "http://127.0.0.1:1"}},
		{"list empty cursor", []string{"approval", "list", "--cursor", "", "--endpoint", "http://127.0.0.1:1"}},
		{"list whitespace cursor", []string{"approval", "list", "--cursor", "   ", "--endpoint", "http://127.0.0.1:1"}},
		{"list zero limit", []string{"approval", "list", "--limit", "0", "--endpoint", "http://127.0.0.1:1"}},
		{"list negative limit", []string{"approval", "list", "--limit", "-5", "--endpoint", "http://127.0.0.1:1"}},
		{"create missing action", []string{"approval", "create", "--resource-id", "sys_1", "--endpoint", "http://127.0.0.1:1"}},
		{"create invalid action", []string{"approval", "create", "--action", "bogus:op", "--resource-id", "sys_1", "--endpoint", "http://127.0.0.1:1"}},
		{"create missing resource-id", []string{"approval", "create", "--action", "deploy:prod", "--endpoint", "http://127.0.0.1:1"}},
		{"create positional arg", []string{"approval", "create", "extra", "--action", "deploy:prod", "--resource-id", "x", "--endpoint", "http://127.0.0.1:1"}},
		{"create empty idempotency-key", []string{"approval", "create", "--action", "deploy:prod", "--resource-id", "x", "--idempotency-key", "", "--endpoint", "http://127.0.0.1:1"}},
		{"approve missing id", []string{"approval", "approve", "--endpoint", "http://127.0.0.1:1"}},
		{"approve unsafe id", []string{"approval", "approve", "../escape", "--endpoint", "http://127.0.0.1:1"}},
		{"approve invalid if-match", []string{"approval", "approve", "apr_1", "--if-match", "bad", "--endpoint", "http://127.0.0.1:1"}},
		{"approve empty idempotency-key", []string{"approval", "approve", "apr_1", "--idempotency-key", "", "--endpoint", "http://127.0.0.1:1"}},
		{"reject missing id", []string{"approval", "reject", "--endpoint", "http://127.0.0.1:1"}},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := runCLI(t, tc.args, ""); err == nil {
				t.Errorf("run(%v) succeeded; want error", tc.args)
			}
		})
	}

	// Missing positive revision in GET response fails before POST
	postCalled := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			postCalled = true
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"apr_1","action":"deploy:prod","resource_id":"x","status":"pending","revision":0}`)
	}))
	defer server.Close()
	if _, _, err := runCLI(t, []string{"approval", "approve", "apr_1", "--yes", "--endpoint", server.URL}, ""); err == nil || !strings.Contains(err.Error(), "positive revision") {
		t.Fatalf("expected missing positive revision error, got: %v", err)
	}
	if postCalled {
		t.Fatal("POST should not be called when GET response has non-positive revision")
	}
}

func TestApprovalCreateJobApprovalGateAction(t *testing.T) {
	isolateEnv(t)
	var gotBody map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/v1/control/approvals" {
			_ = json.NewDecoder(r.Body).Decode(&gotBody)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"id":"apr_01J00000000000000000000010","action":"job:approval_gate","resource_id":"job_01J00000000000000000000010","status":"pending","revision":1}`)
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()

	out, _, err := runCLI(t, []string{
		"approval", "create",
		"--action", string(domain.ApprovalJobGate),
		"--resource-id", "job_01J00000000000000000000010",
		"--endpoint", server.URL,
	}, "")
	if err != nil {
		t.Fatalf("approval create job:approval_gate: %v", err)
	}
	if !strings.Contains(out, `"action":"job:approval_gate"`) {
		t.Fatalf("unexpected output: %q", out)
	}
	if gotBody["action"] != "job:approval_gate" || gotBody["resource_id"] != "job_01J00000000000000000000010" {
		t.Fatalf("unexpected request body: %+v", gotBody)
	}
}
