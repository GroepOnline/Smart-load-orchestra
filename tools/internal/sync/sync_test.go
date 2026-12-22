package sync

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestSanitizeAndRunMeta(t *testing.T) {
	t.Parallel()
	if got := SanitizeOutput("ok\nline2\r\x00\x7f\u0085é"); got != "okline2é" {
		t.Fatalf("SanitizeOutput=%q, want okline2é", got)
	}
	if got := EscapeWorkflowCommand("100%\r\nnext"); got != "100%25%0D%0Anext" {
		t.Fatalf("EscapeWorkflowCommand=%q", got)
	}

	dir := t.TempDir()
	prEvent := filepath.Join(dir, "pr.json")
	_ = os.WriteFile(prEvent, []byte(`{
		"action": "closed",
		"pull_request": {
			"number": 42,
			"merged": true,
			"title": "Fix 1gr-101\nnewline",
			"html_url": "https://github.com/org/repo/pull/42",
			"head": {"ref": "feat/1GR-202"},
			"body": "Refs 1GR-101 and 1GR-303"
		}
	}`), 0o644)
	outFile := filepath.Join(dir, "out_pr")
	var stderr bytes.Buffer
	if rc := RunMeta("pull_request", prEvent, "abcdef1234567", outFile, &stderr); rc != 0 {
		t.Fatalf("RunMeta PR rc=%d stderr=%s", rc, stderr.String())
	}
	raw, _ := os.ReadFile(outFile)
	s := string(raw)
	for _, want := range []string{"summary=PR #42 (merged): Fix 1gr-101newline", "url=https://github.com/org/repo/pull/42", "issue_ids=1GR-101,1GR-202,1GR-303"} {
		if !strings.Contains(s, want) {
			t.Errorf("PR output missing %q:\n%s", want, s)
		}
	}

	pushEvent := filepath.Join(dir, "push.json")
	_ = os.WriteFile(pushEvent, []byte(`{
		"head_commit": {"message": "feat: ship 1GR-99\n\nbody", "url": "https://github.com/org/repo/commit/1234567"},
		"commits": [{"message": "fix: 1GR-12"}]
	}`), 0o644)
	outPush := filepath.Join(dir, "out_push")
	if rc := RunMeta("push", pushEvent, "1234567890abcdef", outPush, &stderr); rc != 0 {
		t.Fatalf("RunMeta push rc=%d stderr=%s", rc, stderr.String())
	}
	rawPush, _ := os.ReadFile(outPush)
	if !strings.Contains(string(rawPush), "summary=Push to main (1234567): feat: ship 1GR-99") || !strings.Contains(string(rawPush), "issue_ids=1GR-12,1GR-99") {
		t.Fatalf("unexpected push output:\n%s", string(rawPush))
	}
}

func TestRunLinearRetryAndPartialFailure(t *testing.T) {
	t.Parallel()
	var queryAttempts atomic.Int32
	var mutationAttempts atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		query, _ := body["query"].(string)
		vars, _ := body["variables"].(map[string]any)
		if strings.HasPrefix(query, "query") {
			id, _ := vars["id"].(string)
			switch id {
			case "1GR-1":
				if queryAttempts.Add(1) == 1 {
					w.WriteHeader(http.StatusBadGateway)
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"issue": map[string]any{"id": "uuid-1", "identifier": "1GR-1"}}})
			case "1GR-2":
				_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"issue": nil}})
			case "1GR-3":
				_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"issue": map[string]any{"id": "uuid-3", "identifier": "1GR-3"}}})
			}
			return
		}
		issueID, _ := vars["issueId"].(string)
		if issueID == "uuid-3" {
			mutationAttempts.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"errors": []any{map[string]any{"message": "boom"}}})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"commentCreate": map[string]any{"success": true}}})
	}))
	defer srv.Close()

	dir := t.TempDir()
	outFile := filepath.Join(dir, "gh_out")
	sumFile := filepath.Join(dir, "summary.md")
	var stdout, stderr bytes.Buffer
	rc := RunLinear(context.Background(), LinearConfig{
		APIKey:       "lin_key",
		Summary:      "PR #1",
		EventURL:     "https://example.invalid/1",
		IssueIDs:     "1GR-1,1GR-2,1GR-3",
		GitHubOutput: outFile,
		StepSummary:  sumFile,
		Endpoint:     srv.URL,
		RetryDelay:   time.Millisecond,
	}, &stdout, &stderr)
	if rc != 1 {
		t.Fatalf("expected rc=1 for partial failure, got %d", rc)
	}
	if queryAttempts.Load() != 2 {
		t.Fatalf("expected 2 query attempts for 1GR-1 retry, got %d", queryAttempts.Load())
	}
	if mutationAttempts.Load() != 1 {
		t.Fatalf("mutation must NOT be retried, got %d attempts", mutationAttempts.Load())
	}
	outRaw, _ := os.ReadFile(outFile)
	if !strings.Contains(string(outRaw), "linear_posted=1GR-1") || !strings.Contains(string(outRaw), "linear_failed=1GR-3") {
		t.Fatalf("unexpected outputs:\n%s", string(outRaw))
	}
	sumRaw, _ := os.ReadFile(sumFile)
	for _, want := range []string{"comment geplaatst", "niet gevonden in Linear", "GEFAALD"} {
		if !strings.Contains(string(sumRaw), want) {
			t.Errorf("summary missing %q:\n%s", want, string(sumRaw))
		}
	}
}

func TestRunNotionSuccessAndHTTPHints(t *testing.T) {
	t.Parallel()
	var patchCount atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/pages/ok-page":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"ok-page"}`))
		case r.Method == http.MethodPatch && r.URL.Path == "/v1/blocks/ok-page/children":
			patchCount.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"results":[]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/pages/not-shared":
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"message":"Could not find page"}`))
		default:
			w.WriteHeader(http.StatusUnauthorized)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	outFile := filepath.Join(dir, "gh_out")
	sumFile := filepath.Join(dir, "summary.md")
	var stdout, stderr bytes.Buffer
	rc := RunNotion(context.Background(), NotionConfig{
		Token:        "secret_tok",
		PageID:       "ok-page",
		Summary:      "Push to main",
		EventURL:     "https://example.invalid/commit",
		IssueIDs:     "1GR-5",
		GitHubOutput: outFile,
		StepSummary:  sumFile,
		BaseURL:      srv.URL,
		RetryDelay:   time.Millisecond,
		Now:          func() time.Time { return time.Date(2026, 4, 20, 10, 30, 0, 0, time.UTC) },
	}, &stdout, &stderr)
	if rc != 0 || patchCount.Load() != 1 {
		t.Fatalf("RunNotion rc=%d patches=%d stderr=%s", rc, patchCount.Load(), stderr.String())
	}
	outRaw, _ := os.ReadFile(outFile)
	if !strings.Contains(string(outRaw), "notion_appended=1") {
		t.Fatalf("missing notion_appended=1: %s", string(outRaw))
	}

	stdout.Reset()
	rc = RunNotion(context.Background(), NotionConfig{
		Token:      "secret_tok",
		PageID:     "not-shared",
		BaseURL:    srv.URL,
		RetryDelay: time.Millisecond,
	}, &stdout, &stderr)
	if rc != 1 || !strings.Contains(stdout.String(), "integratie is niet gedeeld met deze pagina") {
		t.Fatalf("expected 404 Dutch hint, rc=%d stdout=%q", rc, stdout.String())
	}
}

func TestRunReportOutcomesAndRerunFailClosed(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	sum1 := filepath.Join(dir, "s1.md")
	var stderr bytes.Buffer
	rc := RunReport(ReportConfig{
		MetaOutcome:      "success",
		MetaConclusion:   "success",
		LinearOutcome:    "failure",
		LinearConclusion: "success",
		LinearPosted:     "1GR-1",
		LinearFailed:     "1GR-2",
		NotionOutcome:    "success",
		NotionConclusion: "success",
		RunAttempt:       "1",
		StepSummary:      sum1,
	}, &stderr)
	if rc != 1 {
		t.Fatalf("expected rc=1 on partial Linear failure, got %d", rc)
	}
	raw1, _ := os.ReadFile(sum1)
	if !strings.Contains(string(raw1), "gedeeltelijk gelukt") {
		t.Fatalf("expected gedeeltelijk gelukt in summary:\n%s", string(raw1))
	}

	sum2 := filepath.Join(dir, "s2.md")
	rc = RunReport(ReportConfig{
		MetaOutcome:      "success",
		MetaConclusion:   "success",
		LinearConclusion: "skipped",
		NotionConclusion: "skipped",
		RunAttempt:       "2",
		StepSummary:      sum2,
	}, &stderr)
	if rc != 1 {
		t.Fatalf("expected fail-closed rc=1 on rerun, got %d", rc)
	}
	raw2, _ := os.ReadFile(sum2)
	if !strings.Contains(string(raw2), "Reconciliatie handmatig nodig") {
		t.Fatalf("expected rerun reconciliation notice:\n%s", string(raw2))
	}

	sum3 := filepath.Join(dir, "s3.md")
	rc = RunReport(ReportConfig{
		MetaOutcome:      "success",
		MetaConclusion:   "success",
		LinearConclusion: "skipped",
		NotionOutcome:    "success",
		NotionConclusion: "success",
		RunAttempt:       "1",
		StepSummary:      sum3,
	}, &stderr)
	if rc != 0 {
		t.Fatalf("expected rc=0 on clean run, got %d", rc)
	}
}
