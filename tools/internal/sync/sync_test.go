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
	for _, want := range []string{
		"summary=PR #42 (merged): Fix 1gr-101newline",
		"url=https://github.com/org/repo/pull/42",
		"issue_ids=1GR-101,1GR-202,1GR-303",
		"event_type=pull_request",
		"pr_state=merged",
		"commit_sha=abcdef1234567",
		"idempotency_key=slo-sync:pr:42:merged:abcdef1",
	} {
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
	for _, want := range []string{
		"summary=Push to main (1234567): feat: ship 1GR-99",
		"issue_ids=1GR-12,1GR-99",
		"event_type=push",
		"commit_sha=1234567890abcdef",
		"idempotency_key=slo-sync:push:1234567890abcdef",
	} {
		if !strings.Contains(string(rawPush), want) {
			t.Fatalf("push output missing %q:\n%s", want, string(rawPush))
		}
	}

	outRel := filepath.Join(dir, "out_rel")
	rc := RunReleaseMeta(ReleaseMetaConfig{
		ReleaseTag:   "v1.4.0",
		CommitSHA:    "deadbeef12345678",
		ReleaseURL:   "https://github.com/org/repo/releases/tag/v1.4.0",
		OCIImage:     "ghcr.io/groeponline/chef-server",
		OCIDigest:    "sha256:abc123",
		GitHubOutput: outRel,
	}, strings.NewReader("feat: add feature (1GR-500)\nfix: bug 1gr-100 and 1GR-500\n"), &stderr)
	if rc != 0 {
		t.Fatalf("RunReleaseMeta rc=%d stderr=%s", rc, stderr.String())
	}
	rawRel, _ := os.ReadFile(outRel)
	for _, want := range []string{
		"event_type=release",
		"release_tag=v1.4.0",
		"commit_sha=deadbeef12345678",
		"issue_ids=1GR-100,1GR-500",
		"idempotency_key=slo-sync:release:v1.4.0",
		"sha256:abc123",
	} {
		if !strings.Contains(string(rawRel), want) {
			t.Errorf("release output missing %q:\n%s", want, string(rawRel))
		}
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
		case r.Method == http.MethodGet && r.URL.Path == "/v1/blocks/ok-page/children":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"results":[],"has_more":false}`))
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
		LinearOutcome:    "success",
		LinearConclusion: "success",
		LinearSkipped:    "1GR-1",
		NotionOutcome:    "success",
		NotionConclusion: "success",
		NotionSkipped:    "1",
		RunAttempt:       "2",
		StepSummary:      sum2,
	}, &stderr)
	if rc != 0 {
		t.Fatalf("expected rc=0 on clean idempotent rerun, got %d", rc)
	}
	raw2, _ := os.ReadFile(sum2)
	for _, want := range []string{"idempotente rerun (run_attempt=2)", "idempotent overgeslagen"} {
		if !strings.Contains(string(raw2), want) {
			t.Fatalf("expected %q in rerun summary:\n%s", want, string(raw2))
		}
	}

	sum2Fail := filepath.Join(dir, "s2_fail.md")
	rc = RunReport(ReportConfig{
		MetaOutcome:      "success",
		MetaConclusion:   "success",
		LinearOutcome:    "success",
		LinearConclusion: "success",
		NotionOutcome:    "failure",
		NotionConclusion: "success",
		RunAttempt:       "2",
		StepSummary:      sum2Fail,
	}, &stderr)
	if rc != 1 {
		t.Fatalf("expected rc=1 when rerun has an actual target failure, got %d", rc)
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

func TestRunLinearIdempotencyAndStateTransitions(t *testing.T) {
	t.Parallel()
	var comments []string
	currentState := map[string]any{"id": "st-backlog", "name": "Backlog", "type": "backlog"}
	var commentCreates atomic.Int32
	var issueUpdates atomic.Int32
	var lastStateID string

	teamStates := []any{
		map[string]any{"id": "st-backlog", "name": "Backlog", "type": "backlog"},
		map[string]any{"id": "st-prog", "name": "In Progress", "type": "started"},
		map[string]any{"id": "st-review", "name": "In Review", "type": "started"},
		map[string]any{"id": "st-done", "name": "Done", "type": "completed"},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		query, _ := body["query"].(string)
		vars, _ := body["variables"].(map[string]any)
		switch {
		case strings.Contains(query, "commentCreate"):
			commentCreates.Add(1)
			comments = append(comments, vars["body"].(string))
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"commentCreate": map[string]any{"success": true}}})
		case strings.Contains(query, "issueUpdate"):
			issueUpdates.Add(1)
			lastStateID = vars["stateId"].(string)
			for _, raw := range teamStates {
				st := raw.(map[string]any)
				if st["id"] == lastStateID {
					currentState = st
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"issueUpdate": map[string]any{"success": true}}})
		default:
			nodes := make([]any, 0, len(comments))
			for _, c := range comments {
				nodes = append(nodes, map[string]any{"body": c})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"issue": map[string]any{
						"id":         "uuid-100",
						"identifier": "1GR-100",
						"state":      currentState,
						"team": map[string]any{
							"id":     "team-1",
							"states": map[string]any{"nodes": teamStates},
						},
						"comments": map[string]any{
							"nodes":    nodes,
							"pageInfo": map[string]any{"hasNextPage": false, "endCursor": ""},
						},
					},
				},
			})
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	var stdout, stderr bytes.Buffer

	// 1. PR opened transitions Backlog -> In Progress and posts comment once; rerun produces 0 duplicates.
	prCfg := LinearConfig{
		APIKey:          "lin_key",
		Summary:         "PR #10 (opened): Add feature",
		EventURL:        "https://github.com/org/repo/pull/10",
		IssueIDs:        "1GR-100",
		EventType:       "pull_request",
		PRState:         "opened",
		IdempotencyKey:  "slo-sync:pr:10:opened:abc1234",
		StateInProgress: "In Progress",
		StateInReview:   "In Review",
		StateDone:       "Done",
		GitHubOutput:    filepath.Join(dir, "pr1"),
		StepSummary:     filepath.Join(dir, "sum1"),
		Endpoint:        srv.URL,
		RetryDelay:      time.Millisecond,
	}
	if rc := RunLinear(context.Background(), prCfg, &stdout, &stderr); rc != 0 {
		t.Fatalf("PR opened run 1 rc=%d stderr=%s", rc, stderr.String())
	}
	if commentCreates.Load() != 1 || issueUpdates.Load() != 1 || lastStateID != "st-prog" {
		t.Fatalf("PR opened run 1: comments=%d updates=%d state=%s", commentCreates.Load(), issueUpdates.Load(), lastStateID)
	}
	if rc := RunLinear(context.Background(), prCfg, &stdout, &stderr); rc != 0 {
		t.Fatalf("PR opened rerun rc=%d stderr=%s", rc, stderr.String())
	}
	if commentCreates.Load() != 1 || issueUpdates.Load() != 1 {
		t.Fatalf("PR opened rerun must not duplicate writes: comments=%d updates=%d", commentCreates.Load(), issueUpdates.Load())
	}

	// 2. Push to main MUST NOT transition to Done even if StateMerged is misconfigured to "Done".
	pushCfg := LinearConfig{
		APIKey:         "lin_key",
		Summary:        "Push to main (abc1234): feat: merge",
		EventURL:       "https://github.com/org/repo/commit/abc1234",
		IssueIDs:       "1GR-100",
		EventType:      "push",
		IdempotencyKey: "slo-sync:push:abc1234",
		StateMerged:    "Done",
		StateDone:      "Done",
		GitHubOutput:   filepath.Join(dir, "push1"),
		StepSummary:    filepath.Join(dir, "sum2"),
		Endpoint:       srv.URL,
		RetryDelay:     time.Millisecond,
	}
	if rc := RunLinear(context.Background(), pushCfg, &stdout, &stderr); rc != 0 {
		t.Fatalf("push run rc=%d stderr=%s", rc, stderr.String())
	}
	if lastStateID == "st-done" || issueUpdates.Load() != 1 {
		t.Fatalf("push event must NEVER transition issue to Done: state=%s updates=%d", lastStateID, issueUpdates.Load())
	}

	// 3. Verified post-promotion release event posts SemVer + OCI digest and transitions to Done; rerun is a no-op.
	relCfg := LinearConfig{
		APIKey:          "lin_key",
		Summary:         "Release v1.5.0 promoted to production (abc1234, sha256:deadbeef)",
		EventURL:        "https://github.com/org/repo/releases/tag/v1.5.0",
		IssueIDs:        "1GR-100",
		EventType:       "release",
		ReleaseTag:      "v1.5.0",
		OCIDigest:       "sha256:deadbeef",
		IdempotencyKey:  "slo-sync:release:v1.5.0",
		ReleasePromoted: true,
		StateDone:       "Done",
		GitHubOutput:    filepath.Join(dir, "rel1"),
		StepSummary:     filepath.Join(dir, "sum3"),
		Endpoint:        srv.URL,
		RetryDelay:      time.Millisecond,
	}
	if rc := RunLinear(context.Background(), relCfg, &stdout, &stderr); rc != 0 {
		t.Fatalf("release run 1 rc=%d stderr=%s", rc, stderr.String())
	}
	if commentCreates.Load() != 3 || issueUpdates.Load() != 2 || lastStateID != "st-done" {
		t.Fatalf("release run 1: comments=%d updates=%d state=%s", commentCreates.Load(), issueUpdates.Load(), lastStateID)
	}
	if !strings.Contains(comments[len(comments)-1], "v1.5.0") || !strings.Contains(comments[len(comments)-1], "<!-- slo-sync-key:slo-sync:release:v1.5.0 -->") {
		t.Fatalf("release comment missing tag or idempotency marker: %q", comments[len(comments)-1])
	}
	if rc := RunLinear(context.Background(), relCfg, &stdout, &stderr); rc != 0 {
		t.Fatalf("release rerun rc=%d stderr=%s", rc, stderr.String())
	}
	if commentCreates.Load() != 3 || issueUpdates.Load() != 2 {
		t.Fatalf("release rerun produced duplicate writes: comments=%d updates=%d", commentCreates.Load(), issueUpdates.Load())
	}
}

func TestRunNotionChildBlockDeduplication(t *testing.T) {
	t.Parallel()
	var blocks []map[string]any
	var patchCount atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/pages/changelog-page":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "changelog-page"})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/blocks/changelog-page/children":
			_ = json.NewEncoder(w).Encode(map[string]any{"results": blocks, "has_more": false})
		case r.Method == http.MethodPatch && r.URL.Path == "/v1/blocks/changelog-page/children":
			patchCount.Add(1)
			var payload struct {
				Children []map[string]any `json:"children"`
			}
			_ = json.NewDecoder(r.Body).Decode(&payload)
			blocks = append(blocks, payload.Children...)
			_ = json.NewEncoder(w).Encode(map[string]any{"results": payload.Children})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	var stdout, stderr bytes.Buffer
	cfg := NotionConfig{
		Token:          "secret_tok",
		PageID:         "changelog-page",
		Summary:        "Release v1.5.0 promoted to production",
		EventURL:       "https://github.com/org/repo/releases/tag/v1.5.0",
		IssueIDs:       "1GR-100",
		IdempotencyKey: "slo-sync:release:v1.5.0",
		GitHubOutput:   filepath.Join(dir, "notion_out"),
		StepSummary:    filepath.Join(dir, "notion_sum"),
		BaseURL:        srv.URL,
		RetryDelay:     time.Millisecond,
		Now:            func() time.Time { return time.Date(2026, 4, 20, 10, 30, 0, 0, time.UTC) },
	}
	if rc := RunNotion(context.Background(), cfg, &stdout, &stderr); rc != 0 || patchCount.Load() != 1 {
		t.Fatalf("first RunNotion rc=%d patches=%d stderr=%s", rc, patchCount.Load(), stderr.String())
	}
	// Re-running for the same SemVer tag must produce zero duplicate PATCH calls.
	stdout.Reset()
	if rc := RunNotion(context.Background(), cfg, &stdout, &stderr); rc != 0 || patchCount.Load() != 1 {
		t.Fatalf("rerun RunNotion rc=%d patches=%d stdout=%q stderr=%s", rc, patchCount.Load(), stdout.String(), stderr.String())
	}
	if !strings.Contains(stdout.String(), "skipped duplicate") {
		t.Fatalf("expected skipped duplicate notice, got %q", stdout.String())
	}
	// Even with a different/empty idempotency key, matching EventURL must still deduplicate.
	cfgURLOnly := cfg
	cfgURLOnly.IdempotencyKey = ""
	if rc := RunNotion(context.Background(), cfgURLOnly, &stdout, &stderr); rc != 0 || patchCount.Load() != 1 {
		t.Fatalf("URL-only dedupe RunNotion rc=%d patches=%d", rc, patchCount.Load())
	}
}

func TestSyncPaginationAndReleaseEventMeta(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	// 1. RunMeta with GitHub release event payload.
	relEvent := filepath.Join(dir, "release.json")
	_ = os.WriteFile(relEvent, []byte(`{
		"release": {
			"tag_name": "v2.1.0",
			"name": "Release 1GR-701",
			"body": "Includes 1GR-702",
			"html_url": "https://github.com/org/repo/releases/tag/v2.1.0",
			"target_commitish": "cafebabe123456"
		}
	}`), 0o644)
	outRel := filepath.Join(dir, "out_rel_ev")
	var stderr bytes.Buffer
	if rc := RunMeta("release", relEvent, "", outRel, &stderr); rc != 0 {
		t.Fatalf("RunMeta release rc=%d stderr=%s", rc, stderr.String())
	}
	rawRel, _ := os.ReadFile(outRel)
	for _, want := range []string{"event_type=release", "release_tag=v2.1.0", "issue_ids=1GR-701,1GR-702", "idempotency_key=slo-sync:release:v2.1.0"} {
		if !strings.Contains(string(rawRel), want) {
			t.Errorf("release event meta missing %q:\n%s", want, string(rawRel))
		}
	}

	// 2. Linear paginated comments dedupe + type-based state fallback (no explicit state names).
	var linearMutations atomic.Int32
	var updatedState string
	linearSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		query, _ := body["query"].(string)
		vars, _ := body["variables"].(map[string]any)
		switch {
		case strings.Contains(query, "commentCreate"):
			linearMutations.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"commentCreate": map[string]any{"success": true}}})
		case strings.Contains(query, "issueUpdate"):
			updatedState, _ = vars["stateId"].(string)
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"issueUpdate": map[string]any{"success": true}}})
		case strings.Contains(query, "$after"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"issue": map[string]any{
						"comments": map[string]any{
							"nodes":    []any{map[string]any{"body": "old <!-- slo-sync-key:slo-sync:pr:9:ready_for_review:1111111 -->"}},
							"pageInfo": map[string]any{"hasNextPage": false, "endCursor": ""},
						},
					},
				},
			})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"issue": map[string]any{
						"id":         "uuid-9",
						"identifier": "1GR-9",
						"state":      map[string]any{"id": "st-unstarted", "name": "Todo", "type": "unstarted"},
						"team": map[string]any{
							"id": "team-1",
							"states": map[string]any{
								"nodes": []any{
									map[string]any{"id": "st-unstarted", "name": "Todo", "type": "unstarted"},
									map[string]any{"id": "st-started", "name": "Active", "type": "started"},
								},
							},
						},
						"comments": map[string]any{
							"nodes":    []any{map[string]any{"body": "page 1 comment"}},
							"pageInfo": map[string]any{"hasNextPage": true, "endCursor": "cur-2"},
						},
					},
				},
			})
		}
	}))
	defer linearSrv.Close()

	var stdout bytes.Buffer
	rc := RunLinear(context.Background(), LinearConfig{
		APIKey:         "lin_key",
		Summary:        "PR #9 (ready_for_review): Ready",
		EventURL:       "https://github.com/org/repo/pull/9",
		IssueIDs:       "1GR-9",
		EventType:      "pull_request",
		PRState:        "ready_for_review",
		IdempotencyKey: "slo-sync:pr:9:ready_for_review:1111111",
		GitHubOutput:   filepath.Join(dir, "lin_page_out"),
		StepSummary:    filepath.Join(dir, "lin_page_sum"),
		Endpoint:       linearSrv.URL,
		RetryDelay:     time.Millisecond,
	}, &stdout, &stderr)
	if rc != 0 || linearMutations.Load() != 0 || updatedState != "st-started" {
		t.Fatalf("paginated Linear sync rc=%d commentCreates=%d updatedState=%q stderr=%s", rc, linearMutations.Load(), updatedState, stderr.String())
	}

	// 3. Notion paginated child blocks dedupe across page 2.
	var notionPatches atomic.Int32
	notionSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/pages/paged":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "paged"})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/blocks/paged/children":
			if r.URL.Query().Get("start_cursor") == "" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"results":     []any{map[string]any{"type": "paragraph", "paragraph": map[string]any{"rich_text": []any{map[string]any{"plain_text": "unrelated"}}}}},
					"has_more":    true,
					"next_cursor": "page2",
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"results":  []any{map[string]any{"type": "bulleted_list_item", "bulleted_list_item": map[string]any{"rich_text": []any{map[string]any{"plain_text": "entry [slo-sync:push:deadbeef]"}}}}},
				"has_more": false,
			})
		case r.Method == http.MethodPatch:
			notionPatches.Add(1)
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer notionSrv.Close()

	rc = RunNotion(context.Background(), NotionConfig{
		Token:          "tok",
		PageID:         "paged",
		Summary:        "Push",
		EventURL:       "https://github.com/org/repo/commit/deadbeef",
		IdempotencyKey: "slo-sync:push:deadbeef",
		GitHubOutput:   filepath.Join(dir, "notion_page_out"),
		BaseURL:        notionSrv.URL,
		RetryDelay:     time.Millisecond,
	}, &stdout, &stderr)
	if rc != 0 || notionPatches.Load() != 0 {
		t.Fatalf("paginated Notion dedupe rc=%d patches=%d stderr=%s", rc, notionPatches.Load(), stderr.String())
	}
}
