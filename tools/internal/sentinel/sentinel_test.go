package sentinel

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func shaHex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func writeTrustFixture(t *testing.T) (string, []byte) {
	t.Helper()
	root := t.TempDir()
	verifyBytes := []byte("name: Milestone verification\n")
	hygieneBytes := []byte("name: Hygiene Gates\n")
	e2iBytes := []byte("name: Error to insight\n")
	scriptBytes := []byte("package sentinel\n")

	files := map[string][]byte{
		".github/workflows/verify.yml":           verifyBytes,
		".github/workflows/hygiene.yml":          hygieneBytes,
		".github/workflows/error-to-insight.yml": e2iBytes,
		"tools/internal/sentinel/trust.go":       scriptBytes,
		"tools/internal/sentinel/classify.go":    scriptBytes,
		"tools/internal/sentinel/collect.go":     scriptBytes,
	}
	for rel, content := range files {
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, content, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	trustCfg := map[string]any{
		"schema_version": 1,
		"workflows": map[string]string{
			".github/workflows/verify.yml":  shaHex(verifyBytes),
			".github/workflows/hygiene.yml": shaHex(hygieneBytes),
		},
		"contract_workflows": map[string]string{
			".github/workflows/error-to-insight.yml": shaHex(e2iBytes),
		},
		"contract_scripts": map[string]string{
			"tools/internal/sentinel/trust.go":    shaHex(scriptBytes),
			"tools/internal/sentinel/classify.go": shaHex(scriptBytes),
			"tools/internal/sentinel/collect.go":  shaHex(scriptBytes),
		},
	}
	rawCfg, err := json.Marshal(trustCfg)
	if err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(root, filepath.FromSlash(SentinelTrustConfigPath))
	if err := os.MkdirAll(filepath.Dir(cfgPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfgPath, rawCfg, 0o644); err != nil {
		t.Fatal(err)
	}
	return root, verifyBytes
}

func TestClassifySentinelOnlyAndValidation(t *testing.T) {
	t.Parallel()
	run := map[string]any{"name": "Milestone verification", "event": "pull_request", "path": ".github/workflows/verify.yml"}
	sentinelJob := map[string]any{
		"id":         101,
		"name":       "verify",
		"conclusion": "failure",
		"steps": []any{
			map[string]any{"name": "Reject draft pull request", "conclusion": "failure"},
		},
	}
	otherJob := map[string]any{
		"id":         102,
		"name":       "verify (amd64)",
		"conclusion": "failure",
		"steps": []any{
			map[string]any{"name": "Run tests", "conclusion": "failure"},
		},
	}
	passedJob := map[string]any{
		"id":         103,
		"name":       "verify (arm64)",
		"conclusion": "success",
		"steps":      []any{},
	}

	ok, err := ClassifySentinelOnly(run, []map[string]any{sentinelJob, passedJob}, true)
	if err != nil || !ok {
		t.Fatalf("expected sentinel_only=true, got ok=%v err=%v", ok, err)
	}
	ok, err = ClassifySentinelOnly(run, []map[string]any{sentinelJob}, false)
	if err != nil || ok {
		t.Fatalf("untrusted sentinel must return false, got ok=%v err=%v", ok, err)
	}
	ok, err = ClassifySentinelOnly(run, []map[string]any{sentinelJob, otherJob}, true)
	if err != nil || ok {
		t.Fatalf("mixed sentinel + real failure must return false, got ok=%v err=%v", ok, err)
	}

	// ValidateJobsPayload completeness and error checks
	if _, err := ValidateJobsPayload(map[string]any{"total_count": 2, "jobs": []any{sentinelJob}}); err == nil {
		t.Fatal("expected incomplete jobs payload error")
	}
	if _, err := ValidateJobsPayload(map[string]any{"total_count": 1, "jobs": []any{sentinelJob}}); err != nil {
		t.Fatalf("unexpected valid jobs payload error: %v", err)
	}
	if _, err := ValidateJobsPayload(map[string]any{"total_count": -1, "jobs": []any{}}); err == nil {
		t.Fatal("expected negative total_count error")
	}
	if _, err := ValidateJobsPayload(map[string]any{"total_count": 1, "jobs": []any{map[string]any{"id": 0}}}); err == nil {
		t.Fatal("expected invalid job id error")
	}
}

func TestTrustConfigAndStrictJSON(t *testing.T) {
	t.Parallel()
	root, verifyBytes := writeTrustFixture(t)

	if _, err := TrustedDefaultWorkflow(".github/workflows/verify.yml", root); err != nil {
		t.Fatalf("TrustedDefaultWorkflow failed: %v", err)
	}
	if _, err := DecodeStrictJSONObject([]byte(`{"a":1,"a":2}`)); err == nil {
		t.Fatal("expected duplicate JSON key error")
	}
	if _, err := DecodeStrictJSONObject([]byte(`{"a":1} trailing`)); err == nil {
		t.Fatal("expected trailing data error")
	}

	// Tampering with pinned contract script must fail trust verification
	scriptPath := filepath.Join(root, "tools", "internal", "sentinel", "trust.go")
	if err := os.WriteFile(scriptPath, []byte("tampered"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := TrustedDefaultWorkflow(".github/workflows/verify.yml", root); err == nil {
		t.Fatal("expected tampered contract script to fail trust check")
	}
	_ = verifyBytes
}

func TestHTTPNoRedirectFetchJobsAndRunClassify(t *testing.T) {
	t.Parallel()
	root, verifyBytes := writeTrustFixture(t)
	headSHA := strings.Repeat("a", 40)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-GitHub-Api-Version") != GitHubAPIVersion {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch {
		case strings.Contains(r.URL.Path, "/redirect"):
			http.Redirect(w, r, "/other", http.StatusFound)
		case strings.Contains(r.URL.Path, "/contents/.github/workflows/verify.yml"):
			_, _ = w.Write(verifyBytes)
		case strings.Contains(r.URL.Path, "/runs/555/jobs"):
			page := r.URL.Query().Get("page")
			if page == "1" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"total_count": 2,
					"jobs": []any{
						map[string]any{
							"id":         10,
							"name":       "verify",
							"conclusion": "failure",
							"steps":      []any{map[string]any{"name": "Reject draft pull request", "conclusion": "failure"}},
						},
					},
				})
			} else {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"total_count": 2,
					"jobs": []any{
						map[string]any{"id": 11, "name": "verify (amd64)", "conclusion": "success", "steps": []any{}},
					},
				})
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewNoRedirectClient(0)
	if _, err := GitHubRequest(context.Background(), client, srv.URL+"/redirect", "tok", "", MaxJobsBytes); err == nil {
		t.Fatal("expected redirect to be rejected")
	}
	callerClient := &http.Client{}
	if _, err := GitHubRequest(context.Background(), callerClient, srv.URL+"/redirect", "tok", "", MaxJobsBytes); err == nil {
		t.Fatal("expected redirect to be rejected for caller-supplied client without CheckRedirect")
	}
	if callerClient.CheckRedirect != nil {
		t.Fatal("GitHubRequest must not mutate caller-supplied http.Client")
	}

	// End-to-end RunClassify -> sentinel_only=true
	eventFile := filepath.Join(t.TempDir(), "event.json")
	eventPayload := map[string]any{
		"workflow_run": map[string]any{
			"id":            555,
			"name":          "Milestone verification",
			"path":          ".github/workflows/verify.yml",
			"event":         "pull_request",
			"head_sha":      headSHA,
			"pull_requests": []any{map[string]any{"number": 42}},
		},
	}
	rawEvent, _ := json.Marshal(eventPayload)
	if err := os.WriteFile(eventFile, rawEvent, 0o644); err != nil {
		t.Fatal(err)
	}
	outFile := filepath.Join(t.TempDir(), "github_output")
	var stdout, stderr bytes.Buffer
	rc := RunClassify(context.Background(), ClassifyConfig{
		EventName:    "workflow_run",
		EventPath:    eventFile,
		RunID:        "555",
		Repository:   "GroepOnline/Smart-load-orchestra",
		Token:        "tok",
		GitHubOutput: outFile,
		Root:         root,
		APIBase:      srv.URL,
		Client:       client,
	}, &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("RunClassify rc=%d stderr=%s", rc, stderr.String())
	}
	gotOut, _ := os.ReadFile(outFile)
	if !strings.Contains(string(gotOut), "sentinel_only=true") {
		t.Fatalf("expected sentinel_only=true, got %q", string(gotOut))
	}

	// Trust evidence includes PR number and sha256
	ev := SentinelTrustEvidence(context.Background(), client, srv.URL, eventPayload["workflow_run"].(map[string]any), "GroepOnline/Smart-load-orchestra", "tok", root)
	if ev["sentinel_trusted"] != true || ev["pull_request_number"] != int64(42) || ev["sentinel_workflow_sha256"] != shaHex(verifyBytes) {
		t.Fatalf("unexpected trust evidence: %#v", ev)
	}

	// Non-workflow_run event fails open to false
	outFile2 := filepath.Join(t.TempDir(), "github_output2")
	stdout.Reset()
	rc = RunClassify(context.Background(), ClassifyConfig{EventName: "schedule", GitHubOutput: outFile2}, &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("schedule RunClassify rc=%d", rc)
	}
	gotOut2, _ := os.ReadFile(outFile2)
	if !strings.Contains(string(gotOut2), "sentinel_only=false") {
		t.Fatalf("expected sentinel_only=false, got %q", string(gotOut2))
	}

	// Malformed event fails open with warning and rc=0
	outFile3 := filepath.Join(t.TempDir(), "github_output3")
	stdout.Reset()
	rc = RunClassify(context.Background(), ClassifyConfig{EventName: "workflow_run", EventPath: "/nonexistent", GitHubOutput: outFile3}, &stdout, &stderr)
	if rc != 0 || !strings.Contains(stdout.String(), "::warning title=Draft sentinel prefilter skipped::") {
		t.Fatalf("expected fail-open warning, rc=%d stdout=%q", rc, stdout.String())
	}

	// Edge cases: bad head SHA, oversized file, deep JSON nesting, duplicate job ID
	if _, err := FetchHeadWorkflow(context.Background(), client, srv.URL, "org/repo", ".github/workflows/verify.yml", "not-a-sha", "tok"); err == nil {
		t.Fatal("expected bad head SHA error")
	}
	bigFile := filepath.Join(t.TempDir(), "big.txt")
	_ = os.WriteFile(bigFile, bytes.Repeat([]byte("a"), 20), 0o644)
	if _, err := ReadBoundedFile(bigFile, 10, "test file"); err == nil {
		t.Fatal("expected bounded file size error")
	}
	nested := strings.Repeat("[", 70) + strings.Repeat("]", 70)
	if _, err := DecodeStrictJSONObject([]byte(nested)); err == nil {
		t.Fatal("expected max nesting depth error")
	}
	dupSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"total_count": 2,
			"jobs":        []any{map[string]any{"id": 1, "steps": []any{}}},
		})
	}))
	defer dupSrv.Close()
	if _, err := FetchJobs(context.Background(), client, dupSrv.URL, "org/repo", "1", "tok"); err == nil {
		t.Fatal("expected duplicate job id error during pagination")
	}
}

func TestRunClassifyFailsOpenWhenOutputCannotBeWritten(t *testing.T) {
	t.Parallel()
	blocked := filepath.Join(t.TempDir(), "output-dir")
	if err := os.Mkdir(blocked, 0o755); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	rc := RunClassify(context.Background(), ClassifyConfig{EventName: "schedule", GitHubOutput: blocked}, &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("RunClassify must fail open, rc=%d stderr=%s", rc, stderr.String())
	}
	if !strings.Contains(stderr.String(), "::warning title=Draft sentinel prefilter output::") {
		t.Fatalf("missing fail-open warning: %q", stderr.String())
	}
}
