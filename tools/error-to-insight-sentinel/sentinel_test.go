package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func sha256Hex(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func makeTrustRoot(t *testing.T) (string, []byte) {
	t.Helper()
	root := t.TempDir()
	files := map[string][]byte{
		".github/workflows/verify.yml":                []byte("name: Milestone verification\n"),
		".github/workflows/hygiene.yml":               []byte("name: Hygiene Gates\n"),
		".github/workflows/error-to-insight.yml":      []byte("name: Error to insight\n"),
		"tools/error-to-insight-sentinel/sentinel.go": []byte("package main // sentinel\n"),
		"tools/error-to-insight-sentinel/trust.go":    []byte("package main // trust\n"),
		"tools/error-to-insight-sentinel/collect.go":  []byte("package main // collect\n"),
		"tools/error-to-insight-sentinel/main.go":     []byte("package main // main\n"),
	}
	for rel, content := range files {
		full := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, content, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cfg := map[string]any{
		"schema_version": 1,
		"workflows": map[string]string{
			".github/workflows/verify.yml":  sha256Hex(files[".github/workflows/verify.yml"]),
			".github/workflows/hygiene.yml": sha256Hex(files[".github/workflows/hygiene.yml"]),
		},
		"contract_workflows": map[string]string{
			".github/workflows/error-to-insight.yml": sha256Hex(files[".github/workflows/error-to-insight.yml"]),
		},
		"contract_scripts": map[string]string{
			"tools/error-to-insight-sentinel/sentinel.go": sha256Hex(files["tools/error-to-insight-sentinel/sentinel.go"]),
			"tools/error-to-insight-sentinel/trust.go":    sha256Hex(files["tools/error-to-insight-sentinel/trust.go"]),
			"tools/error-to-insight-sentinel/collect.go":  sha256Hex(files["tools/error-to-insight-sentinel/collect.go"]),
			"tools/error-to-insight-sentinel/main.go":     sha256Hex(files["tools/error-to-insight-sentinel/main.go"]),
		},
	}
	rawCfg, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(root, filepath.FromSlash(sentinelTrustConfigPath))
	if err := os.MkdirAll(filepath.Dir(cfgPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfgPath, rawCfg, 0o644); err != nil {
		t.Fatal(err)
	}
	return root, files[".github/workflows/verify.yml"]
}

func TestClassifySentinelOnlyAndValidation(t *testing.T) {
	run := map[string]any{
		"name":  "Milestone verification",
		"event": "pull_request",
		"path":  ".github/workflows/verify.yml",
	}
	sentinelJobMap := map[string]any{
		"id":         1,
		"name":       "verify",
		"conclusion": "failure",
		"steps": []any{
			map[string]any{"name": "Reject draft pull request", "conclusion": "failure"},
		},
	}
	otherJob := map[string]any{
		"id":         2,
		"name":       "verify (amd64)",
		"conclusion": "failure",
		"steps": []any{
			map[string]any{"name": "Build", "conclusion": "failure"},
		},
	}

	got, err := classifySentinelOnly(run, []map[string]any{sentinelJobMap}, true)
	if err != nil || !got {
		t.Fatalf("trusted sentinel only = %v (%v), want true", got, err)
	}
	got, err = classifySentinelOnly(run, []map[string]any{sentinelJobMap}, false)
	if err != nil || got {
		t.Fatalf("untrusted sentinel = %v (%v), want false", got, err)
	}
	got, err = classifySentinelOnly(run, []map[string]any{sentinelJobMap, otherJob}, true)
	if err != nil || got {
		t.Fatalf("mixed failure = %v (%v), want false", got, err)
	}

	if _, err := validateJobsPayload(map[string]any{"total_count": 2, "jobs": []any{sentinelJobMap}}); err == nil {
		t.Fatal("expected incomplete jobs payload error")
	}
	if jobs, err := validateJobsPayload(map[string]any{"total_count": 1, "jobs": []any{sentinelJobMap}}); err != nil || len(jobs) != 1 {
		t.Fatalf("valid jobs payload failed: %v", err)
	}
}

func TestTrustConfigValidationAndDuplicateKeys(t *testing.T) {
	root, _ := makeTrustRoot(t)
	if _, err := trustedDefaultWorkflow(".github/workflows/verify.yml", root); err != nil {
		t.Fatalf("valid trust config failed: %v", err)
	}

	// Tamper with a pinned workflow -> rejected.
	if err := os.WriteFile(filepath.Join(root, ".github/workflows/verify.yml"), []byte("tampered\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := trustedDefaultWorkflow(".github/workflows/verify.yml", root); err == nil {
		t.Fatal("expected error after workflow tampering")
	}

	// Duplicate JSON key rejected.
	if _, err := decodeNoDuplicateObject([]byte(`{"a":1,"a":2}`)); err == nil {
		t.Fatal("expected duplicate key error")
	}
}

func TestSentinelHTTPClassifyAndCollect(t *testing.T) {
	root, verifyBytes := makeTrustRoot(t)
	headSHA := strings.Repeat("a", 40)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "/jobs"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"total_count": 1,
				"jobs": []any{
					map[string]any{
						"id":         101,
						"name":       "verify",
						"conclusion": "failure",
						"steps": []any{
							map[string]any{"name": "Reject draft pull request", "conclusion": "failure"},
						},
					},
				},
			})
		case strings.Contains(r.URL.Path, "/contents/.github/workflows/verify.yml"):
			_, _ = w.Write(verifyBytes)
		case strings.HasSuffix(r.URL.Path, "/actions/runs/555"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":            555,
				"name":          "Milestone verification",
				"path":          ".github/workflows/verify.yml",
				"event":         "pull_request",
				"head_sha":      headSHA,
				"conclusion":    "failure",
				"pull_requests": []any{map[string]any{"number": 42}},
			})
		case strings.HasSuffix(r.URL.Path, "/actions/runs"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"workflow_runs": []any{
					map[string]any{"id": 555, "name": "Milestone verification", "path": ".github/workflows/verify.yml", "event": "pull_request", "head_sha": headSHA, "conclusion": "failure"},
					map[string]any{"id": 556, "name": "Build", "event": "push", "head_sha": headSHA, "conclusion": "failure"},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := newSentinelClient()
	client.baseURL = srv.URL

	eventFile := filepath.Join(t.TempDir(), "event.json")
	eventJSON, _ := json.Marshal(map[string]any{
		"workflow_run": map[string]any{
			"id":            555,
			"name":          "Milestone verification",
			"path":          ".github/workflows/verify.yml",
			"event":         "pull_request",
			"head_sha":      headSHA,
			"pull_requests": []any{map[string]any{"number": 42}},
		},
	})
	if err := os.WriteFile(eventFile, eventJSON, 0o644); err != nil {
		t.Fatal(err)
	}
	ghOut := filepath.Join(t.TempDir(), "github_output")

	var out, errOut bytes.Buffer
	code := runCLI(
		[]string{"--mode=classify"},
		map[string]string{
			"EVENT_NAME":    "workflow_run",
			"EVENT_PATH":    eventFile,
			"GH_TOKEN":      "tok",
			"REPOSITORY":    "GroepOnline/Smart-load-orchestra",
			"RUN_ID":        "555",
			"GITHUB_OUTPUT": ghOut,
		},
		root,
		client,
		&out,
		&errOut,
	)
	if code != 0 {
		t.Fatalf("classify code=%d stderr=%s", code, errOut.String())
	}
	ghOutRaw, err := os.ReadFile(ghOut)
	if err != nil || !strings.Contains(string(ghOutRaw), "sentinel_only=true") {
		t.Fatalf("GITHUB_OUTPUT = %q (%v), want sentinel_only=true", string(ghOutRaw), err)
	}

	// Collect schedule mode: prioritizes non-sentinel failures before possible sentinels.
	candidates := []map[string]any{
		{"id": 1, "name": "Milestone verification", "event": "pull_request"},
		{"id": 2, "name": "Build", "event": "pull_request"},
		{"id": 3, "name": "Hygiene Gates", "event": "pull_request"},
		{"id": 4, "name": "Milestone verification", "event": "push"},
	}
	ordered := prioritizeProbeCandidates(candidates)
	if ordered[0]["id"] != 2 || ordered[1]["id"] != 4 || ordered[2]["id"] != 1 || ordered[3]["id"] != 3 {
		t.Fatalf("unexpected probe order: %v", ordered)
	}

	runnerTemp := t.TempDir()
	out.Reset()
	errOut.Reset()
	code = runCLI(
		[]string{"--mode=collect"},
		map[string]string{
			"EVENT_NAME":  "schedule",
			"GH_TOKEN":    "tok",
			"REPOSITORY":  "GroepOnline/Smart-load-orchestra",
			"RUNNER_TEMP": runnerTemp,
		},
		root,
		client,
		&out,
		&errOut,
	)
	if code != 0 {
		t.Fatalf("collect schedule failed: %d %s", code, errOut.String())
	}
	if _, err := os.Stat(filepath.Join(runnerTemp, "insight", "workflow.json")); err != nil {
		t.Fatalf("expected workflow.json to be written: %v", err)
	}

	// jobsFor degrades cleanly when fetch fails.
	badClient := newSentinelClient()
	badClient.baseURL = "http://127.0.0.1:1"
	jobs, complete := badClient.jobsFor("o/r", "123", "tok", &out)
	if complete || len(jobs) != 0 {
		t.Fatalf("jobsFor on error = (%v, %v), want ([], false)", jobs, complete)
	}

	// Collect repository_dispatch mode.
	dispatchEvent := filepath.Join(t.TempDir(), "dispatch.json")
	_ = os.WriteFile(dispatchEvent, []byte(`{"client_payload":{"source":"alertmanager"}}`), 0o644)
	if err := client.collectErrorEvents(map[string]string{
		"EVENT_NAME":  "repository_dispatch",
		"EVENT_PATH":  dispatchEvent,
		"RUNNER_TEMP": runnerTemp,
	}, root, time.Now(), &out); err != nil {
		t.Fatalf("collect repository_dispatch failed: %v", err)
	}

	// Collect workflow_run mode (sentinel suppressed).
	if err := client.collectErrorEvents(map[string]string{
		"EVENT_NAME":  "workflow_run",
		"RUN_ID":      "555",
		"GH_TOKEN":    "tok",
		"REPOSITORY":  "GroepOnline/Smart-load-orchestra",
		"RUNNER_TEMP": runnerTemp,
	}, root, time.Now(), &out); err != nil {
		t.Fatalf("collect workflow_run failed: %v", err)
	}

	// Collect Sentry issues (success + error status).
	sentrySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "bad-proj") {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		_ = json.NewEncoder(w).Encode([]map[string]any{{"id": "1"}})
	}))
	defer sentrySrv.Close()
	collectSentryIssues(sentrySrv.URL, "org", "proj", "tok", filepath.Join(runnerTemp, "insight"), sentrySrv.Client(), &out)
	if _, err := os.Stat(filepath.Join(runnerTemp, "insight", "sentry.json")); err != nil {
		t.Fatalf("expected sentry.json: %v", err)
	}
	collectSentryIssues(sentrySrv.URL, "org", "bad-proj", "tok", filepath.Join(runnerTemp, "insight"), sentrySrv.Client(), &out)

	// Invalid CLI mode + fail-open classify on bad event file.
	if code := runCLI([]string{"--mode=invalid"}, nil, root, client, &out, &errOut); code != 2 {
		t.Fatalf("invalid mode code=%d want 2", code)
	}
	ghOut2 := filepath.Join(t.TempDir(), "gh_out2")
	if code := runCLI([]string{"--mode=classify"}, map[string]string{
		"EVENT_NAME":    "workflow_run",
		"EVENT_PATH":    filepath.Join(t.TempDir(), "missing.json"),
		"GITHUB_OUTPUT": ghOut2,
	}, root, client, &out, &errOut); code != 0 {
		t.Fatalf("fail-open classify code=%d want 0", code)
	}
}

func TestPaginationAndValidationErrors(t *testing.T) {
	if _, err := exactFailedStepNames(nil); err == nil {
		t.Fatal("expected error for nil job")
	}
	if _, err := exactFailedStepNames(map[string]any{"steps": "bad"}); err == nil {
		t.Fatal("expected error for non-list steps")
	}
	if _, err := exactFailedStepNames(map[string]any{"steps": []any{"bad"}}); err == nil {
		t.Fatal("expected error for non-object step")
	}
	if _, err := exactFailedStepNames(map[string]any{"steps": []any{map[string]any{"conclusion": "failure", "name": 123}}}); err == nil {
		t.Fatal("expected error for non-string step name")
	}
	if _, _, err := validateJobsPage(map[string]any{"jobs": []any{}, "total_count": -1}); err == nil {
		t.Fatal("expected error for negative total_count")
	}
	if _, _, err := validateJobsPage(map[string]any{"jobs": []any{map[string]any{"id": 0}}, "total_count": 1}); err == nil {
		t.Fatal("expected error for zero job id")
	}
	if _, err := validateTrustDigestMap("bad", contractWorkflowPaths); err == nil {
		t.Fatal("expected error for non-map trust digest")
	}
	if _, err := validateTrustDigestMap(map[string]any{".github/workflows/error-to-insight.yml": "nothex"}, contractWorkflowPaths); err == nil {
		t.Fatal("expected error for invalid hex digest")
	}

	// Pagination with duplicate job IDs.
	pageNum := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pageNum++
		_ = json.NewEncoder(w).Encode(map[string]any{
			"total_count": 2,
			"jobs":        []any{map[string]any{"id": 10, "name": "j", "conclusion": "success"}},
		})
	}))
	defer srv.Close()
	c := newSentinelClient()
	c.baseURL = srv.URL
	if _, err := c.fetchJobs("o/r", "1", "tok"); err == nil {
		t.Fatal("expected error for repeated job id during pagination")
	}
	if _, err := c.fetchHeadWorkflow("o/r", ".github/workflows/verify.yml", "not-a-sha", "tok"); err == nil {
		t.Fatal("expected error for invalid head sha")
	}
	if ev := c.sentinelTrustEvidence(map[string]any{
		"name":          "Milestone verification",
		"path":          ".github/workflows/verify.yml",
		"head_sha":      "bad",
		"pull_requests": []any{map[string]any{"number": 7}},
	}, "o/r", "tok", t.TempDir()); ev["sentinel_workflow_evidence_error"] == nil {
		t.Fatalf("expected evidence error on missing root: %v", ev)
	}

	// Bounded file overflow and JSON array decoding.
	big := filepath.Join(t.TempDir(), "big.txt")
	_ = os.WriteFile(big, []byte("123456"), 0o644)
	if _, err := readBoundedFile(big, 3, "big"); err == nil {
		t.Fatal("expected bounded size error")
	}
	if _, err := decodeNoDuplicateObject([]byte(`{"arr":[1,2,3]}`)); err != nil {
		t.Fatalf("array decode failed: %v", err)
	}
	if len(envMap()) == 0 {
		t.Fatal("expected non-empty envMap")
	}
}

func TestValidateEnvFilePathRejectsTraversal(t *testing.T) {
	for _, bad := range []string{"", "   ", "../secret", "/tmp/../etc/passwd", "a/../../b", "bad\x00path"} {
		if _, err := validateEnvFilePath(bad); err == nil {
			t.Fatalf("expected error for unsafe path %q", bad)
		}
	}
	if err := writeGitHubOutput("../escape.out", true); err == nil {
		t.Fatal("expected writeGitHubOutput to reject traversal path")
	}
	c := newSentinelClient()
	outPath := filepath.Join(t.TempDir(), "gh.out")
	var stdout bytes.Buffer
	code := c.classifyEnv(map[string]string{
		"EVENT_NAME":    "workflow_run",
		"EVENT_PATH":    "../escape.json",
		"GITHUB_OUTPUT": outPath,
	}, t.TempDir(), &stdout)
	if code != 0 || !strings.Contains(stdout.String(), "parent traversal") {
		t.Fatalf("expected fail-open warning on traversal EVENT_PATH, got code=%d out=%q", code, stdout.String())
	}
}
