package sentinel

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPrioritizeProbeCandidatesAndCollectScheduledBudget(t *testing.T) {
	t.Parallel()
	root, verifyBytes := writeTrustFixture(t)
	headSHA := strings.Repeat("b", 40)

	// 25 candidates: 15 possible sentinels first, 10 definite non-sentinels after.
	// Budget is 20 -> all 10 non-sentinels MUST be probed first, then 10 sentinels (which are suppressed).
	candidates := make([]any, 0, 25)
	for i := 1; i <= 15; i++ {
		candidates = append(candidates, map[string]any{
			"id":              1000 + i,
			"name":            "Milestone verification",
			"path":            ".github/workflows/verify.yml",
			"event":           "pull_request",
			"conclusion":      "failure",
			"head_sha":        headSHA,
			"head_repository": map[string]any{"full_name": "GroepOnline/Smart-load-orchestra"},
		})
	}
	for i := 1; i <= 10; i++ {
		candidates = append(candidates, map[string]any{
			"id":              2000 + i,
			"name":            "Nightly flaky & perf gates",
			"path":            ".github/workflows/flaky-nightly.yml",
			"event":           "schedule",
			"conclusion":      "failure",
			"head_sha":        headSHA,
			"head_repository": map[string]any{"full_name": "GroepOnline/Smart-load-orchestra"},
		})
	}

	var jobCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/repos/GroepOnline/Smart-load-orchestra/actions/runs":
			_ = json.NewEncoder(w).Encode(map[string]any{"workflow_runs": candidates})
		case strings.Contains(r.URL.Path, "/contents/.github/workflows/verify.yml"):
			_, _ = w.Write(verifyBytes)
		case strings.Contains(r.URL.Path, "/jobs"):
			jobCalls.Add(1)
			if strings.Contains(r.URL.Path, "/runs/10") {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"total_count": 1,
					"jobs": []any{
						map[string]any{
							"id":         99,
							"name":       "verify",
							"conclusion": "failure",
							"steps":      []any{map[string]any{"name": "Reject draft pull request", "conclusion": "failure"}},
						},
					},
				})
			} else {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"total_count": 1,
					"jobs": []any{
						map[string]any{
							"id":         88,
							"name":       "nightly",
							"conclusion": "failure",
							"steps":      []any{map[string]any{"name": "Run nightly", "conclusion": "failure"}},
						},
					},
				})
			}
		case strings.HasPrefix(r.URL.Path, "/api/0/projects/myorg/myproj/issues/"):
			_ = json.NewEncoder(w).Encode([]any{map[string]any{"id": "S-1", "title": "boom"}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	outDir := t.TempDir()
	var stdout, stderr bytes.Buffer
	rc := RunCollect(context.Background(), CollectConfig{
		EventName:       "schedule",
		Repository:      "GroepOnline/Smart-load-orchestra",
		Token:           "tok",
		OutDir:          outDir,
		Root:            root,
		GitHubAPIBase:   srv.URL,
		SentryAPIBase:   srv.URL,
		SentryOrg:       "myorg",
		SentryProject:   "myproj",
		SentryAuthToken: "sntrys_tok",
		Now:             func() time.Time { return time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC) },
		Client:          NewNoRedirectClient(0),
	}, &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("RunCollect schedule rc=%d stderr=%s", rc, stderr.String())
	}
	if got := jobCalls.Load(); got != MaxJobLookups {
		t.Fatalf("expected exactly %d job lookups, got %d", MaxJobLookups, got)
	}
	rawWF, err := os.ReadFile(filepath.Join(outDir, "workflow.json"))
	if err != nil {
		t.Fatal(err)
	}
	var wfPayload map[string]any
	if err := json.Unmarshal(rawWF, &wfPayload); err != nil {
		t.Fatal(err)
	}
	runs, _ := wfPayload["workflow_runs"].([]any)
	if len(runs) != 10 {
		t.Fatalf("expected 10 non-sentinel runs retained, got %d", len(runs))
	}
	if _, err := os.Stat(filepath.Join(outDir, "sentry.json")); err != nil {
		t.Fatalf("expected sentry.json to be written: %v", err)
	}
}

func TestCollectWorkflowDispatchAndSummary(t *testing.T) {
	t.Parallel()
	root, _ := writeTrustFixture(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/GroepOnline/Smart-load-orchestra/actions/runs/777":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":              777,
				"name":            "Hygiene Gates",
				"path":            ".github/workflows/hygiene.yml",
				"event":           "pull_request",
				"conclusion":      "failure",
				"head_sha":        strings.Repeat("c", 40),
				"head_repository": map[string]any{"full_name": "GroepOnline/Smart-load-orchestra"},
			})
		case "/repos/GroepOnline/Smart-load-orchestra/actions/runs/777/jobs":
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	// workflow_run with failing jobs endpoint -> jobs_complete=false, still collects workflow.json!
	outDir := t.TempDir()
	var stdout, stderr bytes.Buffer
	rc := RunCollect(context.Background(), CollectConfig{
		EventName:     "workflow_run",
		RunID:         "777",
		Repository:    "GroepOnline/Smart-load-orchestra",
		Token:         "tok",
		OutDir:        outDir,
		Root:          root,
		GitHubAPIBase: srv.URL,
		Client:        NewNoRedirectClient(0),
	}, &stdout, &stderr)
	if rc != 0 || !strings.Contains(stdout.String(), "::warning title=Jobs evidence incomplete::") {
		t.Fatalf("workflow_run rc=%d stdout=%q stderr=%q", rc, stdout.String(), stderr.String())
	}
	if _, err := os.Stat(filepath.Join(outDir, "workflow.json")); err != nil {
		t.Fatalf("expected workflow.json on incomplete jobs: %v", err)
	}

	// repository_dispatch writes dispatch.json
	evFile := filepath.Join(t.TempDir(), "dispatch.json")
	if err := os.WriteFile(evFile, []byte(`{"client_payload":{"alerts":[{"name":"HighCPU"}]}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	outDir2 := t.TempDir()
	rc = RunCollect(context.Background(), CollectConfig{
		EventName: "repository_dispatch",
		EventPath: evFile,
		OutDir:    outDir2,
	}, &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("repository_dispatch rc=%d stderr=%s", rc, stderr.String())
	}
	rawDisp, err := os.ReadFile(filepath.Join(outDir2, "dispatch.json"))
	if err != nil || !strings.Contains(string(rawDisp), "HighCPU") {
		t.Fatalf("unexpected dispatch.json: %s (err=%v)", string(rawDisp), err)
	}

	// RunSummary: missing file -> rc=0; valid file -> markdown written
	stepSummary := filepath.Join(t.TempDir(), "summary.md")
	if rc := RunSummary(filepath.Join(t.TempDir(), "missing.json"), stepSummary, &stderr); rc != 0 {
		t.Fatalf("expected rc=0 for missing summary.json, got %d", rc)
	}
	sumJSON := filepath.Join(t.TempDir(), "summary.json")
	_ = os.WriteFile(sumJSON, []byte(`{"events":4,"insights":2,"created":1,"commented":1,"skipped":0}`), 0o644)
	if rc := RunSummary(sumJSON, stepSummary, &stderr); rc != 0 {
		t.Fatalf("RunSummary rc=%d stderr=%s", rc, stderr.String())
	}
	md, _ := os.ReadFile(stepSummary)
	for _, want := range []string{"### Error to insight", "- events: 4", "- insights: 2", "- issues created: 1", "- already tracked (skipped): 0"} {
		if !strings.Contains(string(md), want) {
			t.Errorf("summary missing %q:\n%s", want, fmt.Sprint(string(md)))
		}
	}
}

func TestCollectWorkflowEventFiltersExternalAndMissingHeadRepository(t *testing.T) {
	t.Parallel()
	root, _ := writeTrustFixture(t)
	headSHA := strings.Repeat("d", 40)

	tests := []struct {
		name        string
		runID       string
		runPayload  map[string]any
		wantCollect bool
	}{
		{
			name:  "external fork run skipped",
			runID: "901",
			runPayload: map[string]any{
				"id":              901,
				"name":            "Hygiene Gates",
				"path":            ".github/workflows/hygiene.yml",
				"event":           "pull_request",
				"conclusion":      "failure",
				"head_sha":        headSHA,
				"head_repository": map[string]any{"full_name": "external-fork/Smart-load-orchestra"},
			},
			wantCollect: false,
		},
		{
			name:  "missing head_repository skipped",
			runID: "902",
			runPayload: map[string]any{
				"id":         902,
				"name":       "Hygiene Gates",
				"path":       ".github/workflows/hygiene.yml",
				"event":      "pull_request",
				"conclusion": "failure",
				"head_sha":   headSHA,
			},
			wantCollect: false,
		},
		{
			name:  "empty head_repository full_name skipped",
			runID: "903",
			runPayload: map[string]any{
				"id":              903,
				"name":            "Hygiene Gates",
				"path":            ".github/workflows/hygiene.yml",
				"event":           "pull_request",
				"conclusion":      "failure",
				"head_sha":        headSHA,
				"head_repository": map[string]any{"full_name": ""},
			},
			wantCollect: false,
		},
		{
			name:  "same repository case-insensitive collected",
			runID: "904",
			runPayload: map[string]any{
				"id":              904,
				"name":            "Hygiene Gates",
				"path":            ".github/workflows/hygiene.yml",
				"event":           "pull_request",
				"conclusion":      "failure",
				"head_sha":        headSHA,
				"head_repository": map[string]any{"full_name": "groeponline/smart-load-orchestra"},
			},
			wantCollect: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var jobCalls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/repos/GroepOnline/Smart-load-orchestra/actions/runs/" + tc.runID:
					_ = json.NewEncoder(w).Encode(tc.runPayload)
				case "/repos/GroepOnline/Smart-load-orchestra/actions/runs/" + tc.runID + "/jobs":
					jobCalls.Add(1)
					_ = json.NewEncoder(w).Encode(map[string]any{
						"total_count": 1,
						"jobs": []any{
							map[string]any{
								"id":         501,
								"name":       "Structural hygiene",
								"conclusion": "failure",
								"steps":      []any{map[string]any{"name": "Run lint", "conclusion": "failure"}},
							},
						},
					})
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer srv.Close()

			outDir := t.TempDir()
			var stdout, stderr bytes.Buffer
			rc := RunCollect(context.Background(), CollectConfig{
				EventName:     "workflow_run",
				RunID:         tc.runID,
				Repository:    "GroepOnline/Smart-load-orchestra",
				Token:         "tok",
				OutDir:        outDir,
				Root:          root,
				GitHubAPIBase: srv.URL,
				Client:        NewNoRedirectClient(0),
			}, &stdout, &stderr)
			if rc != 0 {
				t.Fatalf("RunCollect rc=%d stderr=%s", rc, stderr.String())
			}

			_, statErr := os.Stat(filepath.Join(outDir, "workflow.json"))
			if tc.wantCollect {
				if statErr != nil {
					t.Fatalf("expected workflow.json to be written: %v", statErr)
				}
				if got := jobCalls.Load(); got != 1 {
					t.Fatalf("expected 1 jobs lookup for same-repo run, got %d", got)
				}
				return
			}
			if !os.IsNotExist(statErr) {
				t.Fatalf("expected workflow.json to be absent for filtered run, statErr=%v", statErr)
			}
			if got := jobCalls.Load(); got != 0 {
				t.Fatalf("expected 0 jobs lookups for filtered run, got %d", got)
			}
		})
	}
}

func TestCollectScheduledEventsFiltersExternalAndMissingHeadRepository(t *testing.T) {
	t.Parallel()
	root, _ := writeTrustFixture(t)
	headSHA := strings.Repeat("e", 40)

	runs := []any{
		map[string]any{
			"id":              3001,
			"name":            "Milestone verification",
			"path":            ".github/workflows/verify.yml",
			"event":           "pull_request",
			"conclusion":      "failure",
			"head_sha":        headSHA,
			"head_repository": map[string]any{"full_name": "attacker/Smart-load-orchestra"},
		},
		map[string]any{
			"id":         3002,
			"name":       "Milestone verification",
			"path":       ".github/workflows/verify.yml",
			"event":      "pull_request",
			"conclusion": "failure",
			"head_sha":   headSHA,
		},
		map[string]any{
			"id":              3003,
			"name":            "Milestone verification",
			"path":            ".github/workflows/verify.yml",
			"event":           "pull_request",
			"conclusion":      "failure",
			"head_sha":        headSHA,
			"head_repository": map[string]any{},
		},
		map[string]any{
			"id":              3004,
			"name":            "Nightly flaky & perf gates",
			"path":            ".github/workflows/flaky-nightly.yml",
			"event":           "schedule",
			"conclusion":      "failure",
			"head_sha":        headSHA,
			"head_repository": map[string]any{"full_name": "GROEPONLINE/smart-load-orchestra"},
		},
	}

	var jobCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/GroepOnline/Smart-load-orchestra/actions/runs":
			_ = json.NewEncoder(w).Encode(map[string]any{"workflow_runs": runs})
		case "/repos/GroepOnline/Smart-load-orchestra/actions/runs/3004/jobs":
			jobCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"total_count": 1,
				"jobs": []any{
					map[string]any{
						"id":         601,
						"name":       "nightly",
						"conclusion": "failure",
						"steps":      []any{map[string]any{"name": "Run nightly", "conclusion": "failure"}},
					},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	outDir := t.TempDir()
	var stdout, stderr bytes.Buffer
	rc := RunCollect(context.Background(), CollectConfig{
		EventName:     "schedule",
		Repository:    "GroepOnline/Smart-load-orchestra",
		Token:         "tok",
		OutDir:        outDir,
		Root:          root,
		GitHubAPIBase: srv.URL,
		Now:           func() time.Time { return time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC) },
		Client:        NewNoRedirectClient(0),
	}, &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("RunCollect schedule rc=%d stderr=%s", rc, stderr.String())
	}
	if got := jobCalls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 jobs lookup (for same-repo run 3004), got %d", got)
	}
	rawWF, err := os.ReadFile(filepath.Join(outDir, "workflow.json"))
	if err != nil {
		t.Fatal(err)
	}
	var wfPayload map[string]any
	if err := json.Unmarshal(rawWF, &wfPayload); err != nil {
		t.Fatal(err)
	}
	gotRuns, _ := wfPayload["workflow_runs"].([]any)
	if len(gotRuns) != 1 {
		t.Fatalf("expected 1 same-repo run collected, got %d (%s)", len(gotRuns), string(rawWF))
	}
	runObj, _ := gotRuns[0].(map[string]any)
	if gotID, _ := runObj["id"].(float64); int(gotID) != 3004 {
		t.Fatalf("expected collected run id 3004, got %v", runObj["id"])
	}
}
