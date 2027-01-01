package cliapp

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/cli/jobgraph"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func sampleCLIGraph() jobgraph.Graph {
	return jobgraph.Graph{
		RootJobID:       "job_01J00000000000000000000003",
		Direction:       "both",
		MaxDepth:        2,
		MaxNodes:        100,
		IncludeTerminal: true,
		Nodes: []jobgraph.Node{
			{
				ID:       "job_01J00000000000000000000001",
				TenantID: "t1",
				Kind:     "workload",
				State:    "succeeded",
				Depth:    -2,
			},
			{
				ID:       "job_01J00000000000000000000002",
				TenantID: "t1",
				Kind:     "approval_gate",
				State:    "awaiting_approval",
				Depth:    -1,
			},
			{
				ID:       "job_01J00000000000000000000003",
				TenantID: "t1",
				Kind:     "workload",
				State:    "queued",
				Depth:    0,
				TriggerContext: &jobgraph.TriggerSummary{
					Source:    "webhook",
					EventType: "push",
					Subject:   "refs/heads/main",
				},
			},
			{
				ID:       "job_01J00000000000000000000004",
				TenantID: "t1",
				Kind:     "workload",
				State:    "queued",
				Depth:    1,
			},
		},
		Edges: []jobgraph.Edge{
			{
				FromJobID: "job_01J00000000000000000000001",
				ToJobID:   "job_01J00000000000000000000002",
				Status:    "satisfied",
				ArtifactInputs: []domain.ArtifactInput{
					{Path: "dist/**", Dest: "release/", Required: true},
				},
			},
			{
				FromJobID: "job_01J00000000000000000000002",
				ToJobID:   "job_01J00000000000000000000003",
				Status:    "waiting",
			},
			{
				FromJobID:    "job_01J00000000000000000000003",
				ToJobID:      "job_01J00000000000000000000004",
				AllowFailure: true,
				Status:       "waiting",
			},
		},
		Truncated:        true,
		TruncationReason: "max_depth",
	}
}

func TestJobDepsFormatsAndQueryFlags(t *testing.T) {
	graph := sampleCLIGraph()
	var (
		calls     int
		lastQuery string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		lastQuery = r.URL.RawQuery
		_ = json.NewEncoder(w).Encode(graph)
	}))
	defer srv.Close()

	t.Run("table format with metadata and truncation warning", func(t *testing.T) {
		calls = 0
		var stdout, stderr bytes.Buffer
		err := run([]string{"job", "deps", graph.RootJobID, "--format", "table", "--depth", "2", "--direction", "both", "--endpoint", srv.URL}, strings.NewReader(""), &stdout, &stderr)
		if err != nil {
			t.Fatalf("table err=%v stderr=%s", err, stderr.String())
		}
		if calls != 1 || !strings.Contains(lastQuery, "direction=both") || !strings.Contains(lastQuery, "max_depth=2") {
			t.Fatalf("calls=%d query=%q", calls, lastQuery)
		}
		out := stdout.String()
		for _, want := range []string{
			"kind: workload",
			"Trigger: source=webhook event_type=push subject=refs/heads/main",
			"kind=approval_gate",
			"Multi-hop nodes (1):",
			"Warning: graph truncated (max_depth)",
		} {
			if !strings.Contains(out, want) {
				t.Fatalf("table output missing %q:\n%s", want, out)
			}
		}
	})

	t.Run("tree format with approval gate and artifact labels", func(t *testing.T) {
		calls = 0
		var stdout, stderr bytes.Buffer
		err := run([]string{"job", "deps", graph.RootJobID, "--format", "tree", "--direction", "upstream", "--endpoint", srv.URL}, strings.NewReader(""), &stdout, &stderr)
		if err != nil {
			t.Fatalf("tree err=%v stderr=%s", err, stderr.String())
		}
		if calls != 1 || !strings.Contains(lastQuery, "direction=upstream") {
			t.Fatalf("calls=%d query=%q", calls, lastQuery)
		}
		out := stdout.String()
		for _, want := range []string{
			"Upstream:",
			"[approval_gate] job_01J00000000000000000000002 (awaiting_approval)",
			"artifacts=dist/**->release/*",
			"Downstream:",
			"allow_failure",
			"Warning: graph truncated (max_depth)",
		} {
			if !strings.Contains(out, want) {
				t.Fatalf("tree output missing %q:\n%s", want, out)
			}
		}
	})

	t.Run("mermaid format with diamond approval gate and dashed allow_failure edge", func(t *testing.T) {
		calls = 0
		var stdout, stderr bytes.Buffer
		err := run([]string{"job", "deps", graph.RootJobID, "--format", "mermaid", "--endpoint", srv.URL}, strings.NewReader(""), &stdout, &stderr)
		if err != nil {
			t.Fatalf("mermaid err=%v stderr=%s", err, stderr.String())
		}
		if calls != 1 {
			t.Fatalf("calls=%d, want 1", calls)
		}
		out := stdout.String()
		for _, want := range []string{
			"flowchart TD",
			`job_01J00000000000000000000002{"job_01J00000000000000000000002\napproval_gate (awaiting_approval)"}`,
			`artifacts: dist/**->release/*`,
			`job_01J00000000000000000000003 -.->|"waiting"| job_01J00000000000000000000004`,
			`style job_01J00000000000000000000003 stroke-width:3px`,
			`%% Warning: graph truncated (max_depth)`,
		} {
			if !strings.Contains(out, want) {
				t.Fatalf("mermaid output missing %q:\n%s", want, out)
			}
		}
	})

	t.Run("format json includes full multi-hop metadata", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := run([]string{"job", "deps", graph.RootJobID, "--format", "json", "--endpoint", srv.URL}, strings.NewReader(""), &stdout, &stderr)
		if err != nil {
			t.Fatalf("json err=%v", err)
		}
		var report jobgraph.DepsReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if report.JobID != graph.RootJobID || len(report.Nodes) != 4 || len(report.Edges) != 3 || !report.Truncated || report.TruncationReason != "max_depth" {
			t.Fatalf("unexpected json report: %+v", report)
		}
	})

	t.Run("invalid flags rejected without HTTP calls", func(t *testing.T) {
		for _, args := range [][]string{
			{"job", "deps", graph.RootJobID, "--format", "dot", "--endpoint", srv.URL},
			{"job", "deps", graph.RootJobID, "--format", "tree", "--json", "--endpoint", srv.URL},
			{"job", "deps", graph.RootJobID, "--direction", "sideways", "--endpoint", srv.URL},
			{"job", "deps", graph.RootJobID, "--depth", "-1", "--endpoint", srv.URL},
		} {
			calls = 0
			var stdout, stderr bytes.Buffer
			if err := run(args, strings.NewReader(""), &stdout, &stderr); err == nil {
				t.Fatalf("args %v succeeded, want error", args)
			}
			if calls != 0 {
				t.Fatalf("args %v made %d HTTP calls, want 0", args, calls)
			}
		}
	})
}

func TestJobDepsNotFoundDistinguishesMissingJobFromMissingRoute(t *testing.T) {
	jobID := "job_01J00000000000000000000099"

	t.Run("structured control plane problem 404 reports job not found", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/problem+json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"status":404,"code":"ERR_NOT_FOUND","title":"Not Found","detail":"job not found"}`))
		}))
		defer srv.Close()

		var stdout, stderr bytes.Buffer
		err := run([]string{"job", "deps", jobID, "--endpoint", srv.URL}, strings.NewReader(""), &stdout, &stderr)
		if err == nil || !strings.Contains(err.Error(), "job "+jobID+" not found") {
			t.Fatalf("err = %v, want job %s not found", err, jobID)
		}
	})

	t.Run("plain 404 from missing route or wrong endpoint surfaces HTTP status error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.NotFound(w, nil)
		}))
		defer srv.Close()

		var stdout, stderr bytes.Buffer
		err := run([]string{"job", "deps", jobID, "--endpoint", srv.URL}, strings.NewReader(""), &stdout, &stderr)
		if err == nil {
			t.Fatal("expected error for plain 404 route")
		}
		if strings.Contains(err.Error(), "job "+jobID+" not found") {
			t.Fatalf("plain 404 was misreported as missing job: %v", err)
		}
		if !strings.Contains(err.Error(), "404 Not Found") {
			t.Fatalf("err = %v, want 404 Not Found diagnostic", err)
		}
	})

	t.Run("non-2xx error includes direction and depth query in path", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`internal error`))
		}))
		defer srv.Close()

		var stdout, stderr bytes.Buffer
		err := run([]string{"job", "deps", jobID, "--direction", "upstream", "--depth", "2", "--endpoint", srv.URL}, strings.NewReader(""), &stdout, &stderr)
		wantPath := "/v1/control/jobs/" + jobID + "/graph?direction=upstream&max_depth=2"
		if err == nil || !strings.Contains(err.Error(), wantPath) {
			t.Fatalf("err = %v, want error containing %q", err, wantPath)
		}
	})
}
