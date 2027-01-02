package jobgraph

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func sampleGraph() Graph {
	return Graph{
		RootJobID:       "job_01J00000000000000000000003",
		Direction:       "both",
		MaxDepth:        2,
		MaxNodes:        100,
		IncludeTerminal: true,
		Nodes: []Node{
			{ID: "job_01J00000000000000000000001", TenantID: "t1", Kind: "workload", State: "succeeded", Depth: -2},
			{ID: "job_01J00000000000000000000002", TenantID: "t1", Kind: "approval_gate", State: "awaiting_approval", Depth: -1},
			{
				ID:       "job_01J00000000000000000000003",
				TenantID: "t1",
				Kind:     "workload",
				State:    "queued",
				Depth:    0,
				TriggerContext: &TriggerSummary{
					Source:     "webhook",
					EventType:  "push",
					Subject:    "refs/heads/main",
					Label:      "ci",
					TriggerID:  "trg_1",
					ScheduleID: "sch_1",
				},
			},
			{ID: "job_01J00000000000000000000004", TenantID: "t1", Kind: "workload", State: "queued", Depth: 1},
		},
		Edges: []Edge{
			{
				FromJobID: "job_01J00000000000000000000001",
				ToJobID:   "job_01J00000000000000000000002",
				Status:    "satisfied",
				ArtifactInputs: []domain.ArtifactInput{
					{Path: "dist/**", Dest: "release/", Required: true},
				},
				OutputInputs: []domain.OutputInput{
					{Key: "sha", Env: "BUILD_SHA", NeedsJobID: "build", Required: true},
				},
			},
			{
				FromJobID: "job_01J00000000000000000000002",
				ToJobID:   "job_01J00000000000000000000003",
				Status:    "waiting",
				OutputInputs: []domain.OutputInput{
					{Key: "version", Env: "APP_VERSION", Required: true},
				},
			},
			{FromJobID: "job_01J00000000000000000000003", ToJobID: "job_01J00000000000000000000004", AllowFailure: true, Status: "satisfied_allow_failure"},
		},
		Truncated:        true,
		TruncationReason: "max_depth",
	}
}

func TestResolveFormatAndDirectionAndPath(t *testing.T) {
	for _, tc := range []struct {
		raw     string
		changed bool
		asJSON  bool
		want    string
		wantErr bool
	}{
		{"table", false, false, "table", false},
		{"tree", true, false, "tree", false},
		{"mermaid", true, false, "mermaid", false},
		{"table", false, true, "json", false},
		{"json", true, true, "json", false},
		{"tree", true, true, "", true},
		{"dot", true, false, "", true},
	} {
		got, err := ResolveFormat(tc.raw, tc.changed, tc.asJSON)
		if (err != nil) != tc.wantErr || got != tc.want {
			t.Fatalf("ResolveFormat(%q,%t,%t) = (%q,%v), want (%q,err=%t)", tc.raw, tc.changed, tc.asJSON, got, err, tc.want, tc.wantErr)
		}
	}

	for _, dir := range []string{"both", "upstream", "downstream"} {
		if got, err := ValidateDirection(" " + dir + " "); err != nil || got != dir {
			t.Fatalf("ValidateDirection(%q) = (%q,%v)", dir, got, err)
		}
	}
	if _, err := ValidateDirection("sideways"); err == nil {
		t.Fatal("ValidateDirection(sideways) succeeded, want error")
	}

	if got := BuildPath("job_1", "", 0); got != "/v1/control/jobs/job_1/graph" {
		t.Fatalf("BuildPath empty = %q", got)
	}
	if got := BuildPath("job_1", "upstream", 3); got != "/v1/control/jobs/job_1/graph?direction=upstream&max_depth=3" {
		t.Fatalf("BuildPath with query = %q", got)
	}
}

func TestRenderFormats(t *testing.T) {
	g := sampleGraph()

	var tableBuf bytes.Buffer
	if err := Render(&tableBuf, g, "table"); err != nil {
		t.Fatalf("table render: %v", err)
	}
	for _, want := range []string{
		"kind: workload",
		"Trigger: source=webhook event_type=push subject=refs/heads/main label=ci trigger_id=trg_1 schedule_id=sch_1",
		"kind=approval_gate",
		"outputs=version=APP_VERSION*",
		"Multi-hop nodes (1):",
		"Warning: graph truncated (max_depth)",
	} {
		if !strings.Contains(tableBuf.String(), want) {
			t.Fatalf("table output missing %q:\n%s", want, tableBuf.String())
		}
	}

	var treeBuf bytes.Buffer
	if err := Render(&treeBuf, g, "tree"); err != nil {
		t.Fatalf("tree render: %v", err)
	}
	for _, want := range []string{
		"Upstream:",
		"[approval_gate] job_01J00000000000000000000002 (awaiting_approval)",
		"artifacts=dist/**->release/*",
		"outputs=sha=BUILD_SHA@build*",
		"outputs=version=APP_VERSION*",
		"Downstream:",
		"satisfied (allow_failure), allow_failure",
		"Warning: graph truncated (max_depth)",
	} {
		if !strings.Contains(treeBuf.String(), want) {
			t.Fatalf("tree output missing %q:\n%s", want, treeBuf.String())
		}
	}

	var mermaidBuf bytes.Buffer
	if err := Render(&mermaidBuf, g, "mermaid"); err != nil {
		t.Fatalf("mermaid render: %v", err)
	}
	for _, want := range []string{
		"flowchart TD",
		`job_01J00000000000000000000002{"job_01J00000000000000000000002\napproval_gate (awaiting_approval)"}`,
		`artifacts: dist/**->release/*`,
		`outputs: sha=BUILD_SHA@build*`,
		`outputs: version=APP_VERSION*`,
		`job_01J00000000000000000000003 -.->|"satisfied (allow_failure)"| job_01J00000000000000000000004`,
		`style job_01J00000000000000000000003 stroke-width:3px`,
		`%% Warning: graph truncated (max_depth)`,
	} {
		if !strings.Contains(mermaidBuf.String(), want) {
			t.Fatalf("mermaid output missing %q:\n%s", want, mermaidBuf.String())
		}
	}

	var jsonBuf bytes.Buffer
	if err := Render(&jsonBuf, g, "json"); err != nil {
		t.Fatalf("json render: %v", err)
	}
	var report DepsReport
	if err := json.Unmarshal(jsonBuf.Bytes(), &report); err != nil {
		t.Fatalf("json unmarshal: %v", err)
	}
	if report.JobID != g.RootJobID || len(report.Upstream) != 1 || len(report.Downstream) != 1 || len(report.Nodes) != 4 {
		t.Fatalf("unexpected report: %+v", report)
	}
	if len(report.Upstream[0].OutputInputs) != 1 || report.Upstream[0].OutputInputs[0].Env != "APP_VERSION" {
		t.Fatalf("expected upstream output_inputs in json report: %+v", report.Upstream[0])
	}
}

func TestTreeAvoidsExponentialDiamondExpansion(t *testing.T) {
	// Diamond DAG: root -> b, root -> c, b -> shared, c -> shared, shared -> leaf.
	g := Graph{
		RootJobID: "job_root",
		Nodes: []Node{
			{ID: "job_root", State: "succeeded", Depth: 0},
			{ID: "job_b", State: "succeeded", Depth: 1},
			{ID: "job_c", State: "succeeded", Depth: 1},
			{ID: "job_shared", State: "queued", Depth: 2},
			{ID: "job_leaf", State: "queued", Depth: 3},
		},
		Edges: []Edge{
			{FromJobID: "job_root", ToJobID: "job_b"},
			{FromJobID: "job_root", ToJobID: "job_c"},
			{FromJobID: "job_b", ToJobID: "job_shared"},
			{FromJobID: "job_c", ToJobID: "job_shared"},
			{FromJobID: "job_shared", ToJobID: "job_leaf"},
		},
	}
	var buf bytes.Buffer
	if err := Render(&buf, g, "tree"); err != nil {
		t.Fatalf("diamond tree render: %v", err)
	}
	out := buf.String()
	if got := strings.Count(out, "job_shared (queued)"); got != 2 {
		t.Fatalf("expected shared node listed under both parents (2 times), got %d:\n%s", got, out)
	}
	if got := strings.Count(out, "job_leaf (queued)"); got != 1 {
		t.Fatalf("expected shared subtree leaf expanded only once, got %d:\n%s", got, out)
	}
	if !strings.Contains(out, "job_shared (queued) (already shown)") {
		t.Fatalf("expected repeated shared node marked as already shown:\n%s", out)
	}
}

func TestRenderEmptySectionsAndPlainEdges(t *testing.T) {
	g := Graph{
		RootJobID: "job_solo",
		Nodes:     []Node{{ID: "job_solo", State: "queued", Depth: 0}},
	}
	var tableBuf bytes.Buffer
	if err := Render(&tableBuf, g, "table"); err != nil {
		t.Fatalf("empty table render: %v", err)
	}
	if strings.Count(tableBuf.String(), "(none)") != 2 {
		t.Fatalf("expected two (none) sections:\n%s", tableBuf.String())
	}

	g2 := Graph{
		RootJobID: "job_a",
		Nodes:     []Node{{ID: "job_a", State: "succeeded"}, {ID: "job_b", State: "queued"}},
		Edges:     []Edge{{FromJobID: "job_a", ToJobID: "job_b"}},
	}
	var mermaidBuf bytes.Buffer
	if err := Render(&mermaidBuf, g2, "mermaid"); err != nil {
		t.Fatalf("plain edge mermaid render: %v", err)
	}
	if !strings.Contains(mermaidBuf.String(), "job_a --> job_b") {
		t.Fatalf("missing plain mermaid edge:\n%s", mermaidBuf.String())
	}
}

func TestIsNotFoundProblemAndMermaidEscaping(t *testing.T) {
	if !IsNotFoundProblem("application/problem+json", []byte(`{"code":"ERR_NOT_FOUND","status":404}`)) {
		t.Fatal("expected ERR_NOT_FOUND problem to match")
	}
	if !IsNotFoundProblem("application/problem+json; charset=utf-8", []byte(`{"status":404}`)) {
		t.Fatal("expected problem+json status 404 to match")
	}
	if IsNotFoundProblem("text/plain; charset=utf-8", []byte("404 page not found\n")) {
		t.Fatal("plain text 404 must not match job-not-found problem")
	}

	g := Graph{
		RootJobID: "job_a",
		Nodes:     []Node{{ID: "job_a", State: "succeeded"}, {ID: "job_b", State: "queued"}},
		Edges: []Edge{{
			FromJobID: "job_a",
			ToJobID:   "job_b",
			Status:    "satisfied",
			ArtifactInputs: []domain.ArtifactInput{
				{Path: `dist/"a|b".tar`, Dest: "out\n/dir"},
			},
		}},
	}
	var mermaidBuf bytes.Buffer
	if err := Render(&mermaidBuf, g, "mermaid"); err != nil {
		t.Fatalf("mermaid escaping render: %v", err)
	}
	out := mermaidBuf.String()
	want := `job_a -->|"satisfied; artifacts: dist/&quot;a&#124;b&quot;.tar->out /dir"| job_b`
	if !strings.Contains(out, want) {
		t.Fatalf("mermaid output did not escape label:\ngot:\n%s\nwant substring:\n%s", out, want)
	}
}

func TestMissingNodesFallbackInReportAndTree(t *testing.T) {
	g := Graph{
		RootJobID: "job_root",
		Nodes:     []Node{},
		Edges: []Edge{
			{FromJobID: "job_up_missing", ToJobID: "job_root", Status: "waiting"},
			{FromJobID: "job_root", ToJobID: "job_down_missing", Status: "waiting"},
		},
	}
	report := BuildReport(g)
	if report.State != "missing" || !report.Truncated || report.TruncationReason != "missing_node" {
		t.Fatalf("unexpected missing-root report: %+v", report)
	}
	if len(report.Upstream) != 1 || report.Upstream[0].State != "missing" {
		t.Fatalf("unexpected missing upstream row: %+v", report.Upstream)
	}
	if len(report.Downstream) != 1 || report.Downstream[0].State != "missing" {
		t.Fatalf("unexpected missing downstream row: %+v", report.Downstream)
	}
	var treeBuf bytes.Buffer
	if err := Render(&treeBuf, g, "tree"); err != nil {
		t.Fatalf("tree render with missing nodes: %v", err)
	}
	out := treeBuf.String()
	for _, want := range []string{"job_root (missing)", "job_up_missing (missing)", "job_down_missing (missing)"} {
		if !strings.Contains(out, want) {
			t.Fatalf("tree output missing %q:\n%s", want, out)
		}
	}
}

func TestRenderOutputInputsAcrossFormats(t *testing.T) {
	g := Graph{
		RootJobID: "job_b",
		Nodes: []Node{
			{ID: "job_a", State: "succeeded", Depth: -1},
			{ID: "job_b", State: "queued", Depth: 0},
		},
		Edges: []Edge{
			{
				FromJobID: "job_a",
				ToJobID:   "job_b",
				Status:    "satisfied",
				OutputInputs: []domain.OutputInput{
					{Key: "image_digest", Env: "IMG_DIGEST", Required: true},
					{Key: "tag", NeedsJobID: "build"},
				},
			},
		},
	}

	var tableBuf, treeBuf, mermaidBuf, jsonBuf bytes.Buffer
	if err := Render(&tableBuf, g, "table"); err != nil {
		t.Fatalf("table render: %v", err)
	}
	if !strings.Contains(tableBuf.String(), "outputs=image_digest=IMG_DIGEST*,tag@build") {
		t.Fatalf("table missing outputs:\n%s", tableBuf.String())
	}

	if err := Render(&treeBuf, g, "tree"); err != nil {
		t.Fatalf("tree render: %v", err)
	}
	if !strings.Contains(treeBuf.String(), "outputs=image_digest=IMG_DIGEST*,tag@build") {
		t.Fatalf("tree missing outputs:\n%s", treeBuf.String())
	}

	if err := Render(&mermaidBuf, g, "mermaid"); err != nil {
		t.Fatalf("mermaid render: %v", err)
	}
	if !strings.Contains(mermaidBuf.String(), "outputs: image_digest=IMG_DIGEST*,tag@build") {
		t.Fatalf("mermaid missing outputs:\n%s", mermaidBuf.String())
	}

	if err := Render(&jsonBuf, g, "json"); err != nil {
		t.Fatalf("json render: %v", err)
	}
	var report DepsReport
	if err := json.Unmarshal(jsonBuf.Bytes(), &report); err != nil {
		t.Fatalf("json unmarshal: %v", err)
	}
	if len(report.Upstream) != 1 || len(report.Upstream[0].OutputInputs) != 2 || report.Upstream[0].OutputInputs[0].Env != "IMG_DIGEST" {
		t.Fatalf("unexpected json output_inputs: %+v", report.Upstream)
	}
}
