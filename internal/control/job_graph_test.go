package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func seedGraphJob(tb testing.TB, h *testControlHarness, job domain.Job) domain.Job {
	tb.Helper()
	if job.ID == "" {
		id, err := h.svc.deps.IDs.NewEntityID(domain.KindJob)
		if err != nil {
			tb.Fatalf("NewEntityID: %v", err)
		}
		job.ID = id
	}
	job.SchemaVersion = domain.SchemaV1
	job.Revision = 1
	job.CreatedAt = h.clock.Now()
	job.UpdatedAt = h.clock.Now()
	raw, err := json.Marshal(job)
	if err != nil {
		tb.Fatalf("marshal job %s: %v", job.ID, err)
	}
	h.store.mu.Lock()
	if h.store.entities[domain.KindJob] == nil {
		h.store.entities[domain.KindJob] = make(map[string]memEntry)
	}
	h.store.entities[domain.KindJob][job.ID] = memEntry{rev: 1, payload: raw}
	if h.store.jobDepsLineage == nil {
		h.store.jobDepsLineage = make(map[string]map[string]struct{})
	}
	if h.store.jobDepsDownstream == nil {
		h.store.jobDepsDownstream = make(map[string]map[string]struct{})
	}
	for _, dep := range job.DependsOn {
		if h.store.jobDepsLineage[dep.JobID] == nil {
			h.store.jobDepsLineage[dep.JobID] = make(map[string]struct{})
		}
		h.store.jobDepsLineage[dep.JobID][job.ID] = struct{}{}
		if job.State == domain.JobQueued {
			if h.store.jobDepsDownstream[dep.JobID] == nil {
				h.store.jobDepsDownstream[dep.JobID] = make(map[string]struct{})
			}
			h.store.jobDepsDownstream[dep.JobID][job.ID] = struct{}{}
		}
	}
	h.store.mu.Unlock()
	return job
}

func TestGetJobGraphMultiHopApprovalGateArtifactsAndTriggerContext(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	base := func(idem string, state domain.JobState, deps []domain.JobDependency) domain.Job {
		j := makeDepJob(poolID, sourceID, profileID, "tenant-a", idem, deps)
		j.State = state
		return j
	}

	build := base("g-build", domain.JobSucceeded, nil)
	build.TriggerContext = &domain.TriggerContext{
		Source:    domain.TriggerContextSourceWebhook,
		EventType: "push",
		Subject:   "refs/heads/main",
		Label:     "ci-build",
		Labels:    map[string]string{"sha": "abc123"},
	}
	build = seedGraphJob(t, h, build)

	gate := domain.Job{
		Kind:           domain.JobKindApprovalGate,
		TenantID:       "tenant-a",
		TrustTier:      "standard",
		IdempotencyKey: "g-gate",
		State:          domain.JobAwaitingApproval,
		DependsOn: []domain.JobDependency{{
			JobID: build.ID,
			ArtifactInputs: []domain.ArtifactInput{
				{Path: "dist/**", Dest: "release/", Required: true},
			},
		}},
	}
	gate = seedGraphJob(t, h, gate)

	deploy := base("g-deploy", domain.JobQueued, []domain.JobDependency{{
		JobID: gate.ID,
	}})
	deploy = seedGraphJob(t, h, deploy)

	smoke := base("g-smoke", domain.JobQueued, []domain.JobDependency{{
		JobID:        deploy.ID,
		AllowFailure: true,
	}})
	smoke = seedGraphJob(t, h, smoke)

	graph, err := h.svc.GetJobGraph(ctx, deploy.ID, JobGraphOptions{})
	if err != nil {
		t.Fatalf("GetJobGraph: %v", err)
	}
	if graph.RootJobID != deploy.ID || graph.Direction != JobGraphDirectionBoth || graph.Truncated {
		t.Fatalf("unexpected graph header: %+v", graph)
	}
	if len(graph.Nodes) != 4 || len(graph.Edges) != 3 {
		t.Fatalf("got %d nodes and %d edges, want 4 and 3 (%+v)", len(graph.Nodes), len(graph.Edges), graph)
	}

	byID := make(map[string]JobGraphNode, len(graph.Nodes))
	for _, n := range graph.Nodes {
		byID[n.ID] = n
	}
	if byID[build.ID].Depth != -2 || byID[build.ID].Kind != domain.JobKindWorkload {
		t.Fatalf("unexpected build node: %+v", byID[build.ID])
	}
	if byID[build.ID].TriggerContext == nil || byID[build.ID].TriggerContext.EventType != "push" || byID[build.ID].TriggerContext.Subject != "refs/heads/main" {
		t.Fatalf("expected trigger_context summary on build node, got %+v", byID[build.ID].TriggerContext)
	}
	if byID[gate.ID].Depth != -1 || byID[gate.ID].Kind != domain.JobKindApprovalGate || byID[gate.ID].State != domain.JobAwaitingApproval {
		t.Fatalf("unexpected gate node: %+v", byID[gate.ID])
	}
	if byID[deploy.ID].Depth != 0 || byID[smoke.ID].Depth != 1 {
		t.Fatalf("unexpected deploy/smoke depths: deploy=%d smoke=%d", byID[deploy.ID].Depth, byID[smoke.ID].Depth)
	}

	edgeKey := func(from, to string) string { return from + "->" + to }
	edgesByKey := make(map[string]JobGraphEdge, len(graph.Edges))
	for _, e := range graph.Edges {
		edgesByKey[edgeKey(e.FromJobID, e.ToJobID)] = e
	}
	buildToGate := edgesByKey[edgeKey(build.ID, gate.ID)]
	if buildToGate.Status != JobGraphEdgeStatusSatisfied || len(buildToGate.ArtifactInputs) != 1 || buildToGate.ArtifactInputs[0].Path != "dist/**" {
		t.Fatalf("unexpected build->gate edge: %+v", buildToGate)
	}
	gateToDeploy := edgesByKey[edgeKey(gate.ID, deploy.ID)]
	if gateToDeploy.Status != JobGraphEdgeStatusWaiting {
		t.Fatalf("unexpected gate->deploy edge: %+v", gateToDeploy)
	}
	deployToSmoke := edgesByKey[edgeKey(deploy.ID, smoke.ID)]
	if !deployToSmoke.AllowFailure || deployToSmoke.Status != JobGraphEdgeStatusWaiting {
		t.Fatalf("unexpected deploy->smoke edge: %+v", deployToSmoke)
	}
}

func TestGetJobGraphDirectionsIncludeTerminalAndEdgeStatuses(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	failedUp := makeDepJob(poolID, sourceID, profileID, "tenant-a", "d-fail", nil)
	failedUp.State = domain.JobFailed
	failedUp = seedGraphJob(t, h, failedUp)

	cancelledUp := makeDepJob(poolID, sourceID, profileID, "tenant-a", "d-cancel", nil)
	cancelledUp.State = domain.JobCancelled
	cancelledUp = seedGraphJob(t, h, cancelledUp)

	mid := makeDepJob(poolID, sourceID, profileID, "tenant-a", "d-mid", []domain.JobDependency{
		{JobID: failedUp.ID, AllowFailure: false},
		{JobID: cancelledUp.ID, AllowFailure: true},
	})
	mid.State = domain.JobQueued
	mid = seedGraphJob(t, h, mid)

	activeDown := makeDepJob(poolID, sourceID, profileID, "tenant-a", "d-down-active", []domain.JobDependency{{JobID: mid.ID}})
	activeDown.State = domain.JobRunning
	activeDown = seedGraphJob(t, h, activeDown)

	termDown := makeDepJob(poolID, sourceID, profileID, "tenant-a", "d-down-term", []domain.JobDependency{{JobID: mid.ID}})
	termDown.State = domain.JobCancelled
	termDown = seedGraphJob(t, h, termDown)

	upOnly, err := h.svc.GetJobGraph(ctx, mid.ID, JobGraphOptions{Direction: JobGraphDirectionUpstream})
	if err != nil {
		t.Fatalf("upstream graph: %v", err)
	}
	if len(upOnly.Nodes) != 3 || len(upOnly.Edges) != 2 {
		t.Fatalf("upstream graph got %d nodes, %d edges", len(upOnly.Nodes), len(upOnly.Edges))
	}
	for _, e := range upOnly.Edges {
		if e.FromJobID == failedUp.ID && e.Status != JobGraphEdgeStatusBlocking {
			t.Fatalf("failed non-allow_failure edge status = %q, want blocking", e.Status)
		}
		if e.FromJobID == cancelledUp.ID && e.Status != JobGraphEdgeStatusSatisfiedAllowFailure {
			t.Fatalf("cancelled allow_failure edge status = %q, want satisfied_allow_failure", e.Status)
		}
	}

	includeTerm := false
	downNoTerm, err := h.svc.GetJobGraph(ctx, mid.ID, JobGraphOptions{
		Direction:       JobGraphDirectionDownstream,
		IncludeTerminal: &includeTerm,
	})
	if err != nil {
		t.Fatalf("downstream non-terminal graph: %v", err)
	}
	if len(downNoTerm.Nodes) != 2 || downNoTerm.Nodes[1].ID != activeDown.ID {
		t.Fatalf("expected only root + activeDown, got %+v", downNoTerm.Nodes)
	}
}

func TestGetJobGraphTenantIsolationAndMissingNodes(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	foreignUp := makeDepJob(poolID, sourceID, profileID, "tenant-b", "iso-foreign-up", nil)
	foreignUp.State = domain.JobSucceeded
	foreignUp = seedGraphJob(t, h, foreignUp)

	missingUpID, err := h.svc.deps.IDs.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatalf("NewEntityID: %v", err)
	}

	root := makeDepJob(poolID, sourceID, profileID, "tenant-a", "iso-root", []domain.JobDependency{
		{JobID: foreignUp.ID},
		{JobID: missingUpID},
	})
	root.State = domain.JobQueued
	root = seedGraphJob(t, h, root)

	foreignDown := makeDepJob(poolID, sourceID, profileID, "tenant-b", "iso-foreign-down", []domain.JobDependency{{JobID: root.ID}})
	foreignDown.State = domain.JobQueued
	_ = seedGraphJob(t, h, foreignDown)

	graph, err := h.svc.GetJobGraph(ctx, root.ID, JobGraphOptions{})
	if err != nil {
		t.Fatalf("GetJobGraph: %v", err)
	}
	if len(graph.Nodes) != 1 || graph.Nodes[0].ID != root.ID {
		t.Fatalf("cross-tenant or missing nodes leaked: %+v", graph.Nodes)
	}
	if len(graph.Edges) != 0 || graph.Truncated {
		t.Fatalf("expected 0 edges and truncated=false, got edges=%+v truncated=%t", graph.Edges, graph.Truncated)
	}
}

func TestGetJobGraphDeterministicTruncation(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	j1 := seedGraphJob(t, h, makeDepJob(poolID, sourceID, profileID, "tenant-a", "t-1", nil))
	j2 := seedGraphJob(t, h, makeDepJob(poolID, sourceID, profileID, "tenant-a", "t-2", []domain.JobDependency{{JobID: j1.ID}}))
	j3 := seedGraphJob(t, h, makeDepJob(poolID, sourceID, profileID, "tenant-a", "t-3", []domain.JobDependency{{JobID: j2.ID}}))
	_ = seedGraphJob(t, h, makeDepJob(poolID, sourceID, profileID, "tenant-a", "t-4", []domain.JobDependency{{JobID: j3.ID}}))

	byDepth, err := h.svc.GetJobGraph(ctx, j1.ID, JobGraphOptions{
		Direction: JobGraphDirectionDownstream,
		MaxDepth:  1,
	})
	if err != nil {
		t.Fatalf("GetJobGraph max_depth: %v", err)
	}
	if !byDepth.Truncated || byDepth.TruncationReason != JobGraphTruncationMaxDepth || len(byDepth.Nodes) != 2 {
		t.Fatalf("expected max_depth truncation with 2 nodes, got %+v", byDepth)
	}

	byNodes, err := h.svc.GetJobGraph(ctx, j1.ID, JobGraphOptions{
		Direction: JobGraphDirectionDownstream,
		MaxDepth:  4,
		MaxNodes:  2,
	})
	if err != nil {
		t.Fatalf("GetJobGraph max_nodes: %v", err)
	}
	if !byNodes.Truncated || byNodes.TruncationReason != JobGraphTruncationMaxNodes || len(byNodes.Nodes) != 2 {
		t.Fatalf("expected max_nodes truncation with 2 nodes, got %+v", byNodes)
	}
}

func TestGetJobGraphLineagePageCapAndValidation(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)
	counters := wrapCountingRetrySubgraphAux(h)

	root := seedGraphJob(t, h, makeDepJob(poolID, sourceID, profileID, "tenant-a", "cap-root", nil))
	counters.overrideLineage = func(_, cursor string, _ int) ([]string, string, error) {
		return nil, fmt.Sprintf("cursor-%s-next", cursor), nil
	}

	graph, err := h.svc.GetJobGraph(ctx, root.ID, JobGraphOptions{Direction: JobGraphDirectionDownstream})
	if err != nil {
		t.Fatalf("GetJobGraph lineage page cap: %v", err)
	}
	if !graph.Truncated || graph.TruncationReason != JobGraphTruncationMaxLineagePages {
		t.Fatalf("expected max_lineage_pages truncation, got truncated=%t reason=%q", graph.Truncated, graph.TruncationReason)
	}

	for _, tc := range []struct {
		name string
		id   string
		opts JobGraphOptions
		want int
	}{
		{"invalid_id", "not-a-job", JobGraphOptions{}, 400},
		{"invalid_direction", root.ID, JobGraphOptions{Direction: "sideways"}, 400},
		{"max_depth_too_high", root.ID, JobGraphOptions{MaxDepth: maxJobGraphDepth + 1}, 400},
		{"max_nodes_too_high", root.ID, JobGraphOptions{MaxNodes: maxJobGraphNodes + 1}, 400},
		{"not_found", "job_01ARZ3NDEKTSV4RRFFQ69G5FAV", JobGraphOptions{}, 404},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := h.svc.GetJobGraph(ctx, tc.id, tc.opts)
			var cerr *ControlError
			if !errors.As(err, &cerr) || cerr.StatusHint != tc.want {
				t.Fatalf("err = %v, want status %d", err, tc.want)
			}
		})
	}
}

func TestGetJobGraphDownstreamBatchedRoundTripsAndMultiPage(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)
	counters := wrapCountingRetrySubgraphAux(h)

	// 1 + 4 + 12 + 16 = 33 nodes across 3 downstream hops.
	root, wantNodes := seedFanoutDAG(t, h, poolID, sourceID, profileID, "graph-rt", domain.JobSucceeded, domain.JobQueued, []int{4, 12, 16})

	counters.resetCounters()
	graph, err := h.svc.GetJobGraph(ctx, root.ID, JobGraphOptions{
		Direction: JobGraphDirectionDownstream,
		MaxDepth:  4,
		MaxNodes:  100,
	})
	if err != nil {
		t.Fatalf("GetJobGraph: %v", err)
	}
	if len(graph.Nodes) != wantNodes || len(graph.Edges) != wantNodes-1 || graph.Truncated {
		t.Fatalf("got %d nodes, %d edges, truncated=%t; want %d, %d, false", len(graph.Nodes), len(graph.Edges), graph.Truncated, wantNodes, wantNodes-1)
	}
	// 3 hops + 1 leaf-confirmation level = 4 batched index scans; 3 levels with children = 3 LoadJobsBatch calls.
	if counters.indexBatchCalls != 4 {
		t.Fatalf("indexBatchCalls = %d, want 4 (O(depth) batched scans)", counters.indexBatchCalls)
	}
	if counters.loadBatchCalls != 3 {
		t.Fatalf("loadBatchCalls = %d, want 3 (one LoadJobsBatch per depth level)", counters.loadBatchCalls)
	}

	// Multi-page frontier continuation across 2 parallel fan-out nodes (each > jobGraphLineagePageSize).
	// Seed 60 terminal + 10 active children per branch and traverse with IncludeTerminal=false so both
	// branches require 2 pipelined pages while depth-2 leaf confirmation stays within maxJobGraphLineagePages.
	mpRoot := seedGraphJob(t, h, makeDepJob(poolID, sourceID, profileID, "tenant-a", "mp-graph-root", nil))
	branchA := seedGraphJob(t, h, makeDepJob(poolID, sourceID, profileID, "tenant-a", "mp-graph-a", []domain.JobDependency{{JobID: mpRoot.ID}}))
	branchB := seedGraphJob(t, h, makeDepJob(poolID, sourceID, profileID, "tenant-a", "mp-graph-b", []domain.JobDependency{{JobID: mpRoot.ID}}))
	const perBranch = jobGraphLineagePageSize + 6
	const activePerBranch = 10
	for i := range perBranch {
		for idx, parent := range []string{branchA.ID, branchB.ID} {
			child := makeDepJob(poolID, sourceID, profileID, "tenant-a", fmt.Sprintf("mp-b%d-%03d", idx, i), []domain.JobDependency{{JobID: parent}})
			if i < activePerBranch {
				child.State = domain.JobQueued
			} else {
				child.State = domain.JobSucceeded
			}
			seedGraphJob(t, h, child)
		}
	}
	counters.resetCounters()
	includeTerm := false
	mpGraph, err := h.svc.GetJobGraph(ctx, mpRoot.ID, JobGraphOptions{
		Direction:       JobGraphDirectionDownstream,
		MaxDepth:        2,
		MaxNodes:        200,
		IncludeTerminal: &includeTerm,
	})
	if err != nil {
		t.Fatalf("GetJobGraph multi-page: %v", err)
	}
	wantMPNodes := 1 + 2 + activePerBranch*2
	if len(mpGraph.Nodes) != wantMPNodes || mpGraph.Truncated {
		t.Fatalf("multi-page graph got %d nodes (truncated=%t, reason=%q), want %d", len(mpGraph.Nodes), mpGraph.Truncated, mpGraph.TruncationReason, wantMPNodes)
	}
	// Level 0 (root): 1 batch; Level 1 (branchA+branchB): 2 pipelined batches (page 1 + continuation); Level 2 (20 leaves): 1 batch.
	if counters.indexBatchCalls != 4 {
		t.Fatalf("multi-page indexBatchCalls = %d, want 4", counters.indexBatchCalls)
	}
	if counters.loadBatchCalls != 2 {
		t.Fatalf("multi-page loadBatchCalls = %d, want 2 (one LoadJobsBatch per level)", counters.loadBatchCalls)
	}
}
