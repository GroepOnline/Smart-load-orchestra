package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestJobDependencyKeysShareJobSlot(t *testing.T) {
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	entKey, err := EntitySlotKey(domain.KindJob, "job_01J00000000000000000000001")
	if err != nil {
		t.Fatal(err)
	}
	waitKey := JobDepsWaitingIndexKey()
	dirtyKey := JobDepsDirtyIndexKey()
	downKey1, err := JobDepsDownstreamKey("job_01J00000000000000000000001")
	if err != nil {
		t.Fatal(err)
	}
	downKey2, err := JobDepsDownstreamKey("job_01J00000000000000000000002")
	if err != nil {
		t.Fatal(err)
	}
	lineageKey1, err := JobDepsLineageKey("job_01J00000000000000000000001")
	if err != nil {
		t.Fatal(err)
	}
	allKeys := []string{idxKey, entKey, waitKey, dirtyKey, downKey1, downKey2, lineageKey1}
	if err := AssertSameSlot(allKeys); err != nil {
		t.Fatalf("job dependency keys must share one Valkey hash slot: %v", err)
	}
	for _, k := range allKeys {
		if HashTag(k) != "tenant:ctl-job" {
			t.Fatalf("key %q hash tag = %q, want tenant:ctl-job", k, HashTag(k))
		}
		if !strings.HasPrefix(k, "{tenant:ctl-job}:") {
			t.Fatalf("key %q does not share {tenant:ctl-job} hash tag", k)
		}
	}
	if _, err := JobDepsDownstreamKey("bad{key"); !errors.Is(err, ErrKey) {
		t.Fatalf("invalid downstream key err=%v, want ErrKey", err)
	}
	if _, err := JobDepsLineageKey("bad{key"); !errors.Is(err, ErrKey) {
		t.Fatalf("invalid lineage key err=%v, want ErrKey", err)
	}
}

func TestJobDependencyRegisterScanListPrune(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 4)

	createJob := func(id string, state domain.JobState) {
		t.Helper()
		raw, err := json.Marshal(map[string]any{
			"id":        id,
			"tenant_id": "t1",
			"state":     string(state),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := env.entities.Create(ctx, domain.KindJob, raw); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
	}

	up1 := "job_01J00000000000000000000001"
	up2 := "job_01J00000000000000000000002"
	child1 := "job_01J00000000000000000000003"
	child2 := "job_01J00000000000000000000004"
	doneJob := "job_01J00000000000000000000005"

	createJob(up1, domain.JobQueued)
	createJob(up2, domain.JobQueued)
	createJob(child1, domain.JobQueued)
	createJob(child2, domain.JobQueued)
	createJob(doneJob, domain.JobSucceeded)

	if err := env.entities.RegisterJobDependencies(ctx, child1, []string{up1, up2}); err != nil {
		t.Fatalf("RegisterJobDependencies(child1): %v", err)
	}
	if err := env.entities.RegisterJobDependencies(ctx, child2, []string{up1}); err != nil {
		t.Fatalf("RegisterJobDependencies(child2): %v", err)
	}
	// Terminal job does not enqueue in idx:deps_waiting or write reverse edges.
	if err := env.entities.RegisterJobDependencies(ctx, doneJob, []string{up2}); err != nil {
		t.Fatalf("RegisterJobDependencies(doneJob): %v", err)
	}
	up2Down, _, err := env.entities.ListDependentJobIDs(ctx, up2, "", 10)
	if err != nil || len(up2Down) != 1 || up2Down[0] != child1 {
		t.Fatalf("up2 downstream = (%v, %v), want [%s] (no terminal doneJob)", up2Down, err, child1)
	}

	// ScanWaitingDependentJobIDs with cursor pagination.
	page1, next1, err := env.entities.ScanWaitingDependentJobIDs(ctx, "", 1)
	if err != nil || len(page1) != 1 || page1[0] != child1 || next1 != child1 {
		t.Fatalf("scan page1 = (%v, %q, %v), want ([%s], %q, nil)", page1, next1, err, child1, child1)
	}
	page2, next2, err := env.entities.ScanWaitingDependentJobIDs(ctx, next1, 10)
	if err != nil || len(page2) != 1 || page2[0] != child2 || next2 != "" {
		t.Fatalf("scan page2 = (%v, %q, %v), want ([%s], '', nil)", page2, next2, err, child2)
	}

	// ListDependentJobIDs for up1 returns child1 and child2.
	down1, nextD, err := env.entities.ListDependentJobIDs(ctx, up1, "", 1)
	if err != nil || len(down1) != 1 || down1[0] != child1 || nextD != child1 {
		t.Fatalf("down1 = (%v, %q, %v)", down1, nextD, err)
	}
	down2, nextD2, err := env.entities.ListDependentJobIDs(ctx, up1, nextD, 10)
	if err != nil || len(down2) != 1 || down2[0] != child2 || nextD2 != "" {
		t.Fatalf("down2 = (%v, %q, %v)", down2, nextD2, err)
	}

	// Non-forced prune retains still-queued job and its reverse edges.
	pruned, err := env.entities.PruneWaitingDependentJob(ctx, child1, []string{up1, up2}, false)
	if err != nil || pruned {
		t.Fatalf("non-forced prune of queued child1 = (%v, %v), want (false, nil)", pruned, err)
	}

	// Forced prune removes queued job and its reverse edges (used immediately after dispatch).
	pruned, err = env.entities.PruneWaitingDependentJob(ctx, child1, []string{up1, up2}, true)
	if err != nil || !pruned {
		t.Fatalf("forced prune of child1 = (%v, %v), want (true, nil)", pruned, err)
	}
	// Repeated forced prune returns false.
	pruned, err = env.entities.PruneWaitingDependentJob(ctx, child1, []string{up1, up2}, true)
	if err != nil || pruned {
		t.Fatalf("second forced prune of child1 = (%v, %v), want (false, nil)", pruned, err)
	}
	up2Down, _, err = env.entities.ListDependentJobIDs(ctx, up2, "", 10)
	if err != nil || len(up2Down) != 0 {
		t.Fatalf("up2 downstream after child1 prune = (%v, %v), want empty", up2Down, err)
	}

	// Transition child2 to cancelled, then non-forced prune removes it and its reverse edge.
	rawCancelled, _ := json.Marshal(map[string]any{"id": child2, "tenant_id": "t1", "state": "cancelled"})
	if _, err := env.entities.Save(ctx, domain.KindJob, rawCancelled, 1); err != nil {
		t.Fatalf("save child2 cancelled: %v", err)
	}
	pruned, err = env.entities.PruneWaitingDependentJob(ctx, child2, []string{up1}, false)
	if err != nil || !pruned {
		t.Fatalf("non-forced prune of cancelled child2 = (%v, %v), want (true, nil)", pruned, err)
	}

	remaining, _, err := env.entities.ScanWaitingDependentJobIDs(ctx, "", 10)
	if err != nil || len(remaining) != 0 {
		t.Fatalf("remaining waiting = (%v, %v), want empty", remaining, err)
	}
	up1Down, _, err := env.entities.ListDependentJobIDs(ctx, up1, "", 10)
	if err != nil || len(up1Down) != 0 {
		t.Fatalf("up1 downstream after all prunes = (%v, %v), want empty", up1Down, err)
	}
	assertJobDepLineage(t, env.entities, up1, up2, child1, child2)

	// Input validation checks.
	if err := env.entities.RegisterJobDependencies(ctx, child1, []string{child1}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("self-dep err=%v, want ErrBadInput", err)
	}
	if err := env.entities.RegisterJobDependencies(ctx, child1, []string{up1, up1}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("dup-dep err=%v, want ErrBadInput", err)
	}
	if err := env.entities.RegisterJobDependencies(ctx, "job_01J00000000000000000000099", []string{up1}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing job err=%v, want ErrNotFound", err)
	}
}

func assertJobDepLineage(t *testing.T, entities *EntityStore, up1, up2, child1, child2 string) {
	t.Helper()
	ctx := t.Context()
	// Retry lineage survives active-waiter pruning so subgraph retry remains recoverable.
	up1Lineage, _, err := entities.ListJobDependencyLineage(ctx, up1, "", 10)
	if err != nil || len(up1Lineage) != 2 || up1Lineage[0] != child1 || up1Lineage[1] != child2 {
		t.Fatalf("up1 lineage after all prunes = (%v, %v), want [%s %s]", up1Lineage, err, child1, child2)
	}
	up2Lineage, _, err := entities.ListJobDependencyLineage(ctx, up2, "", 10)
	if err != nil || len(up2Lineage) != 1 || up2Lineage[0] != child1 {
		t.Fatalf("up2 lineage after all prunes = (%v, %v), want [%s]", up2Lineage, err, child1)
	}
}

func TestJobDependencyDirtyUpstreamAtomicEnqueue(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 4)

	mustMarshalJob := func(id string, state domain.JobState) json.RawMessage {
		t.Helper()
		raw, err := json.Marshal(map[string]any{
			"id":        id,
			"tenant_id": "t1",
			"state":     string(state),
		})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	createJob := func(id string) {
		t.Helper()
		if err := env.entities.CreateJobAdmission(ctx, mustMarshalJob(id, domain.JobQueued), "t1", "queued", 100, 100, nil); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
	}

	upSave := "job_01J00000000000000000000011"
	upJournal := "job_01J00000000000000000000012"
	upRemoveJournal := "job_01J00000000000000000000013"
	upRemove := "job_01J00000000000000000000014"
	noDown := "job_01J00000000000000000000015"
	child := "job_01J00000000000000000000016"

	for _, id := range []string{upSave, upJournal, upRemoveJournal, upRemove, noDown, child} {
		createJob(id)
	}
	if err := env.entities.RegisterJobDependencies(ctx, child, []string{upSave, upJournal, upRemoveJournal, upRemove}); err != nil {
		t.Fatalf("RegisterJobDependencies: %v", err)
	}

	// Non-terminal transition must NOT mark upstream dirty.
	rev, err := env.entities.SaveJobAdmission(ctx, mustMarshalJob(upSave, domain.JobRunning), 1, "t1", "queued", "active")
	if err != nil || rev != 2 {
		t.Fatalf("SaveJobAdmission running = (%d, %v), want (2, nil)", rev, err)
	}
	// Terminal transition on a job with NO downstream dependents must NOT mark dirty.
	if _, err := env.entities.SaveJobAdmission(ctx, mustMarshalJob(noDown, domain.JobSucceeded), 1, "t1", "queued", "none"); err != nil {
		t.Fatalf("SaveJobAdmission noDown succeeded: %v", err)
	}
	dirty, _, err := env.entities.ScanDirtyDependencyUpstreamIDs(ctx, "", 10)
	if err != nil || len(dirty) != 0 {
		t.Fatalf("dirty after non-terminal/no-down = (%v, %v), want empty", dirty, err)
	}

	// Terminal transitions via all 4 write paths mark dirty when dep:down:<id> is non-empty.
	if _, err := env.entities.SaveJobAdmission(ctx, mustMarshalJob(upSave, domain.JobSucceeded), 2, "t1", "active", "none"); err != nil {
		t.Fatalf("SaveJobAdmission succeeded: %v", err)
	}
	if _, err := env.entities.SaveJobAdmissionWithJournal(ctx, mustMarshalJob(upJournal, domain.JobFailed), 1, "t1", "queued", "none", "mut-1", json.RawMessage(`{"op":"fail"}`), time.Minute, ""); err != nil {
		t.Fatalf("SaveJobAdmissionWithJournal failed: %v", err)
	}
	if err := env.entities.RemoveJobAdmissionWithJournal(ctx, upRemoveJournal, 1, "t1", "queued", "mut-2", json.RawMessage(`{"op":"del"}`), time.Minute, ""); err != nil {
		t.Fatalf("RemoveJobAdmissionWithJournal: %v", err)
	}
	if err := env.entities.RemoveJobAdmission(ctx, upRemove, 1, "t1", "queued"); err != nil {
		t.Fatalf("RemoveJobAdmission: %v", err)
	}

	page1, next, err := env.entities.ScanDirtyDependencyUpstreamIDs(ctx, "", 2)
	if err != nil || len(page1) != 2 || page1[0] != upSave || page1[1] != upJournal || next != upJournal {
		t.Fatalf("dirty page1 = (%v, %q, %v)", page1, next, err)
	}
	page2, next2, err := env.entities.ScanDirtyDependencyUpstreamIDs(ctx, next, 10)
	if err != nil || len(page2) != 2 || page2[0] != upRemoveJournal || page2[1] != upRemove || next2 != "" {
		t.Fatalf("dirty page2 = (%v, %q, %v)", page2, next2, err)
	}

	if err := env.entities.ClearDirtyDependencyUpstreamIDs(ctx, upSave, upJournal); err != nil {
		t.Fatalf("ClearDirtyDependencyUpstreamIDs: %v", err)
	}
	remaining, _, err := env.entities.ScanDirtyDependencyUpstreamIDs(ctx, "", 10)
	if err != nil || len(remaining) != 2 || remaining[0] != upRemoveJournal || remaining[1] != upRemove {
		t.Fatalf("remaining dirty = (%v, %v)", remaining, err)
	}
	if err := env.entities.ClearDirtyDependencyUpstreamIDs(ctx, upRemoveJournal, upRemove); err != nil {
		t.Fatalf("ClearDirtyDependencyUpstreamIDs rest: %v", err)
	}
	remaining, _, err = env.entities.ScanDirtyDependencyUpstreamIDs(ctx, "", 10)
	if err != nil || len(remaining) != 0 {
		t.Fatalf("remaining dirty after full clear = (%v, %v), want empty", remaining, err)
	}

	// Re-saving an already-terminal job without changing state must NOT re-mark idx:deps_dirty.
	if _, err := env.entities.SaveJobAdmission(ctx, mustMarshalJob(upSave, domain.JobSucceeded), 3, "t1", "none", "none"); err != nil {
		t.Fatalf("SaveJobAdmission unchanged terminal: %v", err)
	}
	if _, err := env.entities.SaveJobAdmissionWithJournal(ctx, mustMarshalJob(upJournal, domain.JobFailed), 2, "t1", "none", "none", "mut-3", json.RawMessage(`{"op":"noop"}`), time.Minute, ""); err != nil {
		t.Fatalf("SaveJobAdmissionWithJournal unchanged terminal: %v", err)
	}
	remaining, _, err = env.entities.ScanDirtyDependencyUpstreamIDs(ctx, "", 10)
	if err != nil || len(remaining) != 0 {
		t.Fatalf("dirty after unchanged terminal saves = (%v, %v), want empty", remaining, err)
	}
}

func seedBatchDepJobs(ctx context.Context, t *testing.T, env *controlTestEnv, ids []string) {
	t.Helper()
	for _, id := range ids {
		raw, err := json.Marshal(map[string]any{"id": id, "tenant_id": "t1", "state": string(domain.JobQueued)})
		if err != nil {
			t.Fatal(err)
		}
		if err := env.entities.Create(ctx, domain.KindJob, raw); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
	}
}

func assertBatchPage(t *testing.T, label string, got JobDependencyScanPage, wantMembers []string, wantCursor string) {
	t.Helper()
	if got.NextCursor != wantCursor || len(got.Members) != len(wantMembers) {
		t.Fatalf("%s = %+v, want (%v, %q)", label, got, wantMembers, wantCursor)
	}
	for i := range wantMembers {
		if got.Members[i] != wantMembers[i] {
			t.Fatalf("%s = %+v, want (%v, %q)", label, got, wantMembers, wantCursor)
		}
	}
}

func TestListJobDependencyIndexBatchPagination(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 4)

	if pages, err := env.entities.ListJobDependencyIndexBatch(ctx, nil); err != nil || pages != nil {
		t.Fatalf("empty batch = (%v, %v), want (nil, nil)", pages, err)
	}

	up1 := "job_01J00000000000000000000101"
	up2 := "job_01J00000000000000000000102"
	c1 := "job_01J00000000000000000000103"
	c2 := "job_01J00000000000000000000104"
	c3 := "job_01J00000000000000000000105"
	seedBatchDepJobs(ctx, t, env, []string{up1, up2, c1, c2, c3})
	for _, dep := range []struct {
		child string
		ups   []string
	}{
		{c1, []string{up1, up2}},
		{c2, []string{up1}},
		{c3, []string{up1}},
	} {
		if err := env.entities.RegisterJobDependencies(ctx, dep.child, dep.ups); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := env.entities.PruneWaitingDependentJob(ctx, c1, []string{up1, up2}, true); err != nil {
		t.Fatal(err)
	}

	pages, err := env.entities.ListJobDependencyIndexBatch(ctx, []JobDependencyScanRequest{
		{Kind: JobDependencyIndexLineage, UpstreamJobID: up1, Limit: 2},
		{Kind: JobDependencyIndexDownstream, UpstreamJobID: up1, Limit: 1},
		{Kind: JobDependencyIndexLineage, UpstreamJobID: up2, Limit: 10},
		{Kind: JobDependencyIndexDownstream, UpstreamJobID: up2, Limit: 10},
	})
	if err != nil || len(pages) != 4 {
		t.Fatalf("ListJobDependencyIndexBatch page 1 = (%d pages, %v)", len(pages), err)
	}
	assertBatchPage(t, "up1 lineage p1", pages[0], []string{c1, c2}, c2)
	assertBatchPage(t, "up1 downstream p1", pages[1], []string{c2}, c2)
	assertBatchPage(t, "up2 lineage", pages[2], []string{c1}, "")
	assertBatchPage(t, "up2 downstream", pages[3], nil, "")

	cont, err := env.entities.ListJobDependencyIndexBatch(ctx, []JobDependencyScanRequest{
		{Kind: JobDependencyIndexLineage, UpstreamJobID: up1, Cursor: pages[0].NextCursor, Limit: 2},
		{Kind: JobDependencyIndexDownstream, UpstreamJobID: up1, Cursor: pages[1].NextCursor, Limit: 2},
	})
	if err != nil || len(cont) != 2 {
		t.Fatalf("ListJobDependencyIndexBatch page 2 = (%d pages, %v)", len(cont), err)
	}
	assertBatchPage(t, "up1 lineage p2", cont[0], []string{c3}, "")
	assertBatchPage(t, "up1 downstream p2", cont[1], []string{c3}, "")
}

func TestListJobDependencyIndexBatchChunkingAndValidation(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 4)

	up1 := "job_01J00000000000000000000111"
	c1 := "job_01J00000000000000000000112"
	seedBatchDepJobs(ctx, t, env, []string{up1, c1})
	if err := env.entities.RegisterJobDependencies(ctx, c1, []string{up1}); err != nil {
		t.Fatal(err)
	}

	largeReqs := make([]JobDependencyScanRequest, maxJobBatchLoadChunk+5)
	for i := range largeReqs {
		largeReqs[i] = JobDependencyScanRequest{Kind: JobDependencyIndexLineage, UpstreamJobID: up1, Limit: 10}
	}
	largePages, err := env.entities.ListJobDependencyIndexBatch(ctx, largeReqs)
	if err != nil || len(largePages) != len(largeReqs) {
		t.Fatalf("large batch = (%d pages, %v), want (%d, nil)", len(largePages), err, len(largeReqs))
	}
	assertBatchPage(t, "last chunk page", largePages[len(largePages)-1], []string{c1}, "")

	for _, tc := range []struct {
		name string
		req  JobDependencyScanRequest
	}{
		{"zero_limit", JobDependencyScanRequest{Kind: JobDependencyIndexLineage, UpstreamJobID: up1, Limit: 0}},
		{"invalid_kind", JobDependencyScanRequest{Kind: 99, UpstreamJobID: up1, Limit: 10}},
		{"invalid_upstream_id", JobDependencyScanRequest{Kind: JobDependencyIndexLineage, UpstreamJobID: "bad{id", Limit: 10}},
		{"invalid_cursor", JobDependencyScanRequest{Kind: JobDependencyIndexDownstream, UpstreamJobID: up1, Cursor: "bad{cur", Limit: 10}},
	} {
		if _, err := env.entities.ListJobDependencyIndexBatch(ctx, []JobDependencyScanRequest{tc.req}); !errors.Is(err, ErrBadInput) {
			t.Fatalf("%s: err = %v, want ErrBadInput", tc.name, err)
		}
	}
}
