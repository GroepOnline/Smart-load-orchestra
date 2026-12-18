package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestJobFilterIndexKeysSameSlotAndValidation(t *testing.T) {
	entIdx, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	stateKey, err := JobStateIndexKey(domain.JobQueued)
	if err != nil {
		t.Fatal(err)
	}
	tenantKey, err := JobTenantIndexKey("t-1")
	if err != nil {
		t.Fatal(err)
	}
	repoKey, err := JobRepositoryIndexKey(42)
	if err != nil {
		t.Fatal(err)
	}
	poolKey, err := JobPoolIndexKey("pl_01J00000000000000000000001")
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{
		entIdx,
		stateKey, JobStateNoopIndexKey(),
		tenantKey, JobTenantNoopIndexKey(),
		repoKey, JobRepositoryNoopIndexKey(),
		poolKey, JobPoolNoopIndexKey(),
	}
	if err := AssertSameSlot(keys); err != nil {
		t.Fatalf("job filter index keys cross slots: %v", err)
	}
	if _, err := JobStateIndexKey(domain.JobState("unknown")); !errors.Is(err, ErrKey) {
		t.Fatalf("invalid state err=%v, want ErrKey", err)
	}
	if _, err := JobTenantIndexKey(""); !errors.Is(err, ErrKey) {
		t.Fatalf("empty tenant err=%v, want ErrKey", err)
	}
	if _, err := JobRepositoryIndexKey(0); !errors.Is(err, ErrKey) {
		t.Fatalf("zero repo err=%v, want ErrKey", err)
	}
	if _, err := JobRepositoryIndexKey(-5); !errors.Is(err, ErrKey) {
		t.Fatalf("negative repo err=%v, want ErrKey", err)
	}
	if _, err := JobPoolIndexKey(""); !errors.Is(err, ErrKey) {
		t.Fatalf("empty pool err=%v, want ErrKey", err)
	}
}

func TestJobFilterIndexesAtomicLifecycleAndSupersede(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	j1 := testIndexedJob("job_01J00000000000000000000001", "t-1", domain.JobQueued, 1, 1001, 7, "grp", "idem-1", true)
	j1.PoolID = "pl_01J00000000000000000000001"
	if err := env.entities.CreateJobAdmission(ctx, mustMarshalJob(t, j1), "t-1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}

	assertFilterMembers := func(label string, idx JobFilterIndex, want []string) {
		t.Helper()
		got, _, err := env.entities.ListJobFilterIDs(ctx, idx, "", 50)
		if err != nil {
			t.Fatalf("%s ListJobFilterIDs: %v", label, err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%s members = %v, want %v", label, got, want)
		}
	}

	assertFilterMembers("queued after create", JobFilterIndex{Kind: JobFilterState, State: domain.JobQueued}, []string{j1.ID})
	assertFilterMembers("tenant after create", JobFilterIndex{Kind: JobFilterTenant, TenantID: "t-1"}, []string{j1.ID})
	assertFilterMembers("repo after create", JobFilterIndex{Kind: JobFilterRepository, RepositoryID: 1001}, []string{j1.ID})
	assertFilterMembers("pool after create", JobFilterIndex{Kind: JobFilterPool, PoolID: j1.PoolID}, []string{j1.ID})

	// Create j2 superseding j1 -> j1 moves from queued to cancelled, j2 enters queued.
	j1Superseded := j1
	j1Superseded.Revision = 2
	j1Superseded.State = domain.JobCancelled
	j2 := testIndexedJob("job_01J00000000000000000000002", "t-1", domain.JobQueued, 1, 1001, 7, "grp", "idem-2", true)
	j2.Impact.SourceEvent.Concurrency.CancelInProgress = true
	j2.PoolID = "pl_01J00000000000000000000001"
	err := env.entities.CreateJobAdmission(ctx, mustMarshalJob(t, j2), "t-1", "queued", 10, 10, []JobSupersedeMutation{
		{ID: j1.ID, IfMatch: 1, TenantID: "t-1", Payload: string(mustMarshalJob(t, j1Superseded))},
	})
	if err != nil {
		t.Fatal(err)
	}
	assertFilterMembers("queued after supersede", JobFilterIndex{Kind: JobFilterState, State: domain.JobQueued}, []string{j2.ID})
	assertFilterMembers("cancelled after supersede", JobFilterIndex{Kind: JobFilterState, State: domain.JobCancelled}, []string{j1.ID})
	assertFilterMembers("tenant after supersede", JobFilterIndex{Kind: JobFilterTenant, TenantID: "t-1"}, []string{j1.ID, j2.ID})

	// Transition j2 to running and move pool.
	j2Running := j2
	j2Running.Revision = 2
	j2Running.State = domain.JobRunning
	j2Running.PoolID = "pl_01J00000000000000000000002"
	if _, err := env.entities.SaveJobAdmission(ctx, mustMarshalJob(t, j2Running), 1, "t-1", "queued", "active"); err != nil {
		t.Fatal(err)
	}
	assertFilterMembers("queued after running", JobFilterIndex{Kind: JobFilterState, State: domain.JobQueued}, nil)
	assertFilterMembers("running after running", JobFilterIndex{Kind: JobFilterState, State: domain.JobRunning}, []string{j2.ID})
	assertFilterMembers("old pool after move", JobFilterIndex{Kind: JobFilterPool, PoolID: j1.PoolID}, []string{j1.ID})
	assertFilterMembers("new pool after move", JobFilterIndex{Kind: JobFilterPool, PoolID: j2Running.PoolID}, []string{j2.ID})

	// Delete j2 -> removed from all filter indexes.
	if err := env.entities.RemoveJobAdmission(ctx, j2.ID, 2, "t-1", "active"); err != nil {
		t.Fatal(err)
	}
	assertFilterMembers("running after delete", JobFilterIndex{Kind: JobFilterState, State: domain.JobRunning}, nil)
	assertFilterMembers("new pool after delete", JobFilterIndex{Kind: JobFilterPool, PoolID: j2Running.PoolID}, nil)
	assertFilterMembers("tenant after delete", JobFilterIndex{Kind: JobFilterTenant, TenantID: "t-1"}, []string{j1.ID})

	// PruneJobFilterIDs removes member explicitly.
	if err := env.entities.PruneJobFilterIDs(ctx, JobFilterIndex{Kind: JobFilterState, State: domain.JobCancelled}, j1.ID); err != nil {
		t.Fatal(err)
	}
	assertFilterMembers("cancelled after prune", JobFilterIndex{Kind: JobFilterState, State: domain.JobCancelled}, nil)
}

func TestBackfillJobSecondaryIndexesPopulatesFilterIndexesIncludingTerminalAndUpgradesV1(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	// Seed pre-existing jobs directly via EntityStore.Create (bypassing job admission indexes),
	// including both active and terminal jobs.
	activeJob := testIndexedJob("job_01J00000000000000000000010", "t-bf", domain.JobRunning, 1, 2002, 0, "", "bf-1", true)
	termJob := testIndexedJob("job_01J00000000000000000000011", "t-bf", domain.JobSucceeded, 1, 2002, 0, "", "bf-2", true)
	for _, j := range []domain.Job{activeJob, termJob} {
		raw, err := json.Marshal(j)
		if err != nil {
			t.Fatal(err)
		}
		if err := env.entities.Create(ctx, domain.KindJob, raw); err != nil {
			t.Fatal(err)
		}
	}

	// Simulate an existing v1 backfill marker ("1") that predates filter indexes.
	markerKey := JobSecondaryIndexBackfillCompleteKey()
	cmd, err := env.entities.pin.Cmdable(ctx, markerKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Set(ctx, markerKey, "1", 0).Err(); err != nil {
		t.Fatal(err)
	}

	res, err := env.entities.BackfillJobSecondaryIndexes(ctx, 10)
	if err != nil {
		t.Fatalf("BackfillJobSecondaryIndexes v1->v2: %v", err)
	}
	if res.AlreadyCompleted {
		t.Fatal("v1 marker should trigger v2 filter-index backfill")
	}
	if res.ScannedJobs != 2 || res.IndexedFilterJobs != 2 {
		t.Fatalf("backfill result = %+v, want ScannedJobs=2 IndexedFilterJobs=2", res)
	}

	// Both active and terminal jobs must now be indexed in state, tenant, repo, and pool indexes.
	runningIDs, _, err := env.entities.ListJobFilterIDs(ctx, JobFilterIndex{Kind: JobFilterState, State: domain.JobRunning}, "", 10)
	if err != nil || !slices.Equal(runningIDs, []string{activeJob.ID}) {
		t.Fatalf("runningIDs = %v err=%v", runningIDs, err)
	}
	succeededIDs, _, err := env.entities.ListJobFilterIDs(ctx, JobFilterIndex{Kind: JobFilterState, State: domain.JobSucceeded}, "", 10)
	if err != nil || !slices.Equal(succeededIDs, []string{termJob.ID}) {
		t.Fatalf("succeededIDs = %v err=%v", succeededIDs, err)
	}
	repoIDs, _, err := env.entities.ListJobFilterIDs(ctx, JobFilterIndex{Kind: JobFilterRepository, RepositoryID: 2002}, "", 10)
	if err != nil || !slices.Equal(repoIDs, []string{activeJob.ID, termJob.ID}) {
		t.Fatalf("repoIDs = %v err=%v", repoIDs, err)
	}

	// Second run must be a fast idempotent skip because marker is now "2".
	res2, err := env.entities.BackfillJobSecondaryIndexes(ctx, 10)
	if err != nil || !res2.AlreadyCompleted {
		t.Fatalf("second backfill = %+v err=%v, want AlreadyCompleted=true", res2, err)
	}
}
