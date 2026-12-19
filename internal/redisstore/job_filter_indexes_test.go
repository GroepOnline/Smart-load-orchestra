package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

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

func TestBackfillJobSecondaryIndexesFailsOnRetryExhaustionWithoutMarker(t *testing.T) {
	f := newFakeServer(t)
	client := redis.NewClient(&redis.Options{Addr: f.addr})
	t.Cleanup(func() { _ = client.Close() })
	store, err := NewEntityStore(
		NewStandalonePin(client),
		jobIdxTestClock{t: time.Date(2026, 11, 27, 15, 0, 0, 0, time.UTC)},
		Pin{Local: 1, Timeout: time.Second},
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	job := testIndexedJob("job_01J00000000000000000000099", "t-retry", domain.JobQueued, 1, 2099, 0, "", "bf-retry", true)
	if err := store.Create(ctx, domain.KindJob, mustMarshalJob(t, job)); err != nil {
		t.Fatal(err)
	}
	entKey, err := EntitySlotKey(domain.KindJob, job.ID)
	if err != nil {
		t.Fatal(err)
	}

	var evalCount int
	f.mu.Lock()
	f.onCommand = func(args []string) {
		if len(args) < 14 {
			return
		}
		if strings.EqualFold(args[0], "EVALSHA") && strings.EqualFold(args[1], ControlJobIndexBackfillEntry.SHA) {
			evalCount++
			mutated := job
			if args[13] == string(domain.JobQueued) {
				mutated.State = domain.JobRunning
			} else {
				mutated.State = domain.JobQueued
			}
			mutated.Revision = int64(evalCount + 1)
			f.hash(entKey)["payload"] = string(mustMarshalJob(t, mutated))
			f.hash(entKey)["rev"] = strconv.Itoa(evalCount + 1)
		}
	}
	f.mu.Unlock()

	_, err = store.BackfillJobSecondaryIndexes(ctx, 10)
	if !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("BackfillJobSecondaryIndexes err = %v; want ErrRevisionMismatch", err)
	}
	if evalCount < 3 {
		t.Fatalf("ControlJobIndexBackfillEntry evalCount = %d; want >= 3", evalCount)
	}

	// The completion marker must NOT be written when a job could not be indexed.
	markerKey := JobSecondaryIndexBackfillCompleteKey()
	_, markerErr := client.Get(ctx, markerKey).Result()
	if !errors.Is(markerErr, redis.Nil) {
		t.Fatalf("completion marker err = %v; want redis.Nil (marker must not be written)", markerErr)
	}
}

func TestJobFilterIndexCardinalitiesAndLoadJobsBatch(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	// Empty inputs are no-ops.
	if counts, err := env.entities.JobFilterIndexCardinalities(ctx, nil); err != nil || len(counts) != 0 {
		t.Fatalf("empty JobFilterIndexCardinalities = (%v, %v), want (nil, nil)", counts, err)
	}
	if loaded, err := env.entities.LoadJobsBatch(ctx, nil); err != nil || len(loaded) != 0 {
		t.Fatalf("empty LoadJobsBatch = (%v, %v), want (nil, nil)", loaded, err)
	}

	// Invalid filter index or ID returns validation error.
	if _, err := env.entities.JobFilterIndexCardinalities(ctx, []JobFilterIndex{{Kind: JobFilterIndexKind("unknown")}}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("invalid index err = %v, want ErrBadInput", err)
	}
	if _, err := env.entities.LoadJobsBatch(ctx, []string{""}); !errors.Is(err, ErrKey) {
		t.Fatalf("invalid id err = %v, want ErrKey", err)
	}

	// Seed 2 jobs in different states and verify pipelined ZCARD counts.
	j1 := testIndexedJob("job_01J00000000000000000000101", "t-batch", domain.JobQueued, 1, 3001, 0, "", "b-1", true)
	j1.PoolID = "pl_01J00000000000000000000001"
	j2 := testIndexedJob("job_01J00000000000000000000102", "t-batch", domain.JobRunning, 1, 3001, 0, "", "b-2", true)
	j2.PoolID = "pl_01J00000000000000000000001"
	if err := env.entities.CreateJobAdmission(ctx, mustMarshalJob(t, j1), "t-batch", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.CreateJobAdmission(ctx, mustMarshalJob(t, j2), "t-batch", "active", 10, 10, nil); err != nil {
		t.Fatal(err)
	}

	counts, err := env.entities.JobFilterIndexCardinalities(ctx, []JobFilterIndex{
		{Kind: JobFilterRepository, RepositoryID: 3001},
		{Kind: JobFilterPool, PoolID: j1.PoolID},
		{Kind: JobFilterState, State: domain.JobRunning},
		{Kind: JobFilterState, State: domain.JobFailed},
	})
	if err != nil {
		t.Fatalf("JobFilterIndexCardinalities: %v", err)
	}
	if !slices.Equal(counts, []int64{2, 2, 1, 0}) {
		t.Fatalf("counts = %v, want [2 2 1 0]", counts)
	}

	// LoadJobsBatch preserves positional order and marks absent IDs Found=false.
	missingID := "job_01J00000000000000000000999"
	loaded, err := env.entities.LoadJobsBatch(ctx, []string{j2.ID, missingID, j1.ID})
	if err != nil {
		t.Fatalf("LoadJobsBatch: %v", err)
	}
	if len(loaded) != 3 {
		t.Fatalf("LoadJobsBatch len = %d, want 3", len(loaded))
	}
	if !loaded[0].Found || loaded[0].ID != j2.ID || loaded[0].Revision != 1 {
		t.Fatalf("loaded[0] = %+v, want found j2 rev 1", loaded[0])
	}
	if loaded[1].Found || loaded[1].ID != missingID {
		t.Fatalf("loaded[1] = %+v, want not found", loaded[1])
	}
	if !loaded[2].Found || loaded[2].ID != j1.ID || loaded[2].Revision != 1 {
		t.Fatalf("loaded[2] = %+v, want found j1 rev 1", loaded[2])
	}

	// Verify chunking when caller passes more than maxJobBatchLoadChunk IDs.
	const totalIDs = maxJobBatchLoadChunk + 44
	manyIDs := make([]string, totalIDs)
	for i := range totalIDs {
		if i%2 == 0 {
			manyIDs[i] = j1.ID
		} else {
			manyIDs[i] = missingID
		}
	}
	chunked, err := env.entities.LoadJobsBatch(ctx, manyIDs)
	if err != nil {
		t.Fatalf("chunked LoadJobsBatch: %v", err)
	}
	if len(chunked) != totalIDs {
		t.Fatalf("chunked len = %d, want %d", len(chunked), totalIDs)
	}
	for i, item := range chunked {
		wantFound := i%2 == 0
		if item.Found != wantFound || item.ID != manyIDs[i] {
			t.Fatalf("chunked[%d] = %+v, want ID=%s Found=%v", i, item, manyIDs[i], wantFound)
		}
	}

	// Malformed revision in entity hash fails LoadJobsBatch.
	badKey, err := EntitySlotKey(domain.KindJob, j1.ID)
	if err != nil {
		t.Fatal(err)
	}
	cmd, err := env.entities.pin.Cmdable(ctx, badKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.HSet(ctx, badKey, "rev", "not-a-number").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.LoadJobsBatch(ctx, []string{j1.ID}); err == nil || !strings.Contains(err.Error(), "invalid revision") {
		t.Fatalf("LoadJobsBatch with malformed revision err = %v, want error containing %q", err, "invalid revision")
	}
}

func TestLoadJobsBatchRejectsPartialAndEmptyPayloadHashes(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	cases := []struct {
		name   string
		jobID  string
		fields []any
	}{
		{
			name:   "only rev field present",
			jobID:  "job_01J00000000000000000000201",
			fields: []any{"rev", "1"},
		},
		{
			name:   "only payload field present",
			jobID:  "job_01J00000000000000000000202",
			fields: []any{"payload", `{"id":"job_01J00000000000000000000202"}`},
		},
		{
			name:   "empty payload string with valid rev",
			jobID:  "job_01J00000000000000000000203",
			fields: []any{"payload", "", "rev", "1"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			entKey, err := EntitySlotKey(domain.KindJob, tc.jobID)
			if err != nil {
				t.Fatal(err)
			}
			cmd, err := env.entities.pin.Cmdable(ctx, entKey)
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.HSet(ctx, entKey, tc.fields...).Err(); err != nil {
				t.Fatal(err)
			}
			loaded, err := env.entities.LoadJobsBatch(ctx, []string{tc.jobID})
			if err == nil || !strings.Contains(err.Error(), "malformed entity record") {
				t.Fatalf("LoadJobsBatch(%s) = (%+v, %v), want error containing %q", tc.name, loaded, err, "malformed entity record")
			}
			if errors.Is(err, ErrNotFound) {
				t.Fatalf("LoadJobsBatch(%s) returned ErrNotFound, want malformed record error", tc.name)
			}
		})
	}

	// Direct length-mismatch guard in parseEntityDocFields.
	if _, _, err := parseEntityDocFields("ent:key", []any{"only-one"}); err == nil || !strings.Contains(err.Error(), "malformed entity record") {
		t.Fatalf("parseEntityDocFields(len=1) err = %v, want error containing %q", err, "malformed entity record")
	}
}
