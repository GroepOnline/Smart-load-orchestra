package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type jobIdxTestClock struct{ t time.Time }

func (c jobIdxTestClock) Now() time.Time { return c.t }

func testIndexedJob(id, tenantID string, state domain.JobState, rev int64, repoID int64, pullNum int, group, idemKey string, withImpact bool) domain.Job {
	now := time.Date(2026, 11, 27, 15, 0, 0, 0, time.UTC)
	job := domain.Job{
		Envelope: domain.Envelope{
			ID:            id,
			SchemaVersion: domain.SchemaV1,
			Revision:      rev,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		TenantID:       tenantID,
		SourceID:       "src_01J00000000000000000000001",
		PoolID:         "pl_01J00000000000000000000001",
		ProfileID:      "prf_01J00000000000000000000001",
		HandoffMode:    domain.HandoffJITEphemeral,
		Priority:       10,
		TrustTier:      "trusted",
		State:          state,
		IdempotencyKey: idemKey,
		EstimatedUnits: 1,
	}
	if withImpact {
		src := &domain.ImpactSourceEvent{
			EventType:                   "push",
			Ref:                         "refs/heads/main",
			WorkflowPath:                ".github/workflows/ci.yml",
			WorkflowJobID:               "test",
			WorkflowBlobSHA:             strings.Repeat("c", 40),
			TriggerEvents:               []string{"push"},
			ExecutionSemantics:          "EXACT_SOURCE_EVENT",
			SelectorState:               "STATIC",
			Selectors:                   []domain.ImpactWorkflowSelector{{Labels: []string{"amd64"}}},
			TargetUntrustedEphemeral:    true,
			Capabilities:                &domain.ImpactWorkflowCapabilities{WritePermissions: []string{}, PermissionResolution: "JOB_EXPLICIT", SecretReferences: []string{}},
			FindingCodes:                []string{},
			ClassificationMode:          domain.ImpactWorkflowClassificationMode,
			ClassificationSchemaVersion: domain.ImpactWorkflowClassificationSchemaVersion,
			ClassificationObservedAt:    now,
		}
		if pullNum > 0 {
			src.EventType = "pull_request"
			src.PullNumber = pullNum
			src.TriggerEvents = []string{"pull_request"}
			src.ExecutionSemantics = "CANDIDATE_MERGE_EVENT"
		}
		if group != "" {
			src.Concurrency = &domain.ImpactWorkflowConcurrency{
				Group:            group,
				CancelInProgress: false,
			}
		}
		job.Impact = &domain.JobImpact{
			WorkloadID:       "org/repo:test",
			WorkloadVersion:  "1",
			Repo:             "org/repo",
			RepositoryID:     repoID,
			HeadSHA:          strings.Repeat("a", 40),
			TreeSHA:          strings.Repeat("b", 40),
			Command:          "go test ./...",
			LockfileDigest:   "sha256:" + strings.Repeat("c", 64),
			Platform:         "linux/amd64",
			PolicyDigest:     "sha256:" + strings.Repeat("d", 64),
			ScanFreshnessSec: 300,
			ScannedAt:        now,
			DependencyClosure: []domain.ImpactDependency{
				{Name: "go", Digest: "sha256:" + strings.Repeat("e", 64)},
			},
			SourceEvent: src,
		}
	}
	return job
}

func mustMarshalJob(t *testing.T, job domain.Job) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestJobSecondaryIndexKeysSameSlotAndValidation(t *testing.T) {
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	concKey := JobConcurrencyQueuedIndexKey()
	backfillKey := JobSecondaryIndexBackfillCompleteKey()
	prKey, err := JobPullRequestIndexKey(1001, 7)
	if err != nil {
		t.Fatal(err)
	}
	prNoopKey := JobPullRequestNoopIndexKey()
	impactSHA := strings.Repeat("a", 64)
	dedupeImpactKey, err := JobDedupeImpactIndexKey("t-1", "sha256:"+impactSHA)
	if err != nil {
		t.Fatal(err)
	}
	dedupeImpactRawKey, err := JobDedupeImpactIndexKey("t-1", impactSHA)
	if err != nil {
		t.Fatal(err)
	}
	if dedupeImpactKey != dedupeImpactRawKey {
		t.Fatalf("sha256 prefix normalization mismatch: %q vs %q", dedupeImpactKey, dedupeImpactRawKey)
	}
	dedupeIdemKey, err := JobDedupeIdempotencyIndexKey("t-1", "idem-key-1")
	if err != nil {
		t.Fatal(err)
	}
	dedupeNoopKey := JobDedupeNoopIndexKey()

	if err := AssertSameSlot([]string{
		idxKey,
		concKey,
		backfillKey,
		prKey,
		prNoopKey,
		dedupeImpactKey,
		dedupeIdemKey,
		dedupeNoopKey,
	}); err != nil {
		t.Fatalf("secondary index keys must share {tenant:ctl-job} hash tag: %v", err)
	}

	member, err := JobConcurrencyQueuedMember(1001, "Deploy-Prod")
	if err != nil {
		t.Fatal(err)
	}
	if member != "1001:deploy-prod" {
		t.Fatalf("member=%q, want 1001:deploy-prod", member)
	}
	repoID, group, err := ParseJobConcurrencyQueuedMember(member)
	if err != nil || repoID != 1001 || group != "deploy-prod" {
		t.Fatalf("ParseJobConcurrencyQueuedMember=%d,%q,%v", repoID, group, err)
	}

	// Invalid key/member inputs must fail closed with ErrKey.
	if _, err := JobPullRequestIndexKey(0, 7); !errors.Is(err, ErrKey) {
		t.Fatalf("expected ErrKey for zero repoID, got %v", err)
	}
	if _, err := JobPullRequestIndexKey(1001, 0); !errors.Is(err, ErrKey) {
		t.Fatalf("expected ErrKey for zero pullNumber, got %v", err)
	}
	if _, err := JobDedupeImpactIndexKey("", impactSHA); !errors.Is(err, ErrKey) {
		t.Fatalf("expected ErrKey for empty tenant, got %v", err)
	}
	if _, err := JobDedupeImpactIndexKey("t-1", "not-a-sha"); !errors.Is(err, ErrKey) {
		t.Fatalf("expected ErrKey for invalid sha, got %v", err)
	}
	if _, err := JobDedupeIdempotencyIndexKey("", "k"); !errors.Is(err, ErrKey) {
		t.Fatalf("expected ErrKey for empty tenant on idempotency key, got %v", err)
	}
	if _, err := JobConcurrencyQueuedMember(0, "grp"); !errors.Is(err, ErrKey) {
		t.Fatalf("expected ErrKey for zero repoID member, got %v", err)
	}
	if _, _, err := ParseJobConcurrencyQueuedMember("bad-member"); !errors.Is(err, ErrKey) {
		t.Fatalf("expected ErrKey for malformed member, got %v", err)
	}
}

func TestJobSecondaryIndexLifecycleZeroStaleMembers(t *testing.T) {
	f := newFakeServer(t)
	client := redis.NewClient(&redis.Options{Addr: f.addr})
	t.Cleanup(func() { _ = client.Close() })
	store, err := NewEntityStore(NewStandalonePin(client), jobIdxTestClock{t: time.Date(2026, 11, 27, 15, 0, 0, 0, time.UTC)}, Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// 1. Create queued PR + impact + concurrency job.
	j1 := testIndexedJob("job_01J00000000000000000000001", "t-1", domain.JobQueued, 1, 1001, 7, "ci-main", "k1", true)
	if err := store.CreateJobAdmission(ctx, mustMarshalJob(t, j1), j1.TenantID, "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	impactSHA := j1.ImpactIdentitySHA256()

	groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10)
	if err != nil || len(groups) != 1 || groups[0].RepositoryID != 1001 || groups[0].Group != "ci-main" {
		t.Fatalf("conc groups=%+v, err=%v", groups, err)
	}
	prIDs, _, err := store.ListPullRequestJobIDs(ctx, 1001, 7, "", 10)
	if err != nil || len(prIDs) != 1 || prIDs[0] != j1.ID {
		t.Fatalf("pr ids=%+v, err=%v", prIDs, err)
	}
	dedupeIDs, _, err := store.ListJobDedupeIDs(ctx, "t-1", impactSHA, "", true, "", 10)
	if err != nil || len(dedupeIDs) != 1 || dedupeIDs[0] != j1.ID {
		t.Fatalf("dedupe ids=%+v, err=%v", dedupeIDs, err)
	}

	// 2. Transition queued -> running via SaveJobAdmission:
	// removed from dedupe and conc_queued (no pending jobs), retained in PR index.
	j1.State = domain.JobRunning
	j1.Revision = 2
	if _, err := store.SaveJobAdmission(ctx, mustMarshalJob(t, j1), 1, j1.TenantID, "queued", "active"); err != nil {
		t.Fatal(err)
	}
	if groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 0 {
		t.Fatalf("conc groups after running=%+v, err=%v, want empty", groups, err)
	}
	if dedupeIDs, _, err := store.ListJobDedupeIDs(ctx, "t-1", impactSHA, "", true, "", 10); err != nil || len(dedupeIDs) != 0 {
		t.Fatalf("dedupe ids after running=%+v, err=%v, want empty", dedupeIDs, err)
	}
	if prIDs, _, err := store.ListPullRequestJobIDs(ctx, 1001, 7, "", 10); err != nil || len(prIDs) != 1 || prIDs[0] != j1.ID {
		t.Fatalf("pr ids while running=%+v, err=%v, want [%s]", prIDs, err, j1.ID)
	}

	// 3. Admit a second job in the same concurrency group (becomes pending -> group re-added to conc_queued).
	j2 := testIndexedJob("job_01J00000000000000000000002", "t-1", domain.JobQueued, 1, 1001, 7, "ci-main", "k2", true)
	if err := store.CreateJobAdmission(ctx, mustMarshalJob(t, j2), j2.TenantID, "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	if groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 1 {
		t.Fatalf("conc groups with pending j2=%+v, err=%v, want 1", groups, err)
	}

	// 4. Transition j1 -> succeeded via SaveJobAdmissionWithJournal:
	// j1 removed from PR index; j2 is promoted to holder and stays queued, so conc_queued keeps the group.
	j1.State = domain.JobSucceeded
	j1.Revision = 3
	if _, err := store.SaveJobAdmissionWithJournal(ctx, mustMarshalJob(t, j1), 2, j1.TenantID, "active", "none", "mut-1", json.RawMessage(`{"ok":true}`), time.Minute, ""); err != nil {
		t.Fatal(err)
	}
	if prIDs, _, err := store.ListPullRequestJobIDs(ctx, 1001, 7, "", 10); err != nil || len(prIDs) != 1 || prIDs[0] != j2.ID {
		t.Fatalf("pr ids after j1 succeeded=%+v, err=%v, want [%s]", prIDs, err, j2.ID)
	}
	if groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 1 {
		t.Fatalf("conc groups after j1 succeeded with promoted j2=%+v, err=%v, want 1", groups, err)
	}

	// 5. Supersede j2 with j3 via CreateJobAdmission -> j2 removed from PR and dedupe indexes.
	j2Cancelled := j2
	j2Cancelled.State = domain.JobCancelled
	j2Cancelled.Revision = 2
	j3 := testIndexedJob("job_01J00000000000000000000003", "t-1", domain.JobQueued, 1, 1001, 7, "ci-main", "k3", true)
	j3.Impact.SourceEvent.Concurrency.CancelInProgress = true
	sup := []JobSupersedeMutation{{
		ID:       j2.ID,
		IfMatch:  1,
		TenantID: j2.TenantID,
		Payload:  string(mustMarshalJob(t, j2Cancelled)),
	}}
	if err := store.CreateJobAdmission(ctx, mustMarshalJob(t, j3), j3.TenantID, "queued", 10, 10, sup); err != nil {
		t.Fatal(err)
	}
	if prIDs, _, err := store.ListPullRequestJobIDs(ctx, 1001, 7, "", 10); err != nil || len(prIDs) != 1 || prIDs[0] != j3.ID {
		t.Fatalf("pr ids after supersede=%+v, err=%v, want [%s]", prIDs, err, j3.ID)
	}
	j3ImpactSHA := j3.ImpactIdentitySHA256()
	if dedupeIDs, _, err := store.ListJobDedupeIDs(ctx, "t-1", impactSHA, "", true, "", 10); err != nil || len(dedupeIDs) != 0 {
		t.Fatalf("old impact dedupe ids after supersede=%+v, err=%v, want empty", dedupeIDs, err)
	}
	if dedupeIDs, _, err := store.ListJobDedupeIDs(ctx, "t-1", j3ImpactSHA, "", true, "", 10); err != nil || len(dedupeIDs) != 1 || dedupeIDs[0] != j3.ID {
		t.Fatalf("new impact dedupe ids after supersede=%+v, err=%v, want [%s]", dedupeIDs, err, j3.ID)
	}

	// 6. Remove j3 via RemoveJobAdmission -> all 3 secondary indexes must be completely empty.
	if err := store.RemoveJobAdmission(ctx, j3.ID, 1, j3.TenantID, "queued"); err != nil {
		t.Fatal(err)
	}
	if groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 0 {
		t.Fatalf("conc groups after remove=%+v, err=%v, want empty", groups, err)
	}
	if prIDs, _, err := store.ListPullRequestJobIDs(ctx, 1001, 7, "", 10); err != nil || len(prIDs) != 0 {
		t.Fatalf("pr ids after remove=%+v, err=%v, want empty", prIDs, err)
	}
	if dedupeIDs, _, err := store.ListJobDedupeIDs(ctx, "t-1", j3ImpactSHA, "", true, "", 10); err != nil || len(dedupeIDs) != 0 {
		t.Fatalf("dedupe ids after remove=%+v, err=%v, want empty", dedupeIDs, err)
	}

	// 7. Create j4 and remove via RemoveJobAdmissionWithJournal -> zero stale members.
	j4 := testIndexedJob("job_01J00000000000000000000004", "t-1", domain.JobQueued, 1, 1001, 8, "ci-other", "k4", true)
	if err := store.CreateJobAdmission(ctx, mustMarshalJob(t, j4), j4.TenantID, "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := store.RemoveJobAdmissionWithJournal(ctx, j4.ID, 1, j4.TenantID, "queued", "mut-rm-4", json.RawMessage(`{"rm":true}`), time.Minute, ""); err != nil {
		t.Fatal(err)
	}
	if groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 0 {
		t.Fatalf("conc groups after removeWithJournal=%+v, err=%v, want empty", groups, err)
	}
	if prIDs, _, err := store.ListPullRequestJobIDs(ctx, 1001, 8, "", 10); err != nil || len(prIDs) != 0 {
		t.Fatalf("pr ids after removeWithJournal=%+v, err=%v, want empty", prIDs, err)
	}
}

func TestLoadTenantJobCountsSingleRPC(t *testing.T) {
	f := newFakeServer(t)
	var cmds atomic.Int64
	f.mu.Lock()
	f.onCommand = func(_ []string) { cmds.Add(1) }
	f.mu.Unlock()
	client := redis.NewClient(&redis.Options{Addr: f.addr})
	t.Cleanup(func() { _ = client.Close() })
	store, err := NewEntityStore(NewStandalonePin(client), jobIdxTestClock{t: time.Date(2026, 11, 27, 15, 0, 0, 0, time.UTC)}, Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	j1 := testIndexedJob("job_01J00000000000000000000011", "t-count", domain.JobQueued, 1, 0, 0, "", "k11", false)
	j2 := testIndexedJob("job_01J00000000000000000000012", "t-count", domain.JobQueued, 1, 0, 0, "", "k12", false)
	if err := store.CreateJobAdmission(ctx, mustMarshalJob(t, j1), "t-count", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateJobAdmission(ctx, mustMarshalJob(t, j2), "t-count", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	j2.State = domain.JobRunning
	j2.Revision = 2
	if _, err := store.SaveJobAdmission(ctx, mustMarshalJob(t, j2), 1, "t-count", "queued", "active"); err != nil {
		t.Fatal(err)
	}

	before := cmds.Load()
	queued, active, err := store.LoadTenantJobCounts(ctx, "t-count")
	after := cmds.Load()
	if err != nil {
		t.Fatal(err)
	}
	if queued != 1 || active != 1 {
		t.Fatalf("counts=(%d,%d), want (1,1)", queued, active)
	}
	if after-before != 1 {
		t.Fatalf("LoadTenantJobCounts issued %d RPCs, want exactly 1 HMGET", after-before)
	}

	if _, _, err := store.LoadTenantJobCounts(ctx, ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty tenant err=%v, want ErrBadInput", err)
	}
}

func TestBackfillJobSecondaryIndexesIdempotentMigration(t *testing.T) {
	f := newFakeServer(t)
	client := redis.NewClient(&redis.Options{Addr: f.addr})
	t.Cleanup(func() { _ = client.Close() })
	store, err := NewEntityStore(NewStandalonePin(client), jobIdxTestClock{t: time.Date(2026, 11, 27, 15, 0, 0, 0, time.UTC)}, Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Seed pre-existing jobs via raw Create (bypassing secondary indexes).
	queuedPRImpact := testIndexedJob("job_01J00000000000000000000021", "t-mig", domain.JobQueued, 1, 2001, 42, "deploy", "idem-21", true)
	runningPR := testIndexedJob("job_01J00000000000000000000022", "t-mig", domain.JobRunning, 2, 2001, 42, "other-grp", "idem-22", true)
	queuedNonImpact := testIndexedJob("job_01J00000000000000000000023", "t-mig", domain.JobQueued, 1, 0, 0, "", "idem-non-impact", false)
	terminalSucceeded := testIndexedJob("job_01J00000000000000000000024", "t-mig", domain.JobSucceeded, 3, 2001, 42, "done-grp", "idem-24", true)
	terminalCancelled := testIndexedJob("job_01J00000000000000000000025", "t-mig", domain.JobCancelled, 2, 2001, 43, "cancel-grp", "idem-25", true)

	for _, job := range []domain.Job{queuedPRImpact, runningPR, queuedNonImpact, terminalSucceeded, terminalCancelled} {
		if err := store.Create(ctx, domain.KindJob, mustMarshalJob(t, job)); err != nil {
			t.Fatal(err)
		}
	}

	// Verify secondary indexes start empty.
	if groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 0 {
		t.Fatalf("expected empty conc_queued before backfill, got %+v, err=%v", groups, err)
	}

	report, err := store.BackfillJobSecondaryIndexes(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	if report.AlreadyCompleted {
		t.Fatalf("first backfill reported AlreadyCompleted=true")
	}
	if report.ScannedJobs != 5 || report.IndexedConcurrencyGroups != 1 || report.IndexedPullRequestJobs != 2 || report.IndexedDedupeJobs != 2 {
		t.Fatalf("unexpected backfill report: %+v", report)
	}

	groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10)
	if err != nil || len(groups) != 1 || groups[0].RepositoryID != 2001 || groups[0].Group != "deploy" {
		t.Fatalf("conc groups after backfill=%+v, err=%v", groups, err)
	}
	prIDs, _, err := store.ListPullRequestJobIDs(ctx, 2001, 42, "", 10)
	if err != nil || len(prIDs) != 2 {
		t.Fatalf("pr 42 ids after backfill=%+v, err=%v, want 2 active jobs", prIDs, err)
	}
	pr43IDs, _, err := store.ListPullRequestJobIDs(ctx, 2001, 43, "", 10)
	if err != nil || len(pr43IDs) != 0 {
		t.Fatalf("pr 43 ids after backfill=%+v, err=%v, want 0 (cancelled job excluded)", pr43IDs, err)
	}
	impactDedupeIDs, _, err := store.ListJobDedupeIDs(ctx, "t-mig", queuedPRImpact.ImpactIdentitySHA256(), "", true, "", 10)
	if err != nil || len(impactDedupeIDs) != 1 || impactDedupeIDs[0] != queuedPRImpact.ID {
		t.Fatalf("impact dedupe ids=%+v, err=%v", impactDedupeIDs, err)
	}
	nonImpactDedupeIDs, _, err := store.ListJobDedupeIDs(ctx, "t-mig", "", "idem-non-impact", false, "", 10)
	if err != nil || len(nonImpactDedupeIDs) != 1 || nonImpactDedupeIDs[0] != queuedNonImpact.ID {
		t.Fatalf("non-impact dedupe ids=%+v, err=%v", nonImpactDedupeIDs, err)
	}

	// Second call must be an idempotent no-op.
	second, err := store.BackfillJobSecondaryIndexes(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	if !second.AlreadyCompleted || second.ScannedJobs != 0 {
		t.Fatalf("second backfill=%+v, want AlreadyCompleted=true and ScannedJobs=0", second)
	}
	if _, err := store.BackfillJobSecondaryIndexes(ctx, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("scanLimit=0 err=%v, want ErrBadInput", err)
	}
}

func TestJobSecondaryIndexPaginationPruningAndValidation(t *testing.T) {
	f := newFakeServer(t)
	client := redis.NewClient(&redis.Options{Addr: f.addr})
	t.Cleanup(func() { _ = client.Close() })
	store, err := NewEntityStore(NewStandalonePin(client), jobIdxTestClock{t: time.Date(2026, 11, 27, 15, 0, 0, 0, time.UTC)}, Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Seed two jobs across two concurrency groups, same PR, and same dedupe key.
	j1 := testIndexedJob("job_01J00000000000000000000031", "t-pg", domain.JobQueued, 1, 3001, 5, "grp-a", "k-same", false)
	j2 := testIndexedJob("job_01J00000000000000000000032", "t-pg", domain.JobQueued, 1, 3001, 5, "grp-b", "k-same", false)
	if err := store.CreateJobAdmission(ctx, mustMarshalJob(t, j1), "t-pg", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateJobAdmission(ctx, mustMarshalJob(t, j2), "t-pg", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}

	// Paginate concurrency groups, PR index, and dedupe index with limit=1.
	j3 := testIndexedJob("job_01J00000000000000000000033", "t-pg", domain.JobQueued, 1, 3001, 5, "grp-a", "k-imp-1", true)
	j4 := testIndexedJob("job_01J00000000000000000000034", "t-pg", domain.JobQueued, 1, 3001, 5, "grp-b", "k-imp-2", true)
	if err := store.CreateJobAdmission(ctx, mustMarshalJob(t, j3), "t-pg", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateJobAdmission(ctx, mustMarshalJob(t, j4), "t-pg", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	gPage1, gNext1, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 1)
	if err != nil || len(gPage1) != 1 || gNext1 == "" {
		t.Fatalf("conc page1=%v next=%q err=%v", gPage1, gNext1, err)
	}
	gPage2, gNext2, err := store.ScanQueuedJobConcurrencyGroups(ctx, gNext1, 1)
	if err != nil || len(gPage2) != 1 || gNext2 != "" {
		t.Fatalf("conc page2=%v next=%q err=%v", gPage2, gNext2, err)
	}
	prPage1, prNext1, err := store.ListPullRequestJobIDs(ctx, 3001, 5, "", 1)
	if err != nil || len(prPage1) != 1 || prNext1 == "" {
		t.Fatalf("pr page1=%v next=%q err=%v", prPage1, prNext1, err)
	}
	prPage2, prNext2, err := store.ListPullRequestJobIDs(ctx, 3001, 5, prNext1, 1)
	if err != nil || len(prPage2) != 1 || prNext2 != "" {
		t.Fatalf("pr page2=%v next=%q err=%v", prPage2, prNext2, err)
	}

	page1, next1, err := store.ListJobDedupeIDs(ctx, "t-pg", "", "k-same", false, "", 1)
	if err != nil || len(page1) != 1 || next1 == "" {
		t.Fatalf("dedupe page1=%v next=%q err=%v", page1, next1, err)
	}
	page2, next2, err := store.ListJobDedupeIDs(ctx, "t-pg", "", "k-same", false, next1, 1)
	if err != nil || len(page2) != 1 || next2 != "" {
		t.Fatalf("dedupe page2=%v next=%q err=%v", page2, next2, err)
	}

	// Invalid pagination inputs.
	if _, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("limit=0 conc scan err=%v, want ErrBadInput", err)
	}
	if _, _, err := store.ListPullRequestJobIDs(ctx, 3001, 5, "", 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("limit=0 PR list err=%v, want ErrBadInput", err)
	}
	if _, _, err := store.ListPullRequestJobIDs(ctx, 0, 5, "", 10); !errors.Is(err, ErrKey) {
		t.Fatalf("bad repoID PR list err=%v, want ErrKey", err)
	}
	if _, _, err := store.ListJobDedupeIDs(ctx, "", "", "k", false, "", 10); !errors.Is(err, ErrKey) {
		t.Fatalf("empty tenant dedupe list err=%v, want ErrKey", err)
	}
	if _, _, err := store.ListJobDedupeIDs(ctx, "t-pg", "bad-sha", "", true, "", 10); !errors.Is(err, ErrKey) {
		t.Fatalf("bad impact sha dedupe list err=%v, want ErrKey", err)
	}
	if _, _, err := store.ListJobDedupeIDs(ctx, "t-pg", "", "k-same", false, "", 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("limit=0 dedupe list err=%v, want ErrBadInput", err)
	}

	// Prune helpers (including empty slice no-op and validation errors).
	if err := store.PrunePullRequestJobIDs(ctx, 3001, 5); err != nil {
		t.Fatalf("empty prune PR err=%v", err)
	}
	if err := store.PrunePullRequestJobIDs(ctx, 3001, 5, j3.ID); err != nil {
		t.Fatalf("prune PR err=%v", err)
	}
	if err := store.PrunePullRequestJobIDs(ctx, 0, 5, "job_1"); !errors.Is(err, ErrKey) {
		t.Fatalf("bad repoID prune PR err=%v, want ErrKey", err)
	}
	if err := store.PruneJobDedupeIDs(ctx, "t-pg", "", "k-same", false); err != nil {
		t.Fatalf("empty prune dedupe err=%v", err)
	}
	if err := store.PruneJobDedupeIDs(ctx, "", "", "k-same", false, j1.ID); !errors.Is(err, ErrKey) {
		t.Fatalf("bad tenant prune dedupe err=%v, want ErrKey", err)
	}
	if err := store.PruneJobDedupeIDs(ctx, "t-pg", j3.ImpactIdentitySHA256(), "", true, j3.ID); err != nil {
		t.Fatalf("prune impact dedupe err=%v", err)
	}
	if err := store.PruneJobDedupeIDs(ctx, "t-pg", "", "k-same", false, j1.ID, j2.ID); err != nil {
		t.Fatalf("prune dedupe err=%v", err)
	}
	if ids, _, err := store.ListJobDedupeIDs(ctx, "t-pg", "", "k-same", false, "", 10); err != nil || len(ids) != 0 {
		t.Fatalf("dedupe after prune=%v err=%v, want empty", ids, err)
	}
	if err := store.PruneQueuedJobConcurrencyGroup(ctx, 0, "grp"); !errors.Is(err, ErrKey) {
		t.Fatalf("bad repoID prune conc err=%v, want ErrKey", err)
	}
	if err := store.PruneQueuedJobConcurrencyGroup(ctx, 3001, "grp-a"); err != nil {
		t.Fatalf("prune conc err=%v", err)
	}

	// parseAdmissionCounter edge cases.
	if v, err := parseAdmissionCounter(nil); err != nil || v != 0 {
		t.Fatalf("nil counter=(%d,%v)", v, err)
	}
	if v, err := parseAdmissionCounter("42"); err != nil || v != 42 {
		t.Fatalf("string counter=(%d,%v)", v, err)
	}
	if v, err := parseAdmissionCounter("-1"); err != nil || v != 0 {
		t.Fatalf("negative counter=(%d,%v), want (0,nil)", v, err)
	}
	if _, err := parseAdmissionCounter("not-a-num"); err == nil {
		t.Fatalf("non-numeric counter should fail")
	}
	if _, err := parseAdmissionCounter(struct{}{}); err == nil {
		t.Fatalf("unsupported counter type should fail")
	}

	// Malformed payload error path in jobSecondaryIndexKeysFromPayload.
	if _, err := jobSecondaryIndexKeysFromPayload(json.RawMessage(`{invalid`)); err == nil {
		t.Fatalf("expected error for invalid JSON payload")
	}

	// ScanQueuedJobConcurrencyGroups skips malformed members gracefully.
	if err := client.ZAdd(ctx, JobConcurrencyQueuedIndexKey(), redis.Z{Score: 0, Member: "malformed-entry"}).Err(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil {
		t.Fatalf("ScanQueuedJobConcurrencyGroups with malformed member err=%v", err)
	}

	// Backfill with empty store completes cleanly.
	fEmpty := newFakeServer(t)
	cEmpty := redis.NewClient(&redis.Options{Addr: fEmpty.addr})
	t.Cleanup(func() { _ = cEmpty.Close() })
	sEmpty, err := NewEntityStore(NewStandalonePin(cEmpty), jobIdxTestClock{t: time.Date(2026, 11, 27, 15, 0, 0, 0, time.UTC)}, Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	rep, err := sEmpty.BackfillJobSecondaryIndexes(ctx, 10)
	if err != nil || rep.AlreadyCompleted || rep.ScannedJobs != 0 {
		t.Fatalf("empty backfill=%+v, err=%v", rep, err)
	}
}

func TestPruneQueuedJobConcurrencyGroupAtomicAndReleaseStaleHolder(t *testing.T) {
	f := newFakeServer(t)
	client := redis.NewClient(&redis.Options{Addr: f.addr})
	t.Cleanup(func() { _ = client.Close() })
	store, err := NewEntityStore(NewStandalonePin(client), jobIdxTestClock{t: time.Date(2026, 11, 27, 15, 0, 0, 0, time.UTC)}, Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// 1. Concurrent queued admission protects the group from PruneQueuedJobConcurrencyGroup.
	j1 := testIndexedJob("job_01J00000000000000000001001", "t-1", domain.JobQueued, 1, 4001, 1, "ci-race", "k-race-1", true)
	if err := store.CreateJobAdmission(ctx, mustMarshalJob(t, j1), j1.TenantID, "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := store.PruneQueuedJobConcurrencyGroup(ctx, 4001, "ci-race"); err != nil {
		t.Fatalf("PruneQueuedJobConcurrencyGroup err=%v", err)
	}
	if groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 1 || groups[0].Group != "ci-race" {
		t.Fatalf("atomic prune dropped group with queued holder: groups=%+v err=%v", groups, err)
	}

	// 2. Active holder with empty queue is pruned only when activeHolderID matches.
	j1.State = domain.JobRunning
	j1.Revision = 2
	if _, err := store.SaveJobAdmission(ctx, mustMarshalJob(t, j1), 1, j1.TenantID, "queued", "active"); err != nil {
		t.Fatal(err)
	}
	member, err := JobConcurrencyQueuedMember(4001, "ci-race")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.ZAdd(ctx, JobConcurrencyQueuedIndexKey(), redis.Z{Score: 0, Member: member}).Err(); err != nil {
		t.Fatal(err)
	}
	if err := store.PruneIdleJobConcurrencyGroup(ctx, 4001, "ci-race", "job_wrong"); err != nil {
		t.Fatal(err)
	}
	if groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 1 {
		t.Fatalf("mismatched activeHolderID pruned group: groups=%+v err=%v", groups, err)
	}
	if err := store.PruneIdleJobConcurrencyGroup(ctx, 4001, "ci-race", j1.ID); err != nil {
		t.Fatal(err)
	}
	if groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 0 {
		t.Fatalf("matching activeHolderID failed to prune idle group: groups=%+v err=%v", groups, err)
	}

	// 3. Active holder with a pending job is NOT pruned even when activeHolderID matches.
	j2 := testIndexedJob("job_01J00000000000000000001002", "t-1", domain.JobQueued, 1, 4001, 1, "ci-race", "k-race-2", true)
	if err := store.CreateJobAdmission(ctx, mustMarshalJob(t, j2), j2.TenantID, "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := store.PruneIdleJobConcurrencyGroup(ctx, 4001, "ci-race", j1.ID); err != nil {
		t.Fatal(err)
	}
	if groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 1 {
		t.Fatalf("prune dropped group with pending job: groups=%+v err=%v", groups, err)
	}

	// 4. ReleaseStaleJobConcurrencyHolder: bad input, mismatch no-op, promote, and empty prune.
	if _, err := store.ReleaseStaleJobConcurrencyHolder(ctx, 4001, "ci-race", ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty expectedHolderID err=%v, want ErrBadInput", err)
	}
	if _, err := store.ReleaseStaleJobConcurrencyHolder(ctx, 0, "ci-race", j1.ID); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad repoID release err=%v, want ErrBadInput", err)
	}
	if _, err := store.ReleaseStaleJobConcurrencyHolder(ctx, 4001, "", j1.ID); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty group release err=%v, want ErrBadInput", err)
	}
	if err := store.PruneIdleJobConcurrencyGroup(ctx, 0, "ci-race", j1.ID); !errors.Is(err, ErrKey) {
		t.Fatalf("bad repoID prune idle err=%v, want ErrKey", err)
	}
	if promoted, err := store.ReleaseStaleJobConcurrencyHolder(ctx, 4001, "ci-race", "job_wrong"); err != nil || promoted != "" {
		t.Fatalf("mismatched release=(%q, %v), want empty", promoted, err)
	}
	j3ID := "job_01J00000000000000000001003"
	concKey, err := jobConcurrencyKeyForIdentity(4001, "ci-race")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, concKey, "pending", `[{"id":"`+j2.ID+`","since_ms":1000},{"id":"`+j3ID+`","since_ms":2000}]`).Err(); err != nil {
		t.Fatal(err)
	}
	// Releasing j1 promotes j2 while j3 remains pending -> group stays in conc_queued.
	promoted, err := store.ReleaseStaleJobConcurrencyHolder(ctx, 4001, "ci-race", j1.ID)
	if err != nil || promoted != j2.ID {
		t.Fatalf("release j1=(%q, %v), want %q", promoted, err, j2.ID)
	}
	if groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 1 {
		t.Fatalf("conc_queued with remaining pending j3=%+v err=%v, want 1", groups, err)
	}
	// Releasing j2 promotes j3, which remains discoverable until dispatch.
	promoted, err = store.ReleaseStaleJobConcurrencyHolder(ctx, 4001, "ci-race", j2.ID)
	if err != nil || promoted != j3ID {
		t.Fatalf("release j2=(%q, %v), want %q", promoted, err, j3ID)
	}
	if groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 1 {
		t.Fatalf("conc_queued after promoting last pending=%+v err=%v, want 1", groups, err)
	}
	// Releasing j3 with no pending clears holder and prunes.
	promoted, err = store.ReleaseStaleJobConcurrencyHolder(ctx, 4001, "ci-race", j3ID)
	if err != nil || promoted != "" {
		t.Fatalf("release j3=(%q, %v), want empty", promoted, err)
	}
	if state, err := store.LoadJobConcurrencyState(ctx, 4001, "ci-race"); err != nil || state.Holder != "" || len(state.Pending) != 0 {
		t.Fatalf("state after final release=%+v err=%v, want empty", state, err)
	}
	// Corrupted concurrency hash returns ErrConcurrencyConflict on prune and release.
	if err := client.HSet(ctx, concKey, "pending", "not-json").Err(); err != nil {
		t.Fatal(err)
	}
	if err := store.PruneQueuedJobConcurrencyGroup(ctx, 4001, "ci-race"); !errors.Is(err, ErrConcurrencyConflict) {
		t.Fatalf("corrupt prune err=%v, want ErrConcurrencyConflict", err)
	}
	if _, err := store.ReleaseStaleJobConcurrencyHolder(ctx, 4001, "ci-race", j1.ID); !errors.Is(err, ErrConcurrencyConflict) {
		t.Fatalf("corrupt release err=%v, want ErrConcurrencyConflict", err)
	}
}

func TestPromoteAndRemoveConcurrencyQueuedIndexSemantics(t *testing.T) {
	f := newFakeServer(t)
	client := redis.NewClient(&redis.Options{Addr: f.addr})
	t.Cleanup(func() { _ = client.Close() })
	store, err := NewEntityStore(NewStandalonePin(client), jobIdxTestClock{t: time.Date(2026, 11, 27, 15, 0, 0, 0, time.UTC)}, Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// 1. Removing pending jobs behind an active holder clears idx:conc_queued.
	active := testIndexedJob("job_01J00000000000000000002001", "t-1", domain.JobQueued, 1, 5001, 2, "ci-rem", "k-rem-1", true)
	if err := store.CreateJobAdmission(ctx, mustMarshalJob(t, active), active.TenantID, "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	active.State = domain.JobRunning
	active.Revision = 2
	if _, err := store.SaveJobAdmission(ctx, mustMarshalJob(t, active), 1, active.TenantID, "queued", "active"); err != nil {
		t.Fatal(err)
	}
	pendingA := testIndexedJob("job_01J00000000000000000002002", "t-1", domain.JobQueued, 1, 5001, 2, "ci-rem", "k-rem-2", true)
	if err := store.CreateJobAdmission(ctx, mustMarshalJob(t, pendingA), pendingA.TenantID, "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := store.RemoveJobAdmissionWithJournal(ctx, pendingA.ID, 1, pendingA.TenantID, "queued", "mut-rm-pending", json.RawMessage(`{"rm":true}`), time.Minute, ""); err != nil {
		t.Fatal(err)
	}
	if groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 0 {
		t.Fatalf("conc_queued after RemoveJobAdmissionWithJournal of last pending behind active holder=%+v err=%v, want empty", groups, err)
	}

	pendingB := testIndexedJob("job_01J00000000000000000002003", "t-1", domain.JobQueued, 1, 5001, 2, "ci-rem", "k-rem-3", true)
	if err := store.CreateJobAdmission(ctx, mustMarshalJob(t, pendingB), pendingB.TenantID, "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := store.RemoveJobAdmission(ctx, pendingB.ID, 1, pendingB.TenantID, "queued"); err != nil {
		t.Fatal(err)
	}
	if groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 0 {
		t.Fatalf("conc_queued after RemoveJobAdmission of last pending behind active holder=%+v err=%v, want empty", groups, err)
	}

	// 2. Any promoted job remains discoverable until it is dispatched.
	concKey, err := jobConcurrencyKeyForIdentity(5002, "ci-prom")
	if err != nil {
		t.Fatal(err)
	}
	member, err := JobConcurrencyQueuedMember(5002, "ci-prom")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, concKey, "pending", `[{"id":"job_p1","since_ms":1000},{"id":"job_p2","since_ms":2000}]`).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.ZAdd(ctx, JobConcurrencyQueuedIndexKey(), redis.Z{Score: 0, Member: member}).Err(); err != nil {
		t.Fatal(err)
	}
	promoted, err := store.PromoteJobConcurrency(ctx, 5002, "ci-prom")
	if err != nil || promoted != "job_p1" {
		t.Fatalf("first promote=(%q, %v), want job_p1", promoted, err)
	}
	if groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 1 {
		t.Fatalf("conc_queued with job_p2 still pending=%+v err=%v, want 1", groups, err)
	}
	if err := client.HDel(ctx, concKey, "holder").Err(); err != nil {
		t.Fatal(err)
	}
	promoted, err = store.PromoteJobConcurrency(ctx, 5002, "ci-prom")
	if err != nil || promoted != "job_p2" {
		t.Fatalf("second promote=(%q, %v), want job_p2", promoted, err)
	}
	if groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 1 {
		t.Fatalf("conc_queued after promoting last pending=%+v err=%v, want 1", groups, err)
	}
}

func TestScanQueuedJobConcurrencyGroupsNeverReturnsEmptyPageWithCursor(t *testing.T) {
	f := newFakeServer(t)
	client := redis.NewClient(&redis.Options{Addr: f.addr})
	t.Cleanup(func() { _ = client.Close() })
	store, err := NewEntityStore(NewStandalonePin(client), jobIdxTestClock{t: time.Date(2026, 11, 27, 15, 0, 0, 0, time.UTC)}, Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Lexicographically, "0-bad-1" and "0-bad-2" precede "1001:ci-a" and "1001:ci-b".
	idxKey := JobConcurrencyQueuedIndexKey()
	for _, m := range []string{"0-bad-1", "0-bad-2", "1001:ci-a", "1001:ci-b"} {
		if err := client.ZAdd(ctx, idxKey, redis.Z{Score: 0, Member: m}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	page1, next1, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 1)
	if err != nil || len(page1) != 1 || page1[0].Group != "ci-a" || next1 == "" {
		t.Fatalf("page1=%+v next1=%q err=%v, want [ci-a] with non-empty cursor", page1, next1, err)
	}
	page2, next2, err := store.ScanQueuedJobConcurrencyGroups(ctx, next1, 1)
	if err != nil || len(page2) != 1 || page2[0].Group != "ci-b" || next2 != "" {
		t.Fatalf("page2=%+v next2=%q err=%v, want [ci-b] with empty cursor", page2, next2, err)
	}

	// All-malformed index must return empty page with empty cursor.
	for _, m := range []string{"bad-only-1", "bad-only-2"} {
		if err := client.ZAdd(ctx, idxKey, redis.Z{Score: 0, Member: m}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	// Remove valid entries so only malformed entries remain.
	if err := client.ZRem(ctx, idxKey, "1001:ci-a", "1001:ci-b").Err(); err != nil {
		t.Fatal(err)
	}
	emptyPage, emptyNext, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 1)
	if err != nil || len(emptyPage) != 0 || emptyNext != "" {
		t.Fatalf("all-malformed scan=%+v next=%q err=%v, want empty with empty cursor", emptyPage, emptyNext, err)
	}
}

func TestScanQueuedJobConcurrencyGroupsPropagatesPruneError(t *testing.T) {
	f := newFakeServer(t)
	client := redis.NewClient(&redis.Options{Addr: f.addr})
	t.Cleanup(func() { _ = client.Close() })
	store, err := NewEntityStore(NewStandalonePin(client), jobIdxTestClock{t: time.Date(2026, 11, 27, 15, 0, 0, 0, time.UTC)}, Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	idxKey := JobConcurrencyQueuedIndexKey()
	if err := client.ZAdd(ctx, idxKey, redis.Z{Score: 0, Member: "0-bad-entry"}, redis.Z{Score: 0, Member: "1001:ci-good"}).Err(); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.commandError = func(args []string) *replyError {
		if len(args) > 0 && strings.EqualFold(args[0], "ZREM") {
			return errReply("ERR injected prune failure")
		}
		return nil
	}
	f.mu.Unlock()

	_, _, err = store.ScanQueuedJobConcurrencyGroups(ctx, "", 10)
	if err == nil || !strings.Contains(err.Error(), "injected prune failure") {
		t.Fatalf("ScanQueuedJobConcurrencyGroups err=%v, want injected prune failure", err)
	}
}

func TestReleaseStaleJobConcurrencyHolderWhenHolderAbsent(t *testing.T) {
	f := newFakeServer(t)
	client := redis.NewClient(&redis.Options{Addr: f.addr})
	t.Cleanup(func() { _ = client.Close() })
	store, err := NewEntityStore(NewStandalonePin(client), jobIdxTestClock{t: time.Date(2026, 11, 27, 15, 0, 0, 0, time.UTC)}, Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	concKey, err := jobConcurrencyKeyForIdentity(6001, "ci-absent")
	if err != nil {
		t.Fatal(err)
	}
	member, err := JobConcurrencyQueuedMember(6001, "ci-absent")
	if err != nil {
		t.Fatal(err)
	}
	// 1. Absent holder with pending jobs atomically promotes the oldest pending job.
	if err := client.HSet(ctx, concKey, "pending", `[{"id":"job_p1","since_ms":1000},{"id":"job_p2","since_ms":2000}]`).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.ZAdd(ctx, JobConcurrencyQueuedIndexKey(), redis.Z{Score: 0, Member: member}).Err(); err != nil {
		t.Fatal(err)
	}
	promoted, err := store.ReleaseStaleJobConcurrencyHolder(ctx, 6001, "ci-absent", "job_gone")
	if err != nil || promoted != "job_p1" {
		t.Fatalf("release with absent holder & pending=(%q, %v), want job_p1", promoted, err)
	}
	state, err := store.LoadJobConcurrencyState(ctx, 6001, "ci-absent")
	if err != nil || state.Holder != "job_p1" || len(state.Pending) != 1 || state.Pending[0].ID != "job_p2" {
		t.Fatalf("state after absent-holder promote=%+v err=%v", state, err)
	}
	if groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 1 {
		t.Fatalf("conc_queued after absent-holder promote=%+v err=%v, want 1", groups, err)
	}

	// 2. Different active holder is left untouched.
	promoted, err = store.ReleaseStaleJobConcurrencyHolder(ctx, 6001, "ci-absent", "job_other")
	if err != nil || promoted != "" {
		t.Fatalf("release with mismatched holder=(%q, %v), want empty", promoted, err)
	}
	state, err = store.LoadJobConcurrencyState(ctx, 6001, "ci-absent")
	if err != nil || state.Holder != "job_p1" {
		t.Fatalf("mismatched release mutated holder=%+v err=%v", state, err)
	}

	// 3. Absent holder with empty pending atomically prunes the idle group.
	if err := client.Del(ctx, concKey).Err(); err != nil {
		t.Fatal(err)
	}
	promoted, err = store.ReleaseStaleJobConcurrencyHolder(ctx, 6001, "ci-absent", "job_gone")
	if err != nil || promoted != "" {
		t.Fatalf("release with absent holder & empty pending=(%q, %v), want empty", promoted, err)
	}
	if groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 0 {
		t.Fatalf("conc_queued after absent-holder idle prune=%+v err=%v, want empty", groups, err)
	}
}

func TestSaveJobAdmissionActiveNonHolderConcQueuedSemantics(t *testing.T) {
	f := newFakeServer(t)
	client := redis.NewClient(&redis.Options{Addr: f.addr})
	t.Cleanup(func() { _ = client.Close() })
	store, err := NewEntityStore(NewStandalonePin(client), jobIdxTestClock{t: time.Date(2026, 11, 27, 15, 0, 0, 0, time.UTC)}, Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Seed active holder j1 and a second job j2 in the same group with empty pending.
	j1 := testIndexedJob("job_01J00000000000000000003001", "t-1", domain.JobQueued, 1, 7001, 1, "ci-save", "k-s1", true)
	if err := store.CreateJobAdmission(ctx, mustMarshalJob(t, j1), j1.TenantID, "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	j1.State = domain.JobRunning
	j1.Revision = 2
	if _, err := store.SaveJobAdmission(ctx, mustMarshalJob(t, j1), 1, j1.TenantID, "queued", "active"); err != nil {
		t.Fatal(err)
	}
	j2 := testIndexedJob("job_01J00000000000000000003002", "t-1", domain.JobQueued, 1, 7001, 1, "ci-save", "k-s2", true)
	if err := store.Create(ctx, domain.KindJob, mustMarshalJob(t, j2)); err != nil {
		t.Fatal(err)
	}

	// 1. SaveJobAdmissionWithJournal of non-holder j2 to active while holder j1 is active & pending empty must not index group.
	j2.State = domain.JobRunning
	j2.Revision = 2
	if _, err := store.SaveJobAdmissionWithJournal(ctx, mustMarshalJob(t, j2), 1, j2.TenantID, "queued", "active", "mut-s-journal", json.RawMessage(`{"s":1}`), time.Minute, ""); err != nil {
		t.Fatal(err)
	}
	if groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 0 {
		t.Fatalf("conc_queued after journal active save of non-holder=%+v err=%v, want empty", groups, err)
	}

	// 2. SaveJobAdmission of non-holder j2 to active while holder j1 is active & pending empty also clears stale index entry.
	member, err := JobConcurrencyQueuedMember(7001, "ci-save")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.ZAdd(ctx, JobConcurrencyQueuedIndexKey(), redis.Z{Score: 0, Member: member}).Err(); err != nil {
		t.Fatal(err)
	}
	j2.Revision = 3
	if _, err := store.SaveJobAdmission(ctx, mustMarshalJob(t, j2), 2, j2.TenantID, "active", "active"); err != nil {
		t.Fatal(err)
	}
	if groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 0 {
		t.Fatalf("conc_queued after non-journal active save of non-holder=%+v err=%v, want empty", groups, err)
	}

	// 3. When holder j1 is queued and pending is empty, saving non-holder j2 as active preserves conc_queued.
	j1.State = domain.JobQueued
	j1.Revision = 3
	if _, err := store.SaveJobAdmission(ctx, mustMarshalJob(t, j1), 2, j1.TenantID, "active", "queued"); err != nil {
		t.Fatal(err)
	}
	j2.Revision = 4
	if _, err := store.SaveJobAdmissionWithJournal(ctx, mustMarshalJob(t, j2), 3, j2.TenantID, "active", "active", "mut-s-queued-holder", json.RawMessage(`{"s":2}`), time.Minute, ""); err != nil {
		t.Fatal(err)
	}
	if groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 1 || groups[0].Group != "ci-save" {
		t.Fatalf("conc_queued with queued holder=%+v err=%v, want [ci-save]", groups, err)
	}
}

func TestJobConcurrencyReleaseSelectsOccupantNamespace(t *testing.T) {
	f := newFakeServer(t)
	client := redis.NewClient(&redis.Options{Addr: f.addr})
	t.Cleanup(func() { _ = client.Close() })
	store, err := NewEntityStore(NewStandalonePin(client), jobIdxTestClock{t: time.Date(2026, 11, 27, 15, 0, 0, 0, time.UTC)}, Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Seed a pre-migration job whose occupancy lives in legacyKey while another job holds canonicalKey.
	legacyJob := testIndexedJob("job_01J00000000000000000004001", "t-1", domain.JobRunning, 1, 8001, 1, "ci-ns", "k-ns-1", true)
	if err := store.Create(ctx, domain.KindJob, mustMarshalJob(t, legacyJob)); err != nil {
		t.Fatal(err)
	}
	legacyKey, err := legacyJobConcurrencyKeyForIdentity(legacyJob.Impact.Repo, "ci-ns")
	if err != nil {
		t.Fatal(err)
	}
	canonicalKey, err := jobConcurrencyKeyForIdentity(8001, "ci-ns")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, legacyKey, "holder", legacyJob.ID).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, canonicalKey, "holder", "job_canonical_other").Err(); err != nil {
		t.Fatal(err)
	}

	// Completing legacyJob must release legacyKey without disturbing canonicalKey.
	legacyJob.State = domain.JobSucceeded
	legacyJob.Revision = 2
	if _, err := store.SaveJobAdmission(ctx, mustMarshalJob(t, legacyJob), 1, legacyJob.TenantID, "active", "none"); err != nil {
		t.Fatalf("SaveJobAdmission legacy release err=%v", err)
	}
	if h, err := client.HGet(ctx, legacyKey, "holder").Result(); !errors.Is(err, redis.Nil) {
		t.Fatalf("legacyKey holder after release=(%q, %v), want redis.Nil", h, err)
	}
	if h, err := client.HGet(ctx, canonicalKey, "holder").Result(); err != nil || h != "job_canonical_other" {
		t.Fatalf("canonicalKey holder after legacy release=(%q, %v), want job_canonical_other", h, err)
	}
}

func TestControlJobConcurrencyPromoteLegacyTwoKeySignature(t *testing.T) {
	f := newFakeServer(t)
	client := redis.NewClient(&redis.Options{Addr: f.addr})
	t.Cleanup(func() { _ = client.Close() })
	pin := NewStandalonePin(client)
	wPin := Pin{Local: 1, Timeout: time.Second}
	ctx := context.Background()

	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	concKey, err := jobConcurrencyKeyForIdentity(9001, "ci-legacy-promote")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, concKey, "pending", `[{"id":"job_leg_1","since_ms":1000},{"id":"job_leg_2","since_ms":2000}]`).Err(); err != nil {
		t.Fatal(err)
	}

	// Legacy 2-key, 0-arg caller promotes first pending job without ERR_BAD_INPUT.
	reply, err := pin.Run(ctx, ControlJobConcurrencyPromote, []string{idxKey, concKey}, nil, wPin)
	if err != nil {
		t.Fatalf("legacy 2-key promote failed: %v", err)
	}
	if got, ok := reply.(string); !ok || got != "job_leg_1" {
		t.Fatalf("legacy 2-key promote reply=(%#v, %v), want job_leg_1", reply, ok)
	}

	// Calling again while holder is set returns empty string.
	reply, err = pin.Run(ctx, ControlJobConcurrencyPromote, []string{idxKey, concKey}, nil, wPin)
	if err != nil {
		t.Fatalf("legacy 2-key promote with active holder failed: %v", err)
	}
	if got, ok := reply.(string); !ok || got != "" {
		t.Fatalf("legacy 2-key promote with active holder reply=%#v, want empty", reply)
	}

	// Clear holder, promote last pending job, then clear holder and verify empty queue returns "".
	if err := client.HDel(ctx, concKey, "holder").Err(); err != nil {
		t.Fatal(err)
	}
	reply, err = pin.Run(ctx, ControlJobConcurrencyPromote, []string{idxKey, concKey}, nil, wPin)
	if err != nil || reply != "job_leg_2" {
		t.Fatalf("second legacy 2-key promote=(%#v, %v), want job_leg_2", reply, err)
	}
	if err := client.HDel(ctx, concKey, "holder").Err(); err != nil {
		t.Fatal(err)
	}
	reply, err = pin.Run(ctx, ControlJobConcurrencyPromote, []string{idxKey, concKey}, nil, wPin)
	if err != nil || reply != "" {
		t.Fatalf("empty legacy 2-key promote=(%#v, %v), want empty", reply, err)
	}

	// Mismatched arities must still fail with ERR_BAD_INPUT.
	if _, err := pin.Run(ctx, ControlJobConcurrencyPromote, []string{idxKey, concKey}, []any{"9001:ci-legacy-promote"}, wPin); !errors.Is(translateControl(err), ErrBadInput) {
		t.Fatalf("2 keys + 1 arg err=%v, want ErrBadInput", err)
	}
	if _, err := pin.Run(ctx, ControlJobConcurrencyPromote, []string{idxKey, concKey, JobConcurrencyQueuedIndexKey()}, nil, wPin); !errors.Is(translateControl(err), ErrBadInput) {
		t.Fatalf("3 keys + 0 args err=%v, want ErrBadInput", err)
	}
}

func TestBackfillJobSecondaryIndexesRechecksConcurrentTransition(t *testing.T) {
	f := newFakeServer(t)
	client := redis.NewClient(&redis.Options{Addr: f.addr})
	t.Cleanup(func() { _ = client.Close() })
	store, err := NewEntityStore(NewStandalonePin(client), jobIdxTestClock{t: time.Date(2026, 11, 27, 15, 0, 0, 0, time.UTC)}, Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Seed 3 queued jobs via raw Create (secondary indexes start empty).
	queuedToRunning := testIndexedJob("job_01J00000000000000000005001", "t-race", domain.JobQueued, 1, 9101, 11, "grp-run", "idem-run", true)
	queuedToSucceeded := testIndexedJob("job_01J00000000000000000005002", "t-race", domain.JobQueued, 1, 9101, 12, "grp-done", "idem-done", true)
	queuedDeleted := testIndexedJob("job_01J00000000000000000005003", "t-race", domain.JobQueued, 1, 9101, 13, "grp-del", "idem-del", true)
	for _, job := range []domain.Job{queuedToRunning, queuedToSucceeded, queuedDeleted} {
		if err := store.Create(ctx, domain.KindJob, mustMarshalJob(t, job)); err != nil {
			t.Fatal(err)
		}
	}

	entRunKey, err := EntitySlotKey(domain.KindJob, queuedToRunning.ID)
	if err != nil {
		t.Fatal(err)
	}
	entDoneKey, err := EntitySlotKey(domain.KindJob, queuedToSucceeded.ID)
	if err != nil {
		t.Fatal(err)
	}
	entDelKey, err := EntitySlotKey(domain.KindJob, queuedDeleted.ID)
	if err != nil {
		t.Fatal(err)
	}

	runningJob := queuedToRunning
	runningJob.State = domain.JobRunning
	runningJob.Revision = 2
	runningPayload := string(mustMarshalJob(t, runningJob))

	doneJob := queuedToSucceeded
	doneJob.State = domain.JobSucceeded
	doneJob.Revision = 2
	donePayload := string(mustMarshalJob(t, doneJob))

	// Simulate live traffic transitioning all 3 jobs after Scan has already read
	// their queued snapshots, right before backfill indexes them.
	transitioned := false
	f.mu.Lock()
	f.onCommand = func(args []string) {
		if transitioned || len(args) < 2 {
			return
		}
		if strings.EqualFold(args[0], "EVALSHA") && strings.EqualFold(args[1], ControlJobIndexBackfillEntry.SHA) {
			transitioned = true
			f.hash(entRunKey)["payload"] = runningPayload
			f.hash(entRunKey)["rev"] = "2"
			f.hash(entDoneKey)["payload"] = donePayload
			f.hash(entDoneKey)["rev"] = "2"
			delete(f.db, entDelKey)
		}
	}
	f.mu.Unlock()

	report, err := store.BackfillJobSecondaryIndexes(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if !transitioned {
		t.Fatalf("expected backfill to invoke ControlJobIndexBackfillEntry")
	}
	if report.ScannedJobs != 3 || report.IndexedPullRequestJobs != 1 || report.IndexedDedupeJobs != 0 || report.IndexedConcurrencyGroups != 0 {
		t.Fatalf("unexpected backfill report after concurrent transitions: %+v", report)
	}

	// None of the transitioned jobs may appear in queued-only concurrency or dedupe indexes.
	if groups, _, err := store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(groups) != 0 {
		t.Fatalf("conc_queued after concurrent transitions=%+v err=%v, want empty", groups, err)
	}
	for _, job := range []domain.Job{queuedToRunning, queuedToSucceeded, queuedDeleted} {
		if ids, _, err := store.ListJobDedupeIDs(ctx, job.TenantID, job.ImpactIdentitySHA256(), "", true, "", 10); err != nil || len(ids) != 0 {
			t.Fatalf("dedupe index for %s=%+v err=%v, want empty", job.ID, ids, err)
		}
	}

	// Only the still-running job remains indexed in its PR index; terminal and deleted jobs are excluded.
	if ids, _, err := store.ListPullRequestJobIDs(ctx, 9101, 11, "", 10); err != nil || len(ids) != 1 || ids[0] != queuedToRunning.ID {
		t.Fatalf("PR 11 index=%+v err=%v, want [%s]", ids, err, queuedToRunning.ID)
	}
	if ids, _, err := store.ListPullRequestJobIDs(ctx, 9101, 12, "", 10); err != nil || len(ids) != 0 {
		t.Fatalf("PR 12 index=%+v err=%v, want empty", ids, err)
	}
	if ids, _, err := store.ListPullRequestJobIDs(ctx, 9101, 13, "", 10); err != nil || len(ids) != 0 {
		t.Fatalf("PR 13 index=%+v err=%v, want empty", ids, err)
	}

	// parseBackfillEntryReply validation edge cases.
	if _, _, _, err := parseBackfillEntryReply("bad"); err == nil {
		t.Fatalf("expected error for non-slice backfill reply")
	}
	if _, _, _, err := parseBackfillEntryReply([]any{int64(1), int64(0)}); err == nil {
		t.Fatalf("expected error for short backfill reply")
	}
	if _, _, _, err := parseBackfillEntryReply([]any{int64(1), "bad", int64(0)}); err == nil {
		t.Fatalf("expected error for non-int64 backfill reply element")
	}
	if _, _, _, err := parseBackfillEntryReply([]any{int64(2), int64(0), int64(0)}); err == nil {
		t.Fatalf("expected error for out-of-range backfill reply element")
	}
}

func TestLoadTenantJobCountsSpecialCharacters(t *testing.T) {
	// Verify encodeLuaCJSONString matches Valkey/Redis lua-cjson cjson.encode.
	cases := []struct {
		in   string
		want string
	}{
		{"team&ops", `"team&ops"`},
		{"a<b>c&d", `"a<b>c&d"`},
		{"org/team&ops", `"org\/team&ops"`},
		{"q\"b\\c", `"q\"b\\c"`},
		{"\b\f\n\r\t\x00\x1f\x7f", `"\b\f\n\r\t\u0000\u001f\u007f"`},
		{"café&ops", `"café&ops"`},
	}
	for _, tc := range cases {
		if got := encodeLuaCJSONString(tc.in); got != tc.want {
			t.Fatalf("encodeLuaCJSONString(%q)=%q, want %q", tc.in, got, tc.want)
		}
	}

	f := newFakeServer(t)
	client := redis.NewClient(&redis.Options{Addr: f.addr})
	t.Cleanup(func() { _ = client.Close() })
	store, err := NewEntityStore(NewStandalonePin(client), jobIdxTestClock{t: time.Date(2026, 11, 27, 15, 0, 0, 0, time.UTC)}, Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	tenants := []string{"team&ops", "team<1>&ops>2", "org/team&ops"}
	for idx, tenantID := range tenants {
		qID := "job_01J0000000000000000000600" + string(rune('1'+idx*2))
		aID := "job_01J0000000000000000000600" + string(rune('2'+idx*2))
		jQueued := testIndexedJob(qID, tenantID, domain.JobQueued, 1, 0, 0, "", "k-q-"+tenantID, false)
		jActive := testIndexedJob(aID, tenantID, domain.JobQueued, 1, 0, 0, "", "k-a-"+tenantID, false)
		if err := store.CreateJobAdmission(ctx, mustMarshalJob(t, jQueued), tenantID, "queued", 10, 10, nil); err != nil {
			t.Fatalf("CreateJobAdmission queued for %q: %v", tenantID, err)
		}
		if err := store.CreateJobAdmission(ctx, mustMarshalJob(t, jActive), tenantID, "queued", 10, 10, nil); err != nil {
			t.Fatalf("CreateJobAdmission active for %q: %v", tenantID, err)
		}
		jActive.State = domain.JobRunning
		jActive.Revision = 2
		if _, err := store.SaveJobAdmission(ctx, mustMarshalJob(t, jActive), 1, tenantID, "queued", "active"); err != nil {
			t.Fatalf("SaveJobAdmission active for %q: %v", tenantID, err)
		}

		queued, active, err := store.LoadTenantJobCounts(ctx, tenantID)
		if err != nil {
			t.Fatalf("LoadTenantJobCounts(%q) err=%v", tenantID, err)
		}
		if queued != 1 || active != 1 {
			t.Fatalf("LoadTenantJobCounts(%q)=(%d,%d), want (1,1)", tenantID, queued, active)
		}
	}
}
