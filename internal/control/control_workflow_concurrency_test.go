package control

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func controlConcurrencyImpact(scannedAt time.Time, group string, cancelInProgress bool) *domain.JobImpact {
	impact := controlTestImpact(scannedAt)
	impact.RepositoryID = 1001
	impact.SourceEvent = &domain.ImpactSourceEvent{
		EventType:                "push",
		Ref:                      "refs/heads/main",
		WorkflowPath:             ".github/workflows/ci.yml",
		WorkflowJobID:            "test",
		WorkflowBlobSHA:          testImpactGitSHA('c'),
		TriggerEvents:            []string{"push"},
		ExecutionSemantics:       "EXACT_SOURCE_EVENT",
		SelectorState:            "STATIC",
		Selectors:                []domain.ImpactWorkflowSelector{{Labels: []string{"amd64"}}},
		TargetUntrustedEphemeral: true,
		Concurrency: &domain.ImpactWorkflowConcurrency{
			Group:            group,
			CancelInProgress: cancelInProgress,
		},
		Capabilities: &domain.ImpactWorkflowCapabilities{
			WritePermissions:     []string{},
			PermissionResolution: "JOB_EXPLICIT",
			SecretReferences:     []string{},
		},
		FindingCodes:                []string{},
		ClassificationMode:          domain.ImpactWorkflowClassificationMode,
		ClassificationSchemaVersion: domain.ImpactWorkflowClassificationSchemaVersion,
		ClassificationObservedAt:    scannedAt,
	}
	return impact
}

func createControlConcurrencyJob(t *testing.T, h *testControlHarness, poolID, sourceID, profileID, key, group string, cancelInProgress bool) domain.Job {
	t.Helper()
	return createControlConcurrencyJobWithRepo(t, h, poolID, sourceID, profileID, key, "GroepOnline/chefgroep-status", group, cancelInProgress)
}

func createControlConcurrencyJobWithRepo(t *testing.T, h *testControlHarness, poolID, sourceID, profileID, key, repo, group string, cancelInProgress bool) domain.Job {
	t.Helper()
	return createControlConcurrencyJobWithRepositoryIdentity(t, h, poolID, sourceID, profileID, key, repo, 1001, group, cancelInProgress)
}

func createControlConcurrencyJobWithRepositoryIdentity(t *testing.T, h *testControlHarness, poolID, sourceID, profileID, key, repo string, repositoryID int64, group string, cancelInProgress bool) domain.Job {
	t.Helper()
	impact := controlConcurrencyImpact(h.clock.Now().UTC(), group, cancelInProgress)
	impact.Repo = repo
	impact.RepositoryID = repositoryID
	job := controlImpactJob(poolID, sourceID, profileID, key, impact)
	created, _, err := h.svc.CreateJob(context.Background(), MutateOptions{IdempotencyKey: "http-" + key, TenantID: "t-impact"}, job)
	if err != nil {
		t.Fatalf("create %s: %v", key, err)
	}
	return created
}

func controlConcurrencyState(t *testing.T, h *testControlHarness, repositoryID int64, group string) redisstore.JobConcurrencyState {
	t.Helper()
	state, err := h.store.LoadJobConcurrencyState(context.Background(), repositoryID, group)
	if err != nil {
		t.Fatal(err)
	}
	return state
}

func requireDispatchTraceMissing(t *testing.T, h *testControlHarness, jobID string) {
	t.Helper()
	_, _, err := getEntity[domain.DecisionTrace](context.Background(), h.svc, domain.KindDecisionTrace, dispatchTraceID(jobID))
	if !errors.Is(err, redisstore.ErrNotFound) {
		t.Fatalf("dispatch trace for %s err=%v, want not found", jobID, err)
	}
}

func requireDispatchTraceExists(t *testing.T, h *testControlHarness, jobID string) {
	t.Helper()
	if _, _, err := getEntity[domain.DecisionTrace](context.Background(), h.svc, domain.KindDecisionTrace, dispatchTraceID(jobID)); err != nil {
		t.Fatalf("dispatch trace for %s: %v", jobID, err)
	}
}

func TestWorkflowConcurrencyDefaultCancelsOnlyPendingOccupant(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	group := "workflow-default"

	first := createControlConcurrencyJob(t, h, pool.ID, src.ID, prf.ID, "conc-first", group, false)
	requireDispatchTraceExists(t, h, first.ID)
	state := controlConcurrencyState(t, h, 1001, group)
	if state.Holder != first.ID || len(state.Pending) != 0 {
		t.Fatalf("initial occupancy=%+v, want first holder", state)
	}

	second := createControlConcurrencyJob(t, h, pool.ID, src.ID, prf.ID, "conc-second", group, false)
	requireDispatchTraceMissing(t, h, second.ID)
	state = controlConcurrencyState(t, h, 1001, group)
	if state.Holder != first.ID || len(state.Pending) != 1 || state.Pending[0].ID != second.ID {
		t.Fatalf("queued occupancy=%+v, want first holder and second pending", state)
	}

	third := createControlConcurrencyJob(t, h, pool.ID, src.ID, prf.ID, "conc-third", group, false)
	requireDispatchTraceMissing(t, h, third.ID)
	firstNow, _, err := h.svc.GetJob(ctx, first.ID)
	if err != nil {
		t.Fatal(err)
	}
	secondNow, _, err := h.svc.GetJob(ctx, second.ID)
	if err != nil {
		t.Fatal(err)
	}
	if firstNow.State == domain.JobCancelled || secondNow.State != domain.JobCancelled {
		t.Fatalf("default cancellation states first=%s second=%s, want active holder preserved and pending cancelled", firstNow.State, secondNow.State)
	}
	state = controlConcurrencyState(t, h, 1001, group)
	if state.Holder != first.ID || len(state.Pending) != 1 || state.Pending[0].ID != third.ID {
		t.Fatalf("replacement occupancy=%+v, want first holder and third pending", state)
	}
}

func TestWorkflowConcurrencyExactRepositoryIDOutranksRepositoryName(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	group := "workflow-exact-repository-id"

	first := createControlConcurrencyJobWithRepositoryIdentity(t, h, pool.ID, src.ID, prf.ID, "exact-repo-id-first", "GroepOnline/old-name", 1001, group, false)
	requireDispatchTraceExists(t, h, first.ID)

	renamed := createControlConcurrencyJobWithRepositoryIdentity(t, h, pool.ID, src.ID, prf.ID, "exact-repo-id-renamed", "GroepOnline/new-name", 1001, group, false)
	requireDispatchTraceMissing(t, h, renamed.ID)

	contradictory := createControlConcurrencyJobWithRepositoryIdentity(t, h, pool.ID, src.ID, prf.ID, "exact-repo-id-contradictory", "GroepOnline/old-name", 2002, group, false)
	requireDispatchTraceExists(t, h, contradictory.ID)
}

func TestWorkflowConcurrencyCancelInProgressPromotesReplacementFIFO(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	group := "workflow-cancel"

	first := createControlConcurrencyJob(t, h, pool.ID, src.ID, prf.ID, "cancel-first", group, true)
	second := createControlConcurrencyJob(t, h, pool.ID, src.ID, prf.ID, "cancel-second", group, false)
	third := createControlConcurrencyJob(t, h, pool.ID, src.ID, prf.ID, "cancel-third", group, true)
	requireDispatchTraceMissing(t, h, third.ID)

	for id, want := range map[string]domain.JobState{first.ID: domain.JobCancelled, second.ID: domain.JobCancelled} {
		got, _, err := h.svc.GetJob(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if got.State != want {
			t.Fatalf("job %s state=%s, want %s", id, got.State, want)
		}
	}
	state := controlConcurrencyState(t, h, 1001, group)
	if state.Holder != "" || len(state.Pending) != 1 || state.Pending[0].ID != third.ID {
		t.Fatalf("post-cancel occupancy=%+v, want replacement pending without jumping queue", state)
	}
	h.store.mu.Lock()
	activeCancellation := h.store.poolCancelActive[pool.ID+":"+dispatchAttemptID(first.ID)]
	h.store.mu.Unlock()
	if !activeCancellation {
		t.Fatal("cancel-in-progress admission did not activate runner-cooperative cancellation for the active holder")
	}

	dispatched, err := h.svc.ReconcileWorkflowConcurrency(ctx, 10)
	if err != nil || dispatched != 1 {
		t.Fatalf("reconcile dispatched=%d err=%v, want one", dispatched, err)
	}
	state = controlConcurrencyState(t, h, 1001, group)
	if state.Holder != third.ID || len(state.Pending) != 0 {
		t.Fatalf("post-reconcile occupancy=%+v, want third holder", state)
	}
	requireDispatchTraceExists(t, h, third.ID)

	attemptBefore, attemptRevisionBefore, err := getEntity[domain.Attempt](ctx, h.svc, domain.KindAttempt, dispatchAttemptID(third.ID))
	if err != nil {
		t.Fatal(err)
	}
	dispatched, err = h.svc.ReconcileWorkflowConcurrency(ctx, 10)
	if err != nil {
		t.Fatalf("repeat reconcile err=%v", err)
	}
	attemptAfter, attemptRevisionAfter, err := getEntity[domain.Attempt](ctx, h.svc, domain.KindAttempt, dispatchAttemptID(third.ID))
	if err != nil {
		t.Fatal(err)
	}
	if dispatched != 0 || attemptAfter.ID != attemptBefore.ID || attemptRevisionAfter != attemptRevisionBefore {
		t.Fatalf("repeat reconcile dispatched=%d attempt revision %d->%d, want no new dispatch or mutation", dispatched, attemptRevisionBefore, attemptRevisionAfter)
	}
}

func TestWorkflowConcurrencyUnpromotedReplacementCannotBeJumped(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	group := "workflow-unpromoted-replacement"

	first := createControlConcurrencyJob(t, h, pool.ID, src.ID, prf.ID, "unpromoted-first", group, true)
	replacement := createControlConcurrencyJob(t, h, pool.ID, src.ID, prf.ID, "unpromoted-replacement", group, true)
	state := controlConcurrencyState(t, h, 1001, group)
	if state.Holder != "" || len(state.Pending) != 1 || state.Pending[0].ID != replacement.ID {
		t.Fatalf("pre-interleaving occupancy=%+v, want replacement waiting without holder", state)
	}

	next := createControlConcurrencyJob(t, h, pool.ID, src.ID, prf.ID, "unpromoted-next", group, false)
	requireDispatchTraceMissing(t, h, next.ID)
	firstNow, _, err := h.svc.GetJob(ctx, first.ID)
	if err != nil {
		t.Fatal(err)
	}
	replacementNow, _, err := h.svc.GetJob(ctx, replacement.ID)
	if err != nil {
		t.Fatal(err)
	}
	if firstNow.State != domain.JobCancelled || replacementNow.State != domain.JobCancelled {
		t.Fatalf("cancellation states first=%s replacement=%s, want both cancelled", firstNow.State, replacementNow.State)
	}
	state = controlConcurrencyState(t, h, 1001, group)
	if state.Holder != "" || len(state.Pending) != 1 || state.Pending[0].ID != next.ID {
		t.Fatalf("interleaved occupancy=%+v, want newest replacement waiting rather than jumping the queue", state)
	}

	dispatched, err := h.svc.ReconcileWorkflowConcurrency(ctx, 10)
	if err != nil || dispatched != 1 {
		t.Fatalf("interleaved reconcile dispatched=%d err=%v, want one", dispatched, err)
	}
	state = controlConcurrencyState(t, h, 1001, group)
	if state.Holder != next.ID || len(state.Pending) != 0 {
		t.Fatalf("post-interleaved reconcile occupancy=%+v, want newest replacement holder", state)
	}
	requireDispatchTraceExists(t, h, next.ID)
}

func TestWorkflowConcurrencyRecoversCancelledCommittedCreate(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	group := "workflow-recover-cancelled"

	firstInput := controlImpactJob(pool.ID, src.ID, prf.ID, "recover-first", controlConcurrencyImpact(h.clock.Now().UTC(), group, false))
	first, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-recover-first", TenantID: "t-impact"}, firstInput)
	if err != nil {
		t.Fatal(err)
	}
	secondInput := controlImpactJob(pool.ID, src.ID, prf.ID, "recover-second", controlConcurrencyImpact(h.clock.Now().UTC(), group, false))
	second, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-recover-second", TenantID: "t-impact"}, secondInput)
	if err != nil {
		t.Fatal(err)
	}
	requireDispatchTraceMissing(t, h, second.ID)
	replacementInput := controlImpactJob(pool.ID, src.ID, prf.ID, "recover-replacement", controlConcurrencyImpact(h.clock.Now().UTC(), group, true))
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-recover-replacement", TenantID: "t-impact"}, replacementInput); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{first.ID, second.ID} {
		job, _, err := h.svc.GetJob(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if job.State != domain.JobCancelled {
			t.Fatalf("job %s state=%s, want cancelled before recovery", id, job.State)
		}
	}

	recovered, err := h.svc.executeCreateJob(ctx, MutateOptions{IdempotencyKey: "http-recover-second", TenantID: "t-impact"}, secondInput, second.ID, true)
	if err != nil {
		t.Fatalf("recover cancelled committed create: %v", err)
	}
	if recovered.Value.ID != second.ID || recovered.Value.State != domain.JobCancelled || recovered.Revision != 2 || recovered.Status != 201 {
		t.Fatalf("recovery=%+v revision=%d status=%d, want cancelled committed create", recovered.Value, recovered.Revision, recovered.Status)
	}
	requireDispatchTraceMissing(t, h, second.ID)
}

func ptrstrRev(revision int64) *string {
	value := `"rev-` + strconv.FormatInt(revision, 10) + `"`
	return &value
}

func TestWorkflowConcurrencyTerminalCompletionPromotesPendingFIFO(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	group := "workflow-terminal"

	first := createControlConcurrencyJob(t, h, pool.ID, src.ID, prf.ID, "terminal-first", group, false)
	second := createControlConcurrencyJob(t, h, pool.ID, src.ID, prf.ID, "terminal-second", group, false)
	requireDispatchTraceMissing(t, h, second.ID)

	putState := func(job domain.Job, state domain.JobState, revision int64) domain.Job {
		t.Helper()
		job.State = state
		updated, gotRevision, err := h.svc.PutJob(ctx, job.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrstrRev(revision)}}, job)
		if err != nil {
			t.Fatalf("put %s revision %d: %v", state, revision, err)
		}
		if gotRevision != revision+1 {
			t.Fatalf("put %s revision=%d, want %d", state, gotRevision, revision+1)
		}
		return updated
	}
	first = putState(first, domain.JobDispatching, 1)
	first = putState(first, domain.JobRunning, 2)
	putState(first, domain.JobSucceeded, 3)

	state := controlConcurrencyState(t, h, 1001, group)
	if state.Holder != second.ID || len(state.Pending) != 0 {
		t.Fatalf("post-terminal occupancy=%+v, want second promoted holder", state)
	}
	dispatched, err := h.svc.ReconcileWorkflowConcurrency(ctx, 10)
	if err != nil || dispatched != 1 {
		t.Fatalf("terminal reconcile dispatched=%d err=%v, want one", dispatched, err)
	}
	requireDispatchTraceExists(t, h, second.ID)
}

func TestWorkflowConcurrencyNormalizesGroupCase(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	first := createControlConcurrencyJobWithRepo(t, h, pool.ID, src.ID, prf.ID, "case-first", "GroepOnline/chefgroep-status", "Workflow-CI", false)
	second := createControlConcurrencyJobWithRepo(t, h, pool.ID, src.ID, prf.ID, "case-second", "GroepOnline/chefgroep-status", "workflow-ci", false)

	state := controlConcurrencyState(t, h, 1001, "WORKFLOW-CI")
	if state.Holder != first.ID || len(state.Pending) != 1 || state.Pending[0].ID != second.ID {
		t.Fatalf("case-normalized occupancy=%+v, want first holder and second pending", state)
	}
	requireDispatchTraceExists(t, h, first.ID)
	requireDispatchTraceMissing(t, h, second.ID)
}

func TestReconcileWorkflowConcurrencySkipsLegacyRepositoryIdentity(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	legacy := seedLegacyConcurrencyJob(t, h, pool.ID, src.ID, prf.ID, "legacy-cutover", "GroepOnline/chefgroep-status", "workflow-legacy-cutover")

	dispatched, err := h.svc.ReconcileWorkflowConcurrency(ctx, 10)
	if err != nil {
		t.Fatalf("legacy repository identity aborted reconciliation: %v", err)
	}
	if dispatched != 0 {
		t.Fatalf("dispatched=%d, want 0", dispatched)
	}
	stored, _, err := getEntity[domain.Job](ctx, h.svc, domain.KindJob, legacy.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.State != domain.JobQueued {
		t.Fatalf("legacy job state=%s, want queued until the documented drain", stored.State)
	}
}

func TestWorkflowConcurrencyDispatchWaitsForLegacyCutoverHolder(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	group := "workflow-cutover-legacy-holder"
	repo := "GroepOnline/chefgroep-status"

	// A holder admitted by the previous release is still running under the
	// name-keyed occupancy: the exact-id key cannot see it, so this group may
	// not dispatch until that holder is terminal.
	legacy := seedLegacyConcurrencyJob(t, h, pool.ID, src.ID, prf.ID, "cutover-legacy-holder", repo, group)
	h.store.putLegacyJobConcurrency(repo, group, legacy.ID)

	queued := createControlConcurrencyJobWithRepositoryIdentity(t, h, pool.ID, src.ID, prf.ID, "cutover-waiting", repo, 1001, group, false)
	requireDispatchTraceMissing(t, h, queued.ID)

	dispatched, err := h.svc.ReconcileWorkflowConcurrency(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if dispatched != 0 {
		t.Fatalf("dispatched=%d while a pre-identity holder is non-terminal, want 0", dispatched)
	}
	requireDispatchTraceMissing(t, h, queued.ID)

	// The legacy holder finishing is the whole drain: the group dispatches
	// again without any operator step.
	holder, _, err := getEntity[domain.Job](ctx, h.svc, domain.KindJob, legacy.ID)
	if err != nil {
		t.Fatal(err)
	}
	holder.State = domain.JobSucceeded
	raw, err := json.Marshal(holder)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.Save(ctx, domain.KindJob, raw, holder.Revision); err != nil {
		t.Fatal(err)
	}
	dispatched, err = h.svc.ReconcileWorkflowConcurrency(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if dispatched != 1 {
		t.Fatalf("dispatched=%d after the legacy holder finished, want 1", dispatched)
	}
	requireDispatchTraceExists(t, h, queued.ID)
}

// seedLegacyConcurrencyJob stages a queued Job in the pre-identity shape:
// concurrency evidence plus repository name, but no exact repository id.
// CreateJob rejects that shape now, so the record goes straight into the store.
func seedLegacyConcurrencyJob(t *testing.T, h *testControlHarness, poolID, sourceID, profileID, key, repo, group string) domain.Job {
	t.Helper()
	job := controlImpactJob(poolID, sourceID, profileID, key, controlConcurrencyImpact(h.clock.Now().UTC(), group, false))
	job.Impact.Repo = repo
	job.Impact.RepositoryID = 0
	job.State = domain.JobQueued
	id, err := h.ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	job.ID = id
	job.SchemaVersion = domain.SchemaV1
	job.Revision = 1
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.store.Create(context.Background(), domain.KindJob, raw); err != nil {
		t.Fatal(err)
	}
	return job
}
