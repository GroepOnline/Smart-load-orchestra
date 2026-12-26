package control

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type cancellationOrderStore struct {
	AttemptOfferStore
	entities              domain.EntityStore
	jobID                 string
	attemptID             string
	sawPendingWhileActive bool
	sawCancelled          bool
	actionKey             string
}

func (s *cancellationOrderStore) RequestAttemptCancellation(ctx context.Context, poolID, attemptID, jobID string, pin redisstore.Pin) (string, error) {
	if attemptID == s.attemptID {
		raw, _, err := s.entities.Load(ctx, domain.KindJob, s.jobID)
		if err != nil {
			return "", err
		}
		var job domain.Job
		if err := json.Unmarshal(raw, &job); err != nil {
			return "", err
		}
		s.sawPendingWhileActive = job.State == domain.JobQueued || job.State == domain.JobDispatching || job.State == domain.JobRunning || job.State == domain.JobReconciling
		s.actionKey = poolID + ":" + attemptID
	}
	return s.AttemptOfferStore.RequestAttemptCancellation(ctx, poolID, attemptID, jobID, pin)
}

func (s *cancellationOrderStore) ActivateAttemptCancellation(ctx context.Context, poolID, attemptID, jobID string, pin redisstore.Pin) (string, error) {
	if attemptID == s.attemptID {
		raw, _, err := s.entities.Load(ctx, domain.KindJob, s.jobID)
		if err != nil {
			return "", err
		}
		var job domain.Job
		if err := json.Unmarshal(raw, &job); err != nil {
			return "", err
		}
		s.sawCancelled = job.State == domain.JobCancelled
		s.actionKey = poolID + ":" + attemptID
	}
	return s.AttemptOfferStore.ActivateAttemptCancellation(ctx, poolID, attemptID, jobID, pin)
}

func TestPutJobCancellationActivatesPostCommitWithoutPreCommitPending(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, err := h.ids.NewEntityID(domain.KindPool)
	if err != nil {
		t.Fatal(err)
	}
	sourceID, err := h.ids.NewEntityID(domain.KindSource)
	if err != nil {
		t.Fatal(err)
	}
	profileID, err := h.ids.NewEntityID(domain.KindExecutionProfile)
	if err != nil {
		t.Fatal(err)
	}
	job := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "cancel-active", "t-cancel", domain.JobDispatching)
	attemptID := dispatchAttemptID(job.ID)
	probe := &cancellationOrderStore{
		AttemptOfferStore: h.store,
		entities:          h.store,
		jobID:             job.ID,
		attemptID:         attemptID,
	}
	h.svc.deps.Attempts = probe

	cancelled := job
	cancelled.State = domain.JobCancelled
	updated, revision, err := h.svc.PutJob(ctx, job.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, cancelled)
	if err != nil {
		t.Fatal(err)
	}
	if revision != 2 || updated.State != domain.JobCancelled {
		t.Fatalf("put revision=%d state=%s, want cancelled revision 2", revision, updated.State)
	}
	if probe.sawPendingWhileActive {
		t.Fatal("pre-commit pending cancellation must not be enqueued before canonical commit")
	}
	if probe.actionKey == "" {
		t.Fatal("cancellation propagation was not activated")
	}
	if !probe.sawCancelled {
		t.Fatal("runner-visible cancellation was not activated after the canonical cancellation committed")
	}
	if !h.store.poolCancelActive[probe.actionKey] {
		t.Fatalf("pool cancellation %q is not active after commit", probe.actionKey)
	}
}

func newCancelJobFixtureIDs(t *testing.T, h *testControlHarness) (string, string, string) {
	t.Helper()
	poolID, err := h.ids.NewEntityID(domain.KindPool)
	if err != nil {
		t.Fatal(err)
	}
	sourceID, err := h.ids.NewEntityID(domain.KindSource)
	if err != nil {
		t.Fatal(err)
	}
	profileID, err := h.ids.NewEntityID(domain.KindExecutionProfile)
	if err != nil {
		t.Fatal(err)
	}
	return poolID, sourceID, profileID
}

func TestCancelJobActiveTransitionsFencesAndReleasesAdmissionCounters(t *testing.T) {
	for _, state := range []domain.JobState{domain.JobQueued, domain.JobDispatching, domain.JobRunning, domain.JobReconciling} {
		t.Run(string(state), func(t *testing.T) {
			h := newTestControlHarness(t)
			ctx := context.Background()
			poolID, sourceID, profileID := newCancelJobFixtureIDs(t, h)
			tenant := "t-cancel-" + string(state)
			job := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "cancel-"+string(state), tenant, state)
			attemptID := dispatchAttemptID(job.ID)
			probe := &cancellationOrderStore{
				AttemptOfferStore: h.store,
				entities:          h.store,
				jobID:             job.ID,
				attemptID:         attemptID,
			}
			h.svc.deps.Attempts = probe

			got, rev, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "cancel-" + string(state)}, job.ID)
			if err != nil {
				t.Fatalf("CancelJob(%s): %v", state, err)
			}
			if rev != 2 || got.State != domain.JobCancelled || got.Revision != 2 {
				t.Fatalf("CancelJob(%s) = state=%s rev=%d jobRev=%d, want cancelled rev 2", state, got.State, rev, got.Revision)
			}
			if probe.sawPendingWhileActive {
				t.Fatalf("pre-commit pending cancellation must not be enqueued while job was %s", state)
			}
			if !probe.sawCancelled || !h.store.poolCancelActive[probe.actionKey] {
				t.Fatalf("attempt cancellation was not activated after commit for %s", state)
			}
			if h.store.jobAdm[tenant]["queued"] != 0 || h.store.jobAdm[tenant]["active"] != 0 {
				t.Fatalf("tenant admission counters = %+v, want queued=0 active=0", h.store.jobAdm[tenant])
			}
			stored, storedRev, err := h.svc.GetJob(ctx, job.ID)
			if err != nil || storedRev != 2 || stored.State != domain.JobCancelled {
				t.Fatalf("stored job = %+v rev=%d err=%v, want preserved cancelled job rev 2", stored, storedRev, err)
			}
		})
	}
}

func TestCancelJobIdempotentReplayAlreadyCancelledTerminalConflictAndNotFound(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := newCancelJobFixtureIDs(t, h)

	active := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "cancel-replay", "t-replay", domain.JobRunning)
	first, firstRev, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "idem-cancel-1"}, active.ID)
	if err != nil || firstRev != 2 || first.State != domain.JobCancelled {
		t.Fatalf("first CancelJob = state=%s rev=%d err=%v", first.State, firstRev, err)
	}
	replayed, replayRev, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "idem-cancel-1"}, active.ID)
	if err != nil || replayRev != firstRev || replayed.State != domain.JobCancelled || replayed.Revision != first.Revision {
		t.Fatalf("replayed CancelJob = state=%s rev=%d err=%v, want exact original rev %d", replayed.State, replayRev, err, firstRev)
	}
	again, againRev, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "idem-cancel-2"}, active.ID)
	if err != nil || againRev != 2 || again.State != domain.JobCancelled {
		t.Fatalf("already-cancelled CancelJob = state=%s rev=%d err=%v, want 200 rev 2", again.State, againRev, err)
	}

	for _, terminal := range []domain.JobState{domain.JobSucceeded, domain.JobFailed} {
		job := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "cancel-"+string(terminal), "t-term", domain.JobRunning)
		done := job
		done.State = terminal
		if _, _, err := h.svc.PutJob(ctx, job.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, done); err != nil {
			t.Fatalf("PutJob(%s): %v", terminal, err)
		}
		_, _, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "idem-term-" + string(terminal)}, job.ID)
		ce, ok := AsControlError(err)
		if !ok || ce.StatusHint != 409 || ce.Code != ErrCodeStateConflict {
			t.Fatalf("CancelJob(%s) err=%v, want 409 ERR_STATE_CONFLICT", terminal, err)
		}
	}

	missingID, err := h.ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "idem-missing"}, missingID)
	ce, ok := AsControlError(err)
	if !ok || ce.StatusHint != 404 || ce.Code != ErrCodeNotFound {
		t.Fatalf("CancelJob(missing) err=%v, want 404 ERR_NOT_FOUND", err)
	}

	_, _, err = h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "idem-bad"}, "not-a-job-id")
	ce, ok = AsControlError(err)
	if !ok || ce.StatusHint != 400 || ce.Code != ErrCodeBadRequest {
		t.Fatalf("CancelJob(invalid) err=%v, want 400 ERR_BAD_REQUEST", err)
	}
}

func TestCancelJobDryRunDoesNotMutateOrPropagate(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := newCancelJobFixtureIDs(t, h)
	job := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "cancel-dry-run", "t-dry", domain.JobQueued)

	simulated, rev, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "idem-dry", DryRun: true}, job.ID)
	if err != nil {
		t.Fatalf("CancelJob dry-run: %v", err)
	}
	if rev != 2 || simulated.State != domain.JobCancelled {
		t.Fatalf("dry-run = state=%s rev=%d, want cancelled rev 2", simulated.State, rev)
	}
	stored, storedRev, err := h.svc.GetJob(ctx, job.ID)
	if err != nil || storedRev != 1 || stored.State != domain.JobQueued {
		t.Fatalf("stored after dry-run = state=%s rev=%d err=%v, want queued rev 1", stored.State, storedRev, err)
	}
	actionKey := poolID + ":" + dispatchAttemptID(job.ID)
	if h.store.poolCancelPending[actionKey] || h.store.poolCancelActive[actionKey] {
		t.Fatalf("dry-run unexpectedly enqueued or activated cancellation propagation for %q", actionKey)
	}
}

type failOnceActivateStore struct {
	AttemptOfferStore
	failErr error
	calls   int
}

func (f *failOnceActivateStore) ActivateAttemptCancellation(ctx context.Context, poolID, attemptID, jobID string, pin redisstore.Pin) (string, error) {
	f.calls++
	if f.failErr != nil {
		err := f.failErr
		f.failErr = nil
		return "", err
	}
	return f.AttemptOfferStore.ActivateAttemptCancellation(ctx, poolID, attemptID, jobID, pin)
}

func TestPublishMutationJournalsReplaysPostCommitJobCancellation(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := newCancelJobFixtureIDs(t, h)
	job := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "cancel-crash", "t-crash", domain.JobRunning)
	attemptID := dispatchAttemptID(job.ID)
	actionKey := poolID + ":" + attemptID

	flaky := &failOnceActivateStore{
		AttemptOfferStore: h.store,
		failErr:           errors.New("transient pool timeout"),
	}
	h.svc.deps.Attempts = flaky

	cancelled := job
	cancelled.State = domain.JobCancelled
	if _, _, err := h.svc.PutJob(ctx, job.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, cancelled); err == nil {
		t.Fatal("PutJob succeeded despite post-commit activation failure")
	}
	stored, rev, err := h.svc.GetJob(ctx, job.ID)
	if err != nil || rev != 2 || stored.State != domain.JobCancelled {
		t.Fatalf("stored job after crash = state=%s rev=%d err=%v, want committed cancelled rev 2", stored.State, rev, err)
	}
	if h.store.poolCancelActive[actionKey] {
		t.Fatal("cancellation should not be active before journal replay")
	}
	pending, err := h.store.PendingEntityJournals(ctx, domain.KindJob, 10)
	if err != nil || len(pending) != 1 {
		t.Fatalf("pending job journals = %d err=%v, want 1", len(pending), err)
	}

	published, err := h.svc.PublishMutationJournals(ctx, 10)
	if err != nil || published != 1 {
		t.Fatalf("PublishMutationJournals = %d err=%v, want 1", published, err)
	}
	if !h.store.poolCancelActive[actionKey] {
		t.Fatalf("PublishMutationJournals did not replay cancellation activation for %q", actionKey)
	}
	if flaky.calls != 2 {
		t.Fatalf("ActivateAttemptCancellation calls = %d, want 2 (initial fail + journal replay)", flaky.calls)
	}
	pending, err = h.store.PendingEntityJournals(ctx, domain.KindJob, 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("pending job journals after replay = %d err=%v, want 0", len(pending), err)
	}
}

func TestCancelQueuedJobAllowsPoolDeletion(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	job := persistJobFixtureForTenant(t, h, pool.ID, src.ID, prf.ID, "cancel-queued-delete-pool", "t-del", domain.JobQueued)

	if _, _, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "cancel-queued-pool"}, job.ID); err != nil {
		t.Fatalf("CancelJob(queued): %v", err)
	}
	if err := h.svc.DeletePool(ctx, pool.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}); err != nil {
		t.Fatalf("DeletePool after cancelling queued job failed: %v", err)
	}
}
