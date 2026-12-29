package control

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func newJobFixtureDeps(t *testing.T, h *testControlHarness) (poolID, sourceID, profileID string) {
	t.Helper()
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	return pool.ID, src.ID, prf.ID
}

func TestCancelJobActiveFencesLeaseReleasesCountersAndReplays(t *testing.T) {
	for _, state := range []domain.JobState{domain.JobQueued, domain.JobDispatching, domain.JobRunning, domain.JobReconciling} {
		t.Run(string(state), func(t *testing.T) {
			h := newTestControlHarness(t)
			ctx := context.Background()
			poolID, sourceID, profileID := newJobFixtureDeps(t, h)

			job := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "orig-"+string(state), "t-cancel", state)
			attemptID := dispatchAttemptID(job.ID)
			probe := &cancellationOrderStore{
				AttemptOfferStore: h.store,
				entities:          h.store,
				jobID:             job.ID,
				attemptID:         attemptID,
			}
			h.svc.deps.Attempts = probe

			cancelled, rev, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "cancel-k1"}, job.ID)
			if err != nil {
				t.Fatalf("CancelJob(%s): %v", state, err)
			}
			if rev != 2 || cancelled.State != domain.JobCancelled {
				t.Fatalf("CancelJob rev=%d state=%s; want rev=2 state=cancelled", rev, cancelled.State)
			}
			if probe.sawPendingWhileActive {
				t.Fatal("pre-commit pending cancellation must not be enqueued before committing cancelled state")
			}
			if !probe.sawCancelled || !h.store.poolCancelActive[probe.actionKey] {
				t.Fatal("attempt cancellation was not activated after commit")
			}
			if queued, running, err := h.svc.countTenantJobs(ctx, "t-cancel"); err != nil || queued != 0 || running != 0 {
				t.Fatalf("tenant jobs after cancel queued=%d running=%d err=%v; want 0, 0", queued, running, err)
			}
			// Job record must be preserved (not deleted).
			stored, storedRev, err := h.svc.GetJob(ctx, job.ID)
			if err != nil || storedRev != 2 || stored.State != domain.JobCancelled {
				t.Fatalf("stored job=%+v rev=%d err=%v; want preserved cancelled job", stored, storedRev, err)
			}

			// Replay with the same Idempotency-Key returns the exact committed outcome.
			replayed, replayRev, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "cancel-k1"}, job.ID)
			if err != nil {
				t.Fatalf("replay CancelJob: %v", err)
			}
			if replayRev != 2 || replayed.ID != cancelled.ID || replayed.State != domain.JobCancelled {
				t.Fatalf("replay=%+v rev=%d; want rev=2 cancelled", replayed, replayRev)
			}

			// Cancelling an already-cancelled job with a new key is idempotent (200 OK).
			again, againRev, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "cancel-k2"}, job.ID)
			if err != nil {
				t.Fatalf("second cancel with new key: %v", err)
			}
			if againRev != 2 || again.State != domain.JobCancelled {
				t.Fatalf("second cancel rev=%d state=%s; want rev=2 cancelled", againRev, again.State)
			}
		})
	}
}

func persistTerminalJobFixture(t *testing.T, h *testControlHarness, poolID, sourceID, profileID, key, tenantID string, state domain.JobState) domain.Job {
	t.Helper()
	id, err := h.ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	now := h.clock.Now().UTC()
	job := domain.Job{
		Envelope: domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID: tenantID, PoolID: poolID, SourceID: sourceID, ProfileID: profileID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
		EstimatedUnits: 1, IdempotencyKey: key, State: state,
	}
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.store.Create(context.Background(), domain.KindJob, raw); err != nil {
		t.Fatal(err)
	}
	return job
}

func TestCancelJobRejectsTerminalStatesAndUnknownID(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	for _, state := range []domain.JobState{domain.JobSucceeded, domain.JobFailed} {
		job := persistTerminalJobFixture(t, h, poolID, sourceID, profileID, "term-"+string(state), "t-term", state)
		_, _, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "cancel-" + string(state)}, job.ID)
		ce, ok := AsControlError(err)
		if !ok || ce.StatusHint != 409 {
			t.Fatalf("CancelJob(%s) err=%v; want 409 Conflict", state, err)
		}
	}

	missingID, err := h.ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "cancel-missing"}, missingID)
	if ce, ok := AsControlError(err); !ok || ce.StatusHint != 404 {
		t.Fatalf("CancelJob(missing) err=%v; want 404 Not Found", err)
	}
}

func TestCancelJobDryRunDoesNotPersist(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	job := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "dry-cancel", "t-dry", domain.JobRunning)
	preview, rev, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "dry-k1", DryRun: true}, job.ID)
	if err != nil {
		t.Fatalf("CancelJob dry_run: %v", err)
	}
	if rev != 2 || preview.State != domain.JobCancelled {
		t.Fatalf("dry_run preview rev=%d state=%s; want rev=2 cancelled", rev, preview.State)
	}
	stored, storedRev, err := h.svc.GetJob(ctx, job.ID)
	if err != nil || storedRev != 1 || stored.State != domain.JobRunning {
		t.Fatalf("dry_run mutated stored job: rev=%d state=%s err=%v", storedRev, stored.State, err)
	}
}

func TestRetryJobTerminalStatesAndIdempotentReplay(t *testing.T) {
	for _, state := range []domain.JobState{domain.JobFailed, domain.JobCancelled, domain.JobSucceeded} {
		t.Run(string(state), func(t *testing.T) {
			h := newTestControlHarness(t)
			ctx := context.Background()
			seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
			poolID, sourceID, profileID := newJobFixtureDeps(t, h)

			source := persistTerminalJobFixture(t, h, poolID, sourceID, profileID, "src-"+string(state), "t-retry", state)
			retried, rev, err := h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-k1"}, source.ID, RetryJobOverrides{})
			if err != nil {
				t.Fatalf("RetryJob(%s): %v", state, err)
			}
			if rev != 1 || retried.State != domain.JobQueued {
				t.Fatalf("RetryJob rev=%d state=%s; want rev=1 queued", rev, retried.State)
			}
			if retried.ID == source.ID {
				t.Fatalf("RetryJob reused source id %q", source.ID)
			}
			if retried.RetryOfJobID == nil || *retried.RetryOfJobID != source.ID {
				t.Fatalf("RetryOfJobID=%v; want %q", retried.RetryOfJobID, source.ID)
			}
			if retried.PoolID != source.PoolID || retried.SourceID != source.SourceID || retried.ProfileID != source.ProfileID || retried.TenantID != source.TenantID {
				t.Fatalf("retried job did not clone immutable spec: got=%+v want source=%+v", retried, source)
			}

			// Replaying with the same Idempotency-Key returns the exact same created job.
			replayed, replayRev, err := h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-k1"}, source.ID, RetryJobOverrides{})
			if err != nil {
				t.Fatalf("replay RetryJob: %v", err)
			}
			if replayRev != 1 || replayed.ID != retried.ID {
				t.Fatalf("replay id=%q rev=%d; want id=%q rev=1", replayed.ID, replayRev, retried.ID)
			}
		})
	}
}

func TestRetryJobRejectsActiveStatesAndEnforcesQuotasAndCDFreshness(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	// Active jobs cannot be retried.
	for _, state := range []domain.JobState{domain.JobQueued, domain.JobDispatching, domain.JobRunning, domain.JobReconciling} {
		active := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "act-"+string(state), "t-active", state)
		_, _, err := h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-act-" + string(state)}, active.ID, RetryJobOverrides{})
		if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 {
			t.Fatalf("RetryJob(%s) err=%v; want 409 Conflict", state, err)
		}
	}

	// Enforce tenant quota on retry.
	_, _, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "tq-retry"}, domain.TenantQuota{
		TenantID:            "t-quota",
		MaxQueuedJobs:       1,
		MaxConcurrentJobs:   1,
		MaxBurstSpendUSD24h: 100,
		MaxAPIRPS:           100,
		MaxActiveWSStreams:  10,
	})
	if err != nil {
		t.Fatal(err)
	}
	failed := persistTerminalJobFixture(t, h, poolID, sourceID, profileID, "q-failed", "t-quota", domain.JobFailed)
	if _, _, err := h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-q1"}, failed.ID, RetryJobOverrides{}); err != nil {
		t.Fatalf("first retry within quota failed: %v", err)
	}
	_, _, err = h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-q2"}, failed.ID, RetryJobOverrides{})
	if ce, ok := AsControlError(err); !ok || ce.StatusHint != 429 || ce.Code != ErrCodeQuotaExceeded {
		t.Fatalf("second retry over quota err=%v; want 429 %s", err, ErrCodeQuotaExceeded)
	}

	// Enforce CD freshness fail-closed (422) when retrying a stale CD job.
	staleCDID, err := h.ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	now := h.clock.Now().UTC()
	staleCD := domain.Job{
		Envelope:       domain.Envelope{ID: staleCDID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID:       "t-cd",
		PoolID:         poolID,
		SourceID:       sourceID,
		ProfileID:      profileID,
		Priority:       1,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffCD,
		EstimatedUnits: 1,
		IdempotencyKey: "cd-stale",
		State:          domain.JobFailed,
		Impact: &domain.JobImpact{
			WorkloadID:        "deploy-api",
			WorkloadVersion:   "1",
			Repo:              "GroepOnline/Smart-load-orchestra",
			HeadSHA:           strings.Repeat("a", 40),
			CurrentHeadSHA:    strings.Repeat("b", 40),
			TreeSHA:           strings.Repeat("c", 40),
			Command:           "deploy",
			LockfileDigest:    "sha256:" + strings.Repeat("1", 64),
			Platform:          "linux/amd64",
			PolicyDigest:      "sha256:" + strings.Repeat("2", 64),
			ScanFreshnessSec:  10,
			ScannedAt:         now,
			DependencyClosure: []domain.ImpactDependency{},
		},
	}
	staleRaw, err := json.Marshal(staleCD)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.store.Create(ctx, domain.KindJob, staleRaw); err != nil {
		t.Fatal(err)
	}

	_, _, err = h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-cd-stale"}, staleCD.ID, RetryJobOverrides{})
	if ce, ok := AsControlError(err); !ok || ce.StatusHint != 422 {
		t.Fatalf("RetryJob(stale CD) err=%v; want 422 Unprocessable Entity", err)
	}

	// Enforce expected_dispatch_mode mismatch (409) and dry_run.
	wrongMode := domain.DispatchLive
	_, _, err = h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-mode", ExpectedDispatchMode: &wrongMode}, failed.ID, RetryJobOverrides{})
	if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 {
		t.Fatalf("RetryJob(wrong dispatch mode) err=%v; want 409 Conflict", err)
	}

	drySource := persistTerminalJobFixture(t, h, poolID, sourceID, profileID, "dry-src", "t-dry-retry", domain.JobCancelled)
	preview, rev, err := h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-dry", DryRun: true}, drySource.ID, RetryJobOverrides{})
	if err != nil {
		t.Fatalf("RetryJob dry_run: %v", err)
	}
	if rev != 1 || preview.RetryOfJobID == nil || *preview.RetryOfJobID != drySource.ID {
		t.Fatalf("dry_run retry preview=%+v rev=%d", preview, rev)
	}
	if _, _, err := h.svc.GetJob(ctx, preview.ID); err == nil {
		t.Fatalf("dry_run retry persisted job %q", preview.ID)
	}
}

func TestRetryJobReplaySucceedsAfterSourceDeleted(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	source := persistTerminalJobFixture(t, h, poolID, sourceID, profileID, "src-del", "t-retry-del", domain.JobFailed)
	retried, rev, err := h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-del-k1"}, source.ID, RetryJobOverrides{})
	if err != nil {
		t.Fatalf("RetryJob: %v", err)
	}
	if rev != 1 || retried.RetryOfJobID == nil || *retried.RetryOfJobID != source.ID {
		t.Fatalf("RetryJob=%+v rev=%d", retried, rev)
	}

	ifMatch := domain.ETag(1)
	if err := h.svc.DeleteJob(ctx, source.ID, MutateOptions{Precondition: Precondition{IfMatch: &ifMatch}}); err != nil {
		t.Fatalf("DeleteJob(source): %v", err)
	}

	replayed, replayRev, err := h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-del-k1"}, source.ID, RetryJobOverrides{})
	if err != nil {
		t.Fatalf("RetryJob replay after source delete: %v", err)
	}
	if replayRev != 1 || replayed.ID != retried.ID {
		t.Fatalf("replay id=%q rev=%d; want id=%q rev=1", replayed.ID, replayRev, retried.ID)
	}
}

type failJobSaveStore struct {
	*memStore
	failRemaining int
	onFail        func(remaining int)
}

func (s *failJobSaveStore) SaveJobAdmissionWithJournal(ctx context.Context, raw json.RawMessage, ifMatch int64, tenantID, prevClass, nextClass, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) (int64, error) {
	if s.failRemaining > 0 {
		s.failRemaining--
		if s.onFail != nil {
			s.onFail(s.failRemaining)
		}
		return 0, redisstore.ErrRevisionMismatch
	}
	return s.memStore.SaveJobAdmissionWithJournal(ctx, raw, ifMatch, tenantID, prevClass, nextClass, mutationID, journal, journalTTL, lifecycle)
}

func TestCancelJobReleasesIdempotencyKeyOnCASExhaustion(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	job := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "cas-exhaust", "t-cas", domain.JobRunning)
	failingStore := &failJobSaveStore{memStore: h.store, failRemaining: 3}
	h.svc.deps.Aux = failingStore

	_, _, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "cancel-cas-k1"}, job.ID)
	if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 {
		t.Fatalf("CancelJob under persistent CAS conflict err=%v; want 409 Conflict", err)
	}

	// Because CAS exhaustion occurred before any side effect, retrying with the
	// same Idempotency-Key must succeed instead of being stuck inflight.
	cancelled, rev, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "cancel-cas-k1"}, job.ID)
	if err != nil {
		t.Fatalf("CancelJob retry with same key after CAS exhaustion: %v", err)
	}
	if rev != 2 || cancelled.State != domain.JobCancelled {
		t.Fatalf("CancelJob retry rev=%d state=%s; want rev=2 cancelled", rev, cancelled.State)
	}
}

func TestCancelJobRespectsConfiguredAndPolicyRetryBudget(t *testing.T) {
	h := newTestControlHarness(t, func(cfg *Config, _ *Dependencies) {
		cfg.JobCancellationMaxAttempts = 2
	})
	ctx := context.Background()
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	job1 := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "budget-cfg", "t-budget", domain.JobRunning)
	h.svc.deps.Aux = &failJobSaveStore{memStore: h.store, failRemaining: 2}
	if _, _, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "cancel-budget-1"}, job1.ID); err == nil {
		t.Fatal("CancelJob succeeded despite 2 conflicts with configured budget 2")
	}

	// Active PlatformPolicy limits["job_cancellation_max_attempts"] overrides the service config budget.
	h.svc.deps.Aux = h.store
	pol := seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	pol.Limits = append(pol.Limits, domain.Limit{Name: "job_cancellation_max_attempts", Value: 4, Unit: "attempts"})
	ifMatch := domain.ETag(pol.Revision)
	if _, _, err := h.svc.PutPlatformPolicy(ctx, MutateOptions{Precondition: Precondition{IfMatch: &ifMatch}}, pol); err != nil {
		t.Fatalf("PutPlatformPolicy: %v", err)
	}

	job2 := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "budget-pol", "t-budget", domain.JobRunning)
	h.svc.deps.Aux = &failJobSaveStore{memStore: h.store, failRemaining: 3}
	cancelled, rev, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "cancel-budget-2"}, job2.ID)
	if err != nil {
		t.Fatalf("CancelJob with policy budget 4 and 3 conflicts: %v", err)
	}
	if rev != 2 || cancelled.State != domain.JobCancelled {
		t.Fatalf("CancelJob rev=%d state=%s; want rev=2 cancelled", rev, cancelled.State)
	}
}

func TestCancelJobFinalRereadLateCancellationSucceeds(t *testing.T) {
	h := newTestControlHarness(t, func(cfg *Config, _ *Dependencies) {
		cfg.JobCancellationMaxAttempts = 2
	})
	ctx := context.Background()
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	job := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "late-cancel", "t-late", domain.JobRunning)
	h.svc.deps.Aux = &failJobSaveStore{
		memStore:      h.store,
		failRemaining: 2,
		onFail: func(remaining int) {
			if remaining != 0 {
				return
			}
			// Another caller cancels the job right before the final reread.
			done := job
			done.State = domain.JobCancelled
			done.Revision = 2
			raw, err := json.Marshal(done)
			if err != nil {
				t.Errorf("marshal cancelled job: %v", err)
				return
			}
			if _, err := h.store.Save(ctx, domain.KindJob, raw, 1); err != nil {
				t.Errorf("commit concurrent cancellation: %v", err)
			}
		},
	}

	got, rev, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "cancel-late-k1"}, job.ID)
	if err != nil {
		t.Fatalf("CancelJob should return cancelled job on final reread, got err=%v", err)
	}
	if rev != 2 || got.State != domain.JobCancelled {
		t.Fatalf("CancelJob rev=%d state=%s; want rev=2 cancelled", rev, got.State)
	}
}

func TestCancelJobRetryRaceTerminalStateAbortsIdempotencyRecord(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	job := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "race-term", "t-race", domain.JobRunning)
	h.svc.deps.Aux = &failJobSaveStore{
		memStore:      h.store,
		failRemaining: 1,
		onFail: func(_ int) {
			// Another caller completes the job as succeeded during the CAS retry race.
			done := job
			done.State = domain.JobSucceeded
			done.Revision = 2
			raw, err := json.Marshal(done)
			if err != nil {
				t.Errorf("marshal succeeded job: %v", err)
				return
			}
			if _, err := h.store.Save(ctx, domain.KindJob, raw, 1); err != nil {
				t.Errorf("commit concurrent completion: %v", err)
			}
		},
	}

	_, _, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "cancel-race-k1"}, job.ID)
	ce, ok := AsControlError(err)
	if !ok || ce.StatusHint != 409 || ce.Code != ErrCodeStateConflict || !strings.Contains(ce.Error(), "terminal state") {
		t.Fatalf("CancelJob retry-race terminal err=%v; want 409 terminal-state conflict", err)
	}

	// The retry-race terminal-state conflict must be marked beforeSideEffects so
	// runIdempotent aborts the inflight record instead of leaving it stuck.
	_, _, replayErr := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "cancel-race-k1"}, job.ID)
	ce2, ok := AsControlError(replayErr)
	if !ok || ce2.StatusHint != 409 || ce2.Code != ErrCodeStateConflict || !strings.Contains(ce2.Error(), "terminal state") {
		t.Fatalf("CancelJob retry with same key err=%v; want clean 409 terminal-state conflict (not stuck inflight)", replayErr)
	}
}

type failPolicyScanStore struct {
	*memStore
	policyErr error
}

func (s *failPolicyScanStore) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	if kind == domain.KindPlatformPolicy && s.policyErr != nil {
		return nil, "", s.policyErr
	}
	return s.memStore.Scan(ctx, kind, cursor, limit)
}

func TestCancelJobPropagatesPolicyLoadError(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	job := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "pol-err", "t-pol-err", domain.JobRunning)
	errPolicyLoad := errors.New("injected policy store outage")
	policyStore := &failPolicyScanStore{memStore: h.store, policyErr: errPolicyLoad}
	h.svc.deps.Entities = policyStore

	_, _, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "cancel-pol-err-k1"}, job.ID)
	if !errors.Is(err, errPolicyLoad) {
		t.Fatalf("CancelJob under policy store outage err=%v; want injected policy store error", err)
	}

	// Job must remain uncancelled because cancellation failed before writing.
	current, rev, err := h.svc.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("GetJob after policy load failure: %v", err)
	}
	if rev != 1 || current.State != domain.JobRunning {
		t.Fatalf("job after policy load failure rev=%d state=%s; want rev=1 running", rev, current.State)
	}

	// Once the policy store recovers, retrying with the same Idempotency-Key must
	// succeed because the pre-write policy load failure aborted the inflight key.
	policyStore.policyErr = nil
	cancelled, rev, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "cancel-pol-err-k1"}, job.ID)
	if err != nil {
		t.Fatalf("CancelJob retry after policy store recovery: %v", err)
	}
	if rev != 2 || cancelled.State != domain.JobCancelled {
		t.Fatalf("CancelJob retry rev=%d state=%s; want rev=2 cancelled", rev, cancelled.State)
	}
}

type failOnceMarkPoolJobMetaStore struct {
	*memStore
	failed bool
	err    error
}

func (s *failOnceMarkPoolJobMetaStore) MarkPoolJobMeta(ctx context.Context, poolID, jobID string) error {
	if !s.failed {
		s.failed = true
		return s.err
	}
	return s.memStore.MarkPoolJobMeta(ctx, poolID, jobID)
}

type failOnceOfferAttemptStore struct {
	AttemptOfferStore
	failed bool
	err    error
}

func (s *failOnceOfferAttemptStore) OfferAttempt(ctx context.Context, in redisstore.OfferAttemptInput, pin redisstore.Pin) (redisstore.OfferedAttempt, error) {
	if !s.failed {
		s.failed = true
		return redisstore.OfferedAttempt{}, s.err
	}
	return s.AttemptOfferStore.OfferAttempt(ctx, in, pin)
}

func findRetriedJobID(t *testing.T, h *testControlHarness, sourceID string) string {
	t.Helper()
	page, err := h.svc.ListJobs(context.Background(), JobListFilter{}, "", 50)
	if err != nil {
		t.Fatalf("ListJobs: %v", err)
	}
	for _, job := range page.Items {
		if job.RetryOfJobID != nil && *job.RetryOfJobID == sourceID {
			return job.ID
		}
	}
	t.Fatalf("expected persisted retried job for source %q", sourceID)
	return ""
}

func countJobEvents(h *testControlHarness, eventType, jobID string) []domain.Event {
	var matched []domain.Event
	for _, ev := range h.store.outboxEvents(eventType) {
		if ev.Data["job_id"] == jobID {
			matched = append(matched, ev)
		}
	}
	return matched
}

func TestRetryJobRecoversPoolMetaAndDispatchAfterMarkPoolJobMetaFailure(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	source := persistTerminalJobFixture(t, h, poolID, sourceID, profileID, "src-rec-meta", "t-rec-meta", domain.JobFailed)
	errMeta := errors.New("injected MarkPoolJobMeta failure")
	h.svc.deps.Aux = &failOnceMarkPoolJobMetaStore{memStore: h.store, err: errMeta}

	newPrio := int64(42)
	opts := MutateOptions{IdempotencyKey: "retry-rec-meta"}
	override := RetryJobOverrides{Priority: &newPrio}
	if _, _, err := h.svc.RetryJob(ctx, opts, source.ID, override); !errors.Is(err, errMeta) {
		t.Fatalf("first RetryJob err=%v; want %v", err, errMeta)
	}

	clonedID := findRetriedJobID(t, h, source.ID)
	if has, err := h.store.HasPoolJobMeta(ctx, poolID, clonedID); err != nil || has {
		t.Fatalf("HasPoolJobMeta before recovery=(%v, %v); want (false, nil)", has, err)
	}
	if got := countJobEvents(h, "job.queued", clonedID); len(got) != 0 {
		t.Fatalf("job.queued events before recovery=%d; want 0", len(got))
	}
	if _, _, err := h.store.Load(ctx, domain.KindAttempt, dispatchAttemptID(clonedID)); !errors.Is(err, redisstore.ErrNotFound) {
		t.Fatalf("attempt before recovery err=%v; want ErrNotFound", err)
	}

	h.clock.Advance(h.svc.cfg.IdemInflightTTL + time.Second)

	retried, rev, err := h.svc.RetryJob(ctx, opts, source.ID, override)
	if err != nil {
		t.Fatalf("recovery RetryJob: %v", err)
	}
	if rev != 1 || retried.ID != clonedID || retried.Priority != newPrio {
		t.Fatalf("recovered job=%+v rev=%d; want id=%q rev=1 priority=%d", retried, rev, clonedID, newPrio)
	}
	if has, err := h.store.HasPoolJobMeta(ctx, poolID, clonedID); err != nil || !has {
		t.Fatalf("HasPoolJobMeta after recovery=(%v, %v); want (true, nil)", has, err)
	}
	queuedEvents := countJobEvents(h, "job.queued", clonedID)
	if len(queuedEvents) != 1 {
		t.Fatalf("job.queued events after recovery=%d; want 1", len(queuedEvents))
	}
	if queuedEvents[0].Data["retry_of_job_id"] != source.ID {
		t.Fatalf("job.queued retry_of_job_id=%v; want %q", queuedEvents[0].Data["retry_of_job_id"], source.ID)
	}
	if fields, ok := queuedEvents[0].Data["override_fields"].([]string); !ok || len(fields) != 1 || fields[0] != "priority" {
		t.Fatalf("job.queued override_fields=%#v; want [priority]", queuedEvents[0].Data["override_fields"])
	}
	attemptRaw, _, err := h.store.Load(ctx, domain.KindAttempt, dispatchAttemptID(clonedID))
	if err != nil {
		t.Fatalf("dispatched attempt missing after recovery: %v", err)
	}
	var attempt domain.Attempt
	if err := json.Unmarshal(attemptRaw, &attempt); err != nil {
		t.Fatalf("unmarshal attempt: %v", err)
	}
	if attempt.JobID != clonedID || attempt.State != domain.AttemptOffered {
		t.Fatalf("recovered attempt=%+v; want job=%q offered", attempt, clonedID)
	}
	if got := countJobEvents(h, "attempt.offered", clonedID); len(got) != 1 {
		t.Fatalf("attempt.offered events after recovery=%d; want 1", len(got))
	}

	replayed, replayRev, err := h.svc.RetryJob(ctx, opts, source.ID, override)
	if err != nil {
		t.Fatalf("replay RetryJob after recovery: %v", err)
	}
	if replayRev != 1 || replayed.ID != clonedID {
		t.Fatalf("replay=%+v rev=%d; want id=%q rev=1", replayed, replayRev, clonedID)
	}
	if got := countJobEvents(h, "job.queued", clonedID); len(got) != 1 {
		t.Fatalf("job.queued events after replay=%d; want 1", len(got))
	}
	if got := countJobEvents(h, "attempt.offered", clonedID); len(got) != 1 {
		t.Fatalf("attempt.offered events after replay=%d; want 1", len(got))
	}
}

func TestRetryJobRecoversDispatchAfterOfferAttemptFailure(t *testing.T) {
	h := newTestControlHarness(t, func(cfg *Config, _ *Dependencies) {
		cfg.IdemInflightTTL = 5 * time.Second
	})
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	source := persistTerminalJobFixture(t, h, poolID, sourceID, profileID, "src-rec-disp", "t-rec-disp", domain.JobFailed)
	errDispatch := errors.New("injected OfferAttempt failure")
	h.svc.deps.Attempts = &failOnceOfferAttemptStore{AttemptOfferStore: h.store, err: errDispatch}

	opts := MutateOptions{IdempotencyKey: "retry-rec-dispatch"}
	if _, _, err := h.svc.RetryJob(ctx, opts, source.ID); !errors.Is(err, errDispatch) {
		t.Fatalf("first RetryJob err=%v; want %v", err, errDispatch)
	}

	clonedID := findRetriedJobID(t, h, source.ID)
	if has, err := h.store.HasPoolJobMeta(ctx, poolID, clonedID); err != nil || !has {
		t.Fatalf("HasPoolJobMeta before recovery=(%v, %v); want (true, nil)", has, err)
	}
	if got := countJobEvents(h, "job.queued", clonedID); len(got) != 1 {
		t.Fatalf("job.queued events before recovery=%d; want 1", len(got))
	}
	if _, _, err := h.store.Load(ctx, domain.KindAttempt, dispatchAttemptID(clonedID)); !errors.Is(err, redisstore.ErrNotFound) {
		t.Fatalf("attempt before recovery err=%v; want ErrNotFound", err)
	}

	h.clock.Advance(h.svc.cfg.IdemInflightTTL + time.Second)

	retried, rev, err := h.svc.RetryJob(ctx, opts, source.ID)
	if err != nil {
		t.Fatalf("recovery RetryJob: %v", err)
	}
	if rev != 1 || retried.ID != clonedID {
		t.Fatalf("recovered job=%+v rev=%d; want id=%q rev=1", retried, rev, clonedID)
	}
	attemptRaw, _, err := h.store.Load(ctx, domain.KindAttempt, dispatchAttemptID(clonedID))
	if err != nil {
		t.Fatalf("dispatched attempt missing after recovery: %v", err)
	}
	var attempt domain.Attempt
	if err := json.Unmarshal(attemptRaw, &attempt); err != nil {
		t.Fatalf("unmarshal attempt: %v", err)
	}
	if attempt.JobID != clonedID || attempt.State != domain.AttemptOffered {
		t.Fatalf("recovered attempt=%+v; want job=%q offered", attempt, clonedID)
	}
	if got := countJobEvents(h, "job.queued", clonedID); len(got) != 1 {
		t.Fatalf("job.queued events after recovery=%d; want 1", len(got))
	}
	if got := countJobEvents(h, "attempt.offered", clonedID); len(got) != 1 {
		t.Fatalf("attempt.offered events after recovery=%d; want 1", len(got))
	}

	replayed, replayRev, err := h.svc.RetryJob(ctx, opts, source.ID)
	if err != nil {
		t.Fatalf("replay RetryJob after recovery: %v", err)
	}
	if replayRev != 1 || replayed.ID != clonedID {
		t.Fatalf("replay=%+v rev=%d; want id=%q rev=1", replayed, replayRev, clonedID)
	}
}

func TestRetryJobRecoversFinalizationAfterSourceDeleted(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	source := persistTerminalJobFixture(t, h, poolID, sourceID, profileID, "src-rec-del", "t-rec-del", domain.JobFailed)
	errMeta := errors.New("injected MarkPoolJobMeta failure before source delete")
	h.svc.deps.Aux = &failOnceMarkPoolJobMetaStore{memStore: h.store, err: errMeta}

	opts := MutateOptions{IdempotencyKey: "retry-rec-src-del"}
	if _, _, err := h.svc.RetryJob(ctx, opts, source.ID); !errors.Is(err, errMeta) {
		t.Fatalf("first RetryJob err=%v; want %v", err, errMeta)
	}

	clonedID := findRetriedJobID(t, h, source.ID)
	if has, err := h.store.HasPoolJobMeta(ctx, poolID, clonedID); err != nil || has {
		t.Fatalf("HasPoolJobMeta before recovery=(%v, %v); want (false, nil)", has, err)
	}
	if _, _, err := h.store.Load(ctx, domain.KindAttempt, dispatchAttemptID(clonedID)); !errors.Is(err, redisstore.ErrNotFound) {
		t.Fatalf("attempt before recovery err=%v; want ErrNotFound", err)
	}

	ifMatch := domain.ETag(1)
	if err := h.svc.DeleteJob(ctx, source.ID, MutateOptions{Precondition: Precondition{IfMatch: &ifMatch}}); err != nil {
		t.Fatalf("DeleteJob(source): %v", err)
	}

	h.clock.Advance(h.svc.cfg.IdemInflightTTL + time.Second)

	retried, rev, err := h.svc.RetryJob(ctx, opts, source.ID)
	if err != nil {
		t.Fatalf("recovery RetryJob after source delete: %v", err)
	}
	if rev != 1 || retried.ID != clonedID {
		t.Fatalf("recovered job=%+v rev=%d; want id=%q rev=1", retried, rev, clonedID)
	}
	if retried.RetryOfJobID == nil || *retried.RetryOfJobID != source.ID {
		t.Fatalf("recovered RetryOfJobID=%v; want %q", retried.RetryOfJobID, source.ID)
	}
	if has, err := h.store.HasPoolJobMeta(ctx, poolID, clonedID); err != nil || !has {
		t.Fatalf("HasPoolJobMeta after recovery=(%v, %v); want (true, nil)", has, err)
	}
	queuedEvents := countJobEvents(h, "job.queued", clonedID)
	if len(queuedEvents) != 1 {
		t.Fatalf("job.queued events after recovery=%d; want 1", len(queuedEvents))
	}
	wantEventID := sagaEventID(MutateOptions{IdempotencyKey: opts.IdempotencyKey, TenantID: source.TenantID}, "create:job", "")
	if queuedEvents[0].ID != wantEventID {
		t.Fatalf("job.queued event ID=%q; want create:job saga event ID %q", queuedEvents[0].ID, wantEventID)
	}
	attemptRaw, _, err := h.store.Load(ctx, domain.KindAttempt, dispatchAttemptID(clonedID))
	if err != nil {
		t.Fatalf("dispatched attempt missing after recovery: %v", err)
	}
	var attempt domain.Attempt
	if err := json.Unmarshal(attemptRaw, &attempt); err != nil {
		t.Fatalf("unmarshal attempt: %v", err)
	}
	if attempt.JobID != clonedID || attempt.State != domain.AttemptOffered {
		t.Fatalf("recovered attempt=%+v; want job=%q offered", attempt, clonedID)
	}
	if got := countJobEvents(h, "attempt.offered", clonedID); len(got) != 1 {
		t.Fatalf("attempt.offered events after recovery=%d; want 1", len(got))
	}

	replayed, replayRev, err := h.svc.RetryJob(ctx, opts, source.ID)
	if err != nil {
		t.Fatalf("replay RetryJob after source-deleted recovery: %v", err)
	}
	if replayRev != 1 || replayed.ID != clonedID {
		t.Fatalf("replay=%+v rev=%d; want id=%q rev=1", replayed, replayRev, clonedID)
	}
}

func TestRetryJobRecoversOverrideFieldsAfterSourceDeleted(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	source := persistTerminalJobFixture(t, h, poolID, sourceID, profileID, "src-rec-del-ovr", "t-rec-del-ovr", domain.JobFailed)
	errMeta := errors.New("injected MarkPoolJobMeta failure before source delete with overrides")
	h.svc.deps.Aux = &failOnceMarkPoolJobMetaStore{memStore: h.store, err: errMeta}

	newPrio := int64(77)
	cpu := int64(2000)
	mem := int64(4096)
	opts := MutateOptions{IdempotencyKey: "retry-rec-src-del-ovr"}
	override := RetryJobOverrides{
		Priority: &newPrio,
		ResourcesOverride: &RetryJobResourcesOverride{
			CPUMillis:   &cpu,
			MemoryBytes: &mem,
		},
	}
	if _, _, err := h.svc.RetryJob(ctx, opts, source.ID, override); !errors.Is(err, errMeta) {
		t.Fatalf("first RetryJob err=%v; want %v", err, errMeta)
	}

	clonedID := findRetriedJobID(t, h, source.ID)
	if got := countJobEvents(h, "job.queued", clonedID); len(got) != 0 {
		t.Fatalf("job.queued events before recovery=%d; want 0", len(got))
	}

	ifMatch := domain.ETag(1)
	if err := h.svc.DeleteJob(ctx, source.ID, MutateOptions{Precondition: Precondition{IfMatch: &ifMatch}}); err != nil {
		t.Fatalf("DeleteJob(source): %v", err)
	}

	h.clock.Advance(h.svc.cfg.IdemInflightTTL + time.Second)

	retried, rev, err := h.svc.RetryJob(ctx, opts, source.ID, override)
	if err != nil {
		t.Fatalf("recovery RetryJob after source delete with overrides: %v", err)
	}
	if rev != 1 || retried.ID != clonedID || retried.Priority != newPrio {
		t.Fatalf("recovered job=%+v rev=%d; want id=%q rev=1 priority=%d", retried, rev, clonedID, newPrio)
	}
	queuedEvents := countJobEvents(h, "job.queued", clonedID)
	if len(queuedEvents) != 1 {
		t.Fatalf("job.queued events after recovery=%d; want 1", len(queuedEvents))
	}
	fields, ok := queuedEvents[0].Data["override_fields"].([]string)
	if !ok || len(fields) != 2 || fields[0] != "priority" || fields[1] != "resources_override" {
		t.Fatalf("job.queued override_fields=%#v; want [priority resources_override]", queuedEvents[0].Data["override_fields"])
	}
}

func TestSuppliedRetryOverrideFieldNames(t *testing.T) {
	if got := suppliedRetryOverrideFieldNames(RetryJobOverrides{}); len(got) != 0 {
		t.Fatalf("empty overrides=%v; want empty", got)
	}
	if got := suppliedRetryOverrideFieldNames(RetryJobOverrides{ResourcesOverride: &RetryJobResourcesOverride{}}); len(got) != 0 {
		t.Fatalf("empty resources_override=%v; want empty", got)
	}
	budget := "budg_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	pool := "pool_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	profile := "prof_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	prio := int64(50)
	disk := int64(1024)
	got := suppliedRetryOverrideFieldNames(RetryJobOverrides{
		BudgetID:          &budget,
		PoolID:            &pool,
		Priority:          &prio,
		ProfileID:         &profile,
		ResourcesOverride: &RetryJobResourcesOverride{DiskBytes: &disk},
	})
	want := []string{"budget_id", "pool_id", "priority", "profile_id", "resources_override"}
	if len(got) != len(want) {
		t.Fatalf("suppliedRetryOverrideFieldNames=%v; want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("suppliedRetryOverrideFieldNames[%d]=%q; want %q (all=%v)", i, got[i], want[i], got)
		}
	}
}
