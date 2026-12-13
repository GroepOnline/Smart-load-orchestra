package control

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func controlPullRequestImpact(scannedAt time.Time, repositoryID int64, pullNumber int) *domain.JobImpact {
	impact := controlConcurrencyImpact(scannedAt, "pull-request-cancel-test", false)
	impact.RepositoryID = repositoryID
	impact.SourceEvent.EventType = "pull_request"
	impact.SourceEvent.Ref = "feature"
	impact.SourceEvent.PullNumber = pullNumber
	impact.SourceEvent.TriggerEvents = []string{"pull_request"}
	impact.SourceEvent.ExecutionSemantics = "CANDIDATE_MERGE_EVENT"
	return impact
}

type finalJobScanGate struct {
	domain.EntityStore
	once        sync.Once
	finalScan   chan struct{}
	releaseScan chan struct{}
}

type failNextJobMutationSave struct {
	AuxStore
	journal   jobMutationJournalStore
	failures  int
	saveCalls int
}

func (s *failNextJobMutationSave) EntityJournalPending(ctx context.Context, kind domain.EntityKind, mutationID string) (bool, error) {
	return s.journal.EntityJournalPending(ctx, kind, mutationID)
}

func (s *failNextJobMutationSave) SaveJobAdmissionWithJournal(ctx context.Context, payload json.RawMessage, ifMatch int64, tenantID, oldClass, newClass, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) (int64, error) {
	s.saveCalls++
	if s.failures > 0 {
		s.failures--
		return 0, redisstore.ErrRevisionMismatch
	}
	return s.journal.SaveJobAdmissionWithJournal(ctx, payload, ifMatch, tenantID, oldClass, newClass, mutationID, journal, journalTTL, lifecycle)
}

func (s *failNextJobMutationSave) RemoveJobAdmissionWithJournal(ctx context.Context, id string, ifMatch int64, tenantID, oldClass, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) error {
	return s.journal.RemoveJobAdmissionWithJournal(ctx, id, ifMatch, tenantID, oldClass, mutationID, journal, journalTTL, lifecycle)
}

func (s *failNextJobMutationSave) CompleteEntityJournal(ctx context.Context, kind domain.EntityKind, mutationID string) error {
	return s.journal.CompleteEntityJournal(ctx, kind, mutationID)
}

func (s *finalJobScanGate) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	items, next, err := s.EntityStore.Scan(ctx, kind, cursor, limit)
	if kind == domain.KindJob && err == nil && next == "" {
		s.once.Do(func() { close(s.finalScan) })
		select {
		case <-s.releaseScan:
		case <-ctx.Done():
			return nil, "", ctx.Err()
		}
	}
	return items, next, err
}

func TestCancelPullRequestJobsBlocksAdmissionCommittedAfterScanStarts(t *testing.T) {
	gate := &finalJobScanGate{
		finalScan:   make(chan struct{}),
		releaseScan: make(chan struct{}),
	}
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		gate.EntityStore = d.Entities
		d.Entities = gate
	})
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	cancelResult := make(chan struct {
		report PullRequestCancellationReport
		err    error
	}, 1)
	go func() {
		report, err := h.svc.CancelPullRequestJobs(ctx, 1001, 7)
		cancelResult <- struct {
			report PullRequestCancellationReport
			err    error
		}{report: report, err: err}
	}()

	select {
	case <-gate.finalScan:
	case <-time.After(2 * time.Second):
		t.Fatal("cancellation did not reach its final job scan")
	}

	impact := controlPullRequestImpact(h.clock.Now().UTC(), 1001, 7)
	candidate := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-racing-pr-admission", impact)
	_, _, admissionErr := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-racing-pr-admission", TenantID: "t-impact"}, candidate)
	close(gate.releaseScan)
	if admissionErr == nil {
		t.Fatal("pull_request admission committed after the cancellation scan instead of hitting the atomic admission barrier")
	}
	if ce, ok := AsControlError(admissionErr); !ok || ce.Code != ErrCodeStateConflict {
		t.Fatalf("admission err=%v, want state conflict from the pull-request cancellation barrier", admissionErr)
	}

	result := <-cancelResult
	if result.err != nil {
		t.Fatalf("cancellation: %v", result.err)
	}
	if result.report.Scanned != 0 || result.report.Matched != 0 || result.report.Cancelled != 0 {
		t.Fatalf("report=%+v, want no pre-existing jobs in the controlled race fixture", result.report)
	}
}

func TestCancelPullRequestJobsCancelsExactActiveMatchesOnly(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	matchingImpact := controlPullRequestImpact(h.clock.Now().UTC(), 1001, 7)
	matching := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-matching-pr", matchingImpact)
	created, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-matching-pr", TenantID: "t-impact"}, matching)
	if err != nil {
		t.Fatal(err)
	}
	otherPullImpact := controlPullRequestImpact(h.clock.Now().UTC(), 1001, 8)
	otherPull := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-other-pr", otherPullImpact)
	otherCreated, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-other-pr", TenantID: "t-impact"}, otherPull)
	if err != nil {
		t.Fatal(err)
	}

	report, err := h.svc.CancelPullRequestJobs(ctx, 1001, 7)
	if err != nil {
		t.Fatal(err)
	}
	if report.Scanned != 2 || report.Matched != 1 || report.Cancelled != 1 || len(report.JobIDs) != 1 || report.JobIDs[0] != created.ID {
		t.Fatalf("report=%+v, want exact single-job cancellation evidence for %s", report, created.ID)
	}
	updated, _, err := h.svc.GetJob(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if updated.State != domain.JobCancelled {
		t.Fatalf("matching state=%s, want cancelled", updated.State)
	}
	other, _, err := h.svc.GetJob(ctx, otherCreated.ID)
	if err != nil {
		t.Fatal(err)
	}
	if other.State != domain.JobQueued {
		t.Fatalf("other pull state=%s, want untouched queued", other.State)
	}
}

func TestCancelPullRequestJobRetriesRevisionConflictAndReleasesConcurrencyOccupancy(t *testing.T) {
	var flaky *failNextJobMutationSave
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		journal, ok := d.Aux.(jobMutationJournalStore)
		if !ok {
			t.Fatal("test aux store does not implement job mutation journals")
		}
		flaky = &failNextJobMutationSave{AuxStore: d.Aux, journal: journal}
		d.Aux = flaky
	})
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	impact := controlPullRequestImpact(h.clock.Now().UTC(), 1001, 7)
	candidate := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-revision-race-pr", impact)
	created, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-revision-race-pr", TenantID: "t-impact"}, candidate)
	if err != nil {
		t.Fatal(err)
	}
	flaky.failures = 1
	report, err := h.svc.CancelPullRequestJobs(ctx, 1001, 7)
	if err != nil {
		t.Fatal(err)
	}
	if report.Cancelled != 1 || len(report.JobIDs) != 1 || report.JobIDs[0] != created.ID {
		t.Fatalf("report=%+v, want exact cancellation after one revision conflict", report)
	}
	if flaky.saveCalls < 2 {
		t.Fatalf("saveCalls=%d, want retry after revision conflict", flaky.saveCalls)
	}
	updated, _, err := h.svc.GetJob(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if updated.State != domain.JobCancelled {
		t.Fatalf("state=%s, want cancelled", updated.State)
	}
	state := controlConcurrencyState(t, h, 1001, "pull-request-cancel-test")
	if state.Holder != "" || len(state.Pending) != 0 {
		t.Fatalf("occupancy=%+v, cancellation must release workflow concurrency membership atomically", state)
	}
}

func TestCancelPullRequestJobFailsClosedAfterRevisionRetryBudget(t *testing.T) {
	var flaky *failNextJobMutationSave
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		journal, ok := d.Aux.(jobMutationJournalStore)
		if !ok {
			t.Fatal("test aux store does not implement job mutation journals")
		}
		flaky = &failNextJobMutationSave{AuxStore: d.Aux, journal: journal}
		d.Aux = flaky
	})
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	impact := controlPullRequestImpact(h.clock.Now().UTC(), 1001, 7)
	candidate := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-revision-exhausted-pr", impact)
	created, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-revision-exhausted-pr", TenantID: "t-impact"}, candidate)
	if err != nil {
		t.Fatal(err)
	}
	flaky.failures = 3
	_, err = h.svc.CancelPullRequestJobs(ctx, 1001, 7)
	if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodeStateConflict {
		t.Fatalf("err=%v, want state conflict after bounded revision retries", err)
	}
	if flaky.saveCalls != 3 {
		t.Fatalf("saveCalls=%d, want exactly the bounded retry budget", flaky.saveCalls)
	}
	updated, _, err := h.svc.GetJob(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if updated.State != domain.JobQueued {
		t.Fatalf("state=%s, persistent revision failure must fail closed without terminal mutation", updated.State)
	}
}

func TestCancelPullRequestJobsRejectsAmbiguousIdentity(t *testing.T) {
	h := newTestControlHarness(t)
	for name, args := range map[string][2]int64{
		"missing_repository_id": {0, 7},
		"missing_pull_number":   {1001, 0},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := h.svc.CancelPullRequestJobs(context.Background(), args[0], args[1]); err == nil {
				t.Fatal("ambiguous pull_request cancellation identity unexpectedly accepted")
			} else {
				var controlErr *ControlError
				if !errors.As(err, &controlErr) || controlErr.Code != ErrCodeUnprocessable {
					t.Fatalf("err=%v, want unprocessable exact identity rejection", err)
				}
			}
		})
	}
}

func TestPullRequestAdmissionBarrierExpiresInsteadOfBlockingForever(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	holder, err := h.ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.AcquirePullRequestAdmissionBarrier(ctx, 1001, 7, "pull-cancel:"+holder, time.Second); err != nil {
		t.Fatal(err)
	}
	impact := controlPullRequestImpact(h.clock.Now().UTC(), 1001, 7)
	candidate := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-expiring-barrier", impact)
	_, _, err = h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-expiring-barrier", TenantID: "t-impact"}, candidate)
	if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodeStateConflict {
		t.Fatalf("active barrier admission err=%v, want state conflict", err)
	}
	h.clock.Advance(2 * time.Second)
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-expired-barrier", TenantID: "t-impact"}, candidate); err != nil {
		t.Fatalf("expired barrier must not block admission forever: %v", err)
	}
}

func TestPullRequestAdmissionBarrierStoreBoundaries(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	if _, err := h.store.AcquirePullRequestAdmissionBarrier(ctx, 1001, 7, "holder-a", time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.AcquirePullRequestAdmissionBarrier(ctx, 1001, 7, "holder-b", time.Second); !errors.Is(err, redisstore.ErrAdmissionBarrierHeld) {
		t.Fatalf("conflicting holder err=%v, want admission-barrier-held", err)
	}
	if _, err := h.store.AcquirePullRequestAdmissionBarrier(ctx, 1001, 7, "holder-a", time.Second); err != nil {
		t.Fatalf("same-holder renewal must converge: %v", err)
	}
	if released, err := h.store.ReleasePullRequestAdmissionBarrier(ctx, 1001, 7, "holder-b"); !errors.Is(err, redisstore.ErrAdmissionBarrierHeld) || released {
		t.Fatalf("wrong holder release released=%v err=%v, want admission-barrier-held", released, err)
	}
	if released, err := h.store.ReleasePullRequestAdmissionBarrier(ctx, 1001, 7, "holder-a"); err != nil || !released {
		t.Fatalf("exact release released=%v err=%v, want released", released, err)
	}
	if released, err := h.store.ReleasePullRequestAdmissionBarrier(ctx, 1001, 7, "holder-a"); err != nil || released {
		t.Fatalf("repeat release released=%v err=%v, want inactive false", released, err)
	}
}

func TestCancelPullRequestJobsMutationReplaysExactReport(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	impact := controlPullRequestImpact(h.clock.Now().UTC(), 1001, 7)
	candidate := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-idempotent-pr", impact)
	created, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-idempotent-pr-create", TenantID: "t-impact"}, candidate)
	if err != nil {
		t.Fatal(err)
	}
	opts := MutateOptions{IdempotencyKey: "cancel-pr-7-exact"}
	first, err := h.svc.CancelPullRequestJobsMutation(ctx, opts, 1001, 7)
	if err != nil {
		t.Fatal(err)
	}
	second, err := h.svc.CancelPullRequestJobsMutation(ctx, opts, 1001, 7)
	if err != nil {
		t.Fatal(err)
	}
	if first.Scanned != second.Scanned || first.Matched != second.Matched || first.Cancelled != second.Cancelled || first.AlreadyInactive != second.AlreadyInactive || len(second.JobIDs) != 1 || second.JobIDs[0] != created.ID {
		t.Fatalf("first=%+v replay=%+v, want exact replay evidence", first, second)
	}
	if second.Cancelled != 1 {
		t.Fatalf("replay report=%+v, want original cancellation evidence", second)
	}
}

func TestPullRequestCancellationRecoveryReportPreventsSecondPass(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	impact := controlPullRequestImpact(h.clock.Now().UTC(), 1001, 7)
	firstCandidate := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-recovery-first", impact)
	firstJob, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-pr-recovery-first-create", TenantID: "t-impact"}, firstCandidate)
	if err != nil {
		t.Fatal(err)
	}
	holder := "pull-request-cancel:job_01KE5Q8600YP1F1M7WM20HANKA"
	first, err := h.svc.cancelPullRequestJobsWithHolder(ctx, 1001, 7, holder)
	if err != nil {
		t.Fatal(err)
	}
	secondCandidate := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-recovery-second", impact)
	secondJob, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-pr-recovery-second-create", TenantID: "t-impact"}, secondCandidate)
	if err != nil {
		t.Fatal(err)
	}
	recovered, err := h.svc.cancelPullRequestJobsWithHolder(ctx, 1001, 7, holder)
	if err != nil {
		t.Fatal(err)
	}
	if recovered.Scanned != first.Scanned || recovered.Matched != first.Matched || recovered.Cancelled != first.Cancelled || len(recovered.JobIDs) != 1 || recovered.JobIDs[0] != firstJob.ID {
		t.Fatalf("first=%+v recovered=%+v, want exact durable report", first, recovered)
	}
	reread, _, err := h.svc.GetJob(ctx, secondJob.ID)
	if err != nil {
		t.Fatal(err)
	}
	if reread.State != domain.JobQueued {
		t.Fatalf("post-release admission state=%s; recovery replay executed a second cancellation pass", reread.State)
	}
}

func TestCancelPullRequestJobsMutationRecoveryReusesInterruptedBarrierHolder(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	impact := controlPullRequestImpact(h.clock.Now().UTC(), 1001, 7)
	candidate := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-interrupted-pr", impact)
	created, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-interrupted-pr-create", TenantID: "t-impact"}, candidate)
	if err != nil {
		t.Fatal(err)
	}
	opts := MutateOptions{IdempotencyKey: "testcancel"}
	target := "repository/1001/pull/7"
	holder := "pull-request-cancel:job_01KE5Q8600YP1F1M7WM20HANKA"
	reqHash, err := canonicalRequestHash("pull_request_cancel", target, map[string]int64{"repository_id": 1001, "pull_number": 7})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.Begin(ctx, "default", "pull_request_cancel:"+target+":"+opts.IdempotencyKey, reqHash, holder, "", time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.AcquirePullRequestAdmissionBarrier(ctx, 1001, 7, holder, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(2 * time.Second)
	report, err := h.svc.CancelPullRequestJobsMutation(ctx, opts, 1001, 7)
	if err != nil {
		t.Fatal(err)
	}
	if report.Cancelled != 1 || len(report.JobIDs) != 1 || report.JobIDs[0] != created.ID {
		t.Fatalf("report=%+v, want interrupted holder recovery to cancel exact job", report)
	}
}

func TestPullRequestCancellationHelperBoundaries(t *testing.T) {
	if got := controlErrorCode(errors.New("plain")); got != "" {
		t.Fatalf("plain error code=%q, want empty", got)
	}
	if got := controlErrorCode(notFound("missing", nil)); got != ErrCodeNotFound {
		t.Fatalf("not-found code=%q", got)
	}
	for _, err := range []error{
		notFound("missing", nil),
		conflict(ErrCodeStateConflict, "conflict", nil),
		preconditionFailed("stale", nil),
	} {
		if !retryablePullRequestCancellationError(err) {
			t.Fatalf("retryable cancellation error %v was rejected", err)
		}
	}
	if retryablePullRequestCancellationError(errors.New("plain")) {
		t.Fatal("plain error unexpectedly retryable")
	}

	job := domain.Job{Impact: controlPullRequestImpact(time.Unix(0, 0).UTC(), 1001, 7)}
	if repositoryID, pullNumber, ok := pullRequestIdentityFromJob(job); !ok || repositoryID != 1001 || pullNumber != 7 {
		t.Fatalf("identity=(%d,%d,%v), want exact pull identity", repositoryID, pullNumber, ok)
	}
	withoutImpact := domain.Job{}
	if _, _, ok := pullRequestIdentityFromJob(withoutImpact); ok {
		t.Fatal("job without impact yielded a pull identity")
	}
	wrongType := job
	wrongType.Impact.SourceEvent.EventType = "push"
	if _, _, ok := pullRequestIdentityFromJob(wrongType); ok {
		t.Fatal("push impact yielded a pull identity")
	}
	invalidIdentity := job
	invalidIdentity.Impact.RepositoryID = 0
	if _, _, ok := pullRequestIdentityFromJob(invalidIdentity); ok {
		t.Fatal("zero repository id yielded a pull identity")
	}
}

func TestValidatePullRequestCancellationReportRejectsUntrustedRecoveryEvidence(t *testing.T) {
	validID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE1"
	valid := PullRequestCancellationReport{Scanned: 2, Matched: 1, Cancelled: 1, JobIDs: []string{validID}}
	if err := validatePullRequestCancellationReport(valid); err != nil {
		t.Fatalf("valid report rejected: %v", err)
	}
	for name, report := range map[string]PullRequestCancellationReport{
		"scanned_below_matched": {Scanned: 0, Matched: 1, Cancelled: 1, JobIDs: []string{validID}},
		"count_mismatch":        {Scanned: 1, Matched: 2, Cancelled: 1, JobIDs: []string{validID}},
		"negative_matched":      {Scanned: 1, Matched: -1, JobIDs: []string{}},
		"negative_inactive":     {Scanned: 1, Matched: 1, AlreadyInactive: -1, JobIDs: []string{}},
		"additive_overflow":     {Scanned: math.MaxInt, Matched: math.MinInt, Cancelled: 1, AlreadyInactive: math.MaxInt, JobIDs: []string{validID}},
		"job_id_count_mismatch": {Scanned: 1, Matched: 1, Cancelled: 1},
		"invalid_job_id":        {Scanned: 1, Matched: 1, Cancelled: 1, JobIDs: []string{"not-a-job"}},
		"duplicate_job_id":      {Scanned: 2, Matched: 2, Cancelled: 2, JobIDs: []string{validID, validID}},
		"unsorted_job_ids": {Scanned: 2, Matched: 2, Cancelled: 2, JobIDs: []string{
			"job_01ARZ3NDEKTSV4RRFFQ69G5FE2",
			"job_01ARZ3NDEKTSV4RRFFQ69G5FE1",
		}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := validatePullRequestCancellationReport(report); err == nil {
				t.Fatal("invalid recovery report accepted")
			} else if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodeStateConflict {
				t.Fatalf("err=%v, want state conflict", err)
			}
		})
	}
}

func TestValidatePullRequestAdmissionDryRunBarrier(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	job := domain.Job{Impact: controlPullRequestImpact(h.clock.Now().UTC(), 1001, 7)}
	if err := validatePullRequestAdmissionDryRunBarrier(ctx, h.svc, domain.Job{}); err != nil {
		t.Fatalf("non-pull dry-run validation: %v", err)
	}
	if err := validatePullRequestAdmissionDryRunBarrier(ctx, h.svc, job); err != nil {
		t.Fatalf("inactive barrier dry-run validation: %v", err)
	}
	if _, err := h.store.AcquirePullRequestAdmissionBarrier(ctx, 1001, 7, "holder", time.Second); err != nil {
		t.Fatal(err)
	}
	if err := validatePullRequestAdmissionDryRunBarrier(ctx, h.svc, job); err == nil {
		t.Fatal("active barrier accepted by dry-run validation")
	} else if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodeStateConflict {
		t.Fatalf("active barrier err=%v, want state conflict", err)
	}
	h.clock.Advance(2 * time.Second)
	if err := validatePullRequestAdmissionDryRunBarrier(ctx, h.svc, job); err != nil {
		t.Fatalf("expired barrier dry-run validation: %v", err)
	}
}
