package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	AuxStore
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

func (s *finalJobScanGate) ListPullRequestJobIDs(ctx context.Context, repositoryID, pullNumber int64, cursor string, limit int) ([]string, string, error) {
	ids, next, err := s.AuxStore.ListPullRequestJobIDs(ctx, repositoryID, pullNumber, cursor, limit)
	if err == nil && next == "" {
		s.once.Do(func() { close(s.finalScan) })
		select {
		case <-s.releaseScan:
		case <-ctx.Done():
			return nil, "", ctx.Err()
		}
	}
	return ids, next, err
}

func TestCancelPullRequestJobsBlocksAdmissionCommittedAfterScanStarts(t *testing.T) {
	gate := &finalJobScanGate{
		finalScan:   make(chan struct{}),
		releaseScan: make(chan struct{}),
	}
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		gate.AuxStore = d.Aux
		d.Aux = gate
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
	if report.Scanned != 1 || report.Matched != 1 || report.Cancelled != 1 || len(report.JobIDs) != 1 || report.JobIDs[0] != created.ID {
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

type spyPullRequestCancelAuxStore struct {
	AuxStore
	jobMutationJournalStore
	loadBatchCalls      int
	barrierAcquireCalls int
	listPRCalls         int
	prunePRCalls        int
	onListPR            func()
	onSaveJobMutation   func()
}

func (s *spyPullRequestCancelAuxStore) LoadJobsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	s.loadBatchCalls++
	return s.AuxStore.LoadJobsBatch(ctx, ids)
}

func (s *spyPullRequestCancelAuxStore) AcquirePullRequestAdmissionBarrier(ctx context.Context, repositoryID, pullNumber int64, holder string, ttl time.Duration) (int64, error) {
	s.barrierAcquireCalls++
	return s.AuxStore.AcquirePullRequestAdmissionBarrier(ctx, repositoryID, pullNumber, holder, ttl)
}

func (s *spyPullRequestCancelAuxStore) ListPullRequestJobIDs(ctx context.Context, repositoryID, pullNumber int64, cursor string, limit int) ([]string, string, error) {
	s.listPRCalls++
	if s.onListPR != nil {
		s.onListPR()
	}
	return s.AuxStore.ListPullRequestJobIDs(ctx, repositoryID, pullNumber, cursor, limit)
}

func (s *spyPullRequestCancelAuxStore) PrunePullRequestJobIDs(ctx context.Context, repositoryID, pullNumber int64, ids ...string) error {
	s.prunePRCalls++
	return s.AuxStore.PrunePullRequestJobIDs(ctx, repositoryID, pullNumber, ids...)
}

func (s *spyPullRequestCancelAuxStore) SaveJobAdmissionWithJournal(ctx context.Context, payload json.RawMessage, ifMatch int64, tenantID, oldClass, newClass, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) (int64, error) {
	if s.onSaveJobMutation != nil {
		s.onSaveJobMutation()
	}
	return s.jobMutationJournalStore.SaveJobAdmissionWithJournal(ctx, payload, ifMatch, tenantID, oldClass, newClass, mutationID, journal, journalTTL, lifecycle)
}

type spyPullRequestCancelEntityStore struct {
	domain.EntityStore
	mutationJournalEntityStore
	loadCalls int
}

func (s *spyPullRequestCancelEntityStore) Load(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	s.loadCalls++
	return s.EntityStore.Load(ctx, kind, id)
}

func seedControlPRCancelBenchJobs(b *testing.B, h *testControlHarness, poolID, srcID, prfID string, repoID, pullNum int64, activeCount, staleCount, iter int) {
	b.Helper()
	ctx := context.Background()
	now := h.clock.Now().UTC()
	prKey, err := redisstore.JobPullRequestIndexKey(repoID, pullNum)
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < activeCount; i++ {
		id := fmt.Sprintf("job_01J0000000000000%04dA%05d", iter%10000, i)
		impact := controlPullRequestImpact(now, repoID, int(pullNum))
		impact.SourceEvent.Concurrency = nil
		job := controlImpactJob(poolID, srcID, prfID, fmt.Sprintf("bench-active-%d-%d", iter, i), impact)
		job.Envelope = domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}
		job.State = domain.JobQueued
		raw, err := json.Marshal(job)
		if err != nil {
			b.Fatal(err)
		}
		if err := h.store.CreateJobAdmission(ctx, raw, job.TenantID, jobAdmissionClass(job.State), 0, 0, nil); err != nil {
			b.Fatal(err)
		}
	}
	for i := 0; i < staleCount; i++ {
		id := fmt.Sprintf("job_01J0000000000000%04dS%05d", iter%10000, i)
		impact := controlPullRequestImpact(now, repoID, int(pullNum))
		impact.SourceEvent.Concurrency = nil
		job := controlImpactJob(poolID, srcID, prfID, fmt.Sprintf("bench-stale-%d-%d", iter, i), impact)
		job.Envelope = domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 2, CreatedAt: now, UpdatedAt: now}
		job.State = domain.JobSucceeded
		raw, err := json.Marshal(job)
		if err != nil {
			b.Fatal(err)
		}
		if err := h.store.Create(ctx, domain.KindJob, raw); err != nil {
			b.Fatal(err)
		}
		h.store.mu.Lock()
		h.store.addSetMemberLocked(h.store.jobPRIdx, prKey, id)
		h.store.mu.Unlock()
	}
}

func BenchmarkCancelPullRequestJobs_100Active100Stale(b *testing.B) {
	var auxSpy *spyPullRequestCancelAuxStore
	var entSpy *spyPullRequestCancelEntityStore
	h := newTestControlHarness(b, func(cfg *Config, d *Dependencies) {
		cfg.MaxPageLimit = 100
		journal, ok := d.Aux.(jobMutationJournalStore)
		if !ok {
			b.Fatal("test aux store does not implement jobMutationJournalStore")
		}
		entJournal, ok := d.Entities.(mutationJournalEntityStore)
		if !ok {
			b.Fatal("test entity store does not implement mutationJournalEntityStore")
		}
		auxSpy = &spyPullRequestCancelAuxStore{AuxStore: d.Aux, jobMutationJournalStore: journal}
		entSpy = &spyPullRequestCancelEntityStore{EntityStore: d.Entities, mutationJournalEntityStore: entJournal}
		d.Aux = auxSpy
		d.Entities = entSpy
	})
	if b.Failed() {
		b.Fatal("failed to initialize control harness")
	}
	ctx := context.Background()
	seedPolicy(b, h, domain.DispatchShadow, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(b, h)
	if b.Failed() {
		b.Fatal("failed to seed infra")
	}

	var totalRPCs int64
	var totalBarrierRPCs int64
	var totalLoadRPCs int64
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		pullNum := int64(100 + i)
		seedControlPRCancelBenchJobs(b, h, pool.ID, src.ID, prf.ID, 1001, pullNum, 100, 100, i)
		startLoad := entSpy.loadCalls
		startBatch := auxSpy.loadBatchCalls
		startBarrier := auxSpy.barrierAcquireCalls
		startList := auxSpy.listPRCalls
		startPrune := auxSpy.prunePRCalls
		b.StartTimer()

		report, err := h.svc.CancelPullRequestJobs(ctx, 1001, pullNum)
		if err != nil {
			b.Fatal(err)
		}

		b.StopTimer()
		loadDiff := (entSpy.loadCalls - startLoad) + (auxSpy.loadBatchCalls - startBatch)
		barrierDiff := auxSpy.barrierAcquireCalls - startBarrier
		listDiff := auxSpy.listPRCalls - startList
		pruneDiff := auxSpy.prunePRCalls - startPrune
		totalLoadRPCs += int64(loadDiff)
		totalBarrierRPCs += int64(barrierDiff)
		totalRPCs += int64(loadDiff + barrierDiff + listDiff + pruneDiff)
		if report.Scanned != 200 || report.Matched != 100 || report.Cancelled != 100 {
			b.Fatalf("unexpected report: %+v", report)
		}
	}
	b.ReportMetric(float64(totalRPCs)/float64(b.N), "scan+barrier-rpcs/op")
	b.ReportMetric(float64(totalLoadRPCs)/float64(b.N), "load-rpcs/op")
	b.ReportMetric(float64(totalBarrierRPCs)/float64(b.N), "barrier-rpcs/op")
}

func TestCancelPullRequestJobsBatchLoadsMixedPagesAndPrunesStale(t *testing.T) {
	var auxSpy *spyPullRequestCancelAuxStore
	var entSpy *spyPullRequestCancelEntityStore
	h := newTestControlHarness(t, func(cfg *Config, d *Dependencies) {
		cfg.DefaultPageLimit = 2
		cfg.MaxPageLimit = 2
		journal, ok := d.Aux.(jobMutationJournalStore)
		if !ok {
			t.Fatal("test aux store does not implement jobMutationJournalStore")
		}
		entJournal, ok := d.Entities.(mutationJournalEntityStore)
		if !ok {
			t.Fatal("test entity store does not implement mutationJournalEntityStore")
		}
		auxSpy = &spyPullRequestCancelAuxStore{AuxStore: d.Aux, jobMutationJournalStore: journal}
		entSpy = &spyPullRequestCancelEntityStore{EntityStore: d.Entities, mutationJournalEntityStore: entJournal}
		d.Aux = auxSpy
		d.Entities = entSpy
	})
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	now := h.clock.Now().UTC()
	var activeIDs []string
	for i := 0; i < 3; i++ {
		impact := controlPullRequestImpact(now, 1001, 42)
		impact.SourceEvent.Concurrency = nil
		job := controlImpactJob(pool.ID, src.ID, prf.ID, fmt.Sprintf("logical-batch-active-%d", i), impact)
		created, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: fmt.Sprintf("http-batch-active-%d", i), TenantID: "t-impact"}, job)
		if err != nil {
			t.Fatal(err)
		}
		activeIDs = append(activeIDs, created.ID)
	}

	// Create a job belonging to a different PR and inject it as a mismatched stale entry on PR 42.
	otherImpact := controlPullRequestImpact(now, 1001, 99)
	otherImpact.SourceEvent.Concurrency = nil
	otherJob := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-batch-other-pr", otherImpact)
	otherCreated, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-batch-other-pr", TenantID: "t-impact"}, otherJob)
	if err != nil {
		t.Fatal(err)
	}

	// Create a terminal job indexed on PR 42.
	terminalID, err := h.ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	terminalImpact := controlPullRequestImpact(now, 1001, 42)
	terminalImpact.SourceEvent.Concurrency = nil
	terminalJob := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-batch-terminal", terminalImpact)
	terminalJob.Envelope = domain.Envelope{ID: terminalID, SchemaVersion: domain.SchemaV1, Revision: 2, CreatedAt: now, UpdatedAt: now}
	terminalJob.State = domain.JobSucceeded
	terminalRaw, err := json.Marshal(terminalJob)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.store.Create(ctx, domain.KindJob, terminalRaw); err != nil {
		t.Fatal(err)
	}

	// Inject missing (Found=false), mismatched, and terminal IDs into PR 42's index.
	missingID := "job_01J00000000000000000008881"
	prKey, err := redisstore.JobPullRequestIndexKey(1001, 42)
	if err != nil {
		t.Fatal(err)
	}
	h.store.mu.Lock()
	h.store.addSetMemberLocked(h.store.jobPRIdx, prKey, missingID)
	h.store.addSetMemberLocked(h.store.jobPRIdx, prKey, otherCreated.ID)
	h.store.addSetMemberLocked(h.store.jobPRIdx, prKey, terminalID)
	h.store.mu.Unlock()

	loadBefore := entSpy.loadCalls
	batchBefore := auxSpy.loadBatchCalls
	listBefore := auxSpy.listPRCalls
	pruneBefore := auxSpy.prunePRCalls
	barrierBefore := auxSpy.barrierAcquireCalls

	report, err := h.svc.CancelPullRequestJobs(ctx, 1001, 42)
	if err != nil {
		t.Fatalf("CancelPullRequestJobs: %v", err)
	}

	if report.Scanned != 6 || report.Matched != 3 || report.Cancelled != 3 || report.AlreadyInactive != 0 {
		t.Fatalf("report=%+v, want scanned=6 matched=3 cancelled=3 alreadyInactive=0", report)
	}
	if len(report.JobIDs) != 3 {
		t.Fatalf("job_ids=%v, want 3 cancelled IDs", report.JobIDs)
	}
	for i, wantID := range activeIDs {
		if report.JobIDs[i] != wantID {
			t.Fatalf("job_ids[%d]=%s, want %s (all=%v)", i, report.JobIDs[i], wantID, report.JobIDs)
		}
	}
	// With MaxPageLimit=2 and 6 indexed IDs, we expect 3 pages => 3 LoadJobsBatch calls and 0 serial scan Load calls.
	if got := auxSpy.loadBatchCalls - batchBefore; got != 3 {
		t.Fatalf("LoadJobsBatch calls=%d, want 3 (one per page of 2)", got)
	}
	if got := auxSpy.listPRCalls - listBefore; got != 3 {
		t.Fatalf("ListPullRequestJobIDs calls=%d, want 3", got)
	}
	if got := entSpy.loadCalls - loadBefore; got != 0 {
		t.Fatalf("serial Entities.Load calls=%d, want 0 during batched scan", got)
	}
	if got := auxSpy.prunePRCalls - pruneBefore; got != 1 {
		t.Fatalf("PrunePullRequestJobIDs calls=%d, want 1", got)
	}
	// Renewals: initial acquire + 3 list refreshes + 3 batch-load refreshes + 1 prune refresh + 3 cancel refreshes.
	if got := auxSpy.barrierAcquireCalls - barrierBefore; got != 11 {
		t.Fatalf("barrier acquire calls=%d, want 11 (initial + 3 list + 3 batch-load + 1 prune + 3 cancels)", got)
	}
	// Confirm stale IDs were pruned and other PR job remained queued.
	if remaining, _, err := h.store.ListPullRequestJobIDs(ctx, 1001, 42, "", 20); err != nil || len(remaining) != 0 {
		t.Fatalf("remaining PR index entries=%v err=%v, want empty", remaining, err)
	}
	otherAfter, _, err := h.svc.GetJob(ctx, otherCreated.ID)
	if err != nil {
		t.Fatal(err)
	}
	if otherAfter.State != domain.JobQueued {
		t.Fatalf("other PR job state=%s, want queued", otherAfter.State)
	}
}

func TestCancelPullRequestJobsRenewsBarrierEachStep(t *testing.T) {
	t.Run("renews_barrier_before_every_slow_step", func(t *testing.T) {
		var auxSpy *spyPullRequestCancelAuxStore
		h := newTestControlHarness(t, func(cfg *Config, d *Dependencies) {
			cfg.DefaultPageLimit = 2
			cfg.MaxPageLimit = 2
			cfg.PullRequestCancellationBarrierTTL = 30 * time.Second
			journal, ok := d.Aux.(jobMutationJournalStore)
			if !ok {
				t.Fatal("test aux store does not implement jobMutationJournalStore")
			}
			auxSpy = &spyPullRequestCancelAuxStore{AuxStore: d.Aux, jobMutationJournalStore: journal}
			d.Aux = auxSpy
		})
		ctx := context.Background()
		seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
		pool, _, prf, src, _ := seedBasicInfra(t, h)

		for i := 0; i < 4; i++ {
			impact := controlPullRequestImpact(h.clock.Now().UTC(), 1001, 51)
			impact.SourceEvent.Concurrency = nil
			job := controlImpactJob(pool.ID, src.ID, prf.ID, fmt.Sprintf("logical-throttle-%d", i), impact)
			if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: fmt.Sprintf("http-throttle-%d", i), TenantID: "t-impact"}, job); err != nil {
				t.Fatal(err)
			}
		}

		barrierBefore := auxSpy.barrierAcquireCalls
		report, err := h.svc.CancelPullRequestJobs(ctx, 1001, 51)
		if err != nil {
			t.Fatalf("CancelPullRequestJobs: %v", err)
		}
		if report.Cancelled != 4 {
			t.Fatalf("cancelled=%d, want 4", report.Cancelled)
		}
		// Initial acquire + one renewal per slow step: 2 list refreshes + 2 batch-load refreshes + 4 cancels (no prune: no stale jobs).
		if got := auxSpy.barrierAcquireCalls - barrierBefore; got != 9 {
			t.Fatalf("barrier acquire calls=%d, want 9 (initial acquire plus one renewal per slow step)", got)
		}
	})

	t.Run("every_step_renews_barrier_even_with_slow_steps", func(t *testing.T) {
		var auxSpy *spyPullRequestCancelAuxStore
		h := newTestControlHarness(t, func(cfg *Config, d *Dependencies) {
			cfg.DefaultPageLimit = 2
			cfg.MaxPageLimit = 2
			cfg.PullRequestCancellationBarrierTTL = 9 * time.Second
			journal, ok := d.Aux.(jobMutationJournalStore)
			if !ok {
				t.Fatal("test aux store does not implement jobMutationJournalStore")
			}
			auxSpy = &spyPullRequestCancelAuxStore{AuxStore: d.Aux, jobMutationJournalStore: journal}
			d.Aux = auxSpy
		})
		ctx := context.Background()
		seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
		pool, _, prf, src, _ := seedBasicInfra(t, h)

		for i := 0; i < 4; i++ {
			impact := controlPullRequestImpact(h.clock.Now().UTC(), 1001, 52)
			impact.SourceEvent.Concurrency = nil
			job := controlImpactJob(pool.ID, src.ID, prf.ID, fmt.Sprintf("logical-renew-%d", i), impact)
			if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: fmt.Sprintf("http-renew-%d", i), TenantID: "t-impact"}, job); err != nil {
				t.Fatal(err)
			}
		}

		// Advance clock by 2s on each page scan and 2s on each job cancel mutation:
		// Total elapsed across 2 pages + 4 cancels = 12s (> 9s TTL), so without renewal
		// the barrier would expire before release!
		auxSpy.onListPR = func() { h.clock.Advance(2 * time.Second) }
		auxSpy.onSaveJobMutation = func() { h.clock.Advance(2 * time.Second) }

		barrierBefore := auxSpy.barrierAcquireCalls
		report, err := h.svc.CancelPullRequestJobs(ctx, 1001, 52)
		if err != nil {
			t.Fatalf("CancelPullRequestJobs: %v", err)
		}
		if report.Cancelled != 4 {
			t.Fatalf("cancelled=%d, want 4", report.Cancelled)
		}
		// Initial acquire + one renewal before every slow step (2 list refreshes + 2 batch-load refreshes + 4 cancels),
		// regardless of elapsed time, so a slow step cannot outlive the barrier.
		got := auxSpy.barrierAcquireCalls - barrierBefore
		if got != 9 {
			t.Fatalf("barrier acquire calls=%d, want 9 (initial acquire plus one renewal per slow step)", got)
		}
	})
}
