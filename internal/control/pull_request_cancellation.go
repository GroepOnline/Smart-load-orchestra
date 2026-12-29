package control

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// PullRequestCancellationReport is exact evidence for one pull_request
// lifecycle invalidation. Cancelled means the control plane committed a
// revision-bound terminal Job mutation; alreadyInactive means a re-read proved
// the target had already left every cancellation-propagating active state.
type PullRequestCancellationReport struct {
	Scanned         int      `json:"scanned"`
	Matched         int      `json:"matched"`
	Cancelled       int      `json:"cancelled"`
	AlreadyInactive int      `json:"already_inactive"`
	JobIDs          []string `json:"job_ids,omitempty"`
}

func pullRequestJobMatches(job domain.Job, repositoryID, pullNumber int64) bool {
	if job.Impact == nil || job.Impact.SourceEvent == nil {
		return false
	}
	source := job.Impact.SourceEvent
	return source.EventType == "pull_request" &&
		job.Impact.RepositoryID == repositoryID &&
		source.PullNumber == int(pullNumber)
}

func pullRequestIdentityFromJob(job domain.Job) (repositoryID, pullNumber int64, ok bool) {
	if job.Impact == nil || job.Impact.SourceEvent == nil || job.Impact.SourceEvent.EventType != "pull_request" {
		return 0, 0, false
	}
	pull := int64(job.Impact.SourceEvent.PullNumber)
	if job.Impact.RepositoryID < 1 || pull < 1 {
		return 0, 0, false
	}
	return job.Impact.RepositoryID, pull, true
}

func (s *jobAdmissionService) pullRequestCancellationBarrierTTL() time.Duration {
	if s.svc.cfg.PullRequestCancellationBarrierTTL != 0 {
		return s.svc.cfg.PullRequestCancellationBarrierTTL
	}
	return s.svc.cfg.IdemInflightTTL
}

func controlErrorCode(err error) ErrorCode {
	ce, ok := AsControlError(err)
	if !ok {
		return ""
	}
	return ce.Code
}

func retryablePullRequestCancellationError(err error) bool {
	return retryableJobCancellationError(err)
}

func (s *jobAdmissionService) cancelPullRequestJob(ctx context.Context, initial domain.Job) (bool, error) {
	_, _, transitioned, err := s.svc.cancelJobWithCAS(ctx, initial, false)
	if err != nil {
		if controlErrorCode(err) == ErrCodeNotFound {
			return false, nil
		}
		return false, err
	}
	return transitioned, nil
}

func validatePullRequestCancellationIdentity(repositoryID, pullNumber int64) error {
	if repositoryID < 1 || repositoryID > 9007199254740991 || pullNumber < 1 || pullNumber > 9007199254740991 {
		return unprocessable(ErrCodeUnprocessable, "pull-request cancellation requires exact positive repository_id and pull_number", nil)
	}
	return nil
}

func (s *jobAdmissionService) loadPullRequestCancellationPage(ctx context.Context, repositoryID, pullNumber int64, ids []string, refreshBarrier func() error) ([]domain.Job, []string, int, error) {
	if len(ids) == 0 {
		return nil, nil, 0, nil
	}
	for _, jobID := range ids {
		if err := domain.ValidateEntityID(domain.KindJob, jobID); err != nil {
			return nil, nil, 0, badRequest(err.Error(), err)
		}
	}
	if refreshBarrier != nil {
		if err := refreshBarrier(); err != nil {
			return nil, nil, 0, err
		}
	}
	loaded, err := s.svc.deps.Aux.LoadJobsBatch(ctx, ids)
	if err != nil {
		return nil, nil, 0, translateError(err)
	}
	if len(loaded) != len(ids) {
		return nil, nil, 0, fmt.Errorf("control: unexpected batch job load count %d for %d ids", len(loaded), len(ids))
	}
	var matches []domain.Job
	var stale []string
	scanned := 0
	for i, entry := range loaded {
		scanned++
		jobID := ids[i]
		if !entry.Found {
			stale = append(stale, jobID)
			continue
		}
		var job domain.Job
		if err := json.Unmarshal(entry.Payload, &job); err != nil {
			return nil, nil, scanned, fmt.Errorf("control: decode %s %q: %w", domain.KindJob, jobID, err)
		}
		if pullRequestJobMatches(job, repositoryID, pullNumber) && jobCancellableActive(job.State) {
			matches = append(matches, job)
		} else {
			stale = append(stale, jobID)
		}
	}
	return matches, stale, scanned, nil
}

func (s *jobAdmissionService) scanPullRequestCancellationMatches(ctx context.Context, repositoryID, pullNumber int64, refreshBarrier func() error) ([]domain.Job, int, error) {
	scanned := 0
	seenCursors := map[string]bool{}
	cursor := ""
	var matches []domain.Job
	var stale []string
	for {
		if err := refreshBarrier(); err != nil {
			return nil, scanned, err
		}
		ids, nextCursor, err := s.svc.deps.Aux.ListPullRequestJobIDs(ctx, repositoryID, pullNumber, cursor, s.svc.cfg.MaxPageLimit)
		if err != nil {
			return nil, scanned, translateError(err)
		}
		pageMatches, pageStale, pageScanned, err := s.svc.loadPullRequestCancellationPage(ctx, repositoryID, pullNumber, ids, refreshBarrier)
		scanned += pageScanned
		if err != nil {
			return nil, scanned, err
		}
		matches = append(matches, pageMatches...)
		stale = append(stale, pageStale...)
		if nextCursor == "" {
			break
		}
		if seenCursors[nextCursor] {
			return nil, scanned, conflict(ErrCodeStateConflict, "pull-request job index cursor did not make progress", nil)
		}
		seenCursors[nextCursor] = true
		cursor = nextCursor
	}
	if len(stale) > 0 {
		if err := refreshBarrier(); err != nil {
			return nil, scanned, err
		}
		if err := s.svc.deps.Aux.PrunePullRequestJobIDs(ctx, repositoryID, pullNumber, stale...); err != nil {
			return nil, scanned, translateError(err)
		}
	}
	slices.SortFunc(matches, func(a, b domain.Job) int { return cmp.Compare(a.ID, b.ID) })
	return matches, scanned, nil
}

func (s *jobAdmissionService) cancelPullRequestMatches(ctx context.Context, matches []domain.Job, refreshBarrier func() error) (int, int, []string, error) {
	cancelled := 0
	alreadyInactive := 0
	jobIDs := make([]string, 0, len(matches))
	for _, candidate := range matches {
		if err := refreshBarrier(); err != nil {
			return cancelled, alreadyInactive, jobIDs, err
		}
		wasCancelled, err := s.svc.cancelPullRequestJob(ctx, candidate)
		if err != nil {
			return cancelled, alreadyInactive, jobIDs, err
		}
		if wasCancelled {
			cancelled++
			jobIDs = append(jobIDs, candidate.ID)
		} else {
			alreadyInactive++
		}
	}
	return cancelled, alreadyInactive, jobIDs, nil
}

func validatePullRequestCancellationReport(report PullRequestCancellationReport) error {
	if report.Scanned < 0 || report.Matched < 0 || report.Cancelled < 0 || report.AlreadyInactive < 0 ||
		report.Scanned < report.Matched || report.Cancelled > report.Matched || report.AlreadyInactive > report.Matched ||
		report.Matched-report.Cancelled != report.AlreadyInactive || len(report.JobIDs) != report.Cancelled {
		return conflict(ErrCodeStateConflict, "pull-request cancellation recovery report is internally inconsistent", nil)
	}
	seen := map[string]bool{}
	for _, id := range report.JobIDs {
		if err := domain.ValidateEntityID(domain.KindJob, id); err != nil || seen[id] {
			return conflict(ErrCodeStateConflict, "pull-request cancellation recovery report has invalid job evidence", err)
		}
		seen[id] = true
	}
	if !slices.IsSorted(report.JobIDs) {
		return conflict(ErrCodeStateConflict, "pull-request cancellation recovery report job evidence is not deterministic", nil)
	}
	return nil
}

func (s *jobAdmissionService) cancelPullRequestJobsWithHolder(ctx context.Context, repositoryID, pullNumber int64, holderID string) (PullRequestCancellationReport, error) {
	var report PullRequestCancellationReport
	if raw, ok, err := s.svc.deps.Aux.LoadPullRequestCancellationReport(ctx, repositoryID, pullNumber, holderID); err != nil {
		return report, translateError(err)
	} else if ok {
		if err := json.Unmarshal(raw, &report); err != nil {
			return report, conflict(ErrCodeStateConflict, "pull-request cancellation recovery report is malformed", err)
		}
		if err := validatePullRequestCancellationReport(report); err != nil {
			return report, err
		}
		return report, nil
	}
	ttl := s.svc.pullRequestCancellationBarrierTTL()
	acquireBarrier := func() error {
		_, err := s.svc.deps.Aux.AcquirePullRequestAdmissionBarrier(ctx, repositoryID, pullNumber, holderID, ttl)
		return translateError(err)
	}
	if err := acquireBarrier(); err != nil {
		return report, err
	}
	refreshBarrier := func() error {
		// Renew before every potentially slow step (page load, batch load,
		// per-job cancel). Throttling renewals by elapsed wall time left a
		// window where a single slow step could outlive the remaining barrier
		// TTL and let admissions reopen mid-pass, so freshness is never
		// traded for fewer barrier RPCs on this correctness-critical path.
		return acquireBarrier()
	}

	matches, scanned, err := s.svc.scanPullRequestCancellationMatches(ctx, repositoryID, pullNumber, refreshBarrier)
	report.Scanned = scanned
	if err != nil {
		return report, err
	}
	report.Matched = len(matches)
	report.Cancelled, report.AlreadyInactive, report.JobIDs, err = s.svc.cancelPullRequestMatches(ctx, matches, refreshBarrier)
	if err != nil {
		return report, err
	}
	reportRaw, err := json.Marshal(report)
	if err != nil {
		return report, err
	}
	released, err := s.svc.deps.Aux.ReleasePullRequestAdmissionBarrierWithReport(ctx, repositoryID, pullNumber, holderID, reportRaw, s.svc.cfg.IdemInflightTTL)
	if err != nil {
		return report, translateError(err)
	}
	if !released {
		return report, conflict(ErrCodeStateConflict, "pull-request cancellation barrier was not active at release", nil)
	}
	return report, nil
}

// CancelPullRequestJobs closes the scan/admission race for one exact
// pull_request identity. The barrier is acquired before the scan and remains
// held until every matched active job has been terminally cancelled; the job
// admission Lua transition checks the same same-slot barrier key atomically.
// An interrupted pass intentionally leaves the barrier until its configured
// expiry rather than reopening admissions with unverified cancellation.
func (s *jobAdmissionService) CancelPullRequestJobs(ctx context.Context, repositoryID, pullNumber int64) (PullRequestCancellationReport, error) {
	var report PullRequestCancellationReport
	if err := validatePullRequestCancellationIdentity(repositoryID, pullNumber); err != nil {
		return report, err
	}
	holderEntityID, err := s.svc.deps.IDs.NewEntityID(domain.KindJob)
	if err != nil {
		return report, err
	}
	return s.svc.cancelPullRequestJobsWithHolder(ctx, repositoryID, pullNumber, "pull-request-cancel:"+holderEntityID)
}

// CancelPullRequestJobsMutation is the replay-safe HTTP mutation form of
// CancelPullRequestJobs. The idempotency resource id doubles as the barrier
// holder, so recovery of an interrupted pass resumes with the same holder
// instead of minting a competing cancellation pass.
func (s *jobAdmissionService) CancelPullRequestJobsMutation(ctx context.Context, opts MutateOptions, repositoryID, pullNumber int64) (PullRequestCancellationReport, error) {
	var zero PullRequestCancellationReport
	if err := validatePullRequestCancellationIdentity(repositoryID, pullNumber); err != nil {
		return zero, err
	}
	holderEntityID, err := s.svc.deps.IDs.NewEntityID(domain.KindJob)
	if err != nil {
		return zero, err
	}
	target := fmt.Sprintf("repository/%d/pull/%d", repositoryID, pullNumber)
	request := map[string]int64{"repository_id": repositoryID, "pull_number": pullNumber}
	res, err := runIdempotent(ctx, s.svc, opts, "pull_request_cancel", target, request, "pull-request-cancel:"+holderEntityID, "",
		func(ctx context.Context, assignedID string, _ bool) (idemOutcome[PullRequestCancellationReport], error) {
			report, err := s.svc.cancelPullRequestJobsWithHolder(ctx, repositoryID, pullNumber, assignedID)
			if err != nil {
				return idemOutcome[PullRequestCancellationReport]{}, err
			}
			return idemOutcome[PullRequestCancellationReport]{Value: report, Status: 200}, nil
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

func validatePullRequestAdmissionDryRunBarrier(ctx context.Context, s *Service, job domain.Job) error {
	repositoryID, pullNumber, ok := pullRequestIdentityFromJob(job)
	if !ok {
		return nil
	}
	active, err := s.deps.Aux.PullRequestAdmissionBarrierActive(ctx, repositoryID, pullNumber)
	if err != nil {
		if errors.Is(err, redisstore.ErrAdmissionBarrierHeld) {
			return conflict(ErrCodeStateConflict, "pull-request cancellation admission barrier is active", err)
		}
		return translateError(err)
	}
	if active {
		return conflict(ErrCodeStateConflict, "pull-request cancellation admission barrier is active", redisstore.ErrAdmissionBarrierHeld)
	}
	return nil
}
