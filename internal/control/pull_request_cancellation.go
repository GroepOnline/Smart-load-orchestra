package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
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

func pullRequestCancellationActive(state domain.JobState) bool {
	switch state {
	case domain.JobQueued, domain.JobDispatching, domain.JobRunning, domain.JobReconciling:
		return true
	default:
		return false
	}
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

func (s *Service) pullRequestCancellationBarrierTTL() time.Duration {
	if s.cfg.PullRequestCancellationBarrierTTL != 0 {
		return s.cfg.PullRequestCancellationBarrierTTL
	}
	return s.cfg.IdemInflightTTL
}

func controlErrorCode(err error) ErrorCode {
	ce, ok := AsControlError(err)
	if !ok {
		return ""
	}
	return ce.Code
}

func retryablePullRequestCancellationError(err error) bool {
	switch controlErrorCode(err) {
	case ErrCodeNotFound, ErrCodeStateConflict, ErrCodePreconditionFailed:
		return true
	default:
		return false
	}
}

func (s *Service) cancelPullRequestJob(ctx context.Context, initial domain.Job) (bool, error) {
	const maxPullRequestCancellationAttempts = 3
	current := initial
	var lastErr error
	for attempt := 0; attempt < maxPullRequestCancellationAttempts; attempt++ {
		if !pullRequestCancellationActive(current.State) {
			return false, nil
		}
		next := current
		next.State = domain.JobCancelled
		ifMatch := fmt.Sprintf("\"rev-%d\"", current.Revision)
		if _, _, err := s.PutJob(ctx, current.ID, MutateOptions{Precondition: Precondition{IfMatch: &ifMatch}}, next); err == nil {
			return true, nil
		} else if !retryablePullRequestCancellationError(err) {
			return false, err
		} else {
			lastErr = err
		}
		reread, _, err := s.GetJob(ctx, current.ID)
		if err != nil {
			if controlErrorCode(err) == ErrCodeNotFound {
				return false, nil
			}
			return false, err
		}
		current = reread
	}
	return false, conflict(ErrCodeStateConflict, fmt.Sprintf("control job %q cancellation exhausted revision retry budget", current.ID), lastErr)
}

func validatePullRequestCancellationIdentity(repositoryID, pullNumber int64) error {
	if repositoryID < 1 || repositoryID > 9007199254740991 || pullNumber < 1 || pullNumber > 9007199254740991 {
		return unprocessable(ErrCodeUnprocessable, "pull-request cancellation requires exact positive repository_id and pull_number", nil)
	}
	return nil
}

func (s *Service) scanPullRequestCancellationMatches(ctx context.Context, repositoryID, pullNumber int64, refreshBarrier func() error) ([]domain.Job, int, error) {
	scanned := 0
	seenCursors := map[string]bool{}
	cursor := ""
	var matches []domain.Job
	var stale []string
	for {
		if err := refreshBarrier(); err != nil {
			return nil, scanned, err
		}
		ids, nextCursor, err := s.deps.Aux.ListPullRequestJobIDs(ctx, repositoryID, pullNumber, cursor, s.cfg.MaxPageLimit)
		if err != nil {
			return nil, scanned, translateError(err)
		}
		for _, jobID := range ids {
			scanned++
			job, _, err := getEntity[domain.Job](ctx, s, domain.KindJob, jobID)
			if err != nil {
				if controlErrorCode(err) == ErrCodeNotFound {
					stale = append(stale, jobID)
					continue
				}
				return nil, scanned, err
			}
			if pullRequestJobMatches(job, repositoryID, pullNumber) && pullRequestCancellationActive(job.State) {
				matches = append(matches, job)
			} else {
				stale = append(stale, jobID)
			}
		}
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
		if err := s.deps.Aux.PrunePullRequestJobIDs(ctx, repositoryID, pullNumber, stale...); err != nil {
			return nil, scanned, translateError(err)
		}
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i].ID < matches[j].ID })
	return matches, scanned, nil
}

func (s *Service) cancelPullRequestMatches(ctx context.Context, matches []domain.Job, refreshBarrier func() error) (int, int, []string, error) {
	cancelled := 0
	alreadyInactive := 0
	jobIDs := make([]string, 0, len(matches))
	for _, candidate := range matches {
		if err := refreshBarrier(); err != nil {
			return cancelled, alreadyInactive, jobIDs, err
		}
		wasCancelled, err := s.cancelPullRequestJob(ctx, candidate)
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
	if !sort.StringsAreSorted(report.JobIDs) {
		return conflict(ErrCodeStateConflict, "pull-request cancellation recovery report job evidence is not deterministic", nil)
	}
	return nil
}

func (s *Service) cancelPullRequestJobsWithHolder(ctx context.Context, repositoryID, pullNumber int64, holderID string) (PullRequestCancellationReport, error) {
	var report PullRequestCancellationReport
	if raw, ok, err := s.deps.Aux.LoadPullRequestCancellationReport(ctx, repositoryID, pullNumber, holderID); err != nil {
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
	ttl := s.pullRequestCancellationBarrierTTL()
	refreshBarrier := func() error {
		_, err := s.deps.Aux.AcquirePullRequestAdmissionBarrier(ctx, repositoryID, pullNumber, holderID, ttl)
		return translateError(err)
	}
	if err := refreshBarrier(); err != nil {
		return report, err
	}

	matches, scanned, err := s.scanPullRequestCancellationMatches(ctx, repositoryID, pullNumber, refreshBarrier)
	report.Scanned = scanned
	if err != nil {
		return report, err
	}
	report.Matched = len(matches)
	report.Cancelled, report.AlreadyInactive, report.JobIDs, err = s.cancelPullRequestMatches(ctx, matches, refreshBarrier)
	if err != nil {
		return report, err
	}
	reportRaw, err := json.Marshal(report)
	if err != nil {
		return report, err
	}
	released, err := s.deps.Aux.ReleasePullRequestAdmissionBarrierWithReport(ctx, repositoryID, pullNumber, holderID, reportRaw, s.cfg.IdemInflightTTL)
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
func (s *Service) CancelPullRequestJobs(ctx context.Context, repositoryID, pullNumber int64) (PullRequestCancellationReport, error) {
	var report PullRequestCancellationReport
	if err := validatePullRequestCancellationIdentity(repositoryID, pullNumber); err != nil {
		return report, err
	}
	holderEntityID, err := s.deps.IDs.NewEntityID(domain.KindJob)
	if err != nil {
		return report, err
	}
	return s.cancelPullRequestJobsWithHolder(ctx, repositoryID, pullNumber, "pull-request-cancel:"+holderEntityID)
}

// CancelPullRequestJobsMutation is the replay-safe HTTP mutation form of
// CancelPullRequestJobs. The idempotency resource id doubles as the barrier
// holder, so recovery of an interrupted pass resumes with the same holder
// instead of minting a competing cancellation pass.
func (s *Service) CancelPullRequestJobsMutation(ctx context.Context, opts MutateOptions, repositoryID, pullNumber int64) (PullRequestCancellationReport, error) {
	var zero PullRequestCancellationReport
	if err := validatePullRequestCancellationIdentity(repositoryID, pullNumber); err != nil {
		return zero, err
	}
	holderEntityID, err := s.deps.IDs.NewEntityID(domain.KindJob)
	if err != nil {
		return zero, err
	}
	target := fmt.Sprintf("repository/%d/pull/%d", repositoryID, pullNumber)
	request := map[string]int64{"repository_id": repositoryID, "pull_number": pullNumber}
	res, err := runIdempotent(ctx, s, opts, "pull_request_cancel", target, request, "pull-request-cancel:"+holderEntityID, "",
		func(ctx context.Context, assignedID string, _ bool) (idemOutcome[PullRequestCancellationReport], error) {
			report, err := s.cancelPullRequestJobsWithHolder(ctx, repositoryID, pullNumber, assignedID)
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
