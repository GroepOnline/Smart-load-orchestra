package control

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// BulkJobMutationStatus describes the per-job outcome in a bulk mutation report.
type BulkJobMutationStatus string

const (
	BulkJobStatusSucceeded       BulkJobMutationStatus = "succeeded"
	BulkJobStatusAlreadyInactive BulkJobMutationStatus = "already_inactive"
	BulkJobStatusSkipped         BulkJobMutationStatus = "skipped"
	BulkJobStatusFailed          BulkJobMutationStatus = "failed"
)

const maxBulkJobReasonLen = 512

// BulkJobRequest selects and bounds a synchronous bulk job cancel or retry batch.
type BulkJobRequest struct {
	JobIDs []string       `json:"job_ids,omitempty"`
	Filter *JobListFilter `json:"filter,omitempty"`
	Cursor string         `json:"cursor,omitempty"`
	Limit  int            `json:"limit,omitempty"`
	Reason string         `json:"reason,omitempty"`
}

// BulkJobResult captures the deterministic per-job outcome for one target job.
type BulkJobResult struct {
	JobID       string                `json:"job_id"`
	Status      BulkJobMutationStatus `json:"status"`
	State       string                `json:"state,omitempty"`
	RetryJobID  string                `json:"retry_job_id,omitempty"`
	ErrorCode   string                `json:"error_code,omitempty"`
	ErrorDetail string                `json:"error_detail,omitempty"`
	StatusCode  int                   `json:"status_code,omitempty"`
}

// BulkJobCancelReport summarizes a synchronous bulk job cancellation batch.
type BulkJobCancelReport struct {
	DryRun          bool            `json:"dry_run"`
	Reason          string          `json:"reason,omitempty"`
	Requested       int             `json:"requested"`
	Matched         int             `json:"matched"`
	Succeeded       int             `json:"succeeded"`
	AlreadyInactive int             `json:"already_inactive"`
	Failed          int             `json:"failed"`
	Truncated       bool            `json:"truncated"`
	NextCursor      string          `json:"next_cursor,omitempty"`
	Results         []BulkJobResult `json:"results"`
}

// BulkJobRetryReport summarizes a synchronous bulk job retry batch.
type BulkJobRetryReport struct {
	DryRun     bool            `json:"dry_run"`
	Reason     string          `json:"reason,omitempty"`
	Requested  int             `json:"requested"`
	Matched    int             `json:"matched"`
	Succeeded  int             `json:"succeeded"`
	Skipped    int             `json:"skipped"`
	Failed     int             `json:"failed"`
	Truncated  bool            `json:"truncated"`
	NextCursor string          `json:"next_cursor,omitempty"`
	Results    []BulkJobResult `json:"results"`
}

type normalizedBulkJobRequest struct {
	jobIDs []string
	filter *JobListFilter
	cursor string
	limit  int
	reason string
}

type bulkJobTarget struct {
	id      string
	job     *domain.Job
	loadErr error
}

func (n normalizedBulkJobRequest) canonicalPayload(expectedDispatchMode *domain.DispatchMode) map[string]any {
	payload := map[string]any{
		"limit": n.limit,
	}
	if len(n.jobIDs) > 0 {
		payload["job_ids"] = n.jobIDs
	}
	if n.filter != nil {
		payload["filter"] = n.filter
	}
	if n.cursor != "" {
		payload["cursor"] = n.cursor
	}
	if n.reason != "" {
		payload["reason"] = n.reason
	}
	if expectedDispatchMode != nil {
		payload["expected_dispatch_mode"] = *expectedDispatchMode
	}
	return payload
}

func (s *Service) normalizeBulkJobRequest(req BulkJobRequest) (normalizedBulkJobRequest, error) {
	var zero normalizedBulkJobRequest
	hasIDs := req.JobIDs != nil
	hasFilter := req.Filter != nil
	if hasIDs == hasFilter {
		return zero, badRequest("exactly one of job_ids or filter must be provided", nil)
	}
	limit, err := s.normalizeBulkLimit(req.Limit)
	if err != nil {
		return zero, err
	}
	reason := strings.TrimSpace(req.Reason)
	if len(reason) > maxBulkJobReasonLen {
		return zero, badRequest(fmt.Sprintf("reason must not exceed %d characters", maxBulkJobReasonLen), nil)
	}
	cursor := strings.TrimSpace(req.Cursor)
	if hasIDs {
		return normalizeBulkJobIDs(req.JobIDs, cursor, limit, reason)
	}
	return normalizeBulkJobFilter(req.Filter, cursor, limit, reason)
}

func (s *Service) normalizeBulkLimit(limit int) (int, error) {
	maxBatch := s.cfg.MaxPageLimit
	if limit == 0 {
		return maxBatch, nil
	}
	if limit < 1 || limit > maxBatch {
		return 0, badRequest(fmt.Sprintf("limit must be between 1 and %d", maxBatch), nil)
	}
	return limit, nil
}

func normalizeBulkJobIDs(rawIDs []string, cursor string, limit int, reason string) (normalizedBulkJobRequest, error) {
	var zero normalizedBulkJobRequest
	if cursor != "" {
		return zero, badRequest("cursor is only supported with filter", nil)
	}
	if len(rawIDs) == 0 {
		return zero, badRequest("job_ids must not be empty", nil)
	}
	seen := make(map[string]struct{}, len(rawIDs))
	ids := make([]string, 0, len(rawIDs))
	for _, raw := range rawIDs {
		id := strings.TrimSpace(raw)
		if err := domain.ValidateEntityID(domain.KindJob, id); err != nil {
			return zero, badRequest(err.Error(), err)
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	sort.Strings(ids)
	if len(ids) > limit {
		return zero, badRequest(fmt.Sprintf("job_ids count %d exceeds batch limit %d", len(ids), limit), nil)
	}
	return normalizedBulkJobRequest{
		jobIDs: ids,
		limit:  limit,
		reason: reason,
	}, nil
}

func normalizeBulkJobFilter(filter *JobListFilter, cursor string, limit int, reason string) (normalizedBulkJobRequest, error) {
	var zero normalizedBulkJobRequest
	if filter.IsEmpty() {
		return zero, badRequest("filter must specify at least one of state, tenant_id, repository_id, or pool_id", nil)
	}
	if err := filter.Validate(); err != nil {
		return zero, err
	}
	return normalizedBulkJobRequest{
		filter: filter,
		cursor: cursor,
		limit:  limit,
		reason: reason,
	}, nil
}

func deriveBulkJobIdempotencyKey(op, outerKey, jobID string) string {
	sum := sha256.Sum256([]byte(op + "\x00" + outerKey + "\x00" + jobID))
	return fmt.Sprintf("bulk-%s-%s", op, hex.EncodeToString(sum[:16]))
}

func (s *Service) resolveBulkJobTargets(ctx context.Context, norm normalizedBulkJobRequest) ([]bulkJobTarget, bool, string, error) {
	if norm.filter != nil {
		page, err := s.ListJobs(ctx, *norm.filter, norm.cursor, norm.limit)
		if err != nil {
			return nil, false, "", beforeSideEffects(err)
		}
		sort.Slice(page.Items, func(i, j int) bool { return page.Items[i].ID < page.Items[j].ID })
		targets := make([]bulkJobTarget, 0, len(page.Items))
		for i := range page.Items {
			job := page.Items[i]
			targets = append(targets, bulkJobTarget{id: job.ID, job: &job})
		}
		return targets, page.NextCursor != "", page.NextCursor, nil
	}
	targets := make([]bulkJobTarget, 0, len(norm.jobIDs))
	for _, id := range norm.jobIDs {
		job, _, err := s.GetJob(ctx, id)
		if err != nil {
			if controlErrorCode(err) == ErrCodeNotFound {
				targets = append(targets, bulkJobTarget{id: id, loadErr: err})
				continue
			}
			return nil, false, "", beforeSideEffects(err)
		}
		jobCopy := job
		targets = append(targets, bulkJobTarget{id: id, job: &jobCopy})
	}
	return targets, false, "", nil
}

func bulkErrorResult(jobID, state string, err error) BulkJobResult {
	res := BulkJobResult{
		JobID:  jobID,
		Status: BulkJobStatusFailed,
		State:  state,
	}
	if ce, ok := AsControlError(err); ok {
		res.ErrorCode = string(ce.Code)
		res.ErrorDetail = ce.Detail
		if res.ErrorDetail == "" {
			res.ErrorDetail = ce.Title
		}
		res.StatusCode = ce.StatusHint
		return res
	}
	res.ErrorCode = string(ErrCodeInternal)
	res.ErrorDetail = err.Error()
	res.StatusCode = 500
	return res
}

// BulkCancelJobs synchronously and idempotently cancels a bounded batch of jobs
// selected by explicit job_ids or an indexed JobListFilter, reusing CancelJob
// revision-bound CAS rules for every eligible active job.
func (s *Service) BulkCancelJobs(ctx context.Context, opts MutateOptions, req BulkJobRequest) (BulkJobCancelReport, error) {
	var zero BulkJobCancelReport
	norm, err := s.normalizeBulkJobRequest(req)
	if err != nil {
		return zero, err
	}
	res, err := runIdempotent(ctx, s, opts, "bulk:cancel:jobs", "jobs", norm.canonicalPayload(nil), "bulk-cancel:"+opts.IdempotencyKey, "",
		func(ctx context.Context, _ string, _ bool) (idemOutcome[BulkJobCancelReport], error) {
			report, execErr := s.executeBulkCancelJobs(ctx, opts, norm)
			if execErr != nil {
				return idemOutcome[BulkJobCancelReport]{}, execErr
			}
			return idemOutcome[BulkJobCancelReport]{Value: report, Status: 200}, nil
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

func (s *Service) executeBulkCancelJobs(ctx context.Context, opts MutateOptions, norm normalizedBulkJobRequest) (BulkJobCancelReport, error) {
	targets, truncated, nextCursor, err := s.resolveBulkJobTargets(ctx, norm)
	if err != nil {
		return BulkJobCancelReport{}, err
	}
	report := BulkJobCancelReport{
		DryRun:     opts.DryRun,
		Reason:     norm.reason,
		Requested:  len(targets),
		Truncated:  truncated,
		NextCursor: nextCursor,
		Results:    make([]BulkJobResult, 0, len(targets)),
	}
	for _, target := range targets {
		item, matched := s.cancelBulkTarget(ctx, opts, target)
		if matched {
			report.Matched++
		}
		switch item.Status {
		case BulkJobStatusSucceeded:
			report.Succeeded++
		case BulkJobStatusAlreadyInactive:
			report.AlreadyInactive++
		default:
			report.Failed++
		}
		report.Results = append(report.Results, item)
	}
	return report, nil
}

func (s *Service) cancelBulkTarget(ctx context.Context, opts MutateOptions, target bulkJobTarget) (BulkJobResult, bool) {
	if target.loadErr != nil {
		return bulkErrorResult(target.id, "", target.loadErr), false
	}
	job := *target.job
	if job.State == domain.JobCancelled {
		return BulkJobResult{
			JobID:  job.ID,
			Status: BulkJobStatusAlreadyInactive,
			State:  string(job.State),
		}, true
	}
	if !jobCancellableActive(job.State) {
		return BulkJobResult{
			JobID:       job.ID,
			Status:      BulkJobStatusFailed,
			State:       string(job.State),
			ErrorCode:   string(ErrCodeStateConflict),
			ErrorDetail: fmt.Sprintf("job %q is in terminal state %q and cannot be cancelled", job.ID, job.State),
			StatusCode:  409,
		}, true
	}
	childOpts := opts
	childOpts.IdempotencyKey = deriveBulkJobIdempotencyKey("cancel", opts.IdempotencyKey, job.ID)
	childOpts.TenantID = job.TenantID
	updated, _, err := s.CancelJob(ctx, childOpts, job.ID)
	if err != nil {
		return bulkErrorResult(job.ID, string(job.State), err), true
	}
	if !opts.DryRun && updated.Revision == job.Revision {
		return BulkJobResult{
			JobID:  job.ID,
			Status: BulkJobStatusAlreadyInactive,
			State:  string(updated.State),
		}, true
	}
	return BulkJobResult{
		JobID:  job.ID,
		Status: BulkJobStatusSucceeded,
		State:  string(updated.State),
	}, true
}

// BulkRetryJobs synchronously and idempotently retries a bounded batch of
// terminal jobs selected by explicit job_ids or an indexed JobListFilter,
// routing every eligible job through RetryJob and CreateJob admission.
func (s *Service) BulkRetryJobs(ctx context.Context, opts MutateOptions, req BulkJobRequest) (BulkJobRetryReport, error) {
	var zero BulkJobRetryReport
	norm, err := s.normalizeBulkJobRequest(req)
	if err != nil {
		return zero, err
	}
	res, err := runIdempotent(ctx, s, opts, "bulk:retry:jobs", "jobs", norm.canonicalPayload(opts.ExpectedDispatchMode), "bulk-retry:"+opts.IdempotencyKey, "",
		func(ctx context.Context, _ string, _ bool) (idemOutcome[BulkJobRetryReport], error) {
			report, execErr := s.executeBulkRetryJobs(ctx, opts, norm)
			if execErr != nil {
				return idemOutcome[BulkJobRetryReport]{}, execErr
			}
			return idemOutcome[BulkJobRetryReport]{Value: report, Status: 200}, nil
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

func (s *Service) executeBulkRetryJobs(ctx context.Context, opts MutateOptions, norm normalizedBulkJobRequest) (BulkJobRetryReport, error) {
	targets, truncated, nextCursor, err := s.resolveBulkJobTargets(ctx, norm)
	if err != nil {
		return BulkJobRetryReport{}, err
	}
	report := BulkJobRetryReport{
		DryRun:     opts.DryRun,
		Reason:     norm.reason,
		Requested:  len(targets),
		Truncated:  truncated,
		NextCursor: nextCursor,
		Results:    make([]BulkJobResult, 0, len(targets)),
	}
	for _, target := range targets {
		item, matched := s.retryBulkTarget(ctx, opts, target)
		if matched {
			report.Matched++
		}
		switch item.Status {
		case BulkJobStatusSucceeded:
			report.Succeeded++
		case BulkJobStatusSkipped:
			report.Skipped++
		default:
			report.Failed++
		}
		report.Results = append(report.Results, item)
	}
	return report, nil
}

func (s *Service) retryBulkTarget(ctx context.Context, opts MutateOptions, target bulkJobTarget) (BulkJobResult, bool) {
	if target.loadErr != nil {
		return bulkErrorResult(target.id, "", target.loadErr), false
	}
	job := *target.job
	if !jobRetryableTerminal(job.State) {
		return BulkJobResult{
			JobID:       job.ID,
			Status:      BulkJobStatusSkipped,
			State:       string(job.State),
			ErrorCode:   string(ErrCodeStateConflict),
			ErrorDetail: fmt.Sprintf("job %q is in active state %q and cannot be retried", job.ID, job.State),
			StatusCode:  409,
		}, true
	}
	childOpts := opts
	childOpts.IdempotencyKey = deriveBulkJobIdempotencyKey("retry", opts.IdempotencyKey, job.ID)
	childOpts.TenantID = job.TenantID
	created, _, err := s.RetryJob(ctx, childOpts, job.ID)
	if err != nil {
		return bulkErrorResult(job.ID, string(job.State), err), true
	}
	item := BulkJobResult{
		JobID:  job.ID,
		Status: BulkJobStatusSucceeded,
		State:  string(created.State),
	}
	if !opts.DryRun {
		item.RetryJobID = created.ID
	}
	return item, true
}
