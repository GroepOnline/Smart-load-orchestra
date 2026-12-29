package control

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// BulkJobAction identifies the mutation performed by a synchronous bulk job endpoint.
type BulkJobAction string

const (
	// BulkJobActionCancel cancels eligible active jobs.
	BulkJobActionCancel BulkJobAction = "cancel"
	// BulkJobActionRetry clones eligible terminal jobs through CreateJob admission.
	BulkJobActionRetry BulkJobAction = "retry"
)

// BulkJobResultStatus reports the deterministic per-job outcome in a bulk report.
type BulkJobResultStatus string

const (
	// BulkJobResultSucceeded indicates the job transitioned or was retried (or validated on dry-run).
	BulkJobResultSucceeded BulkJobResultStatus = "succeeded"
	// BulkJobResultAlreadyInactive indicates a cancel target was already cancelled.
	BulkJobResultAlreadyInactive BulkJobResultStatus = "already_inactive"
	// BulkJobResultSkipped indicates the job was intentionally skipped.
	BulkJobResultSkipped BulkJobResultStatus = "skipped"
	// BulkJobResultFailed indicates the job failed validation, state check, or admission.
	BulkJobResultFailed BulkJobResultStatus = "failed"
)

const maxBulkJobReasonLen = 512

// BulkJobRequest selects a bounded batch of jobs by explicit IDs or indexed filter.
type BulkJobRequest struct {
	JobIDs []string       `json:"job_ids,omitempty"`
	Filter *JobListFilter `json:"filter,omitempty"`
	Cursor string         `json:"cursor,omitempty"`
	Limit  int            `json:"limit,omitempty"`
	Reason string         `json:"reason,omitempty"`
}

// BulkJobResult captures the per-job outcome inside a BulkJobReport.
type BulkJobResult struct {
	JobID       string              `json:"job_id"`
	Status      BulkJobResultStatus `json:"status"`
	State       domain.JobState     `json:"state,omitempty"`
	NewJobID    string              `json:"new_job_id,omitempty"`
	ErrorCode   ErrorCode           `json:"error_code,omitempty"`
	ErrorDetail string              `json:"error_detail,omitempty"`
}

// BulkJobReport summarizes a synchronous bulk cancel or retry operation.
type BulkJobReport struct {
	Action          BulkJobAction   `json:"action"`
	DryRun          bool            `json:"dry_run"`
	Reason          string          `json:"reason,omitempty"`
	Requested       int             `json:"requested"`
	Matched         int             `json:"matched"`
	Succeeded       int             `json:"succeeded"`
	AlreadyInactive int             `json:"already_inactive"`
	Skipped         int             `json:"skipped"`
	Failed          int             `json:"failed"`
	Truncated       bool            `json:"truncated"`
	NextCursor      string          `json:"next_cursor,omitempty"`
	Results         []BulkJobResult `json:"results"`
}

type normalizedBulkJobRequest struct {
	jobIDs []string
	filter *JobListFilter
	cursor string
	limit  int
	reason string
}

type bulkJobTarget struct {
	id    string
	job   *domain.Job
	found bool
}

// BulkCancelJobs synchronously cancels a bounded batch of jobs selected by
// explicit job_ids or indexed filter predicates, reusing Service.CancelJob
// CAS rules and runIdempotent replay safety.
func (s *jobLifecycleService) BulkCancelJobs(ctx context.Context, opts MutateOptions, req BulkJobRequest) (BulkJobReport, error) {
	return s.svc.executeBulkJobAction(ctx, opts, BulkJobActionCancel, req)
}

// BulkRetryJobs synchronously retries a bounded batch of terminal jobs selected
// by explicit job_ids or indexed filter predicates, reusing Service.RetryJob
// admission rules and runIdempotent replay safety.
func (s *jobLifecycleService) BulkRetryJobs(ctx context.Context, opts MutateOptions, req BulkJobRequest) (BulkJobReport, error) {
	if opts.ExpectedDispatchMode != nil && !opts.ExpectedDispatchMode.Valid() {
		return BulkJobReport{}, badRequest(fmt.Sprintf("invalid expected_dispatch_mode %q", *opts.ExpectedDispatchMode), nil)
	}
	return s.svc.executeBulkJobAction(ctx, opts, BulkJobActionRetry, req)
}

func (s *jobLifecycleService) executeBulkJobAction(ctx context.Context, opts MutateOptions, action BulkJobAction, req BulkJobRequest) (BulkJobReport, error) {
	var zero BulkJobReport
	norm, err := s.svc.normalizeBulkJobRequest(req)
	if err != nil {
		return zero, err
	}
	candidateEntityID, err := s.svc.deps.IDs.NewEntityID(domain.KindJob)
	if err != nil {
		return zero, err
	}
	payload := struct {
		JobIDs               []string             `json:"job_ids,omitempty"`
		Filter               *JobListFilter       `json:"filter,omitempty"`
		Cursor               string               `json:"cursor,omitempty"`
		Limit                int                  `json:"limit,omitempty"`
		Reason               string               `json:"reason,omitempty"`
		ExpectedDispatchMode *domain.DispatchMode `json:"expected_dispatch_mode,omitempty"`
		DryRun               bool                 `json:"dry_run,omitempty"`
	}{
		JobIDs:               norm.jobIDs,
		Filter:               norm.filter,
		Cursor:               norm.cursor,
		Limit:                norm.limit,
		Reason:               norm.reason,
		ExpectedDispatchMode: opts.ExpectedDispatchMode,
		DryRun:               opts.DryRun,
	}
	op := "bulk:" + string(action) + ":jobs"
	candidateID := "bulk-" + string(action) + ":" + candidateEntityID
	var partialReport BulkJobReport
	res, err := runIdempotent(ctx, s.svc, opts, op, "jobs", payload, candidateID, "",
		func(ctx context.Context, _ string, _ bool) (idemOutcome[BulkJobReport], error) {
			report, runErr := s.svc.runBulkJobAction(ctx, opts, action, norm)
			if runErr != nil {
				partialReport = report
				return idemOutcome[BulkJobReport]{}, runErr
			}
			return idemOutcome[BulkJobReport]{Value: report, Status: 200}, nil
		})
	if err != nil {
		return partialReport, err
	}
	return res.Value, nil
}

func (s *jobLifecycleService) normalizeBulkJobRequest(req BulkJobRequest) (normalizedBulkJobRequest, error) {
	var zero normalizedBulkJobRequest
	hasIDs := req.JobIDs != nil
	hasFilter := req.Filter != nil
	if hasIDs == hasFilter {
		return zero, badRequest("exactly one of job_ids or filter must be provided", nil)
	}
	reason := strings.TrimSpace(req.Reason)
	if utf8.RuneCountInString(reason) > maxBulkJobReasonLen {
		return zero, badRequest(fmt.Sprintf("reason must be at most %d characters", maxBulkJobReasonLen), nil)
	}
	maxBatch := s.svc.cfg.MaxPageLimit
	if req.Limit < 0 || req.Limit > maxBatch {
		return zero, badRequest(fmt.Sprintf("limit must be between 1 and %d", maxBatch), nil)
	}
	if hasFilter {
		return normalizeBulkFilterRequest(req, maxBatch, reason)
	}
	return normalizeBulkIDsRequest(req, maxBatch, reason)
}

func normalizeBulkFilterRequest(req BulkJobRequest, maxBatch int, reason string) (normalizedBulkJobRequest, error) {
	var zero normalizedBulkJobRequest
	filter := *req.Filter
	if filter.IsEmpty() {
		return zero, badRequest("filter must specify at least one predicate (state, tenant_id, repository_id, or pool_id)", nil)
	}
	if err := filter.Validate(); err != nil {
		return zero, err
	}
	limit := req.Limit
	if limit == 0 {
		limit = maxBatch
	}
	return normalizedBulkJobRequest{
		filter: &filter,
		cursor: strings.TrimSpace(req.Cursor),
		limit:  limit,
		reason: reason,
	}, nil
}

func normalizeBulkIDsRequest(req BulkJobRequest, maxBatch int, reason string) (normalizedBulkJobRequest, error) {
	var zero normalizedBulkJobRequest
	if len(req.JobIDs) == 0 {
		return zero, badRequest("job_ids must not be empty", nil)
	}
	if strings.TrimSpace(req.Cursor) != "" {
		return zero, badRequest("cursor is only supported with filter selector", nil)
	}
	seen := make(map[string]struct{}, len(req.JobIDs))
	ids := make([]string, 0, len(req.JobIDs))
	for _, rawID := range req.JobIDs {
		id := strings.TrimSpace(rawID)
		if err := domain.ValidateEntityID(domain.KindJob, id); err != nil {
			return zero, badRequest(err.Error(), err)
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	limit := maxBatch
	if req.Limit > 0 {
		limit = req.Limit
	}
	if len(ids) > limit {
		return zero, badRequest(fmt.Sprintf("job_ids count %d exceeds batch limit %d", len(ids), limit), nil)
	}
	return normalizedBulkJobRequest{
		jobIDs: ids,
		limit:  req.Limit,
		reason: reason,
	}, nil
}

func (s *jobLifecycleService) resolveBulkJobTargets(ctx context.Context, norm normalizedBulkJobRequest) ([]bulkJobTarget, bool, string, error) {
	if norm.filter != nil {
		page, err := listJobs(ctx, s.svc, *norm.filter, norm.cursor, norm.limit)
		if err != nil {
			return nil, false, "", beforeSideEffects(err)
		}
		slices.SortFunc(page.Items, func(a, b domain.Job) int { return cmp.Compare(a.ID, b.ID) })
		targets := make([]bulkJobTarget, 0, len(page.Items))
		for i := range page.Items {
			job := page.Items[i]
			targets = append(targets, bulkJobTarget{id: job.ID, job: &job, found: true})
		}
		return targets, page.NextCursor != "", page.NextCursor, nil
	}
	loaded, err := s.svc.deps.Aux.LoadJobsBatch(ctx, norm.jobIDs)
	if err != nil {
		return nil, false, "", beforeSideEffects(translateError(err))
	}
	if len(loaded) != len(norm.jobIDs) {
		return nil, false, "", beforeSideEffects(fmt.Errorf("control: unexpected batch job load count %d for %d ids", len(loaded), len(norm.jobIDs)))
	}
	targets := make([]bulkJobTarget, 0, len(norm.jobIDs))
	for i, entry := range loaded {
		id := norm.jobIDs[i]
		if !entry.Found {
			targets = append(targets, bulkJobTarget{id: id, found: false})
			continue
		}
		var job domain.Job
		if err := json.Unmarshal(entry.Payload, &job); err != nil {
			return nil, false, "", beforeSideEffects(fmt.Errorf("control: decode %s %q: %w", domain.KindJob, id, err))
		}
		targets = append(targets, bulkJobTarget{id: id, job: &job, found: true})
	}
	return targets, false, "", nil
}

func (s *jobLifecycleService) runBulkJobAction(ctx context.Context, opts MutateOptions, action BulkJobAction, norm normalizedBulkJobRequest) (BulkJobReport, error) {
	targets, truncated, nextCursor, err := s.svc.resolveBulkJobTargets(ctx, norm)
	if err != nil {
		return BulkJobReport{}, err
	}
	report := BulkJobReport{
		Action:     action,
		DryRun:     opts.DryRun,
		Reason:     norm.reason,
		Requested:  len(targets),
		Truncated:  truncated,
		NextCursor: nextCursor,
		Results:    make([]BulkJobResult, 0, len(targets)),
	}
	var cancelMaxAttempts int
	for _, target := range targets {
		if target.found {
			report.Matched++
		}
		item, runErr := s.svc.applyBulkJobTarget(ctx, opts, action, target, &cancelMaxAttempts)
		if runErr != nil {
			// A storage error can leave the mutation outcome unknown. Do not
			// claim a final job state or expose the underlying error in the report.
			recordBulkJobResult(&report, BulkJobResult{
				JobID:       target.id,
				Status:      BulkJobResultFailed,
				ErrorCode:   ErrCodeInternal,
				ErrorDetail: "bulk job mutation outcome could not be confirmed",
			})
			err = runErr
			break
		}
		recordBulkJobResult(&report, item)
	}
	slices.SortFunc(report.Results, func(a, b BulkJobResult) int { return cmp.Compare(a.JobID, b.JobID) })
	return report, err
}

func (s *jobLifecycleService) applyBulkJobTarget(ctx context.Context, opts MutateOptions, action BulkJobAction, target bulkJobTarget, cancelMaxAttempts *int) (BulkJobResult, error) {
	if !target.found || target.job == nil {
		return BulkJobResult{
			JobID:       target.id,
			Status:      BulkJobResultFailed,
			ErrorCode:   ErrCodeNotFound,
			ErrorDetail: fmt.Sprintf("job %q not found", target.id),
		}, nil
	}
	childOpts := MutateOptions{
		IdempotencyKey:       deriveBulkJobIdempotencyKey(action, opts.IdempotencyKey, target.id),
		TenantID:             target.job.TenantID,
		Reviewer:             opts.Reviewer,
		Scopes:               opts.Scopes,
		DryRun:               opts.DryRun,
		ExpectedDispatchMode: opts.ExpectedDispatchMode,
	}
	if action == BulkJobActionCancel {
		return s.svc.applyBulkCancelTarget(ctx, childOpts, *target.job, cancelMaxAttempts)
	}
	return s.svc.applyBulkRetryTarget(ctx, childOpts, *target.job)
}

func (s *jobLifecycleService) applyBulkCancelTarget(ctx context.Context, childOpts MutateOptions, job domain.Job, cancelMaxAttempts *int) (BulkJobResult, error) {
	if job.State == domain.JobCancelled {
		return BulkJobResult{
			JobID:  job.ID,
			Status: BulkJobResultAlreadyInactive,
			State:  domain.JobCancelled,
		}, nil
	}
	if !jobCancellableActive(job.State) {
		return BulkJobResult{
			JobID:       job.ID,
			Status:      BulkJobResultFailed,
			State:       job.State,
			ErrorCode:   ErrCodeStateConflict,
			ErrorDetail: fmt.Sprintf("job %q is in terminal state %q and cannot be cancelled", job.ID, job.State),
		}, nil
	}
	if *cancelMaxAttempts <= 0 {
		attempts, err := s.svc.jobCancellationMaxAttempts(ctx)
		if err != nil {
			if ce, ok := AsControlError(err); ok {
				return BulkJobResult{
					JobID:       job.ID,
					Status:      BulkJobResultFailed,
					State:       job.State,
					ErrorCode:   ce.Code,
					ErrorDetail: ce.Detail,
				}, nil
			}
			return BulkJobResult{}, err
		}
		*cancelMaxAttempts = attempts
	}
	updated, _, err := s.svc.cancelJobWithInitial(ctx, childOpts, job.ID, &job, *cancelMaxAttempts)
	if err != nil {
		if ce, ok := AsControlError(err); ok {
			return BulkJobResult{
				JobID:       job.ID,
				Status:      BulkJobResultFailed,
				State:       job.State,
				ErrorCode:   ce.Code,
				ErrorDetail: ce.Detail,
			}, nil
		}
		return BulkJobResult{}, err
	}
	return BulkJobResult{
		JobID:  job.ID,
		Status: BulkJobResultSucceeded,
		State:  updated.State,
	}, nil
}

func (s *jobLifecycleService) applyBulkRetryTarget(ctx context.Context, childOpts MutateOptions, job domain.Job) (BulkJobResult, error) {
	if !jobRetryableTerminal(job.State) {
		return BulkJobResult{
			JobID:       job.ID,
			Status:      BulkJobResultFailed,
			State:       job.State,
			ErrorCode:   ErrCodeStateConflict,
			ErrorDetail: fmt.Sprintf("job %q is in active state %q and cannot be retried", job.ID, job.State),
		}, nil
	}
	created, _, err := s.svc.retryJobWithInitial(ctx, childOpts, job.ID, &job, RetryJobOverrides{})
	if err != nil {
		if ce, ok := AsControlError(err); ok {
			return BulkJobResult{
				JobID:       job.ID,
				Status:      BulkJobResultFailed,
				State:       job.State,
				ErrorCode:   ce.Code,
				ErrorDetail: ce.Detail,
			}, nil
		}
		return BulkJobResult{}, err
	}
	result := BulkJobResult{
		JobID:  job.ID,
		Status: BulkJobResultSucceeded,
		State:  created.State,
	}
	if !childOpts.DryRun {
		result.NewJobID = created.ID
	}
	return result, nil
}

func recordBulkJobResult(report *BulkJobReport, item BulkJobResult) {
	report.Results = append(report.Results, item)
	switch item.Status {
	case BulkJobResultSucceeded:
		report.Succeeded++
	case BulkJobResultAlreadyInactive:
		report.AlreadyInactive++
	case BulkJobResultSkipped:
		report.Skipped++
	case BulkJobResultFailed:
		report.Failed++
	}
}

func deriveBulkJobIdempotencyKey(action BulkJobAction, outerKey, jobID string) string {
	sum := sha256.Sum256([]byte(string(action) + "\x00" + outerKey + "\x00" + jobID))
	return fmt.Sprintf("bulk-%s-%s", action, hex.EncodeToString(sum[:24]))
}
