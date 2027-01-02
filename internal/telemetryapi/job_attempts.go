package telemetryapi

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi/diagnostics"
)

type attemptRuntimeBatchReader interface {
	AttemptRuntimeBatch(ctx context.Context, poolID string, attemptIDs []string) ([]map[string]string, error)
}

func (t *transport) ListJobAttempts(w http.ResponseWriter, r *http.Request, jobId string, params telemetryhttp.ListJobAttemptsParams) {
	page, err := t.svc.ListJobAttempts(r.Context(), jobId, params.Cursor)
	if err != nil {
		writeProblem(w, err)
		return
	}
	problem.WriteJSON(w, http.StatusOK, telemetryhttp.ListJobAttempts200JSONResponse{Items: page.Items, NextCursor: page.Next})
}

func (t *transport) GetJobDiagnostics(w http.ResponseWriter, r *http.Request, jobId string, params telemetryhttp.GetJobDiagnosticsParams) {
	diag, err := t.svc.GetJobDiagnostics(r.Context(), jobId, params.LogTailLines)
	if err != nil {
		writeProblem(w, err)
		return
	}
	problem.WriteJSON(w, http.StatusOK, diag)
}

// GetJobDiagnostics returns a bounded single-round-trip diagnostic snapshot for jobID.
func (r *replayArtifactService) GetJobDiagnostics(ctx context.Context, jobID string, logTailLines *int) (telemetryhttp.JobDiagnostics, error) {
	s := r.svc
	return diagnostics.Build(ctx, diagnostics.Params{
		Entities:     s.deps.Entities,
		Logs:         s.deps.Logs,
		PageLimit:    s.cfg.PageLimit,
		MaxBodyBytes: s.cfg.MaxBodyBytes,
		ProjectAttempts: func(ctx context.Context, poolID string, attempts []domain.Attempt) []telemetryhttp.RuntimeAttempt {
			return projectRuntimeAttempts(ctx, s, poolID, attempts)
		},
		LoadJob:       r.loadJob,
		TranslateErr:  translateError,
		ErrBadRequest: ErrBadRequest,
	}, jobID, logTailLines)
}

// ListJobAttempts returns ordered attempt summaries for jobID using cursor pagination.
func (r *replayArtifactService) ListJobAttempts(ctx context.Context, jobID string, cursor *string) (Page[telemetryhttp.RuntimeAttempt], error) {
	s := r.svc
	if strings.TrimSpace(jobID) == "" {
		return Page[telemetryhttp.RuntimeAttempt]{}, fmt.Errorf("%w: empty job_id", ErrBadRequest)
	}
	if _, err := redisstore.AttemptJobIndexKey(jobID); err != nil {
		return Page[telemetryhttp.RuntimeAttempt]{}, fmt.Errorf("%w: invalid job_id", ErrBadRequest)
	}
	start := ""
	if cursor != nil && *cursor != "" {
		if _, err := redisstore.EntitySlotKey(domain.KindAttempt, *cursor); err != nil {
			return Page[telemetryhttp.RuntimeAttempt]{}, fmt.Errorf("%w: invalid cursor", ErrBadRequest)
		}
		start = *cursor
	}
	job, err := s.loadJob(ctx, jobID)
	if err != nil {
		return Page[telemetryhttp.RuntimeAttempt]{}, err
	}
	attempts, next, err := s.loadJobAttemptsPage(ctx, jobID, start)
	if err != nil {
		return Page[telemetryhttp.RuntimeAttempt]{}, err
	}
	items := projectRuntimeAttempts(ctx, s, job.PoolID, attempts)
	var nextp *string
	if next != "" {
		nextp = &next
	}
	return Page[telemetryhttp.RuntimeAttempt]{Items: items, Next: nextp}, nil
}

func (r *replayArtifactService) loadJobAttemptsPage(ctx context.Context, jobID, cursor string) ([]domain.Attempt, string, error) {
	return diagnostics.LoadJobAttemptsPage(ctx, r.svc.deps.Entities, jobID, cursor, r.svc.cfg.PageLimit, ErrBadRequest)
}

func projectRuntimeAttempts(ctx context.Context, s *Service, poolID string, attempts []domain.Attempt) []telemetryhttp.RuntimeAttempt {
	items := make([]telemetryhttp.RuntimeAttempt, 0, len(attempts))
	if poolID != "" && len(attempts) > 1 {
		if batchReader, ok := s.deps.Logs.(attemptRuntimeBatchReader); ok {
			attemptIDs := make([]string, len(attempts))
			for i, att := range attempts {
				attemptIDs[i] = att.ID
			}
			batch, err := batchReader.AttemptRuntimeBatch(ctx, poolID, attemptIDs)
			if err == nil && len(batch) == len(attempts) {
				for i, att := range attempts {
					if live, ok := projectLiveRuntimeAttemptFields(batch[i], att); ok {
						items = append(items, live)
						continue
					}
					items = append(items, runtimeAttemptFromDomain(att))
				}
				return items
			}
			for _, att := range attempts {
				items = append(items, runtimeAttemptFromDomain(att))
			}
			return items
		}
	}
	for _, att := range attempts {
		items = append(items, s.projectRuntimeAttempt(ctx, poolID, att))
	}
	return items
}

func (r *replayArtifactService) projectRuntimeAttempt(ctx context.Context, poolID string, att domain.Attempt) telemetryhttp.RuntimeAttempt {
	s := r.svc
	if live, ok := s.tryLiveRuntimeAttempt(ctx, poolID, att); ok {
		return live
	}
	return runtimeAttemptFromDomain(att)
}

func (r *replayArtifactService) tryLiveRuntimeAttempt(ctx context.Context, poolID string, att domain.Attempt) (telemetryhttp.RuntimeAttempt, bool) {
	s := r.svc
	if poolID == "" {
		return telemetryhttp.RuntimeAttempt{}, false
	}
	fields, err := s.deps.Logs.AttemptRuntime(ctx, poolID, att.ID)
	if err != nil {
		return telemetryhttp.RuntimeAttempt{}, false
	}
	return projectLiveRuntimeAttemptFields(fields, att)
}

func projectLiveRuntimeAttemptFields(fields map[string]string, att domain.Attempt) (telemetryhttp.RuntimeAttempt, bool) {
	if len(fields) == 0 {
		return telemetryhttp.RuntimeAttempt{}, false
	}
	vals, updatedAt, err := runtimeAttemptBaseline(fields)
	if err != nil || fields["job"] != att.JobID || fields["sys"] != att.SystemID {
		return telemetryhttp.RuntimeAttempt{}, false
	}
	out := telemetryhttp.RuntimeAttempt{
		Id:             att.ID,
		SchemaVersion:  telemetryhttp.RuntimeAttemptSchemaVersionN10,
		Revision:       vals.revision,
		CreatedAt:      runtimeTime(vals.createdMs),
		UpdatedAt:      updatedAt,
		JobId:          fields["job"],
		SystemId:       fields["sys"],
		FenceToken:     vals.fence,
		HandoffMode:    telemetryhttp.RuntimeAttemptHandoffMode(fields["kind"]),
		IsolationClass: fields["isolation"],
		EstimatedUnits: vals.estimatedUnits,
		State:          telemetryhttp.RuntimeAttemptState(fields["state"]),
	}
	if !out.HandoffMode.Valid() || !out.State.Valid() || out.IsolationClass == "" {
		return telemetryhttp.RuntimeAttempt{}, false
	}
	if err := applyRuntimeAttemptOptionalEvidence(fields, &out); err != nil {
		return telemetryhttp.RuntimeAttempt{}, false
	}
	return out, true
}

func runtimeAttemptFromDomain(att domain.Attempt) telemetryhttp.RuntimeAttempt {
	out := telemetryhttp.RuntimeAttempt{
		Id:                 att.ID,
		SchemaVersion:      telemetryhttp.RuntimeAttemptSchemaVersionN10,
		Revision:           att.Revision,
		CreatedAt:          att.CreatedAt,
		UpdatedAt:          att.UpdatedAt,
		JobId:              att.JobID,
		SystemId:           att.SystemID,
		FenceToken:         att.FenceToken,
		HandoffMode:        telemetryhttp.RuntimeAttemptHandoffMode(att.HandoffMode),
		IsolationClass:     att.IsolationClass,
		EstimatedUnits:     att.EstimatedUnits,
		State:              telemetryhttp.RuntimeAttemptState(att.State),
		MeasuredUsage:      att.MeasuredUsage,
		MeasuredDurationMs: att.MeasuredDurationMS,
		LogComplete:        att.LogComplete,
		ExecutorDigest:     att.ExecutorDigest,
	}
	if att.LeaseExpiresAtMs > 0 {
		lease := att.LeaseExpiresAtMs
		out.LeaseExpiresAtMs = &lease
	}
	return out
}
