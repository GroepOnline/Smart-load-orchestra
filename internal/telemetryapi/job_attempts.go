package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type jobAttemptIndexReader interface {
	ListJobAttempts(ctx context.Context, jobID, cursor string, limit int) ([]json.RawMessage, string, error)
}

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
	s := r.svc
	if reader, ok := s.deps.Entities.(jobAttemptIndexReader); ok {
		raws, next, err := reader.ListJobAttempts(ctx, jobID, cursor, s.cfg.PageLimit)
		if err != nil {
			if errors.Is(err, redisstore.ErrBadInput) {
				return nil, "", fmt.Errorf("%w: %w", ErrBadRequest, err)
			}
			return nil, "", fmt.Errorf("telemetryapi: list job attempts: %w", err)
		}
		attempts := make([]domain.Attempt, 0, len(raws))
		for _, raw := range raws {
			var att domain.Attempt
			if err := convert(raw, &att); err != nil {
				return nil, "", err
			}
			attempts = append(attempts, att)
		}
		return attempts, next, nil
	}
	return s.scanJobAttemptsFallback(ctx, jobID, cursor)
}

func (r *replayArtifactService) scanJobAttemptsFallback(ctx context.Context, jobID, cursor string) ([]domain.Attempt, string, error) {
	s := r.svc
	var matched []domain.Attempt
	scanCursor := cursor
	batchLimit := max(s.cfg.PageLimit, 256)
	for len(matched) <= s.cfg.PageLimit {
		raws, next, err := s.deps.Entities.Scan(ctx, domain.KindAttempt, scanCursor, batchLimit)
		if err != nil {
			return nil, "", fmt.Errorf("telemetryapi: scan attempts: %w", err)
		}
		for _, raw := range raws {
			var att domain.Attempt
			if err := convert(raw, &att); err != nil {
				return nil, "", err
			}
			if att.JobID == jobID && (cursor == "" || att.ID > cursor) {
				matched = append(matched, att)
				if len(matched) > s.cfg.PageLimit {
					break
				}
			}
		}
		if next == "" {
			break
		}
		scanCursor = next
	}
	if len(matched) <= s.cfg.PageLimit {
		return matched, "", nil
	}
	pageItems := matched[:s.cfg.PageLimit]
	return pageItems, pageItems[len(pageItems)-1].ID, nil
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
