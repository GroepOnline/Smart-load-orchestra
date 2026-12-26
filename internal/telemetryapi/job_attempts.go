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

func (t *transport) ListJobAttempts(w http.ResponseWriter, r *http.Request, jobId string, params telemetryhttp.ListJobAttemptsParams) {
	page, err := t.svc.ListJobAttempts(r.Context(), jobId, params.Cursor)
	if err != nil {
		writeProblem(w, err)
		return
	}
	problem.WriteJSON(w, http.StatusOK, telemetryhttp.ListJobAttempts200JSONResponse{Items: page.Items, NextCursor: page.Next})
}

// ListJobAttempts returns ordered attempt summaries for jobID using cursor pagination.
func (s *Service) ListJobAttempts(ctx context.Context, jobID string, cursor *string) (page[telemetryhttp.RuntimeAttempt], error) {
	if strings.TrimSpace(jobID) == "" {
		return page[telemetryhttp.RuntimeAttempt]{}, fmt.Errorf("%w: empty job_id", ErrBadRequest)
	}
	if _, err := redisstore.AttemptJobIndexKey(jobID); err != nil {
		return page[telemetryhttp.RuntimeAttempt]{}, fmt.Errorf("%w: invalid job_id", ErrBadRequest)
	}
	start := ""
	if cursor != nil && *cursor != "" {
		if _, err := redisstore.EntitySlotKey(domain.KindAttempt, *cursor); err != nil {
			return page[telemetryhttp.RuntimeAttempt]{}, fmt.Errorf("%w: invalid cursor", ErrBadRequest)
		}
		start = *cursor
	}
	if err := s.ensureJobExists(ctx, jobID); err != nil {
		return page[telemetryhttp.RuntimeAttempt]{}, err
	}
	attempts, next, err := s.loadJobAttemptsPage(ctx, jobID, start)
	if err != nil {
		return page[telemetryhttp.RuntimeAttempt]{}, err
	}
	items := make([]telemetryhttp.RuntimeAttempt, 0, len(attempts))
	for _, att := range attempts {
		items = append(items, s.projectRuntimeAttempt(ctx, att))
	}
	var nextp *string
	if next != "" {
		nextp = &next
	}
	return page[telemetryhttp.RuntimeAttempt]{Items: items, Next: nextp}, nil
}

func (s *Service) ensureJobExists(ctx context.Context, jobID string) error {
	_, _, err := s.deps.Entities.Load(ctx, domain.KindJob, jobID)
	if err == nil {
		return nil
	}
	if errors.Is(err, redisstore.ErrBadInput) || errors.Is(err, redisstore.ErrKey) {
		return fmt.Errorf("%w: invalid job_id", ErrBadRequest)
	}
	if errors.Is(err, redisstore.ErrNotFound) {
		return fmt.Errorf("%w: job %q", ErrNotFound, jobID)
	}
	return fmt.Errorf("telemetryapi: load job %q: %w", jobID, err)
}

func (s *Service) loadJobAttemptsPage(ctx context.Context, jobID, cursor string) ([]domain.Attempt, string, error) {
	if reader, ok := s.deps.Entities.(jobAttemptIndexReader); ok {
		raws, next, err := reader.ListJobAttempts(ctx, jobID, cursor, s.cfg.PageLimit)
		if err != nil {
			if errors.Is(err, redisstore.ErrBadInput) {
				return nil, "", fmt.Errorf("%w: %v", ErrBadRequest, err)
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

func (s *Service) scanJobAttemptsFallback(ctx context.Context, jobID, cursor string) ([]domain.Attempt, string, error) {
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

func (s *Service) projectRuntimeAttempt(ctx context.Context, att domain.Attempt) telemetryhttp.RuntimeAttempt {
	if live, ok := s.tryLiveRuntimeAttempt(ctx, att); ok {
		return live
	}
	return runtimeAttemptFromDomain(att)
}

func (s *Service) tryLiveRuntimeAttempt(ctx context.Context, att domain.Attempt) (telemetryhttp.RuntimeAttempt, bool) {
	poolID, err := s.loadSystemPool(ctx, att.SystemID)
	if err != nil {
		return telemetryhttp.RuntimeAttempt{}, false
	}
	fields, err := s.deps.Logs.AttemptRuntime(ctx, poolID, att.ID)
	if err != nil || len(fields) == 0 {
		return telemetryhttp.RuntimeAttempt{}, false
	}
	ints, updatedAt, err := runtimeAttemptBaseline(fields)
	if err != nil || fields["job"] != att.JobID || fields["sys"] != att.SystemID {
		return telemetryhttp.RuntimeAttempt{}, false
	}
	out := telemetryhttp.RuntimeAttempt{
		Id:             att.ID,
		SchemaVersion:  telemetryhttp.RuntimeAttemptSchemaVersionN10,
		Revision:       ints["revision"],
		CreatedAt:      runtimeTime(ints["created_ms"]),
		UpdatedAt:      updatedAt,
		JobId:          fields["job"],
		SystemId:       fields["sys"],
		FenceToken:     ints["fence"],
		HandoffMode:    telemetryhttp.RuntimeAttemptHandoffMode(fields["kind"]),
		IsolationClass: fields["isolation"],
		EstimatedUnits: ints["estimated_units"],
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
