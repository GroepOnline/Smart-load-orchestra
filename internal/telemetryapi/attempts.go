package telemetryapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
)

type activeAttemptIndexReader interface {
	ListActiveAttempts(ctx context.Context, cursor string, limit int) ([]json.RawMessage, string, error)
}

type activeAttemptProjection struct {
	ID       string              `json:"id"`
	JobID    string              `json:"job_id"`
	SystemID string              `json:"system_id"`
	State    domain.AttemptState `json:"state"`
}

func decodeActiveAttempt(raw json.RawMessage) (telemetryhttp.ActiveAttempt, bool, error) {
	var att activeAttemptProjection
	if err := json.Unmarshal(raw, &att); err != nil {
		return telemetryhttp.ActiveAttempt{}, false, fmt.Errorf("telemetryapi: decode attempt: %w", err)
	}
	if !att.State.IsActive() {
		return telemetryhttp.ActiveAttempt{}, false, nil
	}
	return telemetryhttp.ActiveAttempt{
		AttemptId: att.ID,
		JobId:     att.JobID,
		SystemId:  att.SystemID,
		State:     telemetryhttp.ActiveAttemptState(att.State),
	}, true, nil
}

// ListAttempts returns a cursor-paginated page of active execution attempts
// (offered, claimed, running, or reconciling) for runner occupancy telemetry.
func (c *attemptService) ListAttempts(ctx context.Context, cursor *string) (Page[telemetryhttp.ActiveAttempt], error) {
	s := c.svc
	scanCursor := ""
	if cursor != nil {
		scanCursor = *cursor
	}
	if reader, ok := s.deps.Entities.(activeAttemptIndexReader); ok {
		return s.listActiveAttemptsIndexed(ctx, reader, scanCursor)
	}
	return s.listActiveAttemptsFallback(ctx, scanCursor)
}

func (c *attemptService) listActiveAttemptsIndexed(ctx context.Context, reader activeAttemptIndexReader, cursor string) (Page[telemetryhttp.ActiveAttempt], error) {
	s := c.svc
	raws, next, err := reader.ListActiveAttempts(ctx, cursor, s.cfg.PageLimit)
	if err != nil {
		return Page[telemetryhttp.ActiveAttempt]{}, err
	}
	items := make([]telemetryhttp.ActiveAttempt, 0, len(raws))
	for _, raw := range raws {
		active, ok, err := decodeActiveAttempt(raw)
		if err != nil {
			return Page[telemetryhttp.ActiveAttempt]{}, err
		}
		if !ok {
			continue
		}
		items = append(items, active)
	}
	var nextp *string
	if next != "" {
		nextp = &next
	}
	return Page[telemetryhttp.ActiveAttempt]{Items: items, Next: nextp}, nil
}

func (c *attemptService) listActiveAttemptsFallback(ctx context.Context, scanCursor string) (Page[telemetryhttp.ActiveAttempt], error) {
	s := c.svc
	batchLimit := max(s.cfg.PageLimit, 256)
	items := make([]telemetryhttp.ActiveAttempt, 0)
	for {
		raws, next, err := s.deps.Entities.Scan(ctx, domain.KindAttempt, scanCursor, batchLimit)
		if err != nil {
			return Page[telemetryhttp.ActiveAttempt]{}, err
		}
		for _, raw := range raws {
			active, ok, err := decodeActiveAttempt(raw)
			if err != nil {
				return Page[telemetryhttp.ActiveAttempt]{}, err
			}
			if !ok {
				continue
			}
			if len(items) == s.cfg.PageLimit {
				nextCursor := items[len(items)-1].AttemptId
				return Page[telemetryhttp.ActiveAttempt]{Items: items, Next: &nextCursor}, nil
			}
			items = append(items, active)
		}
		if next == "" {
			return Page[telemetryhttp.ActiveAttempt]{Items: items}, nil
		}
		scanCursor = next
	}
}

func (t *transport) ListAttempts(w http.ResponseWriter, r *http.Request, params telemetryhttp.ListAttemptsParams) {
	page, err := t.svc.ListAttempts(r.Context(), params.Cursor)
	if err != nil {
		writeProblem(w, err)
		return
	}
	problem.WriteJSON(w, http.StatusOK, telemetryhttp.ListAttempts200JSONResponse{Items: page.Items, NextCursor: page.Next})
}
