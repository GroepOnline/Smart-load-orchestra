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

func isActiveAttemptState(state domain.AttemptState) bool {
	switch state {
	case domain.AttemptOffered, domain.AttemptClaimed, domain.AttemptRunning, domain.AttemptReconciling:
		return true
	default:
		return false
	}
}

func decodeActiveAttempt(raw json.RawMessage) (telemetryhttp.ActiveAttempt, bool, error) {
	var att domain.Attempt
	if err := json.Unmarshal(raw, &att); err != nil {
		return telemetryhttp.ActiveAttempt{}, false, fmt.Errorf("telemetryapi: decode attempt: %w", err)
	}
	if !isActiveAttemptState(att.State) {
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
func (s *Service) ListAttempts(ctx context.Context, cursor *string) (page[telemetryhttp.ActiveAttempt], error) {
	scanCursor := ""
	if cursor != nil {
		scanCursor = *cursor
	}
	batchLimit := max(s.cfg.PageLimit, 256)
	items := make([]telemetryhttp.ActiveAttempt, 0)
	for {
		raws, next, err := s.deps.Entities.Scan(ctx, domain.KindAttempt, scanCursor, batchLimit)
		if err != nil {
			return page[telemetryhttp.ActiveAttempt]{}, err
		}
		for _, raw := range raws {
			active, ok, err := decodeActiveAttempt(raw)
			if err != nil {
				return page[telemetryhttp.ActiveAttempt]{}, err
			}
			if !ok {
				continue
			}
			if len(items) == s.cfg.PageLimit {
				nextCursor := items[len(items)-1].AttemptId
				return page[telemetryhttp.ActiveAttempt]{Items: items, Next: &nextCursor}, nil
			}
			items = append(items, active)
		}
		if next == "" {
			return page[telemetryhttp.ActiveAttempt]{Items: items}, nil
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
