package telemetryapi

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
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

// ListAttempts returns active execution attempts (offered, claimed, running, or reconciling)
// with deterministic cursor pagination across canonical attempt entities.
func (s *Service) ListAttempts(ctx context.Context, cursor *string) (page[telemetryhttp.ActiveAttempt], error) {
	cur := ""
	if cursor != nil {
		cur = *cursor
	}
	items := make([]telemetryhttp.ActiveAttempt, 0, s.cfg.PageLimit)
	var nextCursor *string

	for len(items) < s.cfg.PageLimit {
		raws, scanNext, err := s.deps.Entities.Scan(ctx, domain.KindAttempt, cur, s.cfg.PageLimit)
		if err != nil {
			return page[telemetryhttp.ActiveAttempt]{}, err
		}
		for i, raw := range raws {
			var att domain.Attempt
			if err := json.Unmarshal(raw, &att); err != nil {
				return page[telemetryhttp.ActiveAttempt]{}, fmt.Errorf("telemetryapi: decode attempt: %w", err)
			}
			if !isActiveAttemptState(att.State) {
				continue
			}
			items = append(items, telemetryhttp.ActiveAttempt{
				AttemptId: att.ID,
				JobId:     att.JobID,
				SystemId:  att.SystemID,
				State:     telemetryhttp.ActiveAttemptState(att.State),
			})
			if len(items) == s.cfg.PageLimit {
				if i+1 < len(raws) || scanNext != "" {
					c := att.ID
					nextCursor = &c
				}
				return page[telemetryhttp.ActiveAttempt]{Items: items, Next: nextCursor}, nil
			}
		}
		if scanNext == "" || scanNext == cur {
			break
		}
		cur = scanNext
	}

	return page[telemetryhttp.ActiveAttempt]{Items: items, Next: nextCursor}, nil
}
