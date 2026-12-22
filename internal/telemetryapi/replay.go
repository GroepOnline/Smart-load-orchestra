package telemetryapi

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func (s *Service) ReplayDeadLetter(ctx context.Context, subID, eventID, idemKey string, rawBody []byte) (int, []byte, error) {
	if s.deps.Replayer == nil {
		return 0, nil, ErrNotImplemented
	}
	if subID == "" || eventID == "" || idemKey == "" {
		return 0, nil, ErrBadRequest
	}
	now := s.deps.Clock.Now().UTC()
	digest := sha256.Sum256([]byte(fmt.Sprintf("%q", []string{subID, eventID, idemKey})))
	id, err := domain.NewULID(now.UnixMilli(), [10]byte(digest[:10]))
	if err != nil {
		return 0, nil, err
	}
	// The same event can appear in more than one subscription.
	key, hash := "dlq-replay:"+idemKey, requestHash(subID, string(rawBody))
	rec, err := s.deps.Idempotency.Begin(ctx, s.cfg.TicketTenant, key, hash, "", "", s.cfg.MutationIdempotencyTTL)
	if err != nil {
		return 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return rec.StatusCode, rec.Body, nil
	}
	result := s.deps.Replayer.ReplaySubscription(ctx, subID, eventID)
	if result.Err != nil {
		_ = s.deps.Idempotency.Abort(ctx, s.cfg.TicketTenant, key, hash)
		return 0, nil, classifyReplayFailure(result)
	}

	audit := domain.Event{Envelope: domain.Envelope{ID: "evt_" + id.String(), SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Type: "webhook.deadletter.replayed", Data: map[string]any{"event_id": eventID, "subscription_id": subID, "actor": "telemetry"}}
	raw, err := json.Marshal(audit)
	if err != nil {
		return 0, nil, err
	}
	if err := s.deps.Entities.Create(ctx, domain.KindEvent, raw); err != nil && !errors.Is(err, redisstore.ErrAlreadyExists) {
		return 0, nil, err
	}
	body, _ := json.Marshal(telemetryhttp.Accepted{Id: eventID, State: "accepted"})
	if err := s.deps.Idempotency.Commit(ctx, s.cfg.TicketTenant, key, hash, 202, "", body, s.cfg.MutationIdempotencyTTL); err != nil {
		return 0, nil, err
	}
	return 202, body, nil
}
