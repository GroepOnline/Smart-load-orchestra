package telemetryapi

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

// DeadLetterReplayer is the owning webhook dispatcher replay port for
// per-subscription hash-tagged DLQ stores ("{dlq:<subId>}").
type DeadLetterReplayer interface {
	ReplaySubscription(ctx context.Context, subID, id string) webhook.Result
}

// SubscriptionDeadLetterLister reads dead-lettered deliveries for one
// subscription from its per-subscription hash-tagged DLQ store ("{dlq:<subId>}").
type SubscriptionDeadLetterLister interface {
	ListSubscription(ctx context.Context, subID string) ([]webhook.DeadLetter, error)
}

// DeadLetterPage holds one page of redacted dead-letter summaries plus the
// total current DLQ depth for the subscription.
type DeadLetterPage struct {
	Items      []telemetryhttp.DeadLetterSummary
	Next       *string
	TotalDepth int
}

func encodeDeadLetterCursor(d webhook.DeadLetter) string {
	return d.FirstFailedAt.UTC().Format(time.RFC3339Nano) + "|" + d.ID
}

func parseDeadLetterCursor(raw string) (time.Time, string, error) {
	tsStr, id, ok := strings.Cut(raw, "|")
	if !ok || id == "" {
		return time.Time{}, "", fmt.Errorf("%w: invalid dead-letter cursor", ErrBadRequest)
	}
	ts, err := time.Parse(time.RFC3339Nano, tsStr)
	if err != nil {
		return time.Time{}, "", fmt.Errorf("%w: invalid dead-letter cursor", ErrBadRequest)
	}
	return ts.UTC(), id, nil
}

func deadLetterSummary(d webhook.DeadLetter) telemetryhttp.DeadLetterSummary {
	sum := sha256.Sum256(d.Payload)
	return telemetryhttp.DeadLetterSummary{
		EventId:       d.ID,
		Endpoint:      d.Endpoint,
		EventType:     d.EventType,
		StatusCode:    d.StatusCode,
		LastError:     d.LastError,
		Attempts:      d.Attempts,
		FirstFailedAt: d.FirstFailedAt.UTC(),
		LastFailedAt:  d.LastFailedAt.UTC(),
		PayloadSha256: hex.EncodeToString(sum[:]),
		PayloadBytes:  len(d.Payload),
	}
}

func filterDeadLettersAfterCursor(entries []webhook.DeadLetter, cursor *string) ([]webhook.DeadLetter, error) {
	if cursor == nil || *cursor == "" {
		return entries, nil
	}
	cursorTime, cursorID, err := parseDeadLetterCursor(*cursor)
	if err != nil {
		return nil, err
	}
	start := 0
	for start < len(entries) {
		c := entries[start].FirstFailedAt.UTC().Compare(cursorTime)
		if c > 0 || (c == 0 && cmp.Compare(entries[start].ID, cursorID) > 0) {
			break
		}
		start++
	}
	return entries[start:], nil
}

// ListDeadLetters returns a deterministic oldest-first page of redacted
// dead-letter summaries for subID. Raw payload bytes and secret references are
// never included in the response.
func (s *Service) ListDeadLetters(ctx context.Context, subID string, cursor *string, limit *int) (DeadLetterPage, error) {
	lister, ok := s.deps.Replayer.(SubscriptionDeadLetterLister)
	if s.deps.Replayer == nil || !ok {
		return DeadLetterPage{}, ErrNotImplemented
	}
	if subID == "" {
		return DeadLetterPage{}, ErrBadRequest
	}
	pageLimit := s.cfg.PageLimit
	if limit != nil {
		if *limit < 1 {
			return DeadLetterPage{}, fmt.Errorf("%w: limit must be positive", ErrBadRequest)
		}
		if *limit < pageLimit {
			pageLimit = *limit
		}
	}
	rawEntries, err := lister.ListSubscription(ctx, subID)
	if err != nil {
		return DeadLetterPage{}, translateError(err)
	}
	entries := slices.Clone(rawEntries)
	slices.SortFunc(entries, func(a, b webhook.DeadLetter) int {
		if c := a.FirstFailedAt.UTC().Compare(b.FirstFailedAt.UTC()); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	totalDepth := len(entries)
	remaining, err := filterDeadLettersAfterCursor(entries, cursor)
	if err != nil {
		return DeadLetterPage{}, err
	}
	hasMore := len(remaining) > pageLimit
	if hasMore {
		remaining = remaining[:pageLimit]
	}
	items := make([]telemetryhttp.DeadLetterSummary, 0, len(remaining))
	for _, entry := range remaining {
		items = append(items, deadLetterSummary(entry))
	}
	var next *string
	if hasMore && len(remaining) > 0 {
		c := encodeDeadLetterCursor(remaining[len(remaining)-1])
		next = &c
	}
	return DeadLetterPage{Items: items, Next: next, TotalDepth: totalDepth}, nil
}

func (s *Service) ReplayDeadLetter(ctx context.Context, subID, eventID, idemKey string, rawBody []byte) (int, []byte, error) {
	if s.deps.Replayer == nil {
		return 0, nil, ErrNotImplemented
	}
	if eventID == "" {
		return 0, nil, ErrBadRequest
	}
	if idemKey == "" {
		return 0, nil, ErrBadRequest
	}
	rec, err := s.deps.Idempotency.Begin(ctx, s.cfg.TicketTenant, "dlq-replay:"+idemKey, requestHash(string(rawBody)), "", "", s.cfg.MutationIdempotencyTTL)
	if err != nil {
		return 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return rec.StatusCode, rec.Body, nil
	}
	result := s.deps.Replayer.ReplaySubscription(ctx, subID, eventID)
	if result.Err != nil {
		_ = s.deps.Idempotency.Abort(ctx, s.cfg.TicketTenant, "dlq-replay:"+idemKey, requestHash(string(rawBody)))
		return 0, nil, fmt.Errorf("%w: replay failed", ErrNotFound)
	}
	now := s.deps.Clock.Now().UTC()
	audit := domain.Event{Envelope: domain.Envelope{ID: eventID + "_replay", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Type: "webhook.deadletter.replayed", Data: map[string]any{"event_id": eventID, "subscription_id": subID, "actor": "telemetry"}}
	raw, err := json.Marshal(audit)
	if err != nil {
		return 0, nil, err
	}
	if err := s.deps.Entities.Create(ctx, domain.KindEvent, raw); err != nil && !errors.Is(err, redisstore.ErrAlreadyExists) {
		return 0, nil, err
	}
	body, _ := json.Marshal(telemetryhttp.Accepted{Id: eventID, State: "accepted"})
	if err := s.deps.Idempotency.Commit(ctx, s.cfg.TicketTenant, "dlq-replay:"+idemKey, requestHash(string(rawBody)), 202, "", body, s.cfg.MutationIdempotencyTTL); err != nil {
		return 0, nil, err
	}
	return 202, body, nil
}
