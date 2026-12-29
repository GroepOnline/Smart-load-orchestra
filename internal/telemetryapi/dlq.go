package telemetryapi

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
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

// SubscriptionDeadLetterPager reads one bounded oldest-first page of
// dead-lettered deliveries from its indexed DLQ store ("{dlq:<subId>}:idx").
type SubscriptionDeadLetterPager interface {
	ListSubscriptionPage(ctx context.Context, subID string, cursor *webhook.DeadLetterCursor, limit int) (webhook.DeadLetterPage, error)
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

func buildDeadLetterPage(entries []webhook.DeadLetter, hasMore bool, totalDepth int) DeadLetterPage {
	items := make([]telemetryhttp.DeadLetterSummary, 0, len(entries))
	for _, entry := range entries {
		items = append(items, deadLetterSummary(entry))
	}
	var next *string
	if hasMore && len(entries) > 0 {
		c := encodeDeadLetterCursor(entries[len(entries)-1])
		next = &c
	}
	return DeadLetterPage{Items: items, Next: next, TotalDepth: totalDepth}
}

func listDeadLettersFromLister(ctx context.Context, lister SubscriptionDeadLetterLister, subID string, cursor *webhook.DeadLetterCursor, pageLimit int) (DeadLetterPage, error) {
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
	start := 0
	if cursor != nil {
		for start < len(entries) {
			c := entries[start].FirstFailedAt.UTC().Compare(cursor.FirstFailedAt)
			if c > 0 || (c == 0 && cmp.Compare(entries[start].ID, cursor.ID) > 0) {
				break
			}
			start++
		}
	}
	remaining := entries[start:]
	hasMore := len(remaining) > pageLimit
	if hasMore {
		remaining = remaining[:pageLimit]
	}
	return buildDeadLetterPage(remaining, hasMore, len(entries)), nil
}

// ListDeadLetters returns a deterministic oldest-first page of redacted
// dead-letter summaries for subID. Raw payload bytes and secret references are
// never included in the response.
func (s *Service) ListDeadLetters(ctx context.Context, subID string, cursor *string, limit *int) (DeadLetterPage, error) {
	pager, canPage := s.deps.Replayer.(SubscriptionDeadLetterPager)
	lister, canList := s.deps.Replayer.(SubscriptionDeadLetterLister)
	if s.deps.Replayer == nil || (!canPage && !canList) {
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
	var parsedCursor *webhook.DeadLetterCursor
	if cursor != nil && *cursor != "" {
		ts, id, err := parseDeadLetterCursor(*cursor)
		if err != nil {
			return DeadLetterPage{}, err
		}
		parsedCursor = &webhook.DeadLetterCursor{FirstFailedAt: ts, ID: id}
	}
	if canPage {
		paged, err := pager.ListSubscriptionPage(ctx, subID, parsedCursor, pageLimit)
		if err != nil {
			return DeadLetterPage{}, translateError(err)
		}
		return buildDeadLetterPage(paged.Items, paged.HasMore, paged.TotalDepth), nil
	}
	return listDeadLettersFromLister(ctx, lister, subID, parsedCursor, pageLimit)
}

func dlqReplayAuditEventID(subID, eventID, idemKey string) string {
	return eventID + "_replay_" + requestHash("dlq-replay-audit", subID, eventID, idemKey)[:16]
}

func classifyReplayError(result webhook.Result) error {
	switch {
	case errors.Is(result.Err, webhook.ErrNotFound):
		return fmt.Errorf("%w: %w", ErrNotFound, result.Err)
	case errors.Is(result.Err, redisstore.ErrBadInput), errors.Is(result.Err, redisstore.ErrKey):
		return translateError(result.Err)
	case result.StatusCode >= http.StatusBadRequest || result.Retryable:
		return fmt.Errorf("%w: %w", ErrBadGateway, result.Err)
	default:
		return result.Err
	}
}

func (s *Service) ReplayDeadLetter(ctx context.Context, subID, eventID, idemKey string, rawBody []byte) (int, []byte, error) {
	if s.deps.Replayer == nil {
		return 0, nil, ErrNotImplemented
	}
	if subID == "" || eventID == "" || idemKey == "" {
		return 0, nil, ErrBadRequest
	}
	scopedKey := fmt.Sprintf("dlq-replay:%d:%s:%s", len(subID), subID, idemKey)
	reqHash := requestHash("dlq-replay", subID, eventID, string(rawBody))
	rec, err := s.deps.Idempotency.Begin(ctx, s.cfg.TicketTenant, scopedKey, reqHash, "", "", s.cfg.MutationIdempotencyTTL)
	if err != nil {
		return 0, nil, translateError(err)
	}
	if rec.Outcome == redisstore.IdemReplay {
		return rec.StatusCode, rec.Body, nil
	}
	abort := func() {
		s.abortIdemKey(ctx, scopedKey, reqHash)
	}
	result := s.deps.Replayer.ReplaySubscription(ctx, subID, eventID)
	if result.Err != nil {
		abort()
		return 0, nil, classifyReplayError(result)
	}
	now := s.deps.Clock.Now().UTC()
	audit := domain.Event{
		Envelope: domain.Envelope{
			ID:            dlqReplayAuditEventID(subID, eventID, idemKey),
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		Type: "webhook.deadletter.replayed",
		Data: map[string]any{"event_id": eventID, "subscription_id": subID, "actor": "telemetry"},
	}
	raw, err := json.Marshal(audit)
	if err != nil {
		abort()
		return 0, nil, err
	}
	if err := s.deps.Entities.Create(ctx, domain.KindEvent, raw); err != nil && !errors.Is(err, redisstore.ErrAlreadyExists) {
		abort()
		return 0, nil, translateError(err)
	}
	body, err := json.Marshal(telemetryhttp.Accepted{Id: eventID, State: "accepted"})
	if err != nil {
		abort()
		return 0, nil, err
	}
	if err := s.deps.Idempotency.Commit(ctx, s.cfg.TicketTenant, scopedKey, reqHash, 202, "", body, s.cfg.MutationIdempotencyTTL); err != nil {
		return 0, nil, translateError(err)
	}
	return 202, body, nil
}
