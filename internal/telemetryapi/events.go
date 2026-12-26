package telemetryapi

import (
	"context"
	"fmt"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// DefaultMaxEventPageLimit is the default upper bound for the telemetry events
// limit query parameter when Config.MaxPageLimit is unset.
const DefaultMaxEventPageLimit = 200

// EventListFilter narrows telemetry event list and stream queries on the server.
type EventListFilter struct {
	Cursor *string
	Type   *string
	JobID  *string
	Limit  *int
}

type normalizedEventFilter struct {
	cursor    string
	eventType string
	jobID     string
	limit     int
}

type eventIndexReader interface {
	EventSecondaryIndexBackfillCompleted(ctx context.Context) (bool, error)
	ListEventFilterIDs(ctx context.Context, idx redisstore.EventFilterIndex, cursor string, limit int) ([]string, string, error)
	LoadEventsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error)
	PruneEventFilterIDs(ctx context.Context, idx redisstore.EventFilterIndex, eventIDs ...string) error
}

func (s *Service) maxEventPageLimit() int {
	if s.cfg.MaxPageLimit > 0 {
		return s.cfg.MaxPageLimit
	}
	return max(s.cfg.PageLimit, DefaultMaxEventPageLimit)
}

// validateEventListFilter validates cursor, type, job_id, and bounded limit
// parameters for ListEvents and StreamEvents.
func (s *Service) validateEventListFilter(filter EventListFilter) (normalizedEventFilter, error) {
	norm := normalizedEventFilter{limit: s.cfg.PageLimit}
	if filter.Cursor != nil {
		norm.cursor = *filter.Cursor
	}
	if filter.Type != nil {
		trimmed := strings.TrimSpace(*filter.Type)
		if trimmed == "" {
			return normalizedEventFilter{}, fmt.Errorf("%w: type filter must be non-empty", ErrBadRequest)
		}
		norm.eventType = trimmed
	}
	if filter.JobID != nil {
		trimmed := strings.TrimSpace(*filter.JobID)
		if trimmed == "" {
			return normalizedEventFilter{}, fmt.Errorf("%w: job_id filter must be non-empty", ErrBadRequest)
		}
		norm.jobID = trimmed
	}
	if filter.Limit != nil {
		maxLimit := s.maxEventPageLimit()
		if *filter.Limit < 1 || *filter.Limit > maxLimit {
			return normalizedEventFilter{}, fmt.Errorf("%w: limit must be between 1 and %d", ErrBadRequest, maxLimit)
		}
		norm.limit = *filter.Limit
	}
	return norm, nil
}

func listConverted[T any](ctx context.Context, s *Service, kind domain.EntityKind, cursor *string) (page[T], error) {
	return listConvertedWithLimit[T](ctx, s, kind, cursor, s.cfg.PageLimit)
}

func (s *Service) ListEvents(ctx context.Context, cursor *string) (page[telemetryhttp.Event], error) {
	return s.ListEventsFiltered(ctx, EventListFilter{Cursor: cursor})
}

func (s *Service) ListEventsFiltered(ctx context.Context, filter EventListFilter) (page[telemetryhttp.Event], error) {
	norm, err := s.validateEventListFilter(filter)
	if err != nil {
		return page[telemetryhttp.Event]{}, err
	}
	if norm.eventType == "" && norm.jobID == "" {
		out, scanErr := listConvertedWithLimit[telemetryhttp.Event](ctx, s, domain.KindEvent, filter.Cursor, norm.limit)
		if scanErr != nil {
			return page[telemetryhttp.Event]{}, translateError(scanErr)
		}
		return out, nil
	}
	if reader, ok := s.deps.Entities.(eventIndexReader); ok {
		ready, readyErr := reader.EventSecondaryIndexBackfillCompleted(ctx)
		if readyErr != nil {
			return page[telemetryhttp.Event]{}, translateError(readyErr)
		}
		if ready {
			return s.listEventsIndexed(ctx, reader, norm)
		}
	}
	return s.listEventsCanonicalFiltered(ctx, norm)
}

func primaryEventIndex(norm normalizedEventFilter) redisstore.EventFilterIndex {
	if norm.jobID != "" {
		return redisstore.EventFilterIndex{
			Kind:  redisstore.EventFilterJob,
			JobID: norm.jobID,
		}
	}
	return redisstore.EventFilterIndex{
		Kind:      redisstore.EventFilterType,
		EventType: norm.eventType,
	}
}

func eventDataJobID(ev telemetryhttp.Event) string {
	if ev.Data == nil {
		return ""
	}
	jobID, _ := ev.Data["job_id"].(string)
	return jobID
}

func matchesEventFilter(ev telemetryhttp.Event, eventType, jobID string) bool {
	if eventType != "" && ev.Type != eventType {
		return false
	}
	return jobID == "" || eventDataJobID(ev) == jobID
}

func matchesPrimaryEventIndex(ev telemetryhttp.Event, primary redisstore.EventFilterIndex) bool {
	switch primary.Kind {
	case redisstore.EventFilterJob:
		return eventDataJobID(ev) == primary.JobID
	case redisstore.EventFilterType:
		return ev.Type == primary.EventType
	default:
		return false
	}
}

func collectIndexedEventBatch(
	ctx context.Context,
	reader eventIndexReader,
	primary redisstore.EventFilterIndex,
	norm normalizedEventFilter,
	ids []string,
	items []telemetryhttp.Event,
) ([]telemetryhttp.Event, []string, bool, error) {
	if len(ids) == 0 {
		return items, nil, false, nil
	}
	loaded, err := reader.LoadEventsBatch(ctx, ids)
	if err != nil {
		return nil, nil, false, translateError(err)
	}
	var staleIDs []string
	for _, ent := range loaded {
		if !ent.Found {
			staleIDs = append(staleIDs, ent.ID)
			continue
		}
		var ev telemetryhttp.Event
		if err := convert(ent.Payload, &ev); err != nil {
			return nil, nil, false, err
		}
		if !matchesPrimaryEventIndex(ev, primary) {
			staleIDs = append(staleIDs, ent.ID)
			continue
		}
		if !matchesEventFilter(ev, norm.eventType, norm.jobID) {
			continue
		}
		if len(items) == norm.limit {
			return items, staleIDs, true, nil
		}
		items = append(items, ev)
	}
	return items, staleIDs, false, nil
}

func (s *Service) listEventsIndexed(ctx context.Context, reader eventIndexReader, norm normalizedEventFilter) (page[telemetryhttp.Event], error) {
	primary := primaryEventIndex(norm)
	batchSize := max(norm.limit+1, 32)
	items := make([]telemetryhttp.Event, 0, norm.limit)
	var staleIDs []string
	scanCursor := norm.cursor
	seenCursors := map[string]bool{scanCursor: true}
	hasMore := false

	for !hasMore {
		ids, batchNext, err := reader.ListEventFilterIDs(ctx, primary, scanCursor, batchSize)
		if err != nil {
			return page[telemetryhttp.Event]{}, translateError(err)
		}
		var batchStale []string
		items, batchStale, hasMore, err = collectIndexedEventBatch(ctx, reader, primary, norm, ids, items)
		if err != nil {
			return page[telemetryhttp.Event]{}, err
		}
		staleIDs = append(staleIDs, batchStale...)
		if hasMore || batchNext == "" || seenCursors[batchNext] {
			break
		}
		seenCursors[batchNext] = true
		scanCursor = batchNext
	}

	if len(staleIDs) > 0 {
		// Best-effort lazy pruning: stale members are already excluded from the
		// response, so a transient prune failure must not fail the read.
		_ = reader.PruneEventFilterIDs(ctx, primary, staleIDs...)
	}
	var next *string
	if hasMore && len(items) > 0 {
		lastID := items[len(items)-1].Id
		next = &lastID
	}
	return page[telemetryhttp.Event]{Items: items, Next: next}, nil
}

func (s *Service) listEventsCanonicalFiltered(ctx context.Context, norm normalizedEventFilter) (page[telemetryhttp.Event], error) {
	batchSize := max(norm.limit+1, 32)
	items := make([]telemetryhttp.Event, 0, norm.limit)
	scanCursor := norm.cursor
	seenCursors := map[string]bool{scanCursor: true}
	hasMore := false

	for !hasMore {
		raws, batchNext, err := s.deps.Entities.Scan(ctx, domain.KindEvent, scanCursor, batchSize)
		if err != nil {
			return page[telemetryhttp.Event]{}, translateError(err)
		}
		for _, raw := range raws {
			var ev telemetryhttp.Event
			if err := convert(raw, &ev); err != nil {
				return page[telemetryhttp.Event]{}, err
			}
			if !matchesEventFilter(ev, norm.eventType, norm.jobID) {
				continue
			}
			if len(items) == norm.limit {
				hasMore = true
				break
			}
			items = append(items, ev)
		}
		if hasMore || batchNext == "" {
			break
		}
		if seenCursors[batchNext] {
			break
		}
		seenCursors[batchNext] = true
		scanCursor = batchNext
	}

	var next *string
	if hasMore && len(items) > 0 {
		lastID := items[len(items)-1].Id
		next = &lastID
	}
	return page[telemetryhttp.Event]{Items: items, Next: next}, nil
}
