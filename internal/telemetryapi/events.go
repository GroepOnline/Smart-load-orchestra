package telemetryapi

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// EventFilter narrows telemetry event listing and streaming.
type EventFilter struct {
	Type       *string
	JobID      *string
	Provenance *string
	Limit      *int
	Order      *string
}

type validatedEventFilter struct {
	eventType  string
	jobID      string
	provenance string
	limit      int
	order      string
}

type eventIndexReader interface {
	EventSecondaryIndexBackfillCompleted(ctx context.Context) (bool, error)
	ListEventFilterIDs(ctx context.Context, idx redisstore.EventFilterIndex, cursor string, limit int) ([]string, string, error)
	LoadEventsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error)
	PruneEventFilterIDs(ctx context.Context, idx redisstore.EventFilterIndex, eventIDs ...string) error
}

type eventRetentionFloorReader interface {
	EventRetentionFloor(ctx context.Context) (redisstore.EventRetentionFloor, error)
}

func (q *eventQueryService) readEventRetentionFloor(ctx context.Context) (redisstore.EventRetentionFloor, error) {
	s := q.svc
	reader, ok := s.deps.Entities.(eventRetentionFloorReader)
	if !ok {
		return redisstore.EventRetentionFloor{}, nil
	}
	floor, err := reader.EventRetentionFloor(ctx)
	if err != nil {
		return redisstore.EventRetentionFloor{}, translateError(err)
	}
	return floor, nil
}

func (q *eventQueryService) resolveLexEventCursor(ctx context.Context, start string) (string, error) {
	s := q.svc
	if start == "" {
		return "", nil
	}
	floor, err := s.readEventRetentionFloor(ctx)
	if err != nil {
		return "", err
	}
	if floor.FloorID == "" {
		return start, nil
	}
	if compareEventIDs(start, floor.FloorID) < 0 {
		return "", ErrCursorExpired
	}
	return start, nil
}

type badRequestDetailError struct {
	detail string
}

func (e badRequestDetailError) Error() string {
	return ErrBadRequest.Error() + ": " + e.detail
}

func (e badRequestDetailError) Unwrap() error {
	return ErrBadRequest
}

func badRequestDetail(format string, args ...any) error {
	return badRequestDetailError{detail: fmt.Sprintf(format, args...)}
}

func (q *eventQueryService) validateEventFilter(filter EventFilter) (validatedEventFilter, error) {
	s := q.svc
	out := validatedEventFilter{limit: s.cfg.PageLimit, order: eventOrderLex}
	if filter.Type != nil {
		trimmed := strings.TrimSpace(*filter.Type)
		if trimmed == "" {
			return validatedEventFilter{}, badRequestDetail("type must not be empty")
		}
		out.eventType = trimmed
	}
	if filter.JobID != nil {
		trimmed := strings.TrimSpace(*filter.JobID)
		if trimmed == "" {
			return validatedEventFilter{}, badRequestDetail("job_id must not be empty")
		}
		out.jobID = trimmed
	}
	if filter.Provenance != nil {
		trimmed := strings.TrimSpace(*filter.Provenance)
		if !domain.EventProvenance(trimmed).Valid() {
			return validatedEventFilter{}, badRequestDetail("provenance must be internal or webhook")
		}
		out.provenance = trimmed
	}
	if filter.Order != nil {
		trimmed := strings.TrimSpace(*filter.Order)
		switch trimmed {
		case eventOrderLex, eventOrderSeq:
			out.order = trimmed
		default:
			return validatedEventFilter{}, badRequestDetail("order must be lex or seq")
		}
	}
	if filter.Limit != nil {
		if *filter.Limit < 1 {
			return validatedEventFilter{}, badRequestDetail("limit must be positive")
		}
		if s.cfg.MaxPageLimit > 0 {
			if *filter.Limit > s.cfg.MaxPageLimit {
				return validatedEventFilter{}, badRequestDetail("limit must be between 1 and %d", s.cfg.MaxPageLimit)
			}
			out.limit = *filter.Limit
		} else if *filter.Limit < out.limit {
			out.limit = *filter.Limit
		}
	}
	return out, nil
}

// ValidateEventFilter validates an EventFilter before starting a stream response.
func (q *eventQueryService) ValidateEventFilter(filter EventFilter) error {
	s := q.svc
	_, err := s.validateEventFilter(filter)
	return err
}

func listConverted[T any](ctx context.Context, s *Service, kind domain.EntityKind, cursor *string) (Page[T], error) {
	return listConvertedWithLimit[T](ctx, s, kind, cursor, s.cfg.PageLimit)
}
func optionalCursor(cursor string) *string {
	if cursor == "" {
		return nil
	}
	c := cursor
	return &c
}

func eventDataJobID(ev telemetryhttp.Event) string {
	if ev.Data == nil {
		return ""
	}
	jobID, _ := ev.Data["job_id"].(string)
	return jobID
}

func eventMatchesFilter(ev telemetryhttp.Event, eventType, jobID, provenance string) bool {
	if eventType != "" && ev.Type != eventType {
		return false
	}
	if jobID != "" && eventDataJobID(ev) != jobID {
		return false
	}
	if provenance != "" {
		if ev.Provenance == nil || string(*ev.Provenance) != provenance {
			return false
		}
	}
	return true
}

func primaryEventIndex(f validatedEventFilter) redisstore.EventFilterIndex {
	if f.jobID != "" {
		return redisstore.EventFilterIndex{
			Kind:  redisstore.EventFilterJob,
			JobID: f.jobID,
		}
	}
	return redisstore.EventFilterIndex{
		Kind:      redisstore.EventFilterType,
		EventType: f.eventType,
	}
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

func (q *eventQueryService) ListEvents(ctx context.Context, cursor *string, filter EventFilter) (Page[telemetryhttp.Event], error) {
	s := q.svc
	p, _, err := s.listEventsWithWatermark(ctx, cursor, filter)
	return p, err
}

func (q *eventQueryService) listEventsWithWatermark(ctx context.Context, cursor *string, filter EventFilter) (Page[telemetryhttp.Event], string, error) {
	s := q.svc
	f, err := s.validateEventFilter(filter)
	if err != nil {
		return Page[telemetryhttp.Event]{}, "", err
	}
	start := ""
	if cursor != nil {
		start = *cursor
	}
	if f.order == eventOrderSeq {
		return s.listEventsBySequence(ctx, start, f)
	}
	start, err = s.resolveLexEventCursor(ctx, start)
	if err != nil {
		return Page[telemetryhttp.Event]{}, "", err
	}
	if f.eventType == "" && f.jobID == "" && f.provenance == "" {
		return s.listUnfilteredEvents(ctx, start, f.limit)
	}
	if f.eventType != "" || f.jobID != "" {
		if reader, ok := s.deps.Entities.(eventIndexReader); ok {
			ready, readyErr := reader.EventSecondaryIndexBackfillCompleted(ctx)
			if readyErr != nil {
				return Page[telemetryhttp.Event]{}, "", translateError(readyErr)
			}
			if ready {
				return s.listEventsIndexed(ctx, reader, start, f)
			}
		}
	}
	return s.listFilteredEvents(ctx, start, f)
}

func (q *eventQueryService) listUnfilteredEvents(ctx context.Context, start string, limit int) (Page[telemetryhttp.Event], string, error) {
	s := q.svc
	raws, next, err := s.deps.Entities.Scan(ctx, domain.KindEvent, start, limit)
	if err != nil {
		return Page[telemetryhttp.Event]{}, "", translateError(err)
	}
	items := make([]telemetryhttp.Event, 0, len(raws))
	watermark := start
	for _, raw := range raws {
		var ev telemetryhttp.Event
		if err := convert(raw, &ev); err != nil {
			return Page[telemetryhttp.Event]{}, "", err
		}
		if ev.Id != "" {
			watermark = ev.Id
		}
		items = append(items, ev)
	}
	if next != "" {
		watermark = next
	}
	return Page[telemetryhttp.Event]{Items: items, Next: optionalCursor(next)}, watermark, nil
}

func collectIndexedEventBatch(
	ctx context.Context,
	reader eventIndexReader,
	primary redisstore.EventFilterIndex,
	f validatedEventFilter,
	ids []string,
	items []telemetryhttp.Event,
	watermark string,
) ([]telemetryhttp.Event, []string, string, bool, error) {
	if len(ids) == 0 {
		return items, nil, watermark, false, nil
	}
	loaded, err := reader.LoadEventsBatch(ctx, ids)
	if err != nil {
		return nil, nil, "", false, translateError(err)
	}
	var staleIDs []string
	for _, ent := range loaded {
		if !ent.Found {
			staleIDs = append(staleIDs, ent.ID)
			continue
		}
		var ev telemetryhttp.Event
		if err := convert(ent.Payload, &ev); err != nil {
			return nil, nil, "", false, err
		}
		if !matchesPrimaryEventIndex(ev, primary) {
			staleIDs = append(staleIDs, ent.ID)
			continue
		}
		if !eventMatchesFilter(ev, f.eventType, f.jobID, f.provenance) {
			if ev.Id != "" {
				watermark = ev.Id
			}
			continue
		}
		if len(items) == f.limit {
			return items, staleIDs, watermark, true, nil
		}
		if ev.Id != "" {
			watermark = ev.Id
		}
		items = append(items, ev)
	}
	return items, staleIDs, watermark, false, nil
}

func (q *eventQueryService) listEventsIndexed(ctx context.Context, reader eventIndexReader, start string, f validatedEventFilter) (Page[telemetryhttp.Event], string, error) {
	s := q.svc
	primary := primaryEventIndex(f)
	batchSize := max(f.limit+1, 32)
	maxBatches := max(s.cfg.MaxFilteredEventScanBatches, 1)
	items := make([]telemetryhttp.Event, 0, f.limit)
	var staleIDs []string
	scanCursor := start
	watermark := start
	seenCursors := map[string]bool{scanCursor: true}
	hasMore := false
	reachedBatchLimit := false

	for batch := range maxBatches {
		ids, batchNext, err := reader.ListEventFilterIDs(ctx, primary, scanCursor, batchSize)
		if err != nil {
			return Page[telemetryhttp.Event]{}, "", translateError(err)
		}
		var batchStale []string
		items, batchStale, watermark, hasMore, err = collectIndexedEventBatch(ctx, reader, primary, f, ids, items, watermark)
		if err != nil {
			return Page[telemetryhttp.Event]{}, "", err
		}
		staleIDs = append(staleIDs, batchStale...)
		if hasMore || batchNext == "" || seenCursors[batchNext] {
			break
		}
		seenCursors[batchNext] = true
		scanCursor = batchNext
		watermark = batchNext
		if batch+1 == maxBatches {
			reachedBatchLimit = true
		}
	}

	if len(staleIDs) > 0 {
		// Best-effort lazy pruning: stale members are already excluded from the
		// response, so a transient prune failure must not fail the read.
		_ = reader.PruneEventFilterIDs(ctx, primary, staleIDs...)
	}
	return Page[telemetryhttp.Event]{
		Items: items,
		Next:  indexedNextCursor(items, hasMore, reachedBatchLimit, scanCursor),
	}, watermark, nil
}

func indexedNextCursor(items []telemetryhttp.Event, hasMore, reachedBatchLimit bool, scanCursor string) *string {
	if hasMore && len(items) > 0 {
		lastID := items[len(items)-1].Id
		return &lastID
	}
	if reachedBatchLimit {
		return optionalCursor(scanCursor)
	}
	return nil
}

func appendMatchingEvents(items []telemetryhttp.Event, raws []json.RawMessage, f validatedEventFilter, watermark string) ([]telemetryhttp.Event, string, bool, bool, error) {
	for i, raw := range raws {
		var ev telemetryhttp.Event
		if err := convert(raw, &ev); err != nil {
			return nil, "", false, false, err
		}
		if ev.Id != "" {
			watermark = ev.Id
		}
		if !eventMatchesFilter(ev, f.eventType, f.jobID, f.provenance) {
			continue
		}
		items = append(items, ev)
		if len(items) == f.limit {
			return items, watermark, true, i+1 < len(raws), nil
		}
	}
	return items, watermark, false, false, nil
}

func (q *eventQueryService) listFilteredEvents(ctx context.Context, start string, f validatedEventFilter) (Page[telemetryhttp.Event], string, error) {
	s := q.svc
	items := make([]telemetryhttp.Event, 0, f.limit)
	scanCursor := start
	watermark := start
	scanBatchSize := max(s.cfg.PageLimit, f.limit)
	for range s.cfg.MaxFilteredEventScanBatches {
		raws, next, err := s.deps.Entities.Scan(ctx, domain.KindEvent, scanCursor, scanBatchSize)
		if err != nil {
			return Page[telemetryhttp.Event]{}, "", translateError(err)
		}
		var reachedLimit, moreInBatch bool
		items, watermark, reachedLimit, moreInBatch, err = appendMatchingEvents(items, raws, f, watermark)
		if err != nil {
			return Page[telemetryhttp.Event]{}, "", err
		}
		if reachedLimit {
			var nextp *string
			if moreInBatch || next != "" {
				nextp = optionalCursor(watermark)
			}
			return Page[telemetryhttp.Event]{Items: items, Next: nextp}, watermark, nil
		}
		if next == "" {
			return Page[telemetryhttp.Event]{Items: items}, watermark, nil
		}
		watermark = next
		scanCursor = next
	}
	return Page[telemetryhttp.Event]{Items: items, Next: optionalCursor(scanCursor)}, watermark, nil
}
