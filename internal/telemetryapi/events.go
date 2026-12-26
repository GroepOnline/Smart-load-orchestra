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
	Type  *string
	JobID *string
	Limit *int
}

type validatedEventFilter struct {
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

func (s *Service) validateEventFilter(filter EventFilter) (validatedEventFilter, error) {
	out := validatedEventFilter{limit: s.cfg.PageLimit}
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
func (s *Service) ValidateEventFilter(filter EventFilter) error {
	_, err := s.validateEventFilter(filter)
	return err
}

func listConverted[T any](ctx context.Context, s *Service, kind domain.EntityKind, cursor *string) (page[T], error) {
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

func eventMatchesFilter(ev telemetryhttp.Event, eventType, jobID string) bool {
	if eventType != "" && ev.Type != eventType {
		return false
	}
	return jobID == "" || eventDataJobID(ev) == jobID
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

func (s *Service) ListEvents(ctx context.Context, cursor *string, filter EventFilter) (page[telemetryhttp.Event], error) {
	p, _, err := s.listEventsWithWatermark(ctx, cursor, filter)
	return p, err
}

func (s *Service) listEventsWithWatermark(ctx context.Context, cursor *string, filter EventFilter) (page[telemetryhttp.Event], string, error) {
	f, err := s.validateEventFilter(filter)
	if err != nil {
		return page[telemetryhttp.Event]{}, "", err
	}
	start := ""
	if cursor != nil {
		start = *cursor
	}
	if f.eventType == "" && f.jobID == "" {
		return s.listUnfilteredEvents(ctx, start, f.limit)
	}
	if reader, ok := s.deps.Entities.(eventIndexReader); ok {
		ready, readyErr := reader.EventSecondaryIndexBackfillCompleted(ctx)
		if readyErr != nil {
			return page[telemetryhttp.Event]{}, "", translateError(readyErr)
		}
		if ready {
			return s.listEventsIndexed(ctx, reader, start, f)
		}
	}
	return s.listFilteredEvents(ctx, start, f)
}

func (s *Service) listUnfilteredEvents(ctx context.Context, start string, limit int) (page[telemetryhttp.Event], string, error) {
	raws, next, err := s.deps.Entities.Scan(ctx, domain.KindEvent, start, limit)
	if err != nil {
		return page[telemetryhttp.Event]{}, "", translateError(err)
	}
	items := make([]telemetryhttp.Event, 0, len(raws))
	watermark := start
	for _, raw := range raws {
		var ev telemetryhttp.Event
		if err := convert(raw, &ev); err != nil {
			return page[telemetryhttp.Event]{}, "", err
		}
		if ev.Id != "" {
			watermark = ev.Id
		}
		items = append(items, ev)
	}
	if next != "" {
		watermark = next
	}
	return page[telemetryhttp.Event]{Items: items, Next: optionalCursor(next)}, watermark, nil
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
		if !eventMatchesFilter(ev, f.eventType, f.jobID) {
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

func (s *Service) listEventsIndexed(ctx context.Context, reader eventIndexReader, start string, f validatedEventFilter) (page[telemetryhttp.Event], string, error) {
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
			return page[telemetryhttp.Event]{}, "", translateError(err)
		}
		var batchStale []string
		items, batchStale, watermark, hasMore, err = collectIndexedEventBatch(ctx, reader, primary, f, ids, items, watermark)
		if err != nil {
			return page[telemetryhttp.Event]{}, "", err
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
	return page[telemetryhttp.Event]{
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
		if !eventMatchesFilter(ev, f.eventType, f.jobID) {
			continue
		}
		items = append(items, ev)
		if len(items) == f.limit {
			return items, watermark, true, i+1 < len(raws), nil
		}
	}
	return items, watermark, false, false, nil
}

func (s *Service) listFilteredEvents(ctx context.Context, start string, f validatedEventFilter) (page[telemetryhttp.Event], string, error) {
	items := make([]telemetryhttp.Event, 0, f.limit)
	scanCursor := start
	watermark := start
	scanBatchSize := max(s.cfg.PageLimit, f.limit)
	for range s.cfg.MaxFilteredEventScanBatches {
		raws, next, err := s.deps.Entities.Scan(ctx, domain.KindEvent, scanCursor, scanBatchSize)
		if err != nil {
			return page[telemetryhttp.Event]{}, "", translateError(err)
		}
		var reachedLimit, moreInBatch bool
		items, watermark, reachedLimit, moreInBatch, err = appendMatchingEvents(items, raws, f, watermark)
		if err != nil {
			return page[telemetryhttp.Event]{}, "", err
		}
		if reachedLimit {
			var nextp *string
			if moreInBatch || next != "" {
				nextp = optionalCursor(watermark)
			}
			return page[telemetryhttp.Event]{Items: items, Next: nextp}, watermark, nil
		}
		if next == "" {
			return page[telemetryhttp.Event]{Items: items}, watermark, nil
		}
		watermark = next
		scanCursor = next
	}
	return page[telemetryhttp.Event]{Items: items, Next: optionalCursor(scanCursor)}, watermark, nil
}

type rawEvent struct {
	ID    string
	Type  string
	JobID string
	Raw   []byte
}

type rawEventPage struct {
	Items []rawEvent
	Next  string
}

func parseRawEventMeta(raw json.RawMessage) (rawEvent, error) {
	var meta struct {
		ID   string `json:"id"`
		Type string `json:"type"`
		Data struct {
			JobID any `json:"job_id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &meta); err != nil {
		return rawEvent{}, fmt.Errorf("telemetryapi: decode event metadata: %w", err)
	}
	jobID, _ := meta.Data.JobID.(string)
	return rawEvent{ID: meta.ID, Type: meta.Type, JobID: jobID, Raw: raw}, nil
}

func (s *Service) scanRawEvents(ctx context.Context, cursor string) (rawEventPage, error) {
	raws, next, err := s.deps.Entities.Scan(ctx, domain.KindEvent, cursor, s.cfg.PageLimit)
	if err != nil {
		return rawEventPage{}, err
	}
	items := make([]rawEvent, 0, len(raws))
	for _, raw := range raws {
		ev, err := parseRawEventMeta(raw)
		if err != nil {
			return rawEventPage{}, err
		}
		items = append(items, ev)
	}
	return rawEventPage{Items: items, Next: next}, nil
}

// scanFilteredRawEvents serves one filtered catch-up page for the stream
// paths. After the secondary event index is backfilled it reads only from the
// index with one batch per call; otherwise it falls back to a bounded
// sequential scan of the canonical index, mirroring listFilteredEvents.
func (s *Service) scanFilteredRawEvents(ctx context.Context, cursor string, f validatedEventFilter) (rawEventPage, error) {
	if reader, ok := s.deps.Entities.(eventIndexReader); ok {
		ready, err := reader.EventSecondaryIndexBackfillCompleted(ctx)
		if err != nil {
			return rawEventPage{}, translateError(err)
		}
		if ready {
			return s.scanFilteredRawEventsIndexed(ctx, reader, cursor, f)
		}
	}
	return s.scanFilteredRawEventsScan(ctx, cursor, f)
}

func (s *Service) scanFilteredRawEventsIndexed(ctx context.Context, reader eventIndexReader, cursor string, f validatedEventFilter) (rawEventPage, error) {
	limit := s.cfg.PageLimit
	if limit < 1 {
		limit = 1
	}
	primary := primaryEventIndex(f)
	ids, next, err := reader.ListEventFilterIDs(ctx, primary, cursor, limit)
	if err != nil {
		return rawEventPage{}, translateError(err)
	}
	items := make([]rawEvent, 0, len(ids))
	if len(ids) == 0 {
		return rawEventPage{Items: items, Next: next}, nil
	}
	loaded, err := reader.LoadEventsBatch(ctx, ids)
	if err != nil {
		return rawEventPage{}, translateError(err)
	}
	var stale []string
	for _, ent := range loaded {
		if !ent.Found {
			stale = append(stale, ent.ID)
			continue
		}
		ev, err := parseRawEventMeta(ent.Payload)
		if err != nil {
			return rawEventPage{}, err
		}
		switch primary.Kind {
		case redisstore.EventFilterJob:
			if ev.JobID != primary.JobID {
				stale = append(stale, ent.ID)
				continue
			}
		case redisstore.EventFilterType:
			if ev.Type != primary.EventType {
				stale = append(stale, ent.ID)
				continue
			}
		}
		if f.eventType != "" && ev.Type != f.eventType {
			continue
		}
		if f.jobID != "" && ev.JobID != f.jobID {
			continue
		}
		items = append(items, ev)
	}
	if len(stale) > 0 {
		_ = reader.PruneEventFilterIDs(ctx, primary, stale...)
	}
	return rawEventPage{Items: items, Next: next}, nil
}

func (s *Service) scanFilteredRawEventsScan(ctx context.Context, cursor string, f validatedEventFilter) (rawEventPage, error) {
	limit := s.cfg.PageLimit
	if limit < 1 {
		limit = 1
	}
	items := make([]rawEvent, 0, limit)
	cur := cursor
	watermark := cursor
	for batch := 0; batch < max(s.cfg.MaxFilteredEventScanBatches, 1); batch++ {
		raws, next, err := s.deps.Entities.Scan(ctx, domain.KindEvent, cur, limit)
		if err != nil {
			return rawEventPage{}, err
		}
		for _, raw := range raws {
			ev, err := parseRawEventMeta(raw)
			if err != nil {
				return rawEventPage{}, err
			}
			if ev.ID != "" {
				watermark = ev.ID
			}
			if f.eventType != "" && ev.Type != f.eventType {
				continue
			}
			if f.jobID != "" && ev.JobID != f.jobID {
				continue
			}
			items = append(items, ev)
			if len(items) >= limit {
				return rawEventPage{Items: items, Next: watermark}, nil
			}
		}
		if next == "" {
			return rawEventPage{Items: items}, nil
		}
		cur = next
		watermark = next
	}
	return rawEventPage{Items: items, Next: cur}, nil
}

type sseStreamFilter struct {
	eventType string
	jobID     string
	hasLimit  bool
	remaining int
}

func newSSEStreamFilter(params telemetryhttp.StreamEventsParams) sseStreamFilter {
	f := sseStreamFilter{}
	if params.Type != nil {
		f.eventType = strings.TrimSpace(*params.Type)
	}
	if params.JobId != nil {
		f.jobID = strings.TrimSpace(*params.JobId)
	}
	if params.Limit != nil {
		f.hasLimit = true
		f.remaining = *params.Limit
	}
	return f
}

func (f *sseStreamFilter) matches(ev rawEvent) bool {
	if f.eventType != "" && ev.Type != f.eventType {
		return false
	}
	return f.jobID == "" || ev.JobID == f.jobID
}

func (f *sseStreamFilter) done() bool {
	return f.hasLimit && f.remaining <= 0
}

func (f *sseStreamFilter) consume() bool {
	if !f.hasLimit {
		return false
	}
	f.remaining--
	return f.remaining <= 0
}
