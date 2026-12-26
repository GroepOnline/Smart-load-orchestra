package telemetryapi

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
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

func (s *Service) validateEventFilter(filter EventFilter) (validatedEventFilter, error) {
	out := validatedEventFilter{limit: s.cfg.PageLimit}
	if filter.Limit != nil {
		if *filter.Limit < 1 {
			return validatedEventFilter{}, fmt.Errorf("%w: limit must be positive", ErrBadRequest)
		}
		if *filter.Limit < out.limit {
			out.limit = *filter.Limit
		}
	}
	if filter.Type != nil {
		if *filter.Type == "" {
			return validatedEventFilter{}, fmt.Errorf("%w: type must not be empty", ErrBadRequest)
		}
		out.eventType = *filter.Type
	}
	if filter.JobID != nil {
		if *filter.JobID == "" {
			return validatedEventFilter{}, fmt.Errorf("%w: job_id must not be empty", ErrBadRequest)
		}
		out.jobID = *filter.JobID
	}
	return out, nil
}

// ValidateEventFilter validates an EventFilter before starting a stream response.
func (s *Service) ValidateEventFilter(filter EventFilter) error {
	_, err := s.validateEventFilter(filter)
	return err
}

func optionalCursor(cursor string) *string {
	if cursor == "" {
		return nil
	}
	c := cursor
	return &c
}

func eventMatchesFilter(ev telemetryhttp.Event, eventType, jobID string) bool {
	if eventType != "" && ev.Type != eventType {
		return false
	}
	if jobID != "" {
		raw, ok := ev.Data["job_id"].(string)
		if !ok || raw != jobID {
			return false
		}
	}
	return true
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
	return s.listFilteredEvents(ctx, start, f)
}

func (s *Service) listUnfilteredEvents(ctx context.Context, start string, limit int) (page[telemetryhttp.Event], string, error) {
	raws, next, err := s.deps.Entities.Scan(ctx, domain.KindEvent, start, limit)
	if err != nil {
		return page[telemetryhttp.Event]{}, "", err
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
	for range s.cfg.MaxFilteredEventScanBatches {
		raws, next, err := s.deps.Entities.Scan(ctx, domain.KindEvent, scanCursor, s.cfg.PageLimit)
		if err != nil {
			return page[telemetryhttp.Event]{}, "", err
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

func (s *Service) scanRawEvents(ctx context.Context, cursor string) (rawEventPage, error) {
	raws, next, err := s.deps.Entities.Scan(ctx, domain.KindEvent, cursor, s.cfg.PageLimit)
	if err != nil {
		return rawEventPage{}, err
	}
	items := make([]rawEvent, 0, len(raws))
	for _, raw := range raws {
		var meta struct {
			ID   string `json:"id"`
			Type string `json:"type"`
			Data struct {
				JobID any `json:"job_id"`
			} `json:"data"`
		}
		if err := json.Unmarshal(raw, &meta); err != nil {
			return rawEventPage{}, fmt.Errorf("telemetryapi: decode event metadata: %w", err)
		}
		jobID, _ := meta.Data.JobID.(string)
		items = append(items, rawEvent{
			ID:    meta.ID,
			Type:  meta.Type,
			JobID: jobID,
			Raw:   raw,
		})
	}
	return rawEventPage{Items: items, Next: next}, nil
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
		f.eventType = *params.Type
	}
	if params.JobId != nil {
		f.jobID = *params.JobId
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
