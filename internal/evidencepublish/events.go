package evidencepublish

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	// CompletionEventType is the telemetry event type emitted when an attempt reaches a terminal state.
	CompletionEventType = "attempt.completed"
	// DefaultEventPageLimit is the bounded page limit used for filtered telemetry history scans.
	DefaultEventPageLimit = 100
)

// EventQuery narrows a telemetry event page read on the server.
type EventQuery struct {
	Cursor string
	Type   string
	JobID  string
	Limit  int
}

// FilteredEventSource is an optional extension of EventSource that supports
// server-side event filtering and bounded page limits.
type FilteredEventSource interface {
	ListEventsFiltered(ctx context.Context, query EventQuery) (EventPage, error)
}

// ListEventsFiltered implements a filtered telemetry event source against GET
// /v1/telemetry/events with optional cursor, type, job_id, and limit parameters.
func (c *APIClient) ListEventsFiltered(ctx context.Context, query EventQuery) (EventPage, error) {
	path := "/v1/telemetry/events"
	q := url.Values{}
	if query.Cursor != "" {
		q.Set("cursor", query.Cursor)
	}
	if query.Type != "" {
		q.Set("type", query.Type)
	}
	if query.JobID != "" {
		q.Set("job_id", query.JobID)
	}
	if query.Limit > 0 {
		q.Set("limit", strconv.Itoa(query.Limit))
	}
	if len(q) > 0 {
		path += "?" + q.Encode()
	}
	var page EventPage
	if err := c.getJSON(ctx, path, &page); err != nil {
		return page, err
	}
	return page, nil
}

// ListCompleteEventHistoryFiltered scans a bounded complete telemetry history
// narrowed by eventType and pageLimit when source implements FilteredEventSource,
// falling back to source.ListEvents otherwise.
func ListCompleteEventHistoryFiltered(ctx context.Context, source EventSource, eventType string, pageLimit, maxEvents int) ([]domain.Event, error) {
	if source == nil || maxEvents < 1 {
		return nil, errors.New("complete telemetry history requires a source and positive event bound")
	}
	filtered, canFilter := source.(FilteredEventSource)
	events := []domain.Event{}
	seenIDs := map[string]bool{}
	cursor := ""
	for {
		var (
			page EventPage
			err  error
		)
		if canFilter {
			page, err = filtered.ListEventsFiltered(ctx, EventQuery{
				Cursor: cursor,
				Type:   eventType,
				Limit:  pageLimit,
			})
		} else {
			page, err = source.ListEvents(ctx, cursor)
		}
		if err != nil {
			return nil, err
		}
		if len(page.Items) == 0 {
			if page.NextCursor != nil && *page.NextCursor != "" {
				return nil, errors.New("telemetry event page is empty but still has a next cursor")
			}
			return events, nil
		}
		if len(events)+len(page.Items) > maxEvents {
			return nil, fmt.Errorf("telemetry history exceeds bounded scan of %d events", maxEvents)
		}
		for _, event := range page.Items {
			if seenIDs[event.ID] {
				return nil, fmt.Errorf("telemetry event %s is duplicated", event.ID)
			}
			seenIDs[event.ID] = true
		}
		events = append(events, page.Items...)
		nextCursor, ok, err := advanceEventCursor(page, cursor)
		if err != nil {
			return nil, err
		}
		if !ok {
			return events, nil
		}
		cursor = nextCursor
	}
}
