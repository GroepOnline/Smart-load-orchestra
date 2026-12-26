package evidencepublish

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	// CompletionEventType is the telemetry event type emitted when an attempt reaches a terminal state.
	CompletionEventType = "attempt.completed"
	// DefaultEventPageLimit defers to the server's configured page_limit instead of
	// duplicating Class-C max_page_limit policy on clients.
	DefaultEventPageLimit = 0
)

func parseServerMaxPageLimit(body string) int {
	const marker = "limit must be between 1 and "
	idx := strings.Index(body, marker)
	if idx < 0 {
		return 0
	}
	rest := body[idx+len(marker):]
	end := 0
	for end < len(rest) && rest[end] >= '0' && rest[end] <= '9' {
		end++
	}
	if end == 0 {
		return 0
	}
	n, err := strconv.Atoi(rest[:end])
	if err != nil || n < 1 {
		return 0
	}
	return n
}

func adaptEventPageLimit(err error, requested int) (int, bool) {
	if requested <= 0 {
		return 0, false
	}
	var statusErr *StatusError
	if !errors.As(err, &statusErr) || statusErr.Status != http.StatusBadRequest {
		return 0, false
	}
	if serverMax := parseServerMaxPageLimit(statusErr.Body); serverMax >= 1 && serverMax < requested {
		return serverMax, true
	}
	return 0, true
}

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

func fetchEventHistoryPage(
	ctx context.Context,
	source EventSource,
	filtered FilteredEventSource,
	canFilter bool,
	cursor, eventType string,
	effectiveLimit int,
) (EventPage, int, error) {
	if !canFilter {
		page, err := source.ListEvents(ctx, cursor)
		return page, effectiveLimit, err
	}
	for {
		page, err := filtered.ListEventsFiltered(ctx, EventQuery{
			Cursor: cursor,
			Type:   eventType,
			Limit:  effectiveLimit,
		})
		if err == nil {
			return page, effectiveLimit, nil
		}
		nextLimit, adapted := adaptEventPageLimit(err, effectiveLimit)
		if !adapted {
			return page, effectiveLimit, err
		}
		effectiveLimit = nextLimit
	}
}

func advanceCheckedEventCursor(page EventPage, cursor string, seenCursors map[string]bool) (string, bool, error) {
	nextCursor, ok, err := advanceEventCursor(page, cursor)
	if err != nil || !ok {
		return "", ok, err
	}
	if seenCursors[nextCursor] {
		return "", false, errors.New("telemetry event cursor did not advance")
	}
	seenCursors[nextCursor] = true
	return nextCursor, true, nil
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
	seenCursors := map[string]bool{}
	cursor := ""
	effectiveLimit := pageLimit
	emptyPages := 0
	for {
		var (
			page EventPage
			err  error
		)
		page, effectiveLimit, err = fetchEventHistoryPage(ctx, source, filtered, canFilter, cursor, eventType, effectiveLimit)
		if err != nil {
			return nil, err
		}
		if len(page.Items) == 0 {
			nextCursor, ok, err := advanceCheckedEventCursor(page, cursor, seenCursors)
			if err != nil {
				return nil, err
			}
			if !ok {
				return events, nil
			}
			emptyPages++
			if emptyPages > maxEvents {
				return nil, fmt.Errorf("telemetry history exceeds bounded scan of %d empty pages", maxEvents)
			}
			cursor = nextCursor
			continue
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
		nextCursor, ok, err := advanceCheckedEventCursor(page, cursor, seenCursors)
		if err != nil {
			return nil, err
		}
		if !ok {
			return events, nil
		}
		cursor = nextCursor
	}
}
