package evidencepublish

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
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
	// EventOrderLex requests canonical lexicographical event ID ordering.
	EventOrderLex = "lex"
	// EventOrderSeq requests monotonic server ingestion sequence ordering.
	EventOrderSeq        = "seq"
	sequenceCursorPrefix = "seq:"
)

func parseServerMaxPageLimit(body string) int {
	const marker = "limit must be between 1 and "
	_, rest, ok := strings.Cut(body, marker)
	if !ok || len(rest) == 0 || rest[0] < '0' || rest[0] > '9' {
		return 0
	}
	n := 0
	for i := range len(rest) {
		c := rest[i]
		if c < '0' || c > '9' {
			break
		}
		d := int(c - '0')
		if n > (math.MaxInt-d)/10 {
			return 0
		}
		n = n*10 + d
	}
	if n < 1 {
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
	Order  string
}

// FilteredEventSource is an optional extension of EventSource that supports
// server-side event filtering and bounded page limits.
type FilteredEventSource interface {
	ListEventsFiltered(ctx context.Context, query EventQuery) (EventPage, error)
}

func buildFilteredEventsPath(query EventQuery) string {
	if query.Cursor == "" && query.JobID == "" && query.Limit <= 0 && query.Order == "" && query.Type == "" {
		return "/v1/telemetry/events"
	}
	var stackBuf [192]byte
	b := append(stackBuf[:0], "/v1/telemetry/events"...)
	sep := byte('?')
	appendParam := func(key, val string) {
		b = append(b, sep)
		sep = '&'
		b = append(b, key...)
		b = append(b, '=')
		b = appendQueryEscaped(b, val)
	}
	// Preserve url.Values.Encode() alphabetical parameter order.
	if query.Cursor != "" {
		appendParam("cursor", query.Cursor)
	}
	if query.JobID != "" {
		appendParam("job_id", query.JobID)
	}
	if query.Limit > 0 {
		b = append(b, sep)
		sep = '&'
		b = append(b, "limit="...)
		b = strconv.AppendInt(b, int64(query.Limit), 10)
	}
	if query.Order != "" {
		appendParam("order", query.Order)
	}
	if query.Type != "" {
		appendParam("type", query.Type)
	}
	return string(b)
}

// ListEventsFiltered implements a filtered telemetry event source against GET
// /v1/telemetry/events with optional cursor, type, job_id, limit, and order parameters.
func (c *APIClient) ListEventsFiltered(ctx context.Context, query EventQuery) (EventPage, error) {
	var page EventPage
	if err := c.getJSON(ctx, buildFilteredEventsPath(query), &page); err != nil {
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

func advanceCheckedEventCursor(page EventPage, cursor string, seenCursors map[string]struct{}) (string, bool, error) {
	nextCursor, ok, err := advanceEventCursor(page, cursor)
	if err != nil || !ok {
		return "", ok, err
	}
	if _, seen := seenCursors[nextCursor]; seen {
		return "", false, errors.New("telemetry event cursor did not advance")
	}
	seenCursors[nextCursor] = struct{}{}
	return nextCursor, true, nil
}

func advanceHistoryCursor(page EventPage, cursor string, seenCursors *map[string]struct{}) (string, bool, error) {
	if *seenCursors == nil && page.NextCursor != nil && *page.NextCursor != "" {
		*seenCursors = make(map[string]struct{}, 4)
	}
	return advanceCheckedEventCursor(page, cursor, *seenCursors)
}

func appendUniqueHistoryPage(events, items []domain.Event, maxEvents int, seenIDs *map[string]struct{}) ([]domain.Event, error) {
	if len(events)+len(items) > maxEvents {
		return nil, fmt.Errorf("telemetry history exceeds bounded scan of %d events", maxEvents)
	}
	if *seenIDs == nil {
		*seenIDs = make(map[string]struct{}, len(items))
	}
	seen := *seenIDs
	for i := range items {
		id := items[i].ID
		if _, dup := seen[id]; dup {
			return nil, fmt.Errorf("telemetry event %s is duplicated", id)
		}
		seen[id] = struct{}{}
	}
	return append(events, items...), nil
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
	var seenIDs map[string]struct{}
	var seenCursors map[string]struct{}
	cursor := ""
	effectiveLimit := pageLimit
	emptyPages := 0
	for {
		page, nextLimit, err := fetchEventHistoryPage(ctx, source, filtered, canFilter, cursor, eventType, effectiveLimit)
		if err != nil {
			return nil, err
		}
		effectiveLimit = nextLimit
		if len(page.Items) == 0 {
			nextCursor, ok, err := advanceHistoryCursor(page, cursor, &seenCursors)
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
		events, err = appendUniqueHistoryPage(events, page.Items, maxEvents, &seenIDs)
		if err != nil {
			return nil, err
		}
		nextCursor, ok, err := advanceHistoryCursor(page, cursor, &seenCursors)
		if err != nil {
			return nil, err
		}
		if !ok {
			return events, nil
		}
		cursor = nextCursor
	}
}

func parseSequenceCursor(raw string) (int64, error) {
	if len(raw) <= len(sequenceCursorPrefix) || raw[:len(sequenceCursorPrefix)] != sequenceCursorPrefix {
		return 0, fmt.Errorf("invalid sequence cursor %q", raw)
	}
	num := raw[len(sequenceCursorPrefix):]
	if len(num) > 1 && num[0] == '0' {
		return 0, fmt.Errorf("invalid sequence cursor %q", raw)
	}
	var seq int64
	for i := range len(num) {
		c := num[i]
		if c < '0' || c > '9' {
			return 0, fmt.Errorf("invalid sequence cursor %q", raw)
		}
		d := int64(c - '0')
		if seq > (math.MaxInt64-d)/10 {
			return 0, fmt.Errorf("invalid sequence cursor %q", raw)
		}
		seq = seq*10 + d
	}
	return seq, nil
}

func fetchSequenceEventPage(
	ctx context.Context,
	filtered FilteredEventSource,
	cursor, eventType string,
	requestedLimit int,
	knownMaxLimit *int,
) (EventPage, error) {
	limit := requestedLimit
	if *knownMaxLimit > 0 && (limit <= 0 || limit > *knownMaxLimit) {
		limit = *knownMaxLimit
	}
	for {
		page, err := filtered.ListEventsFiltered(ctx, EventQuery{
			Cursor: cursor,
			Type:   eventType,
			Limit:  limit,
			Order:  EventOrderSeq,
		})
		if err == nil {
			return page, nil
		}
		nextLimit, adapted := adaptEventPageLimit(err, limit)
		if !adapted || nextLimit <= 0 {
			return page, err
		}
		*knownMaxLimit = nextLimit
		limit = nextLimit
	}
}

func validateSequenceNextCursor(page EventPage, currentSeq, pageSeq int64) (bool, error) {
	if page.NextCursor == nil || *page.NextCursor == "" {
		return false, nil
	}
	nextSeq := pageSeq
	if *page.NextCursor != *page.SequenceCursor {
		parsed, err := parseSequenceCursor(*page.NextCursor)
		if err != nil {
			return false, fmt.Errorf("telemetry sequence page has invalid next_cursor: %w", err)
		}
		nextSeq = parsed
	}
	if nextSeq <= currentSeq {
		return false, errors.New("telemetry sequence cursor did not advance")
	}
	if nextSeq != pageSeq {
		return false, fmt.Errorf("telemetry sequence next_cursor %q disagrees with sequence_cursor %q", *page.NextCursor, *page.SequenceCursor)
	}
	return true, nil
}

func validateSequencePage(page EventPage, currentSeq int64, remaining int, seenIDs *map[string]struct{}) (int64, string, bool, error) {
	if page.SequenceCursor == nil || *page.SequenceCursor == "" {
		return 0, "", false, errors.New("telemetry sequence page is missing sequence_cursor")
	}
	pageSeq, err := parseSequenceCursor(*page.SequenceCursor)
	if err != nil {
		return 0, "", false, fmt.Errorf("telemetry sequence page has invalid sequence_cursor: %w", err)
	}
	if pageSeq < currentSeq {
		return 0, "", false, fmt.Errorf("telemetry sequence cursor regressed from %d to %d", currentSeq, pageSeq)
	}
	if len(page.Items) > remaining {
		return 0, "", false, fmt.Errorf("telemetry sequence page returned %d events exceeding batch bound %d", len(page.Items), remaining)
	}
	if len(page.Items) > 0 && pageSeq <= currentSeq {
		return 0, "", false, errors.New("telemetry sequence cursor did not advance for non-empty page")
	}
	if len(page.Items) > 0 {
		if *seenIDs == nil {
			*seenIDs = make(map[string]struct{}, len(page.Items))
		}
		seen := *seenIDs
		for i := range page.Items {
			id := page.Items[i].ID
			if _, dup := seen[id]; dup {
				return 0, "", false, fmt.Errorf("telemetry event %s is duplicated", id)
			}
			seen[id] = struct{}{}
		}
	}
	hasNext, err := validateSequenceNextCursor(page, currentSeq, pageSeq)
	if err != nil {
		return 0, "", false, err
	}
	return pageSeq, *page.SequenceCursor, hasNext, nil
}

func listSequenceEventBatch(ctx context.Context, source EventSource, startCursor, eventType string, maxEvents int) ([]domain.Event, string, error) {
	if source == nil || maxEvents < 1 {
		return nil, "", errors.New("sequence event batch requires a source and positive event bound")
	}
	filtered, ok := source.(FilteredEventSource)
	if !ok {
		return nil, "", errors.New("telemetry event source does not support sequence-ordered pagination")
	}
	currentSeq := int64(0)
	cursor := ""
	if startCursor != "" {
		parsed, err := parseSequenceCursor(startCursor)
		if err != nil {
			return nil, "", err
		}
		currentSeq = parsed
		cursor = startCursor
	}
	events := []domain.Event{}
	var seenIDs map[string]struct{}
	knownMaxLimit := 0
	emptyPages := 0
	for {
		remaining := maxEvents - len(events)
		page, err := fetchSequenceEventPage(ctx, filtered, cursor, eventType, remaining, &knownMaxLimit)
		if err != nil {
			return nil, "", err
		}
		pageSeq, seqCursor, hasNext, err := validateSequencePage(page, currentSeq, remaining, &seenIDs)
		if err != nil {
			return nil, "", err
		}
		currentSeq = pageSeq
		events = append(events, page.Items...)
		if len(events) == maxEvents || !hasNext {
			return events, seqCursor, nil
		}
		if len(page.Items) == 0 {
			emptyPages++
			if emptyPages >= maxEvents {
				return events, seqCursor, nil
			}
		}
		cursor = *page.NextCursor
	}
}
