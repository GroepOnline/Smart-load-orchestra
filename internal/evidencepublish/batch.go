package evidencepublish

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"io"
	"slices"
	"strings"
	"time"
)

// EventSource is the telemetry read surface consumed by ProcessBatch.
type EventSource interface {
	ListEvents(ctx context.Context, cursor string) (EventPage, error)
}

// BatchResult summarizes one bounded projection pass.
type BatchResult struct {
	Scanned       int
	Published     int
	Skipped       int
	LastCursor    string
	SkipReasons   map[string]int
	TerminalError bool
}

type evidenceCursorState struct {
	Version  int      `json:"version"`
	EventIDs []string `json:"processed_event_ids"`
}

func decodeEvidenceCursor(raw string) (evidenceCursorState, error) {
	if raw == "" {
		return evidenceCursorState{}, nil
	}
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	var state evidenceCursorState
	if err := decoder.Decode(&state); err != nil {
		return evidenceCursorState{}, errors.New("evidence cursor must be the versioned processed-event JSON written by this projector or a canonical legacy event id")
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		return evidenceCursorState{}, errors.New("evidence cursor has trailing data")
	}
	if state.Version != 1 {
		return evidenceCursorState{}, errors.New("evidence cursor must be version 1")
	}
	seen := map[string]bool{}
	for _, id := range state.EventIDs {
		if domain.ValidateEntityID(domain.KindEvent, id) != nil || seen[id] {
			return evidenceCursorState{}, errors.New("evidence cursor processed event ids must be unique canonical event ids")
		}
		seen[id] = true
	}
	return state, nil
}

func encodeEvidenceCursor(eventIDs []string) (string, error) {
	ids := slices.Clone(eventIDs)
	slices.Sort(ids)
	seen := map[string]bool{}
	for _, id := range ids {
		if domain.ValidateEntityID(domain.KindEvent, id) != nil || seen[id] {
			return "", errors.New("evidence cursor processed event ids must be unique canonical event ids")
		}
		seen[id] = true
	}
	state := evidenceCursorState{Version: 1, EventIDs: ids}
	raw, err := json.Marshal(state)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func processEvent(ctx context.Context, publisher *Publisher, event domain.Event, result *BatchResult) error {
	if event.Type != "attempt.completed" {
		result.Skipped++
		result.SkipReasons["non_completion_event"]++
		return nil
	}
	err := publisher.PublishCompletion(ctx, event)
	if err == nil {
		result.Published++
		return nil
	}
	if !IsUnpublishable(err) {
		return err
	}
	var permanent *UnpublishableError
	_ = errors.As(err, &permanent)
	result.Skipped++
	result.SkipReasons[permanent.Reason]++
	return nil
}

func advanceEventCursor(page EventPage, fetchCursor string) (string, bool, error) {
	if page.NextCursor == nil || *page.NextCursor == "" {
		return "", false, nil
	}
	if *page.NextCursor == fetchCursor {
		return "", false, errors.New("telemetry event cursor did not advance")
	}
	return *page.NextCursor, true, nil
}

// ListCompleteEventHistory scans a bounded complete telemetry history from the
// beginning. It exists because canonical event IDs are deterministic content
// hashes rather than insertion-ordered identifiers: an event-ID cursor cannot
// prove that a later event was not inserted behind it. Callers must treat the
// result as a paginated append-only read, not an atomic cluster snapshot.
func ListCompleteEventHistory(ctx context.Context, source EventSource, maxEvents int) ([]domain.Event, error) {
	if source == nil || maxEvents < 1 {
		return nil, errors.New("complete telemetry history requires a source and positive event bound")
	}
	events := []domain.Event{}
	seenIDs := map[string]bool{}
	cursor := ""
	for {
		page, err := source.ListEvents(ctx, cursor)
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

func compareEventsForEvidence(a, b domain.Event) int {
	if cmp := a.CreatedAt.Compare(b.CreatedAt); cmp != 0 {
		return cmp
	}
	return strings.Compare(a.ID, b.ID)
}

func validateEvidenceHistory(events []domain.Event) error {
	for _, event := range events {
		if event.CreatedAt.IsZero() || event.CreatedAt.Location() != time.UTC {
			return errors.New("telemetry event has no exact UTC created_at evidence")
		}
		if domain.ValidateEntityID(domain.KindEvent, event.ID) != nil {
			return fmt.Errorf("telemetry event id %q is not canonical", event.ID)
		}
	}
	return nil
}

func evidenceCursorStateForBatch(raw string) (evidenceCursorState, error) {
	state, err := decodeEvidenceCursor(raw)
	if err == nil {
		return state, nil
	}
	// A legacy event-id cursor cannot prove which deterministic-hash events
	// were already visible behind it. Treat it as an empty processed-event cursor and
	// reprocess the bounded history once; exact remote external-id dedupe is
	// the safe convergence mechanism. Malformed non-event cursors fail closed.
	if domain.ValidateEntityID(domain.KindEvent, raw) == nil {
		return evidenceCursorState{}, nil
	}
	return evidenceCursorState{}, err
}

func processNewEvidenceEvents(ctx context.Context, publisher *Publisher, events []domain.Event, state evidenceCursorState, result *BatchResult) error {
	alreadyProcessed := map[string]bool{}
	for _, id := range state.EventIDs {
		alreadyProcessed[id] = true
	}
	for _, event := range events {
		if alreadyProcessed[event.ID] {
			continue
		}
		if err := processEvent(ctx, publisher, event, result); err != nil {
			return err
		}
	}
	return nil
}

func mergeProcessedEventIDs(state evidenceCursorState, events []domain.Event) []string {
	seen := map[string]bool{}
	merged := []string{}
	for _, id := range state.EventIDs {
		if !seen[id] {
			seen[id] = true
			merged = append(merged, id)
		}
	}
	for _, event := range events {
		if !seen[event.ID] {
			seen[event.ID] = true
			merged = append(merged, event.ID)
		}
	}
	return merged
}

// ProcessBatch scans the bounded complete canonical telemetry history from the
// beginning, publishes previously unseen attempt.completed evidence, and persists one
// versioned cursor only after every newly visible event has a final
// disposition. The cursor carries every processed canonical event id because
// distributed writer clock skew makes a timestamp-only watermark inexact;
// a crash before cursor persistence intentionally replays history and relies
// on exact remote external-id dedupe. This is
// correctness-first and bounded: overlarge or truncated history fails closed
// instead of silently dropping events hidden behind deterministic hash IDs.
func ProcessBatch(ctx context.Context, source EventSource, publisher *Publisher, cursor string, maxEvents int, saveCursor func(string) error) (BatchResult, error) {
	if source == nil || publisher == nil || saveCursor == nil {
		return BatchResult{}, errors.New("evidence batch requires source, publisher and cursor persistence")
	}
	if maxEvents < 1 || maxEvents > 10000 {
		return BatchResult{}, errors.New("evidence batch max events must be in [1,10000]")
	}
	result := BatchResult{LastCursor: cursor, SkipReasons: map[string]int{}}
	state, err := evidenceCursorStateForBatch(cursor)
	if err != nil {
		result.TerminalError = true
		return result, err
	}
	events, err := ListCompleteEventHistoryFiltered(ctx, source, CompletionEventType, DefaultEventPageLimit, maxEvents)
	if err != nil {
		result.TerminalError = true
		return result, fmt.Errorf("list complete telemetry events: %w", err)
	}
	result.Scanned = len(events)
	slices.SortFunc(events, compareEventsForEvidence)
	if err := validateEvidenceHistory(events); err != nil {
		result.TerminalError = true
		return result, err
	}
	if err := processNewEvidenceEvents(ctx, publisher, events, state, &result); err != nil {
		result.TerminalError = true
		return result, err
	}
	processedIDs := mergeProcessedEventIDs(state, events)
	nextCursor, err := encodeEvidenceCursor(processedIDs)
	if err != nil {
		result.TerminalError = true
		return result, err
	}
	if nextCursor == cursor {
		return result, nil
	}
	if err := saveCursor(nextCursor); err != nil {
		result.TerminalError = true
		return result, fmt.Errorf("persist evidence cursor: %w", err)
	}
	result.LastCursor = nextCursor
	return result, nil
}
