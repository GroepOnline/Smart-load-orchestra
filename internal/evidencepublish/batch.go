package evidencepublish

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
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
	Version        int      `json:"version"`
	SequenceCursor string   `json:"sequence_cursor,omitempty"`
	EventIDs       []string `json:"processed_event_ids,omitempty"`
}

const (
	v2CursorPrefix = `{"version":2,"sequence_cursor":"`
	v2CursorSuffix = `"}`
)

func decodeEvidenceCursor(raw string) (evidenceCursorState, error) {
	if raw == "" {
		return evidenceCursorState{}, nil
	}
	if len(raw) > len(v2CursorPrefix)+len(v2CursorSuffix) &&
		strings.HasPrefix(raw, v2CursorPrefix) &&
		strings.HasSuffix(raw, v2CursorSuffix) {
		seq := raw[len(v2CursorPrefix) : len(raw)-len(v2CursorSuffix)]
		if _, err := parseSequenceCursor(seq); err == nil {
			return evidenceCursorState{Version: 2, SequenceCursor: seq}, nil
		}
	}
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	var state evidenceCursorState
	if err := decoder.Decode(&state); err != nil {
		return evidenceCursorState{}, errors.New("evidence cursor must be the versioned sequence cursor JSON written by this projector, a version 1 cursor, or a canonical legacy event id")
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return evidenceCursorState{}, errors.New("evidence cursor has trailing data")
	}
	return validateDecodedEvidenceCursor(state)
}

func validateDecodedEvidenceCursor(state evidenceCursorState) (evidenceCursorState, error) {
	switch state.Version {
	case 2:
		if len(state.EventIDs) > 0 {
			return evidenceCursorState{}, errors.New("version 2 evidence cursor must not carry processed_event_ids")
		}
		if _, err := parseSequenceCursor(state.SequenceCursor); err != nil {
			return evidenceCursorState{}, fmt.Errorf("version 2 evidence cursor has invalid sequence_cursor: %w", err)
		}
		return state, nil
	case 1:
		if state.SequenceCursor != "" {
			return evidenceCursorState{}, errors.New("version 1 evidence cursor must not carry sequence_cursor")
		}
		seen := make(map[string]struct{}, len(state.EventIDs))
		for _, id := range state.EventIDs {
			if _, dup := seen[id]; dup || domain.ValidateEntityID(domain.KindEvent, id) != nil {
				return evidenceCursorState{}, errors.New("evidence cursor processed event ids must be unique canonical event ids")
			}
			seen[id] = struct{}{}
		}
		return state, nil
	default:
		return evidenceCursorState{}, errors.New("evidence cursor must be version 1 or 2")
	}
}

func encodeEvidenceCursor(sequenceCursor string) (string, error) {
	if _, err := parseSequenceCursor(sequenceCursor); err != nil {
		return "", fmt.Errorf("encode evidence sequence cursor: %w", err)
	}
	return v2CursorPrefix + sequenceCursor + v2CursorSuffix, nil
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
	var seenIDs map[string]struct{}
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
		if seenIDs == nil {
			seenIDs = make(map[string]struct{}, len(page.Items))
		}
		for i := range page.Items {
			id := page.Items[i].ID
			if _, dup := seenIDs[id]; dup {
				return nil, fmt.Errorf("telemetry event %s is duplicated", id)
			}
			seenIDs[id] = struct{}{}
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

func validateEvidenceHistory(events []domain.Event) error {
	for i := range events {
		event := &events[i]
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
	// were already visible behind it. Treat it as an empty sequence cursor and
	// reprocess incrementally from sequence 0; exact remote external-id dedupe is
	// the safe convergence mechanism. Malformed non-event cursors fail closed.
	if domain.ValidateEntityID(domain.KindEvent, raw) == nil {
		return evidenceCursorState{}, nil
	}
	return evidenceCursorState{}, err
}

func processNewEvidenceEvents(ctx context.Context, publisher *Publisher, events []domain.Event, state evidenceCursorState, result *BatchResult) error {
	if len(state.EventIDs) == 0 {
		for i := range events {
			if err := processEvent(ctx, publisher, events[i], result); err != nil {
				return err
			}
		}
		return nil
	}
	alreadyProcessed := make(map[string]struct{}, len(state.EventIDs))
	for _, id := range state.EventIDs {
		alreadyProcessed[id] = struct{}{}
	}
	for i := range events {
		if _, done := alreadyProcessed[events[i].ID]; done {
			continue
		}
		if err := processEvent(ctx, publisher, events[i], result); err != nil {
			return err
		}
	}
	return nil
}

// ProcessBatch reads up to maxEvents newly appended attempt.completed events
// incrementally from the persisted server-assigned monotonic sequence cursor,
// publishes unseen completion evidence, and persists a constant-size version 2
// sequence cursor only after every event in the current batch reaches a final
// published or permanently unpublishable disposition. Version 1 processed-event
// cursors and legacy event-ID cursors migrate automatically to version 2 on the
// first pass while relying on v1 ID skip + remote external-ID dedupe.
func ProcessBatch(ctx context.Context, source EventSource, publisher *Publisher, cursor string, maxEvents int, saveCursor func(string) error) (BatchResult, error) {
	if source == nil || publisher == nil || saveCursor == nil {
		return BatchResult{}, errors.New("evidence batch requires source, publisher and cursor persistence")
	}
	if maxEvents < 1 || maxEvents > 10000 {
		return BatchResult{}, errors.New("evidence batch max events per batch must be in [1,10000]")
	}
	result := BatchResult{LastCursor: cursor, SkipReasons: map[string]int{}}
	state, err := evidenceCursorStateForBatch(cursor)
	if err != nil {
		result.TerminalError = true
		return result, err
	}
	events, nextSeqCursor, err := listSequenceEventBatch(ctx, source, state.SequenceCursor, CompletionEventType, maxEvents)
	if err != nil {
		result.TerminalError = true
		return result, fmt.Errorf("list telemetry events by sequence: %w", err)
	}
	result.Scanned = len(events)
	if err := validateEvidenceHistory(events); err != nil {
		result.TerminalError = true
		return result, err
	}
	if err := processNewEvidenceEvents(ctx, publisher, events, state, &result); err != nil {
		result.TerminalError = true
		return result, err
	}
	nextCursor, err := encodeEvidenceCursor(nextSeqCursor)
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

func isRepositoryPart(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '.' || c == '-' {
			continue
		}
		return false
	}
	return true
}

func isLowerHexSHA1(s string) bool {
	if len(s) != 40 {
		return false
	}
	for i := range 40 {
		c := s[i]
		if (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') {
			continue
		}
		return false
	}
	return true
}

func isPlainMarkdownASCII(s string) bool {
	for i := range len(s) {
		c := s[i]
		if c < 0x20 || c >= 0x7f || c == '"' || c == '\\' || c == '&' || c == '\'' || c == '<' || c == '>' {
			return false
		}
	}
	return true
}

func writeMarkdownCode(b *strings.Builder, value string) {
	if isPlainMarkdownASCII(value) {
		b.WriteString("<code>&#34;")
		b.WriteString(value)
		b.WriteString("&#34;</code>")
		return
	}
	var stackBuf [256]byte
	quoted := strconv.AppendQuote(stackBuf[:0], value)
	b.WriteString("<code>")
	start := 0
	for i := range len(quoted) {
		var esc string
		switch quoted[i] {
		case '"':
			esc = "&#34;"
		case '&':
			esc = "&amp;"
		case '\'':
			esc = "&#39;"
		case '<':
			esc = "&lt;"
		case '>':
			esc = "&gt;"
		default:
			continue
		}
		if i > start {
			_, _ = b.Write(quoted[start:i])
		}
		b.WriteString(esc)
		start = i + 1
	}
	if start < len(quoted) {
		_, _ = b.Write(quoted[start:])
	}
	b.WriteString("</code>")
}

func writeMarkdownField(b *strings.Builder, label, value string) {
	b.WriteString("\n- ")
	b.WriteString(label)
	b.WriteString(": ")
	writeMarkdownCode(b, value)
}

func writeMarkdownIntField(b *strings.Builder, label string, value int64) {
	var numBuf [24]byte
	b.WriteString("\n- ")
	b.WriteString(label)
	b.WriteString(": <code>&#34;")
	_, _ = b.Write(strconv.AppendInt(numBuf[:0], value, 10))
	b.WriteString("&#34;</code>")
}
