package telemetryapi

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

const (
	eventOrderLex        = "lex"
	eventOrderSeq        = "seq"
	sequenceCursorPrefix = "seq:"
)

type eventSequenceReader interface {
	EventArrivalIndexBackfillCompleted(ctx context.Context) (bool, error)
	ScanEventArrivalEntries(ctx context.Context, afterSeq int64, limit int) ([]redisstore.EventArrivalEntry, error)
	LoadEventsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error)
}

func formatSequenceCursor(seq int64) string {
	return sequenceCursorPrefix + strconv.FormatInt(seq, 10)
}

func parseSequenceCursor(raw string) (int64, error) {
	if raw == "" {
		return 0, nil
	}
	if !strings.HasPrefix(raw, sequenceCursorPrefix) {
		return 0, badRequestDetail("invalid sequence cursor")
	}
	num := strings.TrimPrefix(raw, sequenceCursorPrefix)
	if num == "" || (len(num) > 1 && num[0] == '0') {
		return 0, badRequestDetail("invalid sequence cursor")
	}
	for i := range len(num) {
		if num[i] < '0' || num[i] > '9' {
			return 0, badRequestDetail("invalid sequence cursor")
		}
	}
	seq, err := strconv.ParseInt(num, 10, 64)
	if err != nil || seq < 0 {
		return 0, badRequestDetail("invalid sequence cursor")
	}
	return seq, nil
}

func collectSequenceEventBatch(
	ctx context.Context,
	reader eventSequenceReader,
	f validatedEventFilter,
	entries []redisstore.EventArrivalEntry,
	items []telemetryhttp.Event,
	watermarkSeq int64,
) ([]telemetryhttp.Event, int64, bool, error) {
	if len(entries) == 0 {
		return items, watermarkSeq, false, nil
	}
	ids := make([]string, len(entries))
	prevSeq := watermarkSeq
	for i, entry := range entries {
		if entry.Seq <= prevSeq {
			return nil, 0, false, fmt.Errorf("telemetryapi: non-monotonic event sequence %d after %d", entry.Seq, prevSeq)
		}
		prevSeq = entry.Seq
		ids[i] = entry.ID
	}
	loaded, err := reader.LoadEventsBatch(ctx, ids)
	if err != nil {
		return nil, 0, false, translateError(err)
	}
	if len(loaded) != len(entries) {
		return nil, 0, false, fmt.Errorf("telemetryapi: event batch load mismatch (%d != %d)", len(loaded), len(entries))
	}
	for i, ent := range loaded {
		seq := entries[i].Seq
		if !ent.Found {
			watermarkSeq = seq
			continue
		}
		var ev telemetryhttp.Event
		if err := convert(ent.Payload, &ev); err != nil {
			return nil, 0, false, err
		}
		if !eventMatchesFilter(ev, f.eventType, f.jobID, f.provenance) {
			watermarkSeq = seq
			continue
		}
		if len(items) == f.limit {
			return items, watermarkSeq, true, nil
		}
		items = append(items, ev)
		watermarkSeq = seq
	}
	return items, watermarkSeq, false, nil
}

func (q *eventQueryService) resolveSequenceStart(ctx context.Context, start string) (eventSequenceReader, int64, error) {
	s := q.svc
	afterSeq, err := parseSequenceCursor(start)
	if err != nil {
		return nil, 0, err
	}
	reader, ok := s.deps.Entities.(eventSequenceReader)
	if !ok {
		return nil, 0, ErrNotImplemented
	}
	ready, err := reader.EventArrivalIndexBackfillCompleted(ctx)
	if err != nil {
		return nil, 0, translateError(err)
	}
	if !ready {
		return nil, 0, ErrNotImplemented
	}
	floor, err := s.readEventRetentionFloor(ctx)
	if err != nil {
		return nil, 0, err
	}
	if floor.FloorSeq > 0 {
		if start != "" && afterSeq < floor.FloorSeq {
			return nil, 0, ErrCursorExpired
		}
		if start == "" {
			afterSeq = floor.FloorSeq
		}
	}
	return reader, afterSeq, nil
}

func (q *eventQueryService) listEventsBySequence(ctx context.Context, start string, f validatedEventFilter) (Page[telemetryhttp.Event], string, error) {
	s := q.svc
	reader, afterSeq, err := s.resolveSequenceStart(ctx, start)
	if err != nil {
		return Page[telemetryhttp.Event]{}, "", err
	}

	batchSize := max(f.limit+1, 32)
	maxBatches := max(s.cfg.MaxFilteredEventScanBatches, 1)
	items := make([]telemetryhttp.Event, 0, f.limit)
	scanSeq := afterSeq
	watermarkSeq := afterSeq
	hasMore := false
	reachedBatchLimit := false

	for batch := range maxBatches {
		entries, err := reader.ScanEventArrivalEntries(ctx, scanSeq, batchSize)
		if err != nil {
			return Page[telemetryhttp.Event]{}, "", translateError(err)
		}
		if len(entries) == 0 {
			break
		}
		items, watermarkSeq, hasMore, err = collectSequenceEventBatch(ctx, reader, f, entries, items, watermarkSeq)
		if err != nil {
			return Page[telemetryhttp.Event]{}, "", err
		}
		if hasMore {
			break
		}
		scanSeq = entries[len(entries)-1].Seq
		watermarkSeq = scanSeq
		if len(entries) < batchSize {
			break
		}
		if batch+1 == maxBatches {
			reachedBatchLimit = true
		}
	}

	seqCursor := formatSequenceCursor(watermarkSeq)
	var next *string
	if hasMore || reachedBatchLimit {
		c := seqCursor
		next = &c
	}
	return Page[telemetryhttp.Event]{
		Items:          items,
		Next:           next,
		SequenceCursor: &seqCursor,
	}, seqCursor, nil
}
