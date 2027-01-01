package telemetryapi

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func parseStreamID(id string) (uint64, uint64, bool) {
	msStr, seqStr, ok := strings.Cut(id, "-")
	if !ok || msStr == "" || seqStr == "" {
		return 0, 0, false
	}
	ms, err := strconv.ParseUint(msStr, 10, 64)
	if err != nil {
		return 0, 0, false
	}
	seq, err := strconv.ParseUint(seqStr, 10, 64)
	if err != nil {
		return 0, 0, false
	}
	return ms, seq, true
}

// compareEventIDs orders Valkey stream IDs (<ms>-<seq>) numerically by (ms, seq)
// so sequence digit boundaries (e.g. -9 -> -10) sort monotonically, and falls
// back to lexicographic ordering for ULID-prefixed entity IDs (evt_<ULID>).
func compareEventIDs(a, b string) int {
	if a == b {
		return 0
	}
	if aMS, aSeq, aOK := parseStreamID(a); aOK {
		if bMS, bSeq, bOK := parseStreamID(b); bOK {
			if c := cmp.Compare(aMS, bMS); c != 0 {
				return c
			}
			return cmp.Compare(aSeq, bSeq)
		}
	}
	return cmp.Compare(a, b)
}

type rawEvent struct {
	ID         string
	Type       string
	Provenance string
	JobID      string
	Raw        []byte
}

type rawEventPage struct {
	Items []rawEvent
	Next  string
}

func parseRawEventMeta(raw json.RawMessage) (rawEvent, error) {
	var meta struct {
		ID         string `json:"id"`
		Type       string `json:"type"`
		Provenance string `json:"provenance"`
		Data       struct {
			JobID any `json:"job_id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &meta); err != nil {
		return rawEvent{}, fmt.Errorf("telemetryapi: decode event metadata: %w", err)
	}
	jobID, _ := meta.Data.JobID.(string)
	return rawEvent{ID: meta.ID, Type: meta.Type, Provenance: meta.Provenance, JobID: jobID, Raw: raw}, nil
}

func (q *eventQueryService) scanRawEvents(ctx context.Context, cursor string) (rawEventPage, error) {
	s := q.svc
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
func (q *eventQueryService) scanFilteredRawEvents(ctx context.Context, cursor string, f validatedEventFilter) (rawEventPage, error) {
	s := q.svc
	if f.eventType != "" || f.jobID != "" {
		if reader, ok := s.deps.Entities.(eventIndexReader); ok {
			ready, err := reader.EventSecondaryIndexBackfillCompleted(ctx)
			if err != nil {
				return rawEventPage{}, translateError(err)
			}
			if ready {
				return s.scanFilteredRawEventsIndexed(ctx, reader, cursor, f)
			}
		}
	}
	return s.scanFilteredRawEventsScan(ctx, cursor, f)
}

func matchesPrimaryRawEventIndex(ev rawEvent, primary redisstore.EventFilterIndex) bool {
	switch primary.Kind {
	case redisstore.EventFilterJob:
		return ev.JobID == primary.JobID
	case redisstore.EventFilterType:
		return ev.Type == primary.EventType
	default:
		return true
	}
}

func matchesValidatedEventFilter(ev rawEvent, f validatedEventFilter) bool {
	if f.eventType != "" && ev.Type != f.eventType {
		return false
	}
	if f.jobID != "" && ev.JobID != f.jobID {
		return false
	}
	return f.provenance == "" || ev.Provenance == f.provenance
}

func (q *eventQueryService) scanFilteredRawEventsIndexed(ctx context.Context, reader eventIndexReader, cursor string, f validatedEventFilter) (rawEventPage, error) {
	s := q.svc
	limit := max(s.cfg.PageLimit, 1)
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
		if !matchesPrimaryRawEventIndex(ev, primary) {
			stale = append(stale, ent.ID)
			continue
		}
		if matchesValidatedEventFilter(ev, f) {
			items = append(items, ev)
		}
	}
	if len(stale) > 0 {
		_ = reader.PruneEventFilterIDs(ctx, primary, stale...)
	}
	return rawEventPage{Items: items, Next: next}, nil
}

func (q *eventQueryService) scanFilteredRawEventsScan(ctx context.Context, cursor string, f validatedEventFilter) (rawEventPage, error) {
	s := q.svc
	limit := max(s.cfg.PageLimit, 1)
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
			if !matchesValidatedEventFilter(ev, f) {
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
	eventType  string
	jobID      string
	provenance string
	hasLimit   bool
	remaining  int
}

func newSSEStreamFilter(params telemetryhttp.StreamEventsParams) sseStreamFilter {
	f := sseStreamFilter{}
	if params.Type != nil {
		f.eventType = strings.TrimSpace(*params.Type)
	}
	if params.JobId != nil {
		f.jobID = strings.TrimSpace(*params.JobId)
	}
	if params.Provenance != nil {
		f.provenance = strings.TrimSpace(string(*params.Provenance))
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
	if f.jobID != "" && ev.JobID != f.jobID {
		return false
	}
	return f.provenance == "" || ev.Provenance == f.provenance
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
