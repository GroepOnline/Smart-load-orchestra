package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type retentionSpyEventStore struct {
	*memEntities
	floor       redisstore.EventRetentionFloor
	scanCursors []string
	seqAfters   []int64
	arrivals    []redisstore.EventArrivalEntry
}

func (s *retentionSpyEventStore) EventRetentionFloor(_ context.Context) (redisstore.EventRetentionFloor, error) {
	return s.floor, nil
}

func (s *retentionSpyEventStore) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	if kind == domain.KindEvent {
		s.scanCursors = append(s.scanCursors, cursor)
	}
	return s.memEntities.Scan(ctx, kind, cursor, limit)
}

func (s *retentionSpyEventStore) EventArrivalIndexBackfillCompleted(_ context.Context) (bool, error) {
	return true, nil
}

func (s *retentionSpyEventStore) ScanEventArrivalEntries(_ context.Context, afterSeq int64, limit int) ([]redisstore.EventArrivalEntry, error) {
	s.seqAfters = append(s.seqAfters, afterSeq)
	out := make([]redisstore.EventArrivalEntry, 0, limit)
	for _, e := range s.arrivals {
		if e.Seq > afterSeq {
			out = append(out, e)
			if len(out) == limit {
				break
			}
		}
	}
	return out, nil
}

func (s *retentionSpyEventStore) LoadEventsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	out := make([]redisstore.LoadedEntity, len(ids))
	for i, id := range ids {
		raw, rev, err := s.Load(ctx, domain.KindEvent, id)
		if err != nil {
			out[i] = redisstore.LoadedEntity{ID: id, Found: false}
			continue
		}
		out[i] = redisstore.LoadedEntity{ID: id, Payload: raw, Revision: rev, Found: true}
	}
	return out, nil
}

func TestListEventsRespectsRetentionFloorLexAndSeq(t *testing.T) {
	ctx := context.Background()
	store := &retentionSpyEventStore{
		memEntities: newMemEntities(),
		floor: redisstore.EventRetentionFloor{
			FloorSeq:  2,
			FloorID:   "evt_00000000000000000000000002",
			UpdatedMs: time.Now().UTC().UnixMilli(),
		},
		arrivals: []redisstore.EventArrivalEntry{
			{ID: "evt_00000000000000000000000003", Seq: 3},
			{ID: "evt_00000000000000000000000004", Seq: 4},
		},
	}
	store.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_00000000000000000000000003"), Type: "job.created"})
	store.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_00000000000000000000000004"), Type: "job.created"})

	svc := newTestEventService(t, store, 10, 50)

	// Stale lex cursor strictly below floor -> ErrCursorExpired.
	staleLex := "evt_00000000000000000000000001"
	if _, err := svc.ListEvents(ctx, &staleLex, EventFilter{}); !errors.Is(err, ErrCursorExpired) {
		t.Fatalf("stale lex cursor err = %v, want ErrCursorExpired", err)
	}

	// Cursor equal to floor succeeds and returns retained events.
	atFloorLex := store.floor.FloorID
	page, err := svc.ListEvents(ctx, &atFloorLex, EventFilter{})
	if err != nil {
		t.Fatalf("at-floor lex cursor err = %v", err)
	}
	if len(page.Items) != 2 || page.Items[0].Id != "evt_00000000000000000000000003" {
		t.Fatalf("at-floor lex items = %+v, want 2 retained events", page.Items)
	}

	// Empty lex cursor scans from "" and returns all retained events, including
	// any retained event whose ID sorts below FloorID.
	store.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_00000000000000000000000000"), Type: "job.created"})
	store.scanCursors = nil
	page, err = svc.ListEvents(ctx, nil, EventFilter{})
	if err != nil {
		t.Fatalf("empty lex cursor err = %v", err)
	}
	if len(store.scanCursors) != 1 || store.scanCursors[0] != "" {
		t.Fatalf("empty lex scan cursors = %v, want [\"\"]", store.scanCursors)
	}
	if len(page.Items) != 3 || page.Items[0].Id != "evt_00000000000000000000000000" {
		t.Fatalf("empty lex items = %+v, want 3 retained events starting with evt_...00", page.Items)
	}

	// Stale sequence cursor strictly below FloorSeq -> ErrCursorExpired.
	seqOrder := eventOrderSeq
	staleSeq := "seq:1"
	if _, err := svc.ListEvents(ctx, &staleSeq, EventFilter{Order: &seqOrder}); !errors.Is(err, ErrCursorExpired) {
		t.Fatalf("stale seq cursor err = %v, want ErrCursorExpired", err)
	}

	// Empty sequence cursor starts directly at FloorSeq.
	store.seqAfters = nil
	page, err = svc.ListEvents(ctx, nil, EventFilter{Order: &seqOrder})
	if err != nil {
		t.Fatalf("empty seq cursor err = %v", err)
	}
	if len(store.seqAfters) != 1 || store.seqAfters[0] != store.floor.FloorSeq {
		t.Fatalf("empty seq afters = %v, want [%d]", store.seqAfters, store.floor.FloorSeq)
	}
	if len(page.Items) != 2 {
		t.Fatalf("empty seq items = %d, want 2", len(page.Items))
	}

	// HTTP problem mapping returns 410 Gone with ERR_CURSOR_EXPIRED.
	rec := httptest.NewRecorder()
	writeProblem(rec, ErrCursorExpired)
	if rec.Code != http.StatusGone {
		t.Fatalf("writeProblem(ErrCursorExpired) status = %d, want %d", rec.Code, http.StatusGone)
	}
	var prob map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &prob); err != nil {
		t.Fatalf("decode problem: %v", err)
	}
	if prob["code"] != "ERR_CURSOR_EXPIRED" {
		t.Fatalf("problem code = %v, want ERR_CURSOR_EXPIRED", prob["code"])
	}
}

func TestEventHubDrainTailRespectsRetentionFloor(t *testing.T) {
	ctx := context.Background()
	store := &retentionSpyEventStore{
		memEntities: newMemEntities(),
		floor: redisstore.EventRetentionFloor{
			FloorSeq: 5,
			FloorID:  "evt_00000000000000000000000005",
		},
	}
	store.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_00000000000000000000000006"), Type: "job.created"})
	store.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_00000000000000000000000007"), Type: "job.created"})

	svc := newTestEventService(t, store, 10, 50)
	hub := newEventHub(svc, 16, 16)
	defer func() { _ = hub.Close() }()

	res, err := hub.drainTail(ctx, "")
	if err != nil {
		t.Fatalf("drainTail: %v", err)
	}
	if len(store.scanCursors) != 1 || store.scanCursors[0] != "" {
		t.Fatalf("drainTail(\"\") scan cursors = %v, want [\"\"]", store.scanCursors)
	}
	if res.coversPrefix {
		t.Fatal("drainTail coversPrefix should be false when retention floor is set")
	}
	if res.floor != store.floor.FloorID {
		t.Fatalf("drainTail floor = %q, want %q", res.floor, store.floor.FloorID)
	}
	if res.evictedMax != store.floor.FloorID {
		t.Fatalf("drainTail evictedMax = %q, want %q", res.evictedMax, store.floor.FloorID)
	}
	if len(res.recent) != 2 || res.recent[0].ID != "evt_00000000000000000000000006" {
		t.Fatalf("drainTail recent = %+v, want 2 events after floor", res.recent)
	}

	// Explicit stale cursor strictly below FloorID fast-forwards to FloorID.
	store.scanCursors = nil
	res2, err := hub.drainTail(ctx, "evt_00000000000000000000000001")
	if err != nil {
		t.Fatalf("drainTail(stale): %v", err)
	}
	if len(store.scanCursors) != 1 || store.scanCursors[0] != store.floor.FloorID {
		t.Fatalf("drainTail(stale) scan cursors = %v, want [%q]", store.scanCursors, store.floor.FloorID)
	}
	if len(res2.recent) != 2 || res2.recent[0].ID != "evt_00000000000000000000000006" {
		t.Fatalf("drainTail(stale) recent = %+v, want 2 events after floor", res2.recent)
	}
}
