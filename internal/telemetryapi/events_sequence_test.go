package telemetryapi

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type spySequenceEventStore struct {
	*spyIndexedEventStore
	seqMu           sync.Mutex
	arrivalReady    bool
	nextSeq         int64
	arrivalEntries  []redisstore.EventArrivalEntry
	arrivalScanCall int
}

func newSpySequenceEventStore(arrivalReady bool) *spySequenceEventStore {
	return &spySequenceEventStore{
		spyIndexedEventStore: newSpyIndexedEventStore(true),
		arrivalReady:         arrivalReady,
	}
}

func (s *spySequenceEventStore) putEvent(t *testing.T, ev domain.Event) int64 {
	t.Helper()
	s.spyIndexedEventStore.putEvent(t, ev)
	s.seqMu.Lock()
	defer s.seqMu.Unlock()
	s.nextSeq++
	seq := s.nextSeq
	s.arrivalEntries = append(s.arrivalEntries, redisstore.EventArrivalEntry{ID: ev.ID, Seq: seq})
	return seq
}

func (s *spySequenceEventStore) EventArrivalIndexBackfillCompleted(_ context.Context) (bool, error) {
	s.seqMu.Lock()
	defer s.seqMu.Unlock()
	return s.arrivalReady, nil
}

func (s *spySequenceEventStore) ScanEventArrivalEntries(_ context.Context, afterSeq int64, limit int) ([]redisstore.EventArrivalEntry, error) {
	s.seqMu.Lock()
	defer s.seqMu.Unlock()
	s.arrivalScanCall++
	if afterSeq < 0 || limit < 1 {
		return nil, redisstore.ErrBadInput
	}
	out := make([]redisstore.EventArrivalEntry, 0, limit)
	for _, entry := range s.arrivalEntries {
		if entry.Seq > afterSeq {
			out = append(out, entry)
			if len(out) == limit {
				break
			}
		}
	}
	return out, nil
}

func TestListEventsSequenceOrderWithFilteringAndOutOfLexIDs(t *testing.T) {
	store := newSpySequenceEventStore(true)
	// Insert out-of-lex-order IDs with interleaved non-matching events.
	store.putEvent(t, domain.Event{Envelope: envelope("evt_09"), Type: "attempt.completed", Shard: 1, Data: map[string]any{"job_id": "job_1"}}) // seq 1
	store.putEvent(t, domain.Event{Envelope: envelope("evt_08"), Type: "attempt.heartbeat", Shard: 1, Data: map[string]any{"job_id": "job_1"}}) // seq 2
	store.putEvent(t, domain.Event{Envelope: envelope("evt_01"), Type: "attempt.completed", Shard: 1, Data: map[string]any{"job_id": "job_1"}}) // seq 3
	store.putEvent(t, domain.Event{Envelope: envelope("evt_07"), Type: "attempt.heartbeat", Shard: 1, Data: map[string]any{"job_id": "job_2"}}) // seq 4
	store.putEvent(t, domain.Event{Envelope: envelope("evt_05"), Type: "attempt.completed", Shard: 1, Data: map[string]any{"job_id": "job_2"}}) // seq 5
	store.putEvent(t, domain.Event{Envelope: envelope("evt_06"), Type: "attempt.heartbeat", Shard: 1, Data: map[string]any{"job_id": "job_2"}}) // seq 6

	svc := newTestEventService(t, store, 10, 200)
	h := authedHandler(t, svc)

	// Page 1: limit=2 with type=attempt.completed returns evt_09 (seq 1) and evt_01 (seq 3),
	// advances cursor over seq 4 (heartbeat) up to seq 4 before unreturned seq 5.
	rec1 := get(t, h, "/v1/telemetry/events?order=seq&type=attempt.completed&limit=2")
	if rec1.Code != http.StatusOK {
		t.Fatalf("page 1 status=%d body=%s", rec1.Code, rec1.Body.String())
	}
	var p1 telemetryhttp.ListEvents200JSONResponse
	if err := json.Unmarshal(rec1.Body.Bytes(), &p1); err != nil {
		t.Fatal(err)
	}
	if len(p1.Items) != 2 || p1.Items[0].Id != "evt_09" || p1.Items[1].Id != "evt_01" {
		t.Fatalf("page 1 items=%+v, want [evt_09 evt_01]", p1.Items)
	}
	if p1.NextCursor == nil || *p1.NextCursor != "seq:4" || p1.SequenceCursor == nil || *p1.SequenceCursor != "seq:4" {
		t.Fatalf("page 1 cursors=(next=%v, seq=%v), want seq:4", p1.NextCursor, p1.SequenceCursor)
	}

	// Page 2: resumes from seq:4, returns evt_05 (seq 5), advances sequence_cursor over trailing heartbeat seq 6, next_cursor=nil.
	rec2 := get(t, h, "/v1/telemetry/events?order=seq&type=attempt.completed&limit=2&cursor=seq:4")
	if rec2.Code != http.StatusOK {
		t.Fatalf("page 2 status=%d body=%s", rec2.Code, rec2.Body.String())
	}
	var p2 telemetryhttp.ListEvents200JSONResponse
	if err := json.Unmarshal(rec2.Body.Bytes(), &p2); err != nil {
		t.Fatal(err)
	}
	if len(p2.Items) != 1 || p2.Items[0].Id != "evt_05" {
		t.Fatalf("page 2 items=%+v, want [evt_05]", p2.Items)
	}
	if p2.NextCursor != nil || p2.SequenceCursor == nil || *p2.SequenceCursor != "seq:6" {
		t.Fatalf("page 2 cursors=(next=%v, seq=%v), want (nil, seq:6)", p2.NextCursor, p2.SequenceCursor)
	}

	// Insert a new event whose ID sorts lexicographically BEFORE every earlier event.
	store.putEvent(t, domain.Event{Envelope: envelope("evt_00"), Type: "attempt.completed", Shard: 1, Data: map[string]any{"job_id": "job_3"}}) // seq 7
	rec3 := get(t, h, "/v1/telemetry/events?order=seq&type=attempt.completed&limit=2&cursor=seq:6")
	if rec3.Code != http.StatusOK {
		t.Fatalf("page 3 status=%d body=%s", rec3.Code, rec3.Body.String())
	}
	var p3 telemetryhttp.ListEvents200JSONResponse
	if err := json.Unmarshal(rec3.Body.Bytes(), &p3); err != nil {
		t.Fatal(err)
	}
	if len(p3.Items) != 1 || p3.Items[0].Id != "evt_00" || p3.NextCursor != nil || p3.SequenceCursor == nil || *p3.SequenceCursor != "seq:7" {
		t.Fatalf("page 3=%+v, want [evt_00] seq:7", p3)
	}

	// Default order (omitted) preserves lexicographical ordering without sequence_cursor.
	recLex := get(t, h, "/v1/telemetry/events?type=attempt.completed&limit=10")
	if recLex.Code != http.StatusOK {
		t.Fatalf("lex status=%d body=%s", recLex.Code, recLex.Body.String())
	}
	var pLex telemetryhttp.ListEvents200JSONResponse
	if err := json.Unmarshal(recLex.Body.Bytes(), &pLex); err != nil {
		t.Fatal(err)
	}
	if pLex.SequenceCursor != nil {
		t.Fatalf("default lex response unexpectedly included sequence_cursor=%q", *pLex.SequenceCursor)
	}
}

func TestListEventsSequenceOrderValidationAndBackfillGuard(t *testing.T) {
	store := newSpySequenceEventStore(true)
	svc := newTestEventService(t, store, 10, 200)
	h := authedHandler(t, svc)

	for _, path := range []string{
		"/v1/telemetry/events?order=bogus",
		"/v1/telemetry/events?order=seq&cursor=evt_01",
		"/v1/telemetry/events?order=seq&cursor=seq:-1",
		"/v1/telemetry/events?order=seq&cursor=seq:01",
		"/v1/telemetry/events?order=seq&cursor=seq:",
		"/v1/telemetry/events?order=seq&cursor=seq:abc",
	} {
		rec := get(t, h, path)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("GET %s status=%d, want 400 (body=%s)", path, rec.Code, rec.Body.String())
		}
	}

	// Unbackfilled arrival index fails closed with 501.
	notReady := newSpySequenceEventStore(false)
	hNotReady := authedHandler(t, newTestEventService(t, notReady, 10, 200))
	rec := get(t, hNotReady, "/v1/telemetry/events?order=seq")
	if rec.Code != http.StatusNotImplemented {
		t.Fatalf("unbackfilled order=seq status=%d, want 501 (body=%s)", rec.Code, rec.Body.String())
	}

	// Store without eventSequenceReader fails closed with 501.
	hNoSeq := authedHandler(t, newTestEventService(t, newSpyIndexedEventStore(true), 10, 200))
	recNoSeq := get(t, hNoSeq, "/v1/telemetry/events?order=seq")
	if recNoSeq.Code != http.StatusNotImplemented {
		t.Fatalf("unsupported store order=seq status=%d, want 501 (body=%s)", recNoSeq.Code, recNoSeq.Body.String())
	}
}
