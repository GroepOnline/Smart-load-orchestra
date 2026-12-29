package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type retentionEventStore struct {
	*memEntities
	watermark   redisstore.EventRetentionWatermark
	scanCursors []string
}

func (s *retentionEventStore) EventRetentionWatermark(_ context.Context) (redisstore.EventRetentionWatermark, error) {
	return s.watermark, nil
}

func (s *retentionEventStore) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	if kind == domain.KindEvent {
		s.scanCursors = append(s.scanCursors, cursor)
	}
	return s.memEntities.Scan(ctx, kind, cursor, limit)
}

func TestEventHubDrainTailRespectsRetentionWatermark(t *testing.T) {
	ctx := context.Background()
	base := newMemEntities()
	for _, id := range []string{"evt_04", "evt_05"} {
		raw, _ := json.Marshal(map[string]any{
			"id":   id,
			"type": "job.finished",
			"ts":   "2026-12-29T12:00:00Z",
		})
		_ = base.Create(ctx, domain.KindEvent, raw)
	}
	store := &retentionEventStore{
		memEntities: base,
		watermark: redisstore.EventRetentionWatermark{
			FloorSeq: 3,
			FloorID:  "evt_03",
			PrunedMs: 1700000000000,
		},
	}
	svc := newTestEventService(t, store, 20, 100)
	hub := newEventHub(svc, 16, 16)
	defer func() { _ = hub.Close() }()

	res, err := hub.drainTail(ctx, "")
	if err != nil {
		t.Fatalf("drainTail: %v", err)
	}
	if len(store.scanCursors) == 0 || store.scanCursors[0] != "evt_03" {
		t.Fatalf("expected drainTail to start scanning at watermark floor evt_03, got %v", store.scanCursors)
	}
	if res.coversPrefix {
		t.Fatalf("expected coversPrefix=false when watermark floor is active")
	}
	if res.evictedMax != "evt_03" {
		t.Fatalf("evictedMax = %q, want evt_03", res.evictedMax)
	}
	if len(res.recent) != 2 || res.recent[0].ID != "evt_04" || res.recent[1].ID != "evt_05" {
		t.Fatalf("unexpected recent events: %+v", res.recent)
	}
}

func TestListEventsSurfacesExpiredCursorForLexAndSeq(t *testing.T) {
	ctx := context.Background()
	base := newMemEntities()
	raw, _ := json.Marshal(map[string]any{
		"id":   "evt_04",
		"type": "job.finished",
		"ts":   "2026-12-29T12:00:00Z",
	})
	_ = base.Create(ctx, domain.KindEvent, raw)

	store := &retentionEventStore{
		memEntities: base,
		watermark: redisstore.EventRetentionWatermark{
			FloorSeq: 10,
			FloorID:  "evt_03",
			PrunedMs: 1700000000000,
		},
	}
	svc := newTestEventService(t, store, 20, 100)

	// Stale lex cursor -> ErrCursorExpired -> HTTP 410 Gone.
	staleLex := "evt_02"
	_, err := svc.ListEvents(ctx, &staleLex, EventFilter{})
	if !errors.Is(err, ErrCursorExpired) {
		t.Fatalf("stale lex cursor err = %v, want ErrCursorExpired", err)
	}
	rec := httptest.NewRecorder()
	writeProblem(rec, err)
	if rec.Code != http.StatusGone {
		t.Fatalf("writeProblem status = %d, want 410 Gone", rec.Code)
	}

	// Stale seq cursor -> ErrCursorExpired.
	staleSeq := "seq:5"
	seqOrder := "seq"
	_, err = svc.ListEvents(ctx, &staleSeq, EventFilter{Order: &seqOrder})
	if !errors.Is(err, ErrCursorExpired) {
		t.Fatalf("stale seq cursor err = %v, want ErrCursorExpired", err)
	}

	// Cursor at or above floor succeeds cleanly.
	validLex := "evt_03"
	page, err := svc.ListEvents(ctx, &validLex, EventFilter{})
	if err != nil {
		t.Fatalf("valid lex cursor failed: %v", err)
	}
	if len(page.Items) != 1 || page.Items[0].Id != "evt_04" {
		t.Fatalf("unexpected items for valid cursor: %+v", page.Items)
	}

	// Empty cursor starts cleanly from bounded hot window.
	hotPage, err := svc.ListEvents(ctx, nil, EventFilter{})
	if err != nil {
		t.Fatalf("empty cursor failed: %v", err)
	}
	if len(hotPage.Items) != 1 || hotPage.Items[0].Id != "evt_04" {
		t.Fatalf("unexpected items for empty cursor: %+v", hotPage.Items)
	}
}
