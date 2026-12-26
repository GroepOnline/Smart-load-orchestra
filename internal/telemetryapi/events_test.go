package telemetryapi

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type spyIndexedEventStore struct {
	*memEntities
	mu              sync.Mutex
	backfillReady   bool
	canonicalScans  int
	indexListCalls  int
	batchLoadCalls  int
	pruneCalls      int
	lastPrimaryKind redisstore.EventFilterIndexKind
	typeIdx         map[string][]string
	jobIdx          map[string][]string
}

func newSpyIndexedEventStore(backfillReady bool) *spyIndexedEventStore {
	return &spyIndexedEventStore{
		memEntities:   newMemEntities(),
		backfillReady: backfillReady,
		typeIdx:       map[string][]string{},
		jobIdx:        map[string][]string{},
	}
}

func (s *spyIndexedEventStore) putEvent(t *testing.T, ev domain.Event) {
	t.Helper()
	s.put(t, domain.KindEvent, ev)
	s.mu.Lock()
	defer s.mu.Unlock()
	if ev.Type != "" {
		s.typeIdx[ev.Type] = append(s.typeIdx[ev.Type], ev.ID)
	}
	if jobID, ok := ev.Data["job_id"].(string); ok && jobID != "" {
		s.jobIdx[jobID] = append(s.jobIdx[jobID], ev.ID)
	}
}

func (s *spyIndexedEventStore) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	if kind == domain.KindEvent {
		s.mu.Lock()
		s.canonicalScans++
		s.mu.Unlock()
	}
	return s.memEntities.Scan(ctx, kind, cursor, limit)
}

func (s *spyIndexedEventStore) EventSecondaryIndexBackfillCompleted(_ context.Context) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.backfillReady, nil
}

func (s *spyIndexedEventStore) ListEventFilterIDs(_ context.Context, idx redisstore.EventFilterIndex, cursor string, limit int) ([]string, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.indexListCalls++
	s.lastPrimaryKind = idx.Kind
	var all []string
	switch idx.Kind {
	case redisstore.EventFilterType:
		all = append(all, s.typeIdx[idx.EventType]...)
	case redisstore.EventFilterJob:
		all = append(all, s.jobIdx[idx.JobID]...)
	default:
		return nil, "", redisstore.ErrBadInput
	}
	var filtered []string
	for _, id := range all {
		if cursor == "" || id > cursor {
			filtered = append(filtered, id)
		}
	}
	if len(filtered) > limit {
		page := filtered[:limit]
		return page, page[len(page)-1], nil
	}
	return filtered, "", nil
}

func (s *spyIndexedEventStore) LoadEventsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	s.mu.Lock()
	s.batchLoadCalls++
	s.mu.Unlock()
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

func (s *spyIndexedEventStore) PruneEventFilterIDs(_ context.Context, _ redisstore.EventFilterIndex, _ ...string) error {
	s.mu.Lock()
	s.pruneCalls++
	s.mu.Unlock()
	return nil
}

func newTestEventService(t *testing.T, entities domain.EntityStore, pageLimit, maxPageLimit int) *Service {
	t.Helper()
	svc, err := NewService(Config{
		PageLimit:                   pageLimit,
		MaxPageLimit:                maxPageLimit,
		MaxFilteredEventScanBatches: 16,
		TicketTTL:                   time.Minute,
		TicketTenant:                "telemetry",
		StreamPollInterval:          10 * time.Millisecond,
		MutationIdempotencyTTL:      time.Minute,
		MaxBodyBytes:                1 << 20,
	}, Dependencies{
		Entities:    entities,
		Logs:        memLogs{},
		Ledger:      memLedger{},
		Tickets:     &memTickets{},
		Idempotency: &memIdem{},
		Clock:       fixedClock{},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	return svc
}

func TestListEventsFilteredRegressionNoFullCanonicalScanAfterBackfill(t *testing.T) {
	store := newSpyIndexedEventStore(true)
	for i := 1; i <= 5; i++ {
		store.putEvent(t, domain.Event{
			Envelope: envelope(fmt.Sprintf("evt_%02d", i)),
			Type:     "attempt.heartbeat",
			Shard:    1,
			Data:     map[string]any{"job_id": "job_other"},
		})
	}
	store.putEvent(t, domain.Event{
		Envelope: envelope("evt_06"),
		Type:     "attempt.completed",
		Shard:    1,
		Data:     map[string]any{"job_id": "job_target"},
	})
	store.putEvent(t, domain.Event{
		Envelope: envelope("evt_07"),
		Type:     "attempt.started",
		Shard:    1,
		Data:     map[string]any{"job_id": "job_target"},
	})
	store.putEvent(t, domain.Event{
		Envelope: envelope("evt_08"),
		Type:     "attempt.completed",
		Shard:    1,
		Data:     map[string]any{"job_id": "job_other"},
	})

	svc := newTestEventService(t, store, 20, 200)
	ctx := context.Background()

	evType := "attempt.completed"
	jobID := "job_target"
	limit := 50

	// 1) Filter by type only -> uses EventFilterType, zero canonical KindEvent scans.
	pType, err := svc.ListEvents(ctx, nil, EventFilter{Type: &evType, Limit: &limit})
	if err != nil {
		t.Fatalf("ListEvents type: %v", err)
	}
	if len(pType.Items) != 2 || pType.Items[0].Id != "evt_06" || pType.Items[1].Id != "evt_08" {
		t.Fatalf("type items=%+v, want evt_06 and evt_08", pType.Items)
	}
	if store.canonicalScans != 0 {
		t.Fatalf("REGRESSION: filtered ListEvents performed %d canonical KindEvent scans after backfill completion", store.canonicalScans)
	}
	if store.lastPrimaryKind != redisstore.EventFilterType {
		t.Fatalf("lastPrimaryKind=%q, want %q", store.lastPrimaryKind, redisstore.EventFilterType)
	}

	// 2) Filter by both type and job_id -> prefers EventFilterJob, applies second predicate, zero canonical scans.
	pBoth, err := svc.ListEvents(ctx, nil, EventFilter{Type: &evType, JobID: &jobID, Limit: &limit})
	if err != nil {
		t.Fatalf("ListEvents type+job_id: %v", err)
	}
	if len(pBoth.Items) != 1 || pBoth.Items[0].Id != "evt_06" {
		t.Fatalf("type+job items=%+v, want [evt_06]", pBoth.Items)
	}
	if store.canonicalScans != 0 {
		t.Fatalf("REGRESSION: filtered ListEvents performed %d canonical KindEvent scans after backfill completion", store.canonicalScans)
	}
	if store.lastPrimaryKind != redisstore.EventFilterJob {
		t.Fatalf("lastPrimaryKind=%q, want %q", store.lastPrimaryKind, redisstore.EventFilterJob)
	}
}

func TestListEventsFilteredFallsBackToCanonicalScanBeforeBackfillCompletes(t *testing.T) {
	store := newSpyIndexedEventStore(false)
	store.putEvent(t, domain.Event{Envelope: envelope("evt_01"), Type: "attempt.started", Shard: 1, Data: map[string]any{"job_id": "job_1"}})
	store.putEvent(t, domain.Event{Envelope: envelope("evt_02"), Type: "attempt.completed", Shard: 1, Data: map[string]any{"job_id": "job_1"}})
	store.putEvent(t, domain.Event{Envelope: envelope("evt_03"), Type: "attempt.completed", Shard: 1, Data: map[string]any{"job_id": "job_2"}})

	svc := newTestEventService(t, store, 20, 200)
	evType := "attempt.completed"
	limit := 1

	p1, err := svc.ListEvents(context.Background(), nil, EventFilter{Type: &evType, Limit: &limit})
	if err != nil {
		t.Fatalf("fallback page 1: %v", err)
	}
	if len(p1.Items) != 1 || p1.Items[0].Id != "evt_02" || p1.Next == nil || *p1.Next != "evt_02" {
		t.Fatalf("fallback p1=(%+v, %v), want evt_02 with next=evt_02", p1.Items, p1.Next)
	}
	if store.canonicalScans == 0 || store.indexListCalls != 0 {
		t.Fatalf("expected canonical fallback scan (canonicalScans=%d, indexListCalls=%d)", store.canonicalScans, store.indexListCalls)
	}

	p2, err := svc.ListEvents(context.Background(), p1.Next, EventFilter{Type: &evType, Limit: &limit})
	if err != nil {
		t.Fatalf("fallback page 2: %v", err)
	}
	if len(p2.Items) != 1 || p2.Items[0].Id != "evt_03" || p2.Next != nil {
		t.Fatalf("fallback p2=(%+v, %v), want evt_03 with next=nil", p2.Items, p2.Next)
	}
}

func TestListEventsAndStreamEventsHTTPValidationAndSSEFiltering(t *testing.T) {
	store := newSpyIndexedEventStore(true)
	store.putEvent(t, domain.Event{Envelope: envelope("evt_01"), Type: "attempt.started", Shard: 1, Data: map[string]any{"job_id": "job_1"}})
	store.putEvent(t, domain.Event{Envelope: envelope("evt_02"), Type: "attempt.completed", Shard: 1, Data: map[string]any{"job_id": "job_1"}})
	store.putEvent(t, domain.Event{Envelope: envelope("evt_03"), Type: "attempt.completed", Shard: 1, Data: map[string]any{"job_id": "job_2"}})

	svc := newTestEventService(t, store, 2, 200)
	h := authedHandler(t, svc)

	// Invalid parameters return HTTP 400 on both ListEvents and StreamEvents.
	for _, path := range []string{
		"/v1/telemetry/events?limit=0",
		"/v1/telemetry/events?limit=-5",
		"/v1/telemetry/events?limit=201",
		"/v1/telemetry/events?type=%20",
		"/v1/telemetry/events?job_id=%20",
		"/v1/telemetry/events/stream?limit=0",
		"/v1/telemetry/events/stream?limit=201",
		"/v1/telemetry/events/stream?type=%20",
		"/v1/telemetry/events/stream?job_id=%20",
	} {
		rec := get(t, h, path)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("GET %s status=%d, want 400 (body=%s)", path, rec.Code, rec.Body.String())
		}
	}

	// Filtered ListEvents returns only matching events and honors limit.
	rec := get(t, h, "/v1/telemetry/events?type=attempt.completed&job_id=job_1&limit=10")
	if rec.Code != http.StatusOK {
		t.Fatalf("filtered ListEvents status=%d body=%s", rec.Code, rec.Body.String())
	}
	var resp telemetryhttp.ListEvents200JSONResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(resp.Items) != 1 || resp.Items[0].Id != "evt_02" {
		t.Fatalf("filtered HTTP items=%+v, want [evt_02]", resp.Items)
	}

	// Filtered StreamEvents emits only matching SSE frames.
	srv := httptest.NewServer(h)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/telemetry/events/stream?type=attempt.completed&job_id=job_1&limit=10", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer ok")
	res, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("StreamEvents request: %v", err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("StreamEvents status=%d, want 200", res.StatusCode)
	}

	scanner := bufio.NewScanner(res.Body)
	var seenIDs []string
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "id: ") {
			seenIDs = append(seenIDs, strings.TrimPrefix(line, "id: "))
			cancel()
			break
		}
	}
	if len(seenIDs) != 1 || seenIDs[0] != "evt_02" {
		t.Fatalf("SSE emitted IDs=%v, want [evt_02]", seenIDs)
	}
}

func TestListEventsFilteredTrimsWhitespaceOnTypeAndJobID(t *testing.T) {
	store := newSpyIndexedEventStore(true)
	store.putEvent(t, domain.Event{
		Envelope: envelope("evt_01"),
		Type:     "attempt.completed",
		Shard:    1,
		Data:     map[string]any{"job_id": "job_trim"},
	})
	store.putEvent(t, domain.Event{
		Envelope: envelope("evt_02"),
		Type:     "attempt.started",
		Shard:    1,
		Data:     map[string]any{"job_id": "job_trim"},
	})

	svc := newTestEventService(t, store, 20, 200)
	paddedType := "  attempt.completed \t"
	paddedJobID := "\n job_trim  "

	norm, err := svc.validateEventFilter(EventFilter{Type: &paddedType, JobID: &paddedJobID})
	if err != nil {
		t.Fatalf("validateEventFilter: %v", err)
	}
	if norm.eventType != "attempt.completed" || norm.jobID != "job_trim" {
		t.Fatalf("normalized=(%q, %q), want (%q, %q)", norm.eventType, norm.jobID, "attempt.completed", "job_trim")
	}

	page, err := svc.ListEvents(context.Background(), nil, EventFilter{Type: &paddedType, JobID: &paddedJobID})
	if err != nil {
		t.Fatalf("ListEvents padded: %v", err)
	}
	if len(page.Items) != 1 || page.Items[0].Id != "evt_01" {
		t.Fatalf("padded items=%+v, want [evt_01]", page.Items)
	}
}

func TestListEventsIndexedHonorsMaxFilteredEventScanBatches(t *testing.T) {
	store := newSpyIndexedEventStore(true)
	for i := 1; i <= 70; i++ {
		evType := "attempt.started"
		if i > 65 {
			evType = "attempt.completed"
		}
		store.putEvent(t, domain.Event{
			Envelope: envelope(fmt.Sprintf("evt_%04d", i)),
			Type:     evType,
			Shard:    1,
			Data:     map[string]any{"job_id": "job_busy"},
		})
	}

	svc, err := NewService(Config{
		PageLimit:                   20,
		MaxPageLimit:                100,
		MaxFilteredEventScanBatches: 2,
		TicketTTL:                   time.Minute,
		TicketTenant:                "telemetry",
		StreamPollInterval:          10 * time.Millisecond,
		MutationIdempotencyTTL:      time.Minute,
		MaxBodyBytes:                1 << 20,
	}, Dependencies{
		Entities:    store,
		Logs:        memLogs{},
		Ledger:      memLedger{},
		Tickets:     &memTickets{},
		Idempotency: &memIdem{},
		Clock:       fixedClock{},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	evType := "attempt.completed"
	jobID := "job_busy"
	limit := 10
	filter := EventFilter{Type: &evType, JobID: &jobID, Limit: &limit}

	page1, err := svc.ListEvents(context.Background(), nil, filter)
	if err != nil {
		t.Fatalf("ListEvents page1: %v", err)
	}
	if store.indexListCalls != 2 {
		t.Fatalf("indexListCalls=%d, want 2 (bounded by MaxFilteredEventScanBatches)", store.indexListCalls)
	}
	if len(page1.Items) != 0 {
		t.Fatalf("page1 items=%d, want 0", len(page1.Items))
	}
	if page1.Next == nil || *page1.Next != "evt_0064" {
		t.Fatalf("page1 next=%v, want evt_0064", page1.Next)
	}

	page2, err := svc.ListEvents(context.Background(), page1.Next, filter)
	if err != nil {
		t.Fatalf("ListEvents page2: %v", err)
	}
	if len(page2.Items) != 5 {
		t.Fatalf("page2 items=%d, want 5", len(page2.Items))
	}
	if page2.Next != nil {
		t.Fatalf("page2 next=%v, want nil", *page2.Next)
	}
}

func TestScanFilteredRawEventsUsesSecondaryIndexAfterBackfill(t *testing.T) {
	store := newSpyIndexedEventStore(true)
	store.putEvent(t, domain.Event{Envelope: envelope("evt_01"), Type: "attempt.started", Shard: 1, Data: map[string]any{"job_id": "job_1"}})
	store.putEvent(t, domain.Event{Envelope: envelope("evt_02"), Type: "attempt.completed", Shard: 1, Data: map[string]any{"job_id": "job_1"}})
	store.putEvent(t, domain.Event{Envelope: envelope("evt_03"), Type: "attempt.completed", Shard: 1, Data: map[string]any{"job_id": "job_2"}})
	store.putEvent(t, domain.Event{Envelope: envelope("evt_04"), Type: "attempt.completed", Shard: 1, Data: map[string]any{"job_id": "job_1"}})

	svc := newTestEventService(t, store, 2, 200)
	f, err := svc.validateEventFilter(EventFilter{Type: strPtr("attempt.completed"), JobID: strPtr("job_1")})
	if err != nil {
		t.Fatal(err)
	}

	page1, err := svc.scanFilteredRawEvents(context.Background(), "", f)
	if err != nil {
		t.Fatal(err)
	}
	if len(page1.Items) == 0 {
		t.Fatal("first catch-up page is empty, want at least one matching event")
	}
	if store.canonicalScans != 0 {
		t.Fatalf("canonicalScans=%d after filtered catch-up, want 0 (secondary index must be used)", store.canonicalScans)
	}

	// Paginate fully and collect all matching IDs.
	var all []string
	cursor := ""
	for {
		page, err := svc.scanFilteredRawEvents(context.Background(), cursor, f)
		if err != nil {
			t.Fatal(err)
		}
		for _, ev := range page.Items {
			all = append(all, ev.ID)
		}
		if page.Next == "" {
			break
		}
		cursor = page.Next
	}
	if want := []string{"evt_02", "evt_04"}; !slicesEqual(all, want) {
		t.Fatalf("catch-up ids=%v, want %v", all, want)
	}
	if store.canonicalScans != 0 {
		t.Fatalf("canonicalScans=%d after full filtered catch-up, want 0", store.canonicalScans)
	}
}

func TestScanFilteredRawEventsFallsBackToBoundedScanWhenBackfillIncomplete(t *testing.T) {
	store := newSpyIndexedEventStore(false)
	store.putEvent(t, domain.Event{Envelope: envelope("evt_01"), Type: "attempt.started", Shard: 1, Data: map[string]any{"job_id": "job_1"}})
	store.putEvent(t, domain.Event{Envelope: envelope("evt_02"), Type: "attempt.completed", Shard: 1, Data: map[string]any{"job_id": "job_1"}})

	svc := newTestEventService(t, store, 1, 200)
	f, err := svc.validateEventFilter(EventFilter{Type: strPtr("attempt.completed"), JobID: strPtr("job_1")})
	if err != nil {
		t.Fatal(err)
	}
	var all []string
	cursor := ""
	for {
		page, err := svc.scanFilteredRawEvents(context.Background(), cursor, f)
		if err != nil {
			t.Fatal(err)
		}
		for _, ev := range page.Items {
			all = append(all, ev.ID)
		}
		if page.Next == "" {
			break
		}
		cursor = page.Next
	}
	if want := []string{"evt_02"}; !slicesEqual(all, want) {
		t.Fatalf("fallback catch-up ids=%v, want %v", all, want)
	}
	if store.canonicalScans == 0 {
		t.Fatal("fallback path must scan the canonical index before the secondary index backfill completes")
	}
}

func eventIDs(items []rawEvent) []string {
	ids := make([]string, 0, len(items))
	for _, ev := range items {
		ids = append(ids, ev.ID)
	}
	return ids
}

func slicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
