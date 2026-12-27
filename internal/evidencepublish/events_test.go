package evidencepublish

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestAPIClientListEventsFilteredAndProcessBatchAbove10kClusterEvents(t *testing.T) {
	// Simulate a 12,000-event cluster where 250 events are attempt.completed.
	// ProcessBatch must request type=attempt.completed with bounded limit=100,
	// succeed despite total cluster events > 10,000, and use < 10% of the
	// 600 req/min WAF budget (here only 3 HTTP requests).
	const totalClusterEvents = 12000
	const completionCount = 250

	completions := make([]domain.Event, 0, completionCount)
	baseTime := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	for i := range completionCount {
		id := domain.DeterministicEntityID(domain.KindEvent, "test-12k-completion", strconv.Itoa(i))
		completions = append(completions, domain.Event{
			Envelope: domain.Envelope{
				ID:            id,
				SchemaVersion: domain.SchemaV1,
				Revision:      1,
				CreatedAt:     baseTime.Add(time.Duration(i) * time.Second),
				UpdatedAt:     baseTime.Add(time.Duration(i) * time.Second),
			},
			Type:  CompletionEventType,
			Shard: 1,
			Data:  map[string]any{"job_id": fmt.Sprintf("job_%04d", i)},
		})
	}

	var requests atomic.Int32
	var seenQueries []url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/telemetry/events" {
			http.NotFound(w, r)
			return
		}
		requests.Add(1)
		q := r.URL.Query()
		seenQueries = append(seenQueries, q)
		if q.Get("type") != CompletionEventType || q.Get("order") != EventOrderSeq {
			t.Errorf("expected type=%q order=%q, got type=%q order=%q (total cluster events=%d)", CompletionEventType, EventOrderSeq, q.Get("type"), q.Get("order"), totalClusterEvents)
			http.Error(w, "unfiltered scan", http.StatusTooManyRequests)
			return
		}
		limit := 100
		if rawLimit := q.Get("limit"); rawLimit != "" {
			parsed, err := strconv.Atoi(rawLimit)
			if err != nil || parsed < 1 || parsed > 100 {
				w.Header().Set("Content-Type", "application/problem+json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = fmt.Fprintf(w, `{"detail":"limit must be between 1 and 100"}`)
				return
			}
			limit = parsed
		}
		start := 0
		if cur := q.Get("cursor"); cur != "" {
			seq, err := parseSequenceCursor(cur)
			if err != nil {
				http.Error(w, "bad sequence cursor", http.StatusBadRequest)
				return
			}
			start = int(seq)
		}
		end := min(start+limit, len(completions))
		seqCur := fmt.Sprintf("seq:%d", end)
		page := EventPage{Items: completions[start:end], SequenceCursor: &seqCur}
		if end < len(completions) {
			next := seqCur
			page.NextCursor = &next
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(page)
	}))
	defer srv.Close()

	client, err := NewAPIClient(srv.URL, "token", "test-version", 2*time.Second)
	if err != nil {
		t.Fatalf("NewAPIClient: %v", err)
	}

	publisher := &Publisher{
		Control:        fakeControl{},
		Checks:         &fakeChecks{},
		DetailsBaseURL: srv.URL,
	}
	var savedCursor string
	result, err := ProcessBatch(context.Background(), client, publisher, "", 10000, func(cursor string) error {
		savedCursor = cursor
		return nil
	})
	if err != nil {
		t.Fatalf("ProcessBatch failed on >10k cluster events: %v", err)
	}
	if result.Scanned != completionCount {
		t.Fatalf("Scanned=%d, want %d", result.Scanned, completionCount)
	}
	state, err := decodeEvidenceCursor(savedCursor)
	if err != nil || state.Version != 2 || state.SequenceCursor != fmt.Sprintf("seq:%d", completionCount) {
		t.Fatalf("savedCursor=%q state=%+v err=%v", savedCursor, state, err)
	}
	if gotReqs := requests.Load(); gotReqs != 4 {
		t.Fatalf("HTTP requests=%d, want 4 (1 limit adaptation + 3 pages)", gotReqs)
	}
	if seenQueries[0].Get("type") != CompletionEventType || seenQueries[0].Get("order") != EventOrderSeq {
		t.Fatalf("first query=%v, want type=%s order=%s", seenQueries[0], CompletionEventType, EventOrderSeq)
	}
}

func TestListEventsFilteredJobIDAndErrorBranches(t *testing.T) {
	var gotQuery url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.Query()
		if gotQuery.Get("job_id") == "err_job" {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(EventPage{Items: []domain.Event{}})
	}))
	defer srv.Close()

	client, err := NewAPIClient(srv.URL, "token", "test-version", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.ListEventsFiltered(context.Background(), EventQuery{Cursor: "evt_1", Type: "attempt.completed", JobID: "job_1", Limit: 50}); err != nil {
		t.Fatalf("ListEventsFiltered: %v", err)
	}
	if gotQuery.Get("cursor") != "evt_1" || gotQuery.Get("job_id") != "job_1" || gotQuery.Get("type") != "attempt.completed" || gotQuery.Get("limit") != "50" {
		t.Fatalf("unexpected query: %v", gotQuery)
	}
	if _, err := client.ListEventsFiltered(context.Background(), EventQuery{JobID: "err_job"}); err == nil {
		t.Fatal("expected error for 500 response")
	}

	if _, err := ListCompleteEventHistoryFiltered(context.Background(), nil, CompletionEventType, 10, 10); err == nil {
		t.Fatal("expected error for nil source")
	}
	if _, err := ListCompleteEventHistoryFiltered(context.Background(), client, CompletionEventType, 10, 0); err == nil {
		t.Fatal("expected error for maxEvents=0")
	}

	next1 := "evt_next_1"
	next2 := "evt_next_2"
	sparseEvt := domain.Event{Envelope: domain.Envelope{ID: "evt_after_sparse"}, Type: CompletionEventType}
	sparseWithCursor := &fakeSource{pages: []EventPage{
		{Items: nil, NextCursor: &next1},
		{Items: nil, NextCursor: &next2},
		{Items: []domain.Event{sparseEvt}},
	}}
	gotSparse, err := ListCompleteEventHistoryFiltered(context.Background(), sparseWithCursor, CompletionEventType, 10, 10)
	if err != nil || len(gotSparse) != 1 || gotSparse[0].ID != sparseEvt.ID {
		t.Fatalf("expected sparse empty continuation pages to paginate cleanly, got (%v, %v)", gotSparse, err)
	}
	if len(sparseWithCursor.seen) != 3 || sparseWithCursor.seen[1] != next1 || sparseWithCursor.seen[2] != next2 {
		t.Fatalf("unexpected sparse pagination cursors: %v", sparseWithCursor.seen)
	}
	stalledEmpty := &fakeSource{pages: []EventPage{
		{Items: nil, NextCursor: &next1},
		{Items: nil, NextCursor: &next1},
	}}
	if _, err := ListCompleteEventHistoryFiltered(context.Background(), stalledEmpty, CompletionEventType, 10, 10); err == nil {
		t.Fatal("expected error for stalled empty page cursor")
	}
	excessEmpty := &fakeSource{pages: []EventPage{
		{Items: nil, NextCursor: &next1},
		{Items: nil, NextCursor: &next2},
	}}
	if _, err := ListCompleteEventHistoryFiltered(context.Background(), excessEmpty, CompletionEventType, 10, 1); err == nil {
		t.Fatal("expected error when empty continuation pages exceed maxEvents")
	}

	dupID := domain.DeterministicEntityID(domain.KindEvent, "dup-test", "1")
	dupEvt := domain.Event{Envelope: domain.Envelope{ID: dupID}, Type: CompletionEventType}
	dupSrc := &fakeSource{pages: []EventPage{{Items: []domain.Event{dupEvt, dupEvt}}}}
	if _, err := ListCompleteEventHistoryFiltered(context.Background(), dupSrc, CompletionEventType, 10, 10); err == nil {
		t.Fatal("expected error for duplicate event ID")
	}

	overSrc := &fakeSource{pages: []EventPage{{Items: []domain.Event{dupEvt, {Envelope: domain.Envelope{ID: "evt_2"}}}}}}
	if _, err := ListCompleteEventHistoryFiltered(context.Background(), overSrc, CompletionEventType, 10, 1); err == nil {
		t.Fatal("expected error when exceeding maxEvents")
	}

	stalled := ""
	stallSrc := &fakeSource{pages: []EventPage{{Items: []domain.Event{dupEvt}, NextCursor: &stalled}}}
	if events, err := ListCompleteEventHistoryFiltered(context.Background(), stallSrc, CompletionEventType, 10, 10); err != nil || len(events) != 1 {
		t.Fatalf("expected clean completion on empty next cursor, got (%d, %v)", len(events), err)
	}
	// Backwards-compatible ListCompleteEventHistory still works directly.
	if events, err := ListCompleteEventHistory(context.Background(), &fakeSource{pages: []EventPage{{Items: []domain.Event{dupEvt}}}}, 10); err != nil || len(events) != 1 {
		t.Fatalf("ListCompleteEventHistory got (%d, %v), want (1, nil)", len(events), err)
	}
	if _, err := ListCompleteEventHistory(context.Background(), nil, 10); err == nil {
		t.Fatal("expected error for nil source in ListCompleteEventHistory")
	}
}

func TestListCompleteEventHistoryFilteredAdaptsToLowerServerMaxPageLimit(t *testing.T) {
	const serverMax = 25
	const total = 60
	all := make([]domain.Event, 0, total)
	for i := range total {
		id := domain.DeterministicEntityID(domain.KindEvent, "adapt-limit", strconv.Itoa(i))
		all = append(all, domain.Event{
			Envelope: domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1},
			Type:     CompletionEventType,
		})
	}

	var requestedLimits []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		requestedLimits = append(requestedLimits, q.Get("limit"))
		limit := serverMax
		if raw := q.Get("limit"); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 1 || n > serverMax {
				w.Header().Set("Content-Type", "application/problem+json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = fmt.Fprintf(w, `{"detail":"limit must be between 1 and %d"}`, serverMax)
				return
			}
			limit = n
		}
		start := 0
		if cur := q.Get("cursor"); cur != "" {
			for idx, ev := range all {
				if ev.ID == cur {
					start = idx + 1
					break
				}
			}
		}
		end := min(start+limit, len(all))
		page := EventPage{Items: all[start:end]}
		if end < len(all) {
			next := all[end-1].ID
			page.NextCursor = &next
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(page)
	}))
	defer srv.Close()

	client, err := NewAPIClient(srv.URL, "token", "test-version", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	// Caller passes pageLimit=100 against a server configured with max_page_limit=25.
	got, err := ListCompleteEventHistoryFiltered(context.Background(), client, CompletionEventType, 100, 1000)
	if err != nil {
		t.Fatalf("ListCompleteEventHistoryFiltered failed against max_page_limit=25: %v", err)
	}
	if len(got) != total {
		t.Fatalf("len(got)=%d, want %d", len(got), total)
	}
	// First request tried 100 -> 400 -> adapted to 25 for all remaining pages.
	if len(requestedLimits) != 4 || requestedLimits[0] != "100" || requestedLimits[1] != "25" {
		t.Fatalf("requestedLimits=%v, want [100 25 25 25]", requestedLimits)
	}
}
