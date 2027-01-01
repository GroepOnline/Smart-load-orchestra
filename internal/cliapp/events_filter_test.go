package cliapp

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

func TestEventsCmdSendsServerSideFiltersAndLimit(t *testing.T) {
	var seenQueries []url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != telemetryEventsPath {
			http.NotFound(w, r)
			return
		}
		seenQueries = append(seenQueries, r.URL.Query())
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(telemetryEventsPage{
			Items: []telemetryEvent{
				{
					ID:        "evt_01J00000000000000000000001",
					CreatedAt: "2026-12-25T12:00:00Z",
					Type:      "attempt.completed",
					Shard:     1,
					Data:      map[string]any{"job_id": "job_123"},
				},
			},
		})
	}))
	defer srv.Close()

	var stdout, stderr bytes.Buffer
	err := eventsCmd(context.Background(), []string{
		"--endpoint", srv.URL,
		"--type", "attempt.completed",
		"--job-id", "job_123",
		"--limit", "50",
		"--json",
	}, strings.NewReader(""), &stdout, &stderr)
	if err != nil {
		t.Fatalf("eventsCmd: %v (stderr=%s)", err, stderr.String())
	}
	if len(seenQueries) != 1 {
		t.Fatalf("requests=%d, want 1", len(seenQueries))
	}
	q := seenQueries[0]
	if q.Get("type") != "attempt.completed" || q.Get("job_id") != "job_123" || q.Get("limit") != "50" {
		t.Fatalf("query=%v, want type=attempt.completed job_id=job_123 limit=50", q)
	}
	var out telemetryEventsPage
	if err := json.Unmarshal(stdout.Bytes(), &out); err != nil {
		t.Fatalf("decode stdout JSON: %v", err)
	}
	if len(out.Items) != 1 || out.Items[0].ID != "evt_01J00000000000000000000001" {
		t.Fatalf("unexpected output items: %+v", out.Items)
	}
}

func TestEventsCmdFollowSendsServerSideFiltersAndClampsLimit(t *testing.T) {
	var gotQuery url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != telemetryEventsStreamPath {
			http.NotFound(w, r)
			return
		}
		gotQuery = r.URL.Query()
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("id: evt_01J00000000000000000000002\nevent: attempt.completed\ndata: {\"id\":\"evt_01J00000000000000000000002\",\"created_at\":\"2026-12-25T12:00:00Z\",\"type\":\"attempt.completed\",\"shard\":1,\"data\":{\"job_id\":\"job_456\"}}\n\n"))
	}))
	defer srv.Close()

	var stdout, stderr bytes.Buffer
	err := eventsCmd(context.Background(), []string{
		"--endpoint", srv.URL,
		"--type", "attempt.completed",
		"--job-id", "job_456",
		"--limit", "1",
		"--follow",
		"--json",
	}, strings.NewReader(""), &stdout, &stderr)
	if err != nil {
		t.Fatalf("eventsCmd --follow: %v (stderr=%s)", err, stderr.String())
	}
	if gotQuery.Get("type") != "attempt.completed" || gotQuery.Get("job_id") != "job_456" || gotQuery.Get("limit") != "1" {
		t.Fatalf("stream query=%v, want type=attempt.completed job_id=job_456 limit=1", gotQuery)
	}
	var ev telemetryEvent
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &ev); err != nil {
		t.Fatalf("decode NDJSON line: %v", err)
	}
	if ev.ID != "evt_01J00000000000000000000002" {
		t.Fatalf("streamed event ID=%q, want evt_01J00000000000000000000002", ev.ID)
	}

	// Verify boundedEventPageLimit honors serverMaxLimit and omitLimit.
	if got := boundedEventPageLimit(eventsRequest{hasLimit: true, limit: 500}, 0, 25, false); got != 25 {
		t.Fatalf("boundedEventPageLimit(500, 0, 25, false)=%d, want 25", got)
	}
	if got := boundedEventPageLimit(eventsRequest{hasLimit: true, limit: 500}, 490, 25, false); got != 10 {
		t.Fatalf("boundedEventPageLimit(500, 490, 25, false)=%d, want 10", got)
	}
	if got := boundedEventPageLimit(eventsRequest{hasLimit: true, limit: 500}, 0, 0, true); got != 0 {
		t.Fatalf("boundedEventPageLimit(omitLimit=true)=%d, want 0", got)
	}
}

func TestEventsCmdAdaptsToLowerServerMaxPageLimit(t *testing.T) {
	const serverMax = 2
	all := []telemetryEvent{
		{ID: "evt_01", CreatedAt: "2026-12-25T12:00:00Z", Type: "attempt.completed", Shard: 1},
		{ID: "evt_02", CreatedAt: "2026-12-25T12:00:01Z", Type: "attempt.completed", Shard: 1},
		{ID: "evt_03", CreatedAt: "2026-12-25T12:00:02Z", Type: "attempt.completed", Shard: 1},
		{ID: "evt_04", CreatedAt: "2026-12-25T12:00:03Z", Type: "attempt.completed", Shard: 1},
		{ID: "evt_05", CreatedAt: "2026-12-25T12:00:04Z", Type: "attempt.completed", Shard: 1},
	}

	var oneShotLimits []string
	var streamLimits []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if raw := q.Get("limit"); raw != "" {
			if r.URL.Path == telemetryEventsPath {
				oneShotLimits = append(oneShotLimits, raw)
			} else {
				streamLimits = append(streamLimits, raw)
			}
			if raw != "1" && raw != "2" {
				w.Header().Set("Content-Type", "application/problem+json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"detail":"limit must be between 1 and 2"}`))
				return
			}
		}
		if r.URL.Path == telemetryEventsStreamPath {
			w.Header().Set("Content-Type", "text/event-stream")
			start := 0
			if cur := q.Get("cursor"); cur != "" {
				for idx, ev := range all {
					if ev.ID == cur {
						start = idx + 1
						break
					}
				}
			}
			end := min(start+serverMax, len(all))
			for _, ev := range all[start:end] {
				b, _ := json.Marshal(ev)
				_, _ = w.Write([]byte("id: " + ev.ID + "\nevent: " + ev.Type + "\ndata: " + string(b) + "\n\n"))
			}
			return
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
		end := min(start+serverMax, len(all))
		page := telemetryEventsPage{Items: all[start:end]}
		if end < len(all) {
			page.NextCursor = all[end-1].ID
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(page)
	}))
	defer srv.Close()

	// 1. One-shot --limit 5 against max_page_limit=2 adapts to 2, 2, 1 and returns all 5 events.
	var stdout, stderr bytes.Buffer
	if err := eventsCmd(context.Background(), []string{"--endpoint", srv.URL, "--limit", "5", "--json"}, strings.NewReader(""), &stdout, &stderr); err != nil {
		t.Fatalf("eventsCmd one-shot adaptive: %v", err)
	}
	var page telemetryEventsPage
	if err := json.Unmarshal(stdout.Bytes(), &page); err != nil {
		t.Fatalf("decode page: %v", err)
	}
	if len(page.Items) != 5 {
		t.Fatalf("items=%d, want 5", len(page.Items))
	}
	if strings.Join(oneShotLimits, ",") != "5,2,2,1" {
		t.Fatalf("oneShotLimits=%v, want [5 2 2 1]", oneShotLimits)
	}

	// 2. --follow --limit 3 against max_page_limit=2 adapts from 3 to 2 and then 1 on reconnect.
	stdout.Reset()
	stderr.Reset()
	if err := eventsCmd(context.Background(), []string{"--endpoint", srv.URL, "--limit", "3", "--follow", "--json"}, strings.NewReader(""), &stdout, &stderr); err != nil {
		t.Fatalf("eventsCmd follow adaptive: %v", err)
	}
	if strings.Join(streamLimits, ",") != "3,2,1" {
		t.Fatalf("streamLimits=%v, want [3 2 1]", streamLimits)
	}
}

func TestAppendFilteredEventsEmptyIDMidPageCursorFallback(t *testing.T) {
	ev1 := telemetryEvent{ID: "evt_01", Type: "attempt.completed", Data: map[string]any{"job_id": "job_1"}}
	evEmpty := telemetryEvent{ID: "", Type: "attempt.completed", Data: map[string]any{"job_id": "job_1"}}
	ev3 := telemetryEvent{ID: "evt_03", Type: "attempt.completed", Data: map[string]any{"job_id": "job_1"}}
	evOther := telemetryEvent{ID: "evt_04", Type: "attempt.started", Data: map[string]any{"job_id": "job_2"}}

	// Case 1: Limit reached mid-page on an entry with empty ID; earlier item has a
	// non-empty ID so cursor falls back to that ID instead of page.NextCursor.
	items, next, reached := appendFilteredEvents(nil, telemetryEventsPage{
		Items:      []telemetryEvent{ev1, evEmpty, ev3},
		NextCursor: "evt_03",
	}, eventsRequest{hasLimit: true, limit: 2})
	if !reached || len(items) != 2 || next != "evt_01" {
		t.Fatalf("mid-page empty ID with prior ID: reached=%v len=%d next=%q, want reached=true len=2 next=%q", reached, len(items), next, "evt_01")
	}

	// Case 2: Limit reached on first item with empty ID and another matching item
	// follows; must not skip trailing items by returning page.NextCursor.
	items, next, reached = appendFilteredEvents(nil, telemetryEventsPage{
		Items:      []telemetryEvent{evEmpty, ev3},
		NextCursor: "evt_03",
	}, eventsRequest{hasLimit: true, limit: 1})
	if !reached || len(items) != 1 || next != "" {
		t.Fatalf("leading empty ID with remaining match: reached=%v len=%d next=%q, want reached=true len=1 next=\"\"", reached, len(items), next)
	}

	// Case 3: Limit reached on an empty ID, but trailing items on the page do not
	// match the filter; safe to advance to page.NextCursor.
	items, next, reached = appendFilteredEvents(nil, telemetryEventsPage{
		Items:      []telemetryEvent{evEmpty, evOther},
		NextCursor: "evt_04",
	}, eventsRequest{hasLimit: true, limit: 1, eventType: "attempt.completed"})
	if !reached || len(items) != 1 || next != "evt_04" {
		t.Fatalf("empty ID with non-matching tail: reached=%v len=%d next=%q, want reached=true len=1 next=%q", reached, len(items), next, "evt_04")
	}
}
