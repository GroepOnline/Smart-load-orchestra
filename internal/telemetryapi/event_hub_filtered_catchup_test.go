package telemetryapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
)

func putTestJobEvent(tb testing.TB, entities *countingSyncEntities, id, eventType, jobID string) rawEvent {
	tb.Helper()
	data := map[string]any{"event_id": id}
	if jobID != "" {
		data["job_id"] = jobID
	}
	raw, err := json.Marshal(domain.Event{
		Envelope: envelope(id),
		Type:     eventType,
		Shard:    1,
		Data:     data,
	})
	if err != nil {
		tb.Fatal(err)
	}
	if err := entities.Create(context.Background(), domain.KindEvent, raw); err != nil {
		tb.Fatal(err)
	}
	return rawEvent{
		ID:    id,
		Type:  eventType,
		JobID: jobID,
		Raw:   raw,
	}
}

func newHookedCatchUpTransport(tb testing.TB, ringCapacity int) (*transport, *countingSyncEntities, *hookScanEntities) {
	tb.Helper()
	base := newCountingSyncEntities()
	hooked := &hookScanEntities{countingSyncEntities: base}
	svc, err := NewService(Config{
		PageLimit:                   20,
		MaxFilteredEventScanBatches: 16,
		TicketTTL:                   time.Minute,
		TicketTenant:                "telemetry",
		StreamPollInterval:          time.Hour,
		MutationIdempotencyTTL:      time.Minute,
		MaxBodyBytes:                1 << 20,
	}, Dependencies{
		Entities:    hooked,
		Logs:        memLogs{},
		Ledger:      memLedger{},
		Tickets:     &syncMemTickets{},
		Idempotency: &syncMemIdem{},
		Clock:       fixedClock{},
	})
	if err != nil {
		tb.Fatal(err)
	}
	sse, err := telemetry.NewSSEFormatter(telemetry.Config{RingCapacity: ringCapacity, RetryDelay: time.Second})
	if err != nil {
		tb.Fatal(err)
	}
	tr := &transport{
		svc: svc,
		hub: newEventHub(svc, ringCapacity, 16),
		sse: sse,
	}
	tb.Cleanup(func() { _ = tr.hub.Close() })
	return tr, base, hooked
}

func TestFilteredCatchUpConcurrentBurstRecoversEvictedMatchingEvents(t *testing.T) {
	cases := []struct {
		name      string
		filter    validatedEventFilter
		sseFilter sseStreamFilter
	}{
		{
			name:      "ByType",
			filter:    validatedEventFilter{eventType: "job.completed"},
			sseFilter: sseStreamFilter{eventType: "job.completed"},
		},
		{
			name:      "ByJobID",
			filter:    validatedEventFilter{jobID: "job_target"},
			sseFilter: sseStreamFilter{jobID: "job_target"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tr, base, hooked := newHookedCatchUpTransport(t, 4)

			putTestJobEvent(t, base, "evt_0001", "job.completed", "job_target")
			putTestJobEvent(t, base, "evt_0002", "job.queued", "job_other")

			// During the initial filtered catch-up scan, ingest a burst larger than
			// the capacity-4 ring so matching events evt_0003, evt_0005, and evt_0007
			// are evicted from the ring before attachAfterCatchup runs.
			var burstTriggered atomic.Bool
			var scanCalls atomic.Int32
			hooked.onScan = func(cursor string, _ []json.RawMessage) {
				scanCalls.Add(1)
				if cursor != "" || !burstTriggered.CompareAndSwap(false, true) {
					return
				}
				burst := []rawEvent{
					putTestJobEvent(t, base, "evt_0003", "job.completed", "job_target"),
					putTestJobEvent(t, base, "evt_0004", "job.queued", "job_other"),
					putTestJobEvent(t, base, "evt_0005", "job.completed", "job_target"),
					putTestJobEvent(t, base, "evt_0006", "job.queued", "job_other"),
					putTestJobEvent(t, base, "evt_0007", "job.completed", "job_target"),
					putTestJobEvent(t, base, "evt_0008", "job.queued", "job_other"),
					putTestJobEvent(t, base, "evt_0009", "job.completed", "job_target"),
					putTestJobEvent(t, base, "evt_0010", "job.queued", "job_other"),
					putTestJobEvent(t, base, "evt_0011", "job.completed", "job_target"),
				}
				tr.hub.publishItems(burst)
			}

			var delivered []string
			var readErrCalls atomic.Int32
			filter := tc.filter
			sseFilter := tc.sseFilter
			sub, _, ok := tr.catchUpAndAttach(
				context.Background(),
				"",
				&filter,
				func(items []rawEvent, lastID string, checkOrder bool) (string, error) {
					for _, ev := range items {
						if checkOrder && ev.ID != "" && lastID != "" && compareEventIDs(ev.ID, lastID) <= 0 {
							continue
						}
						if ev.ID != "" {
							lastID = ev.ID
						}
						if !sseFilter.matches(ev) {
							continue
						}
						delivered = append(delivered, ev.ID)
					}
					return lastID, nil
				},
				func() { readErrCalls.Add(1) },
			)
			if !ok || sub == nil {
				t.Fatal("catchUpAndAttach failed during filtered concurrent burst")
			}
			defer sub.Unsubscribe()

			if readErrCalls.Load() != 0 {
				t.Fatalf("onReadErr called %d times, want 0", readErrCalls.Load())
			}
			if scanCalls.Load() < 2 {
				t.Fatalf("scanCalls = %d, want >= 2 (bounded Valkey re-scan must run)", scanCalls.Load())
			}
			want := []string{"evt_0001", "evt_0003", "evt_0005", "evt_0007", "evt_0009", "evt_0011"}
			if !slicesEqual(delivered, want) {
				t.Fatalf("delivered = %v, want %v", delivered, want)
			}
		})
	}
}

func TestFilteredCatchUpZeroInitialMatchesRecoversEvictedBurstEvents(t *testing.T) {
	tr, base, hooked := newHookedCatchUpTransport(t, 4)

	// Seed only non-matching events so the first filtered scan yields zero items (lastSentID == "").
	putTestJobEvent(t, base, "evt_0001", "job.queued", "job_other")
	putTestJobEvent(t, base, "evt_0002", "job.queued", "job_other")

	var burstTriggered atomic.Bool
	var scanCalls atomic.Int32
	hooked.onScan = func(cursor string, _ []json.RawMessage) {
		scanCalls.Add(1)
		if cursor != "" || !burstTriggered.CompareAndSwap(false, true) {
			return
		}
		burst := []rawEvent{
			putTestJobEvent(t, base, "evt_0003", "job.queued", "job_other"),
			putTestJobEvent(t, base, "evt_0004", "job.completed", "job_target"),
			putTestJobEvent(t, base, "evt_0005", "job.queued", "job_other"),
			putTestJobEvent(t, base, "evt_0006", "job.completed", "job_target"),
			putTestJobEvent(t, base, "evt_0007", "job.queued", "job_other"),
			putTestJobEvent(t, base, "evt_0008", "job.queued", "job_other"),
			putTestJobEvent(t, base, "evt_0009", "job.completed", "job_target"),
			putTestJobEvent(t, base, "evt_0010", "job.queued", "job_other"),
		}
		tr.hub.publishItems(burst)
	}

	var delivered []string
	var readErrCalls atomic.Int32
	filter := validatedEventFilter{eventType: "job.completed"}
	sseFilter := sseStreamFilter{eventType: "job.completed"}
	sub, _, ok := tr.catchUpAndAttach(
		context.Background(),
		"",
		&filter,
		func(items []rawEvent, lastID string, checkOrder bool) (string, error) {
			for _, ev := range items {
				if checkOrder && ev.ID != "" && lastID != "" && compareEventIDs(ev.ID, lastID) <= 0 {
					continue
				}
				if ev.ID != "" {
					lastID = ev.ID
				}
				if !sseFilter.matches(ev) {
					continue
				}
				delivered = append(delivered, ev.ID)
			}
			return lastID, nil
		},
		func() { readErrCalls.Add(1) },
	)
	if !ok || sub == nil {
		t.Fatal("catchUpAndAttach failed on zero-initial-match filtered burst")
	}
	defer sub.Unsubscribe()

	if readErrCalls.Load() != 0 {
		t.Fatalf("onReadErr called %d times, want 0", readErrCalls.Load())
	}
	if scanCalls.Load() < 2 {
		t.Fatalf("scanCalls = %d, want >= 2 (bounded Valkey re-scan must run)", scanCalls.Load())
	}
	want := []string{"evt_0004", "evt_0006", "evt_0009"}
	if !slicesEqual(delivered, want) {
		t.Fatalf("delivered = %v, want %v", delivered, want)
	}
}

func TestFilteredCatchUpExhaustedAttachAttemptsFailsClosed(t *testing.T) {
	t.Run("CatchUpAndAttachInvokesOnReadErr", func(t *testing.T) {
		tr, base, hooked := newHookedCatchUpTransport(t, 4)
		putTestJobEvent(t, base, "evt_0000", "job.queued", "job_other")

		var seq atomic.Int32
		var attemptScans atomic.Int32
		hooked.onScan = func(cursor string, _ []json.RawMessage) {
			if cursor != "" {
				return
			}
			attemptScans.Add(1)
			burst := make([]rawEvent, 0, 6)
			for range 6 {
				n := seq.Add(1)
				id := fmt.Sprintf("evt_%04d", n)
				burst = append(burst, putTestJobEvent(t, base, id, "job.queued", "job_other"))
			}
			tr.hub.publishItems(burst)
		}

		var readErrCalls atomic.Int32
		filter := validatedEventFilter{eventType: "job.completed"}
		sub, _, ok := tr.catchUpAndAttach(
			context.Background(),
			"",
			&filter,
			func(_ []rawEvent, lastID string, _ bool) (string, error) {
				return lastID, nil
			},
			func() { readErrCalls.Add(1) },
		)
		if ok || sub != nil {
			if sub != nil {
				sub.Unsubscribe()
			}
			t.Fatalf("catchUpAndAttach = (sub=%v, ok=%v), want (nil, false) after exhausting attempts", sub, ok)
		}
		if readErrCalls.Load() != 1 {
			t.Fatalf("onReadErr called %d times, want 1", readErrCalls.Load())
		}
		if attemptScans.Load() != maxCatchUpAttachAttempts {
			t.Fatalf("attemptScans = %d, want %d", attemptScans.Load(), maxCatchUpAttachAttempts)
		}
	})

	t.Run("StreamEventsEmitsErrorCommentAndCloses", func(t *testing.T) {
		tr, base, hooked := newHookedCatchUpTransport(t, 4)
		putTestJobEvent(t, base, "evt_0000", "job.queued", "job_other")

		var seq atomic.Int32
		hooked.onScan = func(cursor string, _ []json.RawMessage) {
			if cursor != "" {
				return
			}
			burst := make([]rawEvent, 0, 6)
			for range 6 {
				n := seq.Add(1)
				id := fmt.Sprintf("evt_%04d", n)
				burst = append(burst, putTestJobEvent(t, base, id, "job.queued", "job_other"))
			}
			tr.hub.publishItems(burst)
		}

		eventType := "job.completed"
		req := httptest.NewRequest(http.MethodGet, "/v1/telemetry/events/stream?type=job.completed", nil)
		rec := httptest.NewRecorder()
		tr.StreamEvents(rec, req, telemetryhttp.StreamEventsParams{Type: &eventType})

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		body := rec.Body.String()
		if !strings.Contains(body, "retry: ") {
			t.Fatalf("expected SSE retry header in body, got %q", body)
		}
		if !strings.Contains(body, ": event read failed") {
			t.Fatalf("expected explicit error comment in SSE body, got %q", body)
		}
	})
}
