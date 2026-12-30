package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestEventHubPushWakesImmediatelyAndRecoversAfterDisconnect(t *testing.T) {
	t.Parallel()

	entities := newCountingSyncEntities()
	push := redisstore.NewMemoryPushFabric(16)
	eventCh := redisstore.EventNotifyChannel()

	// Use a very long StreamPollInterval (10s) so the test proves events are
	// delivered via Valkey push notifications rather than polling ticks.
	svc, err := NewService(Config{
		PageLimit:                   50,
		MaxFilteredEventScanBatches: 16,
		TicketTTL:                   time.Minute,
		TicketTenant:                "telemetry",
		StreamPollInterval:          10 * time.Second,
		MutationIdempotencyTTL:      time.Minute,
		MaxBodyBytes:                1 << 20,
	}, Dependencies{
		Entities:    entities,
		Logs:        memLogs{},
		Ledger:      memLedger{},
		Tickets:     &syncMemTickets{},
		Idempotency: &memIdem{},
		Clock:       fixedClock{},
		Push:        push,
	})
	if err != nil {
		t.Fatal(err)
	}

	hub := newEventHub(svc, 64, 16)
	defer func() { _ = hub.Close() }()
	sub, _, err := hub.subscribeLive(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer hub.unsubscribe(sub)

	deadline := time.Now().Add(2 * time.Second)
	for push.ActiveSubscriptions() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if push.ActiveSubscriptions() != 1 {
		t.Fatalf("ActiveSubscriptions = %d, want 1", push.ActiveSubscriptions())
	}

	appendEvent := func(id string) {
		t.Helper()
		now := time.UnixMilli(1700000001000).UTC()
		raw, err := json.Marshal(domain.Event{
			ID:            id,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
			Type:          "job.created",
			Shard:         0,
			Data:          map[string]any{"job_id": "job_1"},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := entities.Create(context.Background(), domain.KindEvent, raw); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Live push delivery without waiting for 10s fallback ticker.
	appendEvent("evt_push_1")
	if err := push.Publish(context.Background(), eventCh, "1"); err != nil {
		t.Fatal(err)
	}
	select {
	case ev := <-sub.ch:
		if ev.event.ID != "evt_push_1" {
			t.Fatalf("first event id = %q, want evt_push_1", ev.event.ID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for push-triggered event")
	}

	// 2. Simulate disconnect while a second event is written; hub must reconnect and reconcile.
	appendEvent("evt_push_2")
	push.DisconnectAll(eventCh, errors.New("simulated disconnect"))

	select {
	case ev := <-sub.ch:
		if ev.event.ID != "evt_push_2" {
			t.Fatalf("reconciled event id = %q, want evt_push_2", ev.event.ID)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for reconciled event after disconnect")
	}

	// 3. Verify live push works again after automatic reconnect.
	deadline = time.Now().Add(2 * time.Second)
	for push.ActiveSubscriptions() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	appendEvent("evt_push_3")
	if err := push.Publish(context.Background(), eventCh, "3"); err != nil {
		t.Fatal(err)
	}
	select {
	case ev := <-sub.ch:
		if ev.event.ID != "evt_push_3" {
			t.Fatalf("post-reconnect event id = %q, want evt_push_3", ev.event.ID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for post-reconnect pushed event")
	}
}
