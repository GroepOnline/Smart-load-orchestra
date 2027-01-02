package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

func matchingDestinations(destinations []domain.WebhookDestination, ev domain.Event) []domain.WebhookDestination {
	idx := buildDestinationIndex(destinations)
	_, rawType := eventMatchMetadata(strings.TrimSpace(ev.Type), ev.Data)
	var buf [16]int
	matched := idx.matchIndicesParts(buf[:0], ev.Type, rawType)
	if len(matched) == 0 {
		return nil
	}
	out := make([]domain.WebhookDestination, len(matched))
	for i, di := range matched {
		out[i] = destinations[di]
	}
	return out
}

func (w *Worker) deliverFanOut(ctx context.Context, ev domain.Event, rawPayload string, destinations []domain.WebhookDestination) error {
	snap := &destinationSnapshot{
		entries: destinations,
		index:   buildDestinationIndex(destinations),
	}
	_, rawType := eventMatchMetadata(strings.TrimSpace(ev.Type), ev.Data)
	return w.deliverFanOutSnapshot(ctx, ev.ID, ev.Type, rawType, []byte(rawPayload), snap)
}

func linearMatchingDestinations(destinations []domain.WebhookDestination, ev domain.Event) []domain.WebhookDestination {
	canonicalType := strings.TrimSpace(ev.Type)
	source, rawType := eventMatchMetadata(canonicalType, ev.Data)
	wildcardSource := ""
	if source != "" {
		wildcardSource = source + ".*"
	}
	var matching []domain.WebhookDestination
	for _, dest := range destinations {
		for _, pattern := range dest.EventTypes {
			if pattern == "*" ||
				(canonicalType != "" && pattern == canonicalType) ||
				(rawType != "" && pattern == rawType) ||
				(wildcardSource != "" && pattern == wildcardSource) {
				matching = append(matching, dest)
				break
			}
		}
	}
	return matching
}

func TestDestinationIndexMatchesLinearParity(t *testing.T) {
	dests := []domain.WebhookDestination{
		{ID: "sub_0", EventTypes: []string{"*"}},
		{ID: "sub_1", EventTypes: []string{"spoor.*"}},
		{ID: "sub_2", EventTypes: []string{"spoor.device.new", "spoor.*", "device.new"}},
		{ID: "sub_3", EventTypes: []string{"device.new", "device.new"}},
		{ID: "sub_4", EventTypes: []string{"job.completed", "*"}},
		{ID: "sub_5", EventTypes: []string{".*"}},
		{ID: "sub_6", EventTypes: []string{""}},
		{ID: "sub_7", EventTypes: nil},
		{ID: "sub_8", EventTypes: []string{"billing.*", "job.failed"}},
	}
	idx := buildDestinationIndex(dests)

	events := []domain.Event{
		{Type: "spoor.device.new", Data: map[string]any{"type": "device.new"}},
		{Type: " spoor.device.new ", Data: map[string]any{"type": " device.new "}},
		{Type: "spoor.other", Data: map[string]any{"type": "spoor.*"}},
		{Type: "job.completed", Data: nil},
		{Type: "job.failed", Data: map[string]any{"type": 123}},
		{Type: ".leadingdot", Data: map[string]any{}},
		{Type: ".*", Data: map[string]any{}},
		{Type: "heartbeat", Data: map[string]any{"source": "billing"}},
		{Type: "", Data: map[string]any{}},
	}

	var buf [16]int
	for _, ev := range events {
		want := linearMatchingDestinations(dests, ev)
		_, rawType := eventMatchMetadata(strings.TrimSpace(ev.Type), ev.Data)
		gotIndices := idx.matchIndicesParts(buf[:0], ev.Type, rawType)
		if len(gotIndices) != len(want) {
			t.Fatalf("event=%+v: len(got)=%d want=%d (got=%v)", ev, len(gotIndices), len(want), gotIndices)
		}
		for i, di := range gotIndices {
			if dests[di].ID != want[i].ID {
				t.Fatalf("event=%+v: pos %d got=%q want=%q", ev, i, dests[di].ID, want[i].ID)
			}
		}
	}
}

func FuzzDestinationIndexParity(f *testing.F) {
	f.Add("spoor.device.new", "device.new", "spoor.*", "job.completed", "*")
	f.Add(" .foo ", " .* ", ".*", "foo.*", "bar.baz")
	f.Add("a.b.c", "a.*", "a.*", "a.b.c", "b.c")
	f.Add("", "", "", "", "")

	f.Fuzz(func(t *testing.T, evType, rawType, p1, p2, p3 string) {
		dests := []domain.WebhookDestination{
			{ID: "sub_0", EventTypes: []string{p1}},
			{ID: "sub_1", EventTypes: []string{p2, p3}},
			{ID: "sub_2", EventTypes: []string{p1, p2, p3}},
			{ID: "sub_3", EventTypes: []string{"*"}},
		}
		ev := domain.Event{
			Type: evType,
			Data: map[string]any{"type": rawType},
		}
		want := linearMatchingDestinations(dests, ev)
		idx := buildDestinationIndex(dests)
		var buf [8]int
		got := idx.matchIndicesParts(buf[:0], ev.Type, rawType)
		if len(got) != len(want) {
			t.Fatalf("mismatch count: got=%d want=%d evType=%q rawType=%q patterns=[%q,%q,%q]",
				len(got), len(want), evType, rawType, p1, p2, p3)
		}
		for i, di := range got {
			if dests[di].ID != want[i].ID {
				t.Fatalf("mismatch at %d: got=%q want=%q", i, dests[di].ID, want[i].ID)
			}
		}
	})
}

func TestProcessMessageDecodeAndRawTypeParity(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name           string
		payload        string
		wantDeliveries int
		wantHookCalls  int
	}{
		{
			name:           "lowercase_raw_type_delivers",
			payload:        `{"id":"evt_1","type":"job.completed","data":{"type":"device.new"}}`,
			wantDeliveries: 1,
			wantHookCalls:  1,
		},
		{
			name:           "uppercase_data_Type_ignored",
			payload:        `{"id":"evt_2","type":"job.completed","data":{"Type":"device.new"}}`,
			wantDeliveries: 0,
			wantHookCalls:  1,
		},
		{
			name:           "duplicate_data_type_null_last_value_wins",
			payload:        `{"id":"evt_3","type":"job.completed","data":{"type":"device.new","type":null}}`,
			wantDeliveries: 0,
			wantHookCalls:  1,
		},
		{
			name:           "string_shard_rejected_and_acked",
			payload:        `{"id":"evt_4","type":"job.completed","shard":"0","data":{"type":"device.new"}}`,
			wantDeliveries: 0,
			wantHookCalls:  0,
		},
		{
			name:           "invalid_created_at_rejected_and_acked",
			payload:        `{"id":"evt_5","type":"job.completed","created_at":"bad","data":{"type":"device.new"}}`,
			wantDeliveries: 0,
			wantHookCalls:  0,
		},
		{
			name:           "array_data_rejected_and_acked",
			payload:        `{"id":"evt_6","type":"job.completed","data":[1,2,3]}`,
			wantDeliveries: 0,
			wantHookCalls:  0,
		},
		{
			name:           "malformed_json_rejected_and_acked",
			payload:        `{not-json`,
			wantDeliveries: 0,
			wantHookCalls:  0,
		},
	}

	for _, withHook := range []bool{false, true} {
		mode := "hook_unset"
		if withHook {
			mode = "hook_set"
		}
		for _, tc := range cases {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				slots := newMemStreamStore()
				outbox := &memOutbox{streams: slots, events: map[int64][]domain.Event{}}
				dests := &memDestinations{
					dests: []domain.WebhookDestination{{
						ID: "sub_raw_only", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
						Endpoint: "https://raw.example/hook", SecretRefs: []string{"sec_01"}, EventTypes: []string{"device.new"},
					}},
				}
				var deliveries atomic.Int32
				deliverer := stubDeliverer{fn: func(_ context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
					deliveries.Add(1)
					return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
				}}
				var hookCalls atomic.Int32
				deps := Dependencies{
					Slots:        slots,
					Outbox:       outbox,
					Destinations: dests,
					Deliverer:    deliverer,
					Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
				}
				if withHook {
					deps.EventTriggerHook = func(_ context.Context, _ domain.Event) error {
						hookCalls.Add(1)
						return nil
					}
				}
				w, err := NewWorker(testRelayConfig(t), deps)
				if err != nil {
					t.Fatal(err)
				}
				client, err := slots.Cmdable(context.Background(), "{ev:0}:stream")
				if err != nil {
					t.Fatal(err)
				}
				msg := redis.XMessage{ID: "1-0", Values: map[string]any{"payload": tc.payload}}
				if err := w.processMessage(context.Background(), client, "{ev:0}:stream", msg); err != nil {
					t.Fatalf("processMessage returned error: %v", err)
				}
				if got := int(deliveries.Load()); got != tc.wantDeliveries {
					t.Fatalf("deliveries=%d, want %d", got, tc.wantDeliveries)
				}
				wantHooks := 0
				if withHook {
					wantHooks = tc.wantHookCalls
				}
				if got := int(hookCalls.Load()); got != wantHooks {
					t.Fatalf("hookCalls=%d, want %d", got, wantHooks)
				}
				slots.mu.Lock()
				acked := slices.Clone(slots.acked["{ev:0}:stream"])
				slots.mu.Unlock()
				if !slices.Equal(acked, []string{"1-0"}) {
					t.Fatalf("acked=%v, want [1-0]", acked)
				}
			})
		}
	}
}

func TestDeliverySchedulerHasWaiterWakeupUnderContention(t *testing.T) {
	sched := newDeliveryScheduler(2, 1)
	ctx := context.Background()
	const workers = 16
	const iters = 40

	var active atomic.Int32
	var peak atomic.Int32
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		destID := fmt.Sprintf("sub_%d", w%3)
		go func(id string) {
			defer wg.Done()
			for range iters {
				if err := sched.acquire(ctx, id); err != nil {
					t.Errorf("acquire: %v", err)
					return
				}
				cur := active.Add(1)
				for {
					prev := peak.Load()
					if cur <= prev || peak.CompareAndSwap(prev, cur) {
						break
					}
				}
				time.Sleep(50 * time.Microsecond)
				active.Add(-1)
				sched.release(id)
			}
		}(destID)
	}
	wg.Wait()

	if peak.Load() > 2 {
		t.Fatalf("peak global active=%d, want <= 2", peak.Load())
	}
	sched.mu.Lock()
	defer sched.mu.Unlock()
	if sched.activeGlobal != 0 || len(sched.destActive) != 0 {
		t.Fatalf("leaked scheduler state: activeGlobal=%d destActive=%d", sched.activeGlobal, len(sched.destActive))
	}
}

func TestProcessBatchSerialFastPathAndErrorContinuation(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	slots := newMemStreamStore()
	outbox := &memOutbox{streams: slots, events: map[int64][]domain.Event{}}
	dests := &memDestinations{
		dests: []domain.WebhookDestination{{
			ID: "sub_serial", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
			Endpoint: "https://serial.example/hook", SecretRefs: []string{"sec_01"}, EventTypes: []string{"job.completed"},
		}},
	}
	errFail := errors.New("dlq persist error")
	deliverer := stubDeliverer{fn: func(_ context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
		if del.ID == "evt_2" {
			return webhook.Result{DeliveryID: del.ID, StatusCode: 503, Retryable: true}, errFail
		}
		return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
	}}

	cfg := testRelayConfig(t)
	cfg.MaxConcurrentShardMessages = 1
	w, err := NewWorker(cfg, Dependencies{
		Slots:        slots,
		Outbox:       outbox,
		Destinations: dests,
		Deliverer:    deliverer,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}

	msgs := []redis.XMessage{
		{ID: "1-0", Values: map[string]any{"payload": marshalTestEvent(t, "evt_1", "job.completed", 0, now)}},
		{ID: "2-0", Values: map[string]any{"payload": marshalTestEvent(t, "evt_2", "job.completed", 0, now)}},
		{ID: "3-0", Values: map[string]any{"payload": marshalTestEvent(t, "evt_3", "job.completed", 0, now)}},
	}
	client, err := slots.Cmdable(context.Background(), "{ev:0}:stream")
	if err != nil {
		t.Fatal(err)
	}
	processed, canceled, err := w.processBatch(context.Background(), context.Background(), client, "{ev:0}:stream", msgs)
	if !errors.Is(err, errFail) {
		t.Fatalf("err=%v, want %v", err, errFail)
	}
	if processed != 2 || canceled {
		t.Fatalf("processed=%d canceled=%v, want 2 false", processed, canceled)
	}
	slots.mu.Lock()
	acked := slices.Clone(slots.acked["{ev:0}:stream"])
	slots.mu.Unlock()
	if !slices.Equal(acked, []string{"1-0", "3-0"}) {
		t.Fatalf("acked=%v, want [1-0 3-0]", acked)
	}
}

func TestMetricsWritePrometheusExactFormatAndConcurrency(t *testing.T) {
	m := NewMetrics()
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			sub := "sub_" + strconv.Itoa(id%4)
			for range 100 {
				m.RecordDelivery(sub, OutcomeOK)
				m.RecordDelivery(sub, OutcomeRetryableDLQ)
			}
		}(g)
	}
	wg.Wait()

	var out strings.Builder
	m.WritePrometheus(
		context.Background(),
		&out,
		func(_ context.Context) (map[int]int64, error) {
			return map[int]int64{2: 7, 0: 3}, nil
		},
		func(_ context.Context) (map[string]int64, error) {
			return map[string]int64{"sub_b": 4, "sub_a": 1}, errors.New("partial")
		},
	)
	got := out.String()
	want := strings.Join([]string{
		"# HELP chef_relay_scrape_error Relay metrics collection failure by scope.",
		"# TYPE chef_relay_scrape_error gauge",
		`chef_relay_scrape_error{scope="stream_lag"} 0`,
		`chef_relay_scrape_error{scope="dlq_depth"} 1`,
		"# HELP chef_relay_stream_lag Pending and unacknowledged Valkey Stream entries per event shard.",
		"# TYPE chef_relay_stream_lag gauge",
		`chef_relay_stream_lag{shard="0"} 3`,
		`chef_relay_stream_lag{shard="2"} 7`,
		"# HELP chef_relay_deliveries_total Outbound webhook deliveries partitioned by subscription and outcome.",
		"# TYPE chef_relay_deliveries_total counter",
		`chef_relay_deliveries_total{outcome="ok",subscription="sub_0"} 200`,
		`chef_relay_deliveries_total{outcome="retryable_dlq",subscription="sub_0"} 200`,
		`chef_relay_deliveries_total{outcome="ok",subscription="sub_1"} 200`,
		`chef_relay_deliveries_total{outcome="retryable_dlq",subscription="sub_1"} 200`,
		`chef_relay_deliveries_total{outcome="ok",subscription="sub_2"} 200`,
		`chef_relay_deliveries_total{outcome="retryable_dlq",subscription="sub_2"} 200`,
		`chef_relay_deliveries_total{outcome="ok",subscription="sub_3"} 200`,
		`chef_relay_deliveries_total{outcome="retryable_dlq",subscription="sub_3"} 200`,
		"# HELP chef_relay_dlq_depth Current dead-letter queue entries per webhook subscription.",
		"# TYPE chef_relay_dlq_depth gauge",
		`chef_relay_dlq_depth{subscription="sub_a"} 1`,
		`chef_relay_dlq_depth{subscription="sub_b"} 4`,
		"",
	}, "\n")
	if got != want {
		t.Fatalf("WritePrometheus mismatch:\ngot:\n%s\nwant:\n%s", got, want)
	}
}
