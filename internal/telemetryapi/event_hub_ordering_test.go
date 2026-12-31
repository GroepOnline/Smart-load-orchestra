package telemetryapi

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestUnprimedCatchupDoesNotSeedTailCursorFromClientCursor(t *testing.T) {
	entities := newCountingSyncEntities()
	svc, err := NewService(Config{
		PageLimit:                   10,
		MaxFilteredEventScanBatches: 16,
		TicketTTL:                   time.Minute,
		TicketTenant:                "telemetry",
		StreamPollInterval:          time.Hour,
		MutationIdempotencyTTL:      time.Minute,
		MaxBodyBytes:                1 << 20,
	}, Dependencies{
		Entities:    entities,
		Logs:        memLogs{},
		Ledger:      memLedger{},
		Tickets:     &syncMemTickets{},
		Idempotency: &syncMemIdem{},
		Clock:       fixedClock{},
	})
	if err != nil {
		t.Fatal(err)
	}
	hub := newEventHub(svc, 16, 16)
	defer func() { _ = hub.Close() }()

	sub, bridge, needsMore, err := hub.attachAfterCatchup("zzz", nil)
	if err != nil || needsMore || len(bridge) != 0 {
		t.Fatalf("attachAfterCatchup(zzz) sub=%v needsMore=%v bridge=%d err=%v", sub != nil, needsMore, len(bridge), err)
	}
	defer sub.Unsubscribe()

	hub.publishItems([]rawEvent{{
		ID:   "evt_0001",
		Type: "live.event",
		Raw:  []byte(`{"id":"evt_0001","type":"live.event"}`),
	}})
	select {
	case msg := <-sub.ch:
		if msg.event.ID != "evt_0001" {
			t.Fatalf("live event = %q, want evt_0001", msg.event.ID)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for live event after cursor=zzz catch-up")
	}

	hub.mu.Lock()
	tail := hub.tailCursor
	hub.mu.Unlock()
	if tail != "evt_0001" {
		t.Fatalf("tailCursor = %q, want evt_0001", tail)
	}
}

func TestRawJSONPayloadPreservedWithoutRemarshal(t *testing.T) {
	srv, entities, h := newHubTestServer(t, 20, 20*time.Millisecond, 64)
	rawPayload := `{"type":"custom.raw","id":"evt_raw_1","data":{"z":1,"a":2}}`
	if err := entities.Create(context.Background(), domain.KindEvent, json.RawMessage(rawPayload)); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ticket := issueWSTicketTB(t, h, "ws-raw")
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/telemetry/ws?cursor="
	conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket." + ticket}})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()

	_, got, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(got) != rawPayload {
		t.Fatalf("raw WS payload modified:\n got: %s\nwant: %s", string(got), rawPayload)
	}
}

func TestEventHubStreamIDNumericOrderAcrossDigitBoundary(t *testing.T) {
	if got := compareEventIDs("1700000000000-10", "1700000000000-9"); got <= 0 {
		t.Fatalf("compareEventIDs(-10, -9) = %d, want > 0", got)
	}
	if got := compareEventIDs("1700000000000-9", "1700000000000-10"); got >= 0 {
		t.Fatalf("compareEventIDs(-9, -10) = %d, want < 0", got)
	}
	if got := compareEventIDs("1700000000001-0", "1700000000000-99"); got <= 0 {
		t.Fatalf("compareEventIDs(ms+1-0, ms-99) = %d, want > 0", got)
	}
	if got := compareEventIDs("1700000000000-10", "1700000000000-10"); got != 0 {
		t.Fatalf("compareEventIDs(equal) = %d, want 0", got)
	}
	if got := compareEventIDs("evt_0002", "evt_0001"); got <= 0 {
		t.Fatalf("compareEventIDs(evt_0002, evt_0001) = %d, want > 0", got)
	}

	entities := newCountingSyncEntities()
	svc, err := NewService(Config{
		PageLimit:                   10,
		MaxFilteredEventScanBatches: 16,
		TicketTTL:                   time.Minute,
		TicketTenant:                "telemetry",
		StreamPollInterval:          time.Hour,
		MutationIdempotencyTTL:      time.Minute,
		MaxBodyBytes:                1 << 20,
	}, Dependencies{
		Entities:    entities,
		Logs:        memLogs{},
		Ledger:      memLedger{},
		Tickets:     &syncMemTickets{},
		Idempotency: &syncMemIdem{},
		Clock:       fixedClock{},
	})
	if err != nil {
		t.Fatal(err)
	}
	hub := newEventHub(svc, 16, 16)
	defer func() { _ = hub.Close() }()

	sub, _, err := hub.subscribeLive(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()

	ids := []string{
		"1700000000000-8",
		"1700000000000-9",
		"1700000000000-10",
		"1700000000000-11",
		"1700000000000-9", // duplicate/older: must be ignored
		"1700000000001-0",
	}
	batch := make([]rawEvent, len(ids))
	for i, id := range ids {
		batch[i] = rawEvent{ID: id, Type: "stream.test", Raw: []byte(`{"id":"` + id + `","type":"stream.test"}`)}
	}
	hub.publishItems(batch)

	want := []string{
		"1700000000000-8",
		"1700000000000-9",
		"1700000000000-10",
		"1700000000000-11",
		"1700000000001-0",
	}
	for i, wantID := range want {
		select {
		case msg := <-sub.ch:
			if msg.event.ID != wantID {
				t.Fatalf("event[%d] = %q, want %q", i, msg.event.ID, wantID)
			}
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for event[%d] (%q)", i, wantID)
		}
	}

	// Verify ring reconnect from -9 returns -10, -11, and next-ms -0.
	reSub, missed, ok, err := hub.trySubscribeFromRing("1700000000000-9")
	if err != nil || !ok {
		t.Fatalf("trySubscribeFromRing(-9) ok=%v err=%v, want ok=true err=nil", ok, err)
	}
	defer reSub.Unsubscribe()
	wantMissed := []string{"1700000000000-10", "1700000000000-11", "1700000000001-0"}
	if len(missed) != len(wantMissed) {
		t.Fatalf("ring missed len = %d, want %d", len(missed), len(wantMissed))
	}
	for i, wantID := range wantMissed {
		if missed[i].ID != wantID {
			t.Fatalf("missed[%d] = %q, want %q", i, missed[i].ID, wantID)
		}
	}
}

func TestSubscribeLiveDrainTailBoundedToRingCapacity(t *testing.T) {
	entities := newCountingSyncEntities()
	for i := 1; i <= 25; i++ {
		putTestEvent(t, entities, fmt.Sprintf("evt_%04d", i), "hist.event")
	}
	svc, err := NewService(Config{
		PageLimit:                   5,
		MaxFilteredEventScanBatches: 16,
		TicketTTL:                   time.Minute,
		TicketTenant:                "telemetry",
		StreamPollInterval:          time.Hour,
		MutationIdempotencyTTL:      time.Minute,
		MaxBodyBytes:                1 << 20,
	}, Dependencies{
		Entities:    entities,
		Logs:        memLogs{},
		Ledger:      memLedger{},
		Tickets:     &syncMemTickets{},
		Idempotency: &syncMemIdem{},
		Clock:       fixedClock{},
	})
	if err != nil {
		t.Fatal(err)
	}
	hub := newEventHub(svc, 4, 16)
	defer func() { _ = hub.Close() }()

	sub, tail, err := hub.subscribeLive(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()

	if tail != "evt_0025" {
		t.Fatalf("tail = %q, want evt_0025", tail)
	}
	hub.mu.Lock()
	ringLen := hub.ringLen
	coversPrefix := hub.ringCoversPrefix
	oldest := hub.ring[hub.ringHead].ID
	hub.mu.Unlock()
	if ringLen != 4 || oldest != "evt_0022" || coversPrefix {
		t.Fatalf("ring state = (len=%d oldest=%q coversPrefix=%v), want (4, evt_0022, false)", ringLen, oldest, coversPrefix)
	}

	sub2, missed, ok, err := hub.trySubscribeFromRing("evt_0023")
	if err != nil || !ok {
		t.Fatalf("trySubscribeFromRing(evt_0023) ok=%v err=%v", ok, err)
	}
	defer sub2.Unsubscribe()
	if len(missed) != 2 || missed[0].ID != "evt_0024" || missed[1].ID != "evt_0025" {
		t.Fatalf("missed = %+v, want [evt_0024 evt_0025]", missed)
	}
	if _, _, ok, err := hub.trySubscribeFromRing(""); err != nil || ok {
		t.Fatalf("cursor-less ring hit after truncated drainTail: ok=%v err=%v", ok, err)
	}
}

func TestEventHubDeliversNonMonotonicLowerSortingEventAfterPriming(t *testing.T) {
	const pollInterval = 15 * time.Millisecond
	srv, entities, h := newHubTestServer(t, 20, pollInterval, 64)
	putTestEvent(t, entities, "evt_0010", "seed.high")

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// Connect both a live WebSocket client (no cursor) and an SSE client after evt_0010.
	ticket := issueWSTicketTB(t, h, "ws-nonmono")
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/telemetry/ws"
	wsConn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket." + ticket}})
	if err != nil {
		t.Fatalf("ws dial: %v", err)
	}
	// Keep an active reader on wsConn from dial until teardown so the client
	// always answers server Ping frames promptly under CPU contention.
	type wsReadResult struct {
		raw []byte
		err error
	}
	wsCh := make(chan wsReadResult, 8)
	wsDone := make(chan struct{})
	go func() {
		defer close(wsDone)
		for {
			_, raw, readErr := wsConn.Read(ctx)
			select {
			case wsCh <- wsReadResult{raw: raw, err: readErr}:
			case <-ctx.Done():
				return
			}
			if readErr != nil {
				return
			}
		}
	}()
	defer func() {
		cancel()
		_ = wsConn.CloseNow()
		<-wsDone
	}()
	readWS := func(label string) []byte {
		t.Helper()
		select {
		case res := <-wsCh:
			if res.err != nil {
				t.Fatalf("ws read %s: %v", label, res.err)
			}
			return res.raw
		case <-ctx.Done():
			t.Fatalf("ws read %s: %v", label, ctx.Err())
			return nil
		}
	}

	sseReq, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/telemetry/events/stream?cursor=evt_0010", nil)
	if err != nil {
		t.Fatal(err)
	}
	sseReq.Header.Set("Authorization", "Bearer ok")
	sseRes, err := srv.Client().Do(sseReq)
	if err != nil {
		t.Fatalf("sse connect: %v", err)
	}
	defer func() { _ = sseRes.Body.Close() }()
	sseReader := bufio.NewReader(sseRes.Body)

	// Wait for at least one poll cycle to guarantee the hub is primed at evt_0010.
	waitForArrivalScans(ctx, t, entities, entities.arrivalScans.Load()+1)

	// Insert a newly persisted event whose ID sorts strictly below evt_0010
	// (simulating domain.DeterministicEntityID or multi-writer clock skew).
	putTestEvent(t, entities, "evt_0005", "deterministic.lower")

	// Both WS and SSE subscribers must receive evt_0005.
	raw := readWS("lower-sorting event")
	var wsMeta struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(raw, &wsMeta); err != nil {
		t.Fatalf("ws decode: %v", err)
	}
	if wsMeta.ID != "evt_0005" {
		t.Fatalf("ws first live event = %q, want evt_0005", wsMeta.ID)
	}

	sseID, sseType, err := readSSEEventID(sseReader)
	if err != nil {
		t.Fatalf("sse read lower-sorting event: %v", err)
	}
	if sseID != "evt_0005" || sseType != "deterministic.lower" {
		t.Fatalf("sse first live event = (%q, %q), want (evt_0005, deterministic.lower)", sseID, sseType)
	}

	// Wait across additional poll ticks and emit a subsequent event: evt_0005 must NOT duplicate.
	waitForArrivalScans(ctx, t, entities, entities.arrivalScans.Load()+2)
	putTestEvent(t, entities, "evt_0011", "live.after")

	raw2 := readWS("second event")
	if err := json.Unmarshal(raw2, &wsMeta); err != nil {
		t.Fatalf("ws decode second: %v", err)
	}
	if wsMeta.ID != "evt_0011" {
		t.Fatalf("ws second live event = %q, want evt_0011 (evt_0005 must not duplicate)", wsMeta.ID)
	}
	sseID2, _, err := readSSEEventID(sseReader)
	if err != nil {
		t.Fatalf("sse read second event: %v", err)
	}
	if sseID2 != "evt_0011" {
		t.Fatalf("sse second live event = %q, want evt_0011 (evt_0005 must not duplicate)", sseID2)
	}
}

type hookScanEntities struct {
	*countingSyncEntities
	onScan func(cursor string, items []json.RawMessage)
}

func (h *hookScanEntities) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	items, next, err := h.countingSyncEntities.Scan(ctx, kind, cursor, limit)
	if err == nil && kind == domain.KindEvent && h.onScan != nil {
		h.onScan(cursor, items)
	}
	return items, next, err
}

func TestCatchUpConcurrentBurstDoesNotSkipOldestRingEvent(t *testing.T) {
	base := newCountingSyncEntities()
	putTestEvent(t, base, "evt_0001", "seed")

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
		t.Fatal(err)
	}
	tr := &transport{
		svc: svc,
		hub: newEventHub(svc, 4, 16),
	}
	defer func() { _ = tr.hub.Close() }()

	// Deterministically trigger a concurrent burst right after the first empty
	// catch-up scan from evt_0001: events evt_0002..evt_0010 are written and
	// broadcast into the capacity-4 ring (holding [evt_0007..evt_0010]), so
	// attachAfterCatchup("evt_0001") returns needsMore=true.
	var burstTriggered atomic.Bool
	hooked.onScan = func(cursor string, items []json.RawMessage) {
		if cursor != "evt_0001" || len(items) != 0 || !burstTriggered.CompareAndSwap(false, true) {
			return
		}
		burst := make([]rawEvent, 0, 9)
		for i := 2; i <= 10; i++ {
			id := fmt.Sprintf("evt_%04d", i)
			putTestEvent(t, base, id, "burst.event")
			burst = append(burst, rawEvent{
				ID:   id,
				Type: "burst.event",
				Raw:  []byte(`{"id":"` + id + `","type":"burst.event"}`),
			})
		}
		tr.hub.publishItems(burst)
	}

	var delivered []string
	sub, _, ok := tr.catchUpAndAttach(
		context.Background(),
		"evt_0001",
		nil,
		func(items []rawEvent, lastID string, checkOrder bool) (string, error) {
			for _, ev := range items {
				if checkOrder && ev.ID != "" && lastID != "" && compareEventIDs(ev.ID, lastID) <= 0 {
					continue
				}
				delivered = append(delivered, ev.ID)
				if ev.ID != "" {
					lastID = ev.ID
				}
			}
			return lastID, nil
		},
		nil,
	)
	if !ok || sub == nil {
		t.Fatal("catchUpAndAttach failed during concurrent burst")
	}
	defer sub.Unsubscribe()

	want := []string{"evt_0002", "evt_0003", "evt_0004", "evt_0005", "evt_0006", "evt_0007", "evt_0008", "evt_0009", "evt_0010"}
	if len(delivered) != len(want) {
		t.Fatalf("delivered = %v (len %d), want %v (oldest ring event evt_0007 must not be skipped)", delivered, len(delivered), want)
	}
	for i, w := range want {
		if delivered[i] != w {
			t.Fatalf("delivered[%d] = %q, want %q (full=%v)", i, delivered[i], w, delivered)
		}
	}
}

func TestUnprimedExplicitCursorAttachDeliversLowerSortingLiveEvent(t *testing.T) {
	const pollInterval = 15 * time.Millisecond
	t.Run("SSE", func(t *testing.T) {
		srv, entities, _ := newHubTestServer(t, 20, pollInterval, 64)
		putTestEvent(t, entities, "evt_0001", "seed.old")
		putTestEvent(t, entities, "evt_0010", "seed.cursor")

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		// Attach directly to an unprimed hub with an explicit cursor at the tail (0 newer events).
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/telemetry/events/stream?cursor=evt_0010", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer ok")
		res, err := srv.Client().Do(req)
		if err != nil {
			t.Fatalf("sse connect: %v", err)
		}
		defer func() { _ = res.Body.Close() }()
		reader := bufio.NewReader(res.Body)

		// Immediately insert a deterministic event whose ID sorts strictly below evt_0010
		// before the first poll tick fires.
		putTestEvent(t, entities, "evt_0005", "attempt.completed")

		id, evType, err := readSSEEventID(reader)
		if err != nil {
			t.Fatalf("read lower-sorting live SSE event: %v", err)
		}
		if id != "evt_0005" || evType != "attempt.completed" {
			t.Fatalf("got (%q, %q), want (evt_0005, attempt.completed)", id, evType)
		}
	})

	t.Run("WebSocket", func(t *testing.T) {
		srv, entities, h := newHubTestServer(t, 20, pollInterval, 64)
		putTestEvent(t, entities, "evt_0001", "seed.old")
		putTestEvent(t, entities, "evt_0010", "seed.cursor")

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		ticket := issueWSTicketTB(t, h, "ws-unprimed-cursor")
		wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/telemetry/ws?cursor=evt_0010"
		conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket." + ticket}})
		if err != nil {
			t.Fatalf("ws dial: %v", err)
		}
		defer func() { _ = conn.CloseNow() }()

		// Insert a lower-sorting live event immediately after attach.
		putTestEvent(t, entities, "evt_0005", "attempt.completed")

		_, raw, err := conn.Read(ctx)
		if err != nil {
			t.Fatalf("read lower-sorting live WS event: %v", err)
		}
		var meta struct {
			ID   string `json:"id"`
			Type string `json:"type"`
		}
		if err := json.Unmarshal(raw, &meta); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if meta.ID != "evt_0005" || meta.Type != "attempt.completed" {
			t.Fatalf("got %+v, want {ID:evt_0005 Type:attempt.completed}", meta)
		}
	})
}

func TestEventHubPollOnceIncrementalAndBoundedSeenIDs(t *testing.T) {
	entities := newCountingSyncEntities()
	for i := 1; i <= 200; i++ {
		putTestEvent(t, entities, fmt.Sprintf("evt_%04d", i), "hist.event")
	}
	svc, err := NewService(Config{
		PageLimit:                   10,
		MaxFilteredEventScanBatches: 16,
		TicketTTL:                   time.Minute,
		TicketTenant:                "telemetry",
		StreamPollInterval:          time.Hour,
		MutationIdempotencyTTL:      time.Minute,
		MaxBodyBytes:                1 << 20,
	}, Dependencies{
		Entities:    entities,
		Logs:        memLogs{},
		Ledger:      memLedger{},
		Tickets:     &syncMemTickets{},
		Idempotency: &syncMemIdem{},
		Clock:       fixedClock{},
	})
	if err != nil {
		t.Fatal(err)
	}
	hub := newEventHub(svc, 8, 16)
	hub.maxSeenIDs = 32
	defer func() { _ = hub.Close() }()

	sub, tail, err := hub.subscribeLive(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	if tail != "evt_0200" {
		t.Fatalf("tail = %q, want evt_0200", tail)
	}

	hub.mu.Lock()
	seenCount := len(hub.seenIDs)
	floor := hub.reconcileFloor
	hub.mu.Unlock()
	if seenCount > hub.maxSeenIDs {
		t.Fatalf("seenIDs len = %d, want <= %d", seenCount, hub.maxSeenIDs)
	}
	if floor == "" {
		t.Fatal("expected reconcileFloor to advance after bounding 200 historical events to 32")
	}

	// Each idle pollOnce must execute O(1) scans (1 tail + 1 reconcile page = 2),
	// NOT a full 20-page rescan of all 200 historical events, and must NOT falsely
	// re-deliver any evicted historical events.
	scansBefore := entities.scans.Load()
	for range 5 {
		if !hub.pollOnce(context.Background()) {
			t.Fatal("pollOnce returned false")
		}
	}
	scansUsed := entities.scans.Load() - scansBefore
	if scansUsed > 12 {
		t.Fatalf("5 idle pollOnce calls executed %d scans, want <= 12 (O(1) per poll)", scansUsed)
	}
	select {
	case msg := <-sub.ch:
		t.Fatalf("unexpected historical redelivery %q after seenIDs eviction", msg.event.ID)
	default:
	}

	// A new event arriving at the tail is delivered immediately and keeps seenIDs bounded.
	putTestEvent(t, entities, "evt_0201", "live.tail")
	if !hub.pollOnce(context.Background()) {
		t.Fatal("pollOnce after live event returned false")
	}
	select {
	case msg := <-sub.ch:
		if msg.event.ID != "evt_0201" {
			t.Fatalf("live event = %q, want evt_0201", msg.event.ID)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for evt_0201")
	}
	hub.mu.Lock()
	seenAfter := len(hub.seenIDs)
	hub.mu.Unlock()
	if seenAfter > hub.maxSeenIDs {
		t.Fatalf("seenIDs len after live event = %d, want <= %d", seenAfter, hub.maxSeenIDs)
	}
}

func TestEventHubTrimmedSeenIDsDeliversLowerSortingLiveEvent(t *testing.T) {
	entities := newCountingSyncEntities()
	for i := 1; i <= 200; i++ {
		putTestEvent(t, entities, fmt.Sprintf("evt_%04d", i), "hist.event")
	}
	svc, err := NewService(Config{
		PageLimit:                   10,
		MaxFilteredEventScanBatches: 16,
		TicketTTL:                   time.Minute,
		TicketTenant:                "telemetry",
		StreamPollInterval:          time.Hour,
		MutationIdempotencyTTL:      time.Minute,
		MaxBodyBytes:                1 << 20,
	}, Dependencies{
		Entities:    entities,
		Logs:        memLogs{},
		Ledger:      memLedger{},
		Tickets:     &syncMemTickets{},
		Idempotency: &syncMemIdem{},
		Clock:       fixedClock{},
	})
	if err != nil {
		t.Fatal(err)
	}
	hub := newEventHub(svc, 8, 16)
	hub.maxSeenIDs = 32
	defer func() { _ = hub.Close() }()

	sub, tail, err := hub.subscribeLive(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	if tail != "evt_0200" {
		t.Fatalf("tail = %q, want evt_0200", tail)
	}

	hub.mu.Lock()
	floor := hub.reconcileFloor
	seenLen := len(hub.seenIDs)
	hub.mu.Unlock()
	if floor == "" || seenLen > hub.maxSeenIDs {
		t.Fatalf("expected trimmed seenIDs (len=%d <= %d) with non-empty floor=%q", seenLen, hub.maxSeenIDs, floor)
	}

	// Insert a newly persisted event whose ID sorts strictly below reconcileFloor
	// (simulating DeterministicEntityID or backward clock skew after seenIDs trimming).
	lowerID := "evt_0000_det"
	if compareEventIDs(lowerID, floor) > 0 {
		t.Fatalf("test setup: %q must sort <= floor %q", lowerID, floor)
	}
	putTestEvent(t, entities, lowerID, "attempt.completed")

	if !hub.pollOnce(context.Background()) {
		t.Fatal("pollOnce returned false")
	}
	select {
	case msg := <-sub.ch:
		if msg.event.ID != lowerID || msg.event.Type != "attempt.completed" {
			t.Fatalf("got (%q, %q), want (%q, attempt.completed)", msg.event.ID, msg.event.Type, lowerID)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for lower-sorting event %q below floor %q", lowerID, floor)
	}

	// Subsequent idle poll must neither redeliver lowerID nor evicted historical events.
	if !hub.pollOnce(context.Background()) {
		t.Fatal("second pollOnce returned false")
	}
	select {
	case msg := <-sub.ch:
		t.Fatalf("unexpected duplicate/historical delivery %q", msg.event.ID)
	default:
	}
}
