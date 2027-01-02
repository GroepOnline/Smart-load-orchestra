package telemetryapi

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func BenchmarkEventHub50Clients(b *testing.B) {
	const (
		numSSE       = 25
		numWS        = 25
		pollInterval = 10 * time.Millisecond
	)
	srv, entities, h := newHubTestServer(b, 20, pollInterval, 512)
	putTestEvent(b, entities, "evt_000000", "seed")

	ctx := b.Context()

	sseBodies := make([]io.ReadCloser, numSSE)
	sseReaders := make([]*bufio.Reader, numSSE)
	for i := range numSSE {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/telemetry/events/stream?cursor=evt_000000", nil)
		if err != nil {
			b.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer ok")
		res, err := srv.Client().Do(req)
		if err != nil {
			b.Fatal(err)
		}
		sseBodies[i] = res.Body
		sseReaders[i] = bufio.NewReader(res.Body)
	}
	defer func() {
		for _, body := range sseBodies {
			_ = body.Close()
		}
	}()

	type wsReadResult struct {
		err error
	}
	wsConns := make([]*websocket.Conn, numWS)
	wsEvents := make([]chan wsReadResult, numWS)
	var wsReadersWG sync.WaitGroup
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/telemetry/ws"
	for i := range numWS {
		ticket := issueWSTicketTB(b, h, fmt.Sprintf("bench-ws-%d", i))
		conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket." + ticket}})
		if err != nil {
			b.Fatal(err)
		}
		wsConns[i] = conn
		ch := make(chan wsReadResult, 16)
		wsEvents[i] = ch
		// Keep a reader active immediately after Dial so coder/websocket
		// continuously services server Ping frames across setup and b.N barriers.
		wsReadersWG.Add(1)
		go func(c *websocket.Conn, out chan<- wsReadResult) {
			defer wsReadersWG.Done()
			for {
				if _, _, err := c.Read(ctx); err != nil {
					select {
					case out <- wsReadResult{err: err}:
					case <-ctx.Done():
					}
					return
				}
				select {
				case out <- wsReadResult{}:
				case <-ctx.Done():
					return
				}
			}
		}(conn, ch)
	}
	defer func() {
		for _, conn := range wsConns {
			_ = conn.CloseNow()
		}
		wsReadersWG.Wait()
	}()

	time.Sleep(2 * pollInterval)
	scansStart := entities.scans.Load()
	b.ResetTimer()
	for i := 1; i <= b.N; i++ {
		id := fmt.Sprintf("evt_%06d", i)
		putTestEvent(b, entities, id, "bench.event")
		var wg sync.WaitGroup
		errCh := make(chan error, numSSE+numWS)
		for _, r := range sseReaders {
			wg.Add(1)
			go func(rd *bufio.Reader) {
				defer wg.Done()
				if _, _, err := readSSEEventID(rd); err != nil {
					errCh <- err
				}
			}(r)
		}
		for _, ch := range wsEvents {
			wg.Add(1)
			go func(evCh <-chan wsReadResult) {
				defer wg.Done()
				select {
				case res := <-evCh:
					if res.err != nil {
						errCh <- res.err
					}
				case <-ctx.Done():
					errCh <- ctx.Err()
				}
			}(ch)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	scansTotal := entities.scans.Load() - scansStart
	b.ReportMetric(float64(scansTotal)/float64(max(b.N, 1)), "scans/event")
}

func TestEventHubLiveWSStaysAliveAcrossIdlePingWindowAndBurst(t *testing.T) {
	const (
		pollInterval = 10 * time.Millisecond
		numWS        = 8
	)
	srv, entities, h := newHubTestServer(t, 20, pollInterval, 128)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	type wsFrame struct {
		payload string
		err     error
	}
	wsConns := make([]*websocket.Conn, numWS)
	wsFrames := make([]chan wsFrame, numWS)
	var readersWG sync.WaitGroup
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/telemetry/ws"
	for i := range numWS {
		ticket := issueWSTicketTB(t, h, fmt.Sprintf("ping-alive-ws-%d", i))
		conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket." + ticket}})
		if err != nil {
			t.Fatalf("dial ws %d: %v", i, err)
		}
		wsConns[i] = conn
		ch := make(chan wsFrame, 8)
		wsFrames[i] = ch
		readersWG.Add(1)
		go func(c *websocket.Conn, out chan<- wsFrame) {
			defer readersWG.Done()
			for {
				_, raw, err := c.Read(ctx)
				if err != nil {
					select {
					case out <- wsFrame{err: err}:
					case <-ctx.Done():
					}
					return
				}
				select {
				case out <- wsFrame{payload: string(raw)}:
				case <-ctx.Done():
					return
				}
			}
		}(conn, ch)
	}
	defer func() {
		for _, conn := range wsConns {
			_ = conn.CloseNow()
		}
		readersWG.Wait()
	}()

	// Wait longer than telemetryWSIOTimeout(pollInterval) (50ms) so multiple
	// server-side Ping/Pong cycles must succeed before any event is published.
	time.Sleep(2 * telemetryWSIOTimeout(pollInterval))

	for i := 1; i <= 5; i++ {
		wantID := fmt.Sprintf("evt_ping_%04d", i)
		putTestEvent(t, entities, wantID, "ping.alive")
		for idx, ch := range wsFrames {
			select {
			case frame := <-ch:
				if frame.err != nil {
					t.Fatalf("ws %d failed on %s: %v", idx, wantID, frame.err)
				}
				if !strings.Contains(frame.payload, wantID) {
					t.Fatalf("ws %d payload = %s, want %s", idx, frame.payload, wantID)
				}
			case <-ctx.Done():
				t.Fatalf("ws %d timed out waiting for %s: %v", idx, wantID, ctx.Err())
			}
		}
	}
}

func TestEventHubFilteredFirstDoesNotPoisonUnfilteredReplay(t *testing.T) {
	srv, entities, _ := newHubTestServer(t, 50, 15*time.Millisecond, 64)
	putTestEvent(t, entities, "evt_01", "job.queued")
	putTestEvent(t, entities, "evt_02", "attempt.completed")
	putTestEvent(t, entities, "evt_03", "job.queued")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	openSSE := func(rawURL string) (*http.Response, *bufio.Reader) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer ok")
		res, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status=%d, want 200", rawURL, res.StatusCode)
		}
		return res, bufio.NewReader(res.Body)
	}

	// 1) First client opens a filtered cursor-less SSE stream (?type=attempt.completed).
	filteredResp, filteredReader := openSSE(srv.URL + "/v1/telemetry/events/stream?type=attempt.completed")
	defer func() { _ = filteredResp.Body.Close() }()
	if id, _, err := readSSEEventID(filteredReader); err != nil || id != "evt_02" {
		t.Fatalf("filtered first event = (%q, %v), want evt_02", id, err)
	}

	// 2) Second client opens an unfiltered cursor-less SSE stream on the same hub.
	// It MUST replay all three historical events rather than only the filtered subset.
	unfilteredResp, unfilteredReader := openSSE(srv.URL + "/v1/telemetry/events/stream")
	defer func() { _ = unfilteredResp.Body.Close() }()
	var got []string
	for range 3 {
		id, _, err := readSSEEventID(unfilteredReader)
		if err != nil {
			t.Fatalf("unfiltered replay read failed after %v: %v", got, err)
		}
		got = append(got, id)
	}
	want := []string{"evt_01", "evt_02", "evt_03"}
	if !slicesEqual(got, want) {
		t.Fatalf("unfiltered replay after filtered-first = %v, want %v", got, want)
	}
}

func TestEventHubEnsurePrimedAndLiveWSUseO1ArrivalSeqWithoutCanonicalScan(t *testing.T) {
	srv, entities, h := newHubTestServer(t, 20, 15*time.Millisecond, 64)
	for i := 1; i <= 50; i++ {
		putTestEvent(t, entities, fmt.Sprintf("evt_%04d", i), "job.queued")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	entities.scans.Store(0)

	// Opening a live-only WebSocket (no cursor) must prime in O(1) via
	// LatestEventArrivalSeq without scanning canonical history before Accept.
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/telemetry/ws"
	ticket := issueWSTicketTB(t, h, "o1-prime-ws")
	conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket." + ticket}})
	if err != nil {
		t.Fatalf("dial live WS: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()

	if scans := entities.scans.Load(); scans != 0 {
		t.Fatalf("live WS handshake triggered %d canonical scans, want 0", scans)
	}

	// Live events inserted after handshake must still be delivered, including lower-sorting IDs.
	putTestEvent(t, entities, "evt_0000_live", "job.queued")
	_, raw, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("live WS read after O(1) prime: %v", err)
	}
	if !strings.Contains(string(raw), "evt_0000_live") {
		t.Fatalf("unexpected live WS payload: %s", raw)
	}
}

func TestRingAfterLockedReplaysOutOfOrderHigherIDAndFallsBackOnEvictedHigherID(t *testing.T) {
	newSvc := func(entities *countingSyncEntities) *Service {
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
		return svc
	}

	// Case 1: Ring covers prefix and contains out-of-order arrivals [evt_0009, evt_0003].
	// Resuming at evt_0003 must replay evt_0009 instead of omitting it.
	entities := newCountingSyncEntities()
	hub := newEventHub(newSvc(entities), 8, 16)
	defer func() { _ = hub.Close() }()

	liveSub, _, err := hub.subscribeLive(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer liveSub.Unsubscribe()

	hub.publishItems([]rawEvent{
		{ID: "evt_0009", Type: "out.of.order", Raw: []byte(`{"id":"evt_0009","type":"out.of.order"}`)},
		{ID: "evt_0003", Type: "out.of.order", Raw: []byte(`{"id":"evt_0003","type":"out.of.order"}`)},
	})

	reSub, missed, ok, err := hub.trySubscribeFromRing("evt_0003")
	if err != nil || !ok {
		t.Fatalf("trySubscribeFromRing(evt_0003) ok=%v err=%v, want ok=true err=nil", ok, err)
	}
	defer reSub.Unsubscribe()
	if len(missed) != 1 || missed[0].ID != "evt_0009" {
		t.Fatalf("ring missed after evt_0003 = %+v, want [evt_0009]", missed)
	}

	// Case 2: Ring capacity=2 evicts evt_0009 when evt_0004 arrives.
	// Resuming at evt_0003 must fall back to Valkey scan (ok=false) because evt_0009 > evt_0003 was evicted.
	hubSmall := newEventHub(newSvc(newCountingSyncEntities()), 2, 16)
	defer func() { _ = hubSmall.Close() }()

	liveSub2, _, err := hubSmall.subscribeLive(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer liveSub2.Unsubscribe()

	hubSmall.publishItems([]rawEvent{
		{ID: "evt_0009", Type: "out.of.order", Raw: []byte(`{"id":"evt_0009","type":"out.of.order"}`)},
		{ID: "evt_0003", Type: "out.of.order", Raw: []byte(`{"id":"evt_0003","type":"out.of.order"}`)},
		{ID: "evt_0004", Type: "out.of.order", Raw: []byte(`{"id":"evt_0004","type":"out.of.order"}`)},
	})

	if _, _, ok, err := hubSmall.trySubscribeFromRing("evt_0003"); err != nil || ok {
		t.Fatalf("trySubscribeFromRing(evt_0003) after evicting evt_0009: ok=%v err=%v, want ok=false err=nil", ok, err)
	}
}

func TestArrivalPrimedCatchUpDoesNotDuplicateConcurrentIngestion(t *testing.T) {
	entities := newCountingSyncEntities()
	putTestEvent(t, entities, "evt_0001", "seed")

	svc, err := NewService(Config{
		PageLimit:                   20,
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

	// 1) Attach an existing live subscriber via O(1) arrival priming (arrivalSeq=1).
	liveSub, _, err := hub.subscribeLiveAtArrival(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer liveSub.Unsubscribe()

	// 2) Concurrent ingestion inserts evt_0002 (arrivalSeq=2) before the poller ticks.
	putTestEvent(t, entities, "evt_0002", "concurrent.write")

	// 3) A second client catches up from cursor=evt_0001, reads evt_0002 from Valkey,
	//    and attaches via attachAfterCatchup.
	state := newCatchUpState("evt_0001", hub.ringCapacity(), hub.maxSeenCapacity(), hub.maxSkipCapacity(), false, hub.currentNextSeq())
	page, err := svc.scanRawEvents(context.Background(), "evt_0001")
	if err != nil {
		t.Fatal(err)
	}
	state.recordPage(page.Items)
	if len(page.Items) != 1 || page.Items[0].ID != "evt_0002" {
		t.Fatalf("catch-up page = %+v, want [evt_0002]", page.Items)
	}
	catchUpSub, bridge, needsMore, err := hub.attachAfterCatchup("evt_0002", &state)
	if err != nil || needsMore {
		t.Fatalf("attachAfterCatchup: needsMore=%v err=%v", needsMore, err)
	}
	defer catchUpSub.Unsubscribe()
	if len(bridge) != 0 {
		t.Fatalf("unexpected bridge items: %+v", bridge)
	}

	// 4) Now the poller runs and sees evt_0002 (arrivalSeq=2), followed by a new live evt_0003 (arrivalSeq=3).
	if !hub.pollOnce(context.Background()) {
		t.Fatal("first pollOnce returned false")
	}
	putTestEvent(t, entities, "evt_0003", "post.attach")
	if !hub.pollOnce(context.Background()) {
		t.Fatal("second pollOnce returned false")
	}

	// Existing live subscriber MUST receive both evt_0002 and evt_0003.
	for _, wantID := range []string{"evt_0002", "evt_0003"} {
		select {
		case msg := <-liveSub.ch:
			if msg.event.ID != wantID {
				t.Fatalf("liveSub got %q, want %q", msg.event.ID, wantID)
			}
		case <-time.After(time.Second):
			t.Fatalf("liveSub timed out waiting for %q", wantID)
		}
	}

	// Catch-up subscriber already wrote evt_0002 during catch-up, so its first live frame MUST be evt_0003 (no duplicate evt_0002).
	select {
	case msg := <-catchUpSub.ch:
		if msg.event.ID != "evt_0003" {
			t.Fatalf("catchUpSub first live event = %q, want evt_0003 (evt_0002 must not duplicate)", msg.event.ID)
		}
	case <-time.After(time.Second):
		t.Fatal("catchUpSub timed out waiting for evt_0003")
	}
}

func TestUnfilteredCatchUpWithActivePollerBridgesLowerIDOutOfOrderEvent(t *testing.T) {
	entities := newCountingSyncEntities()
	putTestEvent(t, entities, "evt_0010", "seed")

	svc, err := NewService(Config{
		PageLimit:                   20,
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

	liveSub, _, err := hub.subscribeLiveAtArrival(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer liveSub.Unsubscribe()

	// Start unfiltered catch-up from cursor=evt_0010 while the poller is active.
	state := newCatchUpState("evt_0010", hub.ringCapacity(), hub.maxSeenCapacity(), hub.maxSkipCapacity(), false, hub.currentNextSeq())

	// During the catch-up scan, a lower-sorting event arrives and is polled into the ring.
	putTestEvent(t, entities, "evt_0002", "out.of.order")
	if !hub.pollOnce(context.Background()) {
		t.Fatal("pollOnce returned false")
	}

	// Unfiltered scan from cursor=evt_0010 returns no items, then attaches.
	page, err := svc.scanRawEvents(context.Background(), "evt_0010")
	if err != nil {
		t.Fatal(err)
	}
	state.recordPage(page.Items)
	catchUpSub, bridge, needsMore, err := hub.attachAfterCatchup("evt_0010", &state)
	if err != nil || needsMore {
		t.Fatalf("attachAfterCatchup: needsMore=%v err=%v", needsMore, err)
	}
	defer catchUpSub.Unsubscribe()

	if len(bridge) != 1 || bridge[0].ID != "evt_0002" {
		t.Fatalf("bridge = %+v, want [evt_0002]", bridge)
	}
}

func TestCatchUpSkipIDsBoundedAndClearedAfterArrivalCatchUp(t *testing.T) {
	entities := newCountingSyncEntities()
	for i := 1; i <= 40; i++ {
		putTestEvent(t, entities, fmt.Sprintf("evt_%04d", i), "hist")
	}

	svc, err := NewService(Config{
		PageLimit:                   50,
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
	hub := newEventHub(svc, 4, 16) // maxSkipCapacity == 16
	defer func() { _ = hub.Close() }()

	liveSub, _, err := hub.subscribeLiveAtArrival(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer liveSub.Unsubscribe()

	// Add one more event not yet polled by the active poller.
	putTestEvent(t, entities, "evt_0041", "pending")

	state := newCatchUpState("", hub.ringCapacity(), hub.maxSeenCapacity(), hub.maxSkipCapacity(), false, hub.currentNextSeq())
	page, err := svc.scanRawEvents(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	state.recordPage(page.Items)
	if len(state.sentIDs) > hub.maxSkipCapacity() {
		t.Fatalf("len(state.sentIDs)=%d exceeds maxSkipCapacity=%d", len(state.sentIDs), hub.maxSkipCapacity())
	}
	endSeq, hasEnd, err := hub.snapshotArrivalSeq(context.Background())
	if err != nil || !hasEnd {
		t.Fatalf("snapshotArrivalSeq=(%d, %v, %v)", endSeq, hasEnd, err)
	}
	state.endArrivalSeq = endSeq
	state.hasEndArrival = hasEnd

	sub, _, needsMore, err := hub.attachAfterCatchup("evt_0041", &state)
	if err != nil || needsMore {
		t.Fatalf("attachAfterCatchup: needsMore=%v err=%v", needsMore, err)
	}
	defer sub.Unsubscribe()

	hub.mu.Lock()
	initialSkipLen := len(sub.skipIDs)
	hub.mu.Unlock()
	if initialSkipLen == 0 || initialSkipLen > hub.maxSkipCapacity() {
		t.Fatalf("initial sub.skipIDs len=%d, want 1..%d", initialSkipLen, hub.maxSkipCapacity())
	}

	// Once the poller advances past endArrivalSeq, sub.skipIDs must be cleared completely.
	if !hub.pollOnce(context.Background()) {
		t.Fatal("pollOnce returned false")
	}
	hub.mu.Lock()
	remainingSkip := len(sub.skipIDs)
	hub.mu.Unlock()
	if remainingSkip != 0 {
		t.Fatalf("sub.skipIDs len after arrival catch-up = %d, want 0", remainingSkip)
	}
}

func TestLiveWSDisconnectIngestReconnectDoesNotReplayIdleBacklog(t *testing.T) {
	srv, entities, h := newHubTestServer(t, 20, 15*time.Millisecond, 64)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/telemetry/ws"

	// 1) Connect first live WS (no cursor) and disconnect so the hub poller stops.
	ticket1 := issueWSTicketTB(t, h, "idle-ws-1")
	conn1, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket." + ticket1}})
	if err != nil {
		t.Fatalf("dial ws1: %v", err)
	}
	putTestEvent(t, entities, "evt_0001_before_disconnect", "job.queued")
	if _, raw, err := conn1.Read(ctx); err != nil || !strings.Contains(string(raw), "evt_0001_before_disconnect") {
		t.Fatalf("ws1 read = (%s, %v)", raw, err)
	}
	_ = conn1.Close(websocket.StatusNormalClosure, "bye")

	// Wait briefly for server-side unsubscribe to stop the poller.
	time.Sleep(50 * time.Millisecond)

	// 2) Ingest idle-backlog events while zero subscribers are connected.
	putTestEvent(t, entities, "evt_0002_idle_backlog", "job.queued")
	putTestEvent(t, entities, "evt_0003_idle_backlog", "job.queued")

	// 3) Reconnect a live-only WS (no cursor) and emit a new live event.
	ticket2 := issueWSTicketTB(t, h, "idle-ws-2")
	conn2, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket." + ticket2}})
	if err != nil {
		t.Fatalf("dial ws2: %v", err)
	}
	defer func() { _ = conn2.CloseNow() }()

	putTestEvent(t, entities, "evt_0004_live_after_reconnect", "job.queued")
	_, raw, err := conn2.Read(ctx)
	if err != nil {
		t.Fatalf("ws2 read: %v", err)
	}
	if !strings.Contains(string(raw), "evt_0004_live_after_reconnect") {
		t.Fatalf("ws2 first event replayed idle backlog: %s", raw)
	}
}

func TestArrivalPrimedHubServesCursorReconnectFromRingWithoutScan(t *testing.T) {
	entities := newCountingSyncEntities()
	for i := 1; i <= 5; i++ {
		putTestEvent(t, entities, fmt.Sprintf("evt_%04d", i), "preexisting")
	}

	svc, err := NewService(Config{
		PageLimit:                   20,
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

	// Prime via arrival/WS path on a server with preexisting history.
	liveSub, _, err := hub.subscribeLiveAtArrival(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer liveSub.Unsubscribe()

	// Ingest live events and poll them into the ring.
	putTestEvent(t, entities, "evt_0006", "live")
	putTestEvent(t, entities, "evt_0007", "live")
	if !hub.pollOnce(context.Background()) {
		t.Fatal("pollOnce returned false")
	}

	entities.scans.Store(0)
	reSub, missed, ok, err := hub.trySubscribeFromRing("evt_0006")
	if err != nil || !ok {
		t.Fatalf("trySubscribeFromRing(evt_0006) = (ok=%v, err=%v), want (true, nil)", ok, err)
	}
	defer reSub.Unsubscribe()
	if len(missed) != 1 || missed[0].ID != "evt_0007" {
		t.Fatalf("missed after evt_0006 = %+v, want [evt_0007]", missed)
	}
	if scans := entities.scans.Load(); scans != 0 {
		t.Fatalf("ring fastpath triggered %d scans, want 0", scans)
	}

	// Safety check: a lower-sorting live event (< preexisting evt_0005) must NOT
	// be served from the ring because preexisting evt_0001..evt_0005 are not in the ring.
	putTestEvent(t, entities, "evt_0000_low", "live")
	if !hub.pollOnce(context.Background()) {
		t.Fatal("pollOnce low returned false")
	}
	if _, _, ok, err := hub.trySubscribeFromRing("evt_0000_low"); err != nil || ok {
		t.Fatalf("trySubscribeFromRing(evt_0000_low) = (ok=%v, err=%v), want (false, nil)", ok, err)
	}
}
