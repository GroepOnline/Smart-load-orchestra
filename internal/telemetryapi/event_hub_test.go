package telemetryapi

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
)

type countingSyncEntities struct {
	*syncMemEntities
	scans        atomic.Int64
	arrivalScans atomic.Int64
	arrivalTick  chan struct{}
}

func newCountingSyncEntities() *countingSyncEntities {
	return &countingSyncEntities{
		syncMemEntities: newSyncMemEntities(),
		arrivalTick:     make(chan struct{}, 1),
	}
}

func (c *countingSyncEntities) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	c.scans.Add(1)
	return c.syncMemEntities.Scan(ctx, kind, cursor, limit)
}

func (c *countingSyncEntities) ScanEventArrivals(ctx context.Context, afterSeq int64, limit int) ([]string, int64, error) {
	c.arrivalScans.Add(1)
	if c.arrivalTick != nil {
		select {
		case c.arrivalTick <- struct{}{}:
		default:
		}
	}
	return c.syncMemEntities.ScanEventArrivals(ctx, afterSeq, limit)
}

func waitForArrivalScans(ctx context.Context, tb testing.TB, entities *countingSyncEntities, target int64) {
	tb.Helper()
	for entities.arrivalScans.Load() < target {
		select {
		case <-entities.arrivalTick:
		case <-ctx.Done():
			tb.Fatalf("timed out waiting for arrival scans >= %d (got %d): %v", target, entities.arrivalScans.Load(), ctx.Err())
		}
	}
}

type syncMemTickets struct {
	mu    sync.Mutex
	inner memTickets
}

func (m *syncMemTickets) Issue(ctx context.Context, subject string, ttl time.Duration) (TicketRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.inner.Issue(ctx, subject, ttl)
}

func (m *syncMemTickets) Consume(ctx context.Context, token string) (TicketRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.inner.Consume(ctx, token)
}

type syncMemIdem struct {
	mu    sync.Mutex
	inner memIdem
}

func (m *syncMemIdem) Begin(ctx context.Context, tenantID, scopedKey, reqHash, resourceID, poolID string, ttl time.Duration) (redisstore.IdempotencyRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.inner.Begin(ctx, tenantID, scopedKey, reqHash, resourceID, poolID, ttl)
}

func (m *syncMemIdem) Commit(ctx context.Context, tenantID, scopedKey, reqHash string, status int, etag string, body []byte, ttl time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.inner.Commit(ctx, tenantID, scopedKey, reqHash, status, etag, body, ttl)
}

func (m *syncMemIdem) Abort(ctx context.Context, tenantID, scopedKey, reqHash string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.inner.Abort(ctx, tenantID, scopedKey, reqHash)
}

func newHubTestServer(tb testing.TB, pageLimit int, pollInterval time.Duration, ringCapacity int) (*httptest.Server, *countingSyncEntities, http.Handler) {
	tb.Helper()
	entities := newCountingSyncEntities()
	svc, err := NewService(Config{
		PageLimit:                   pageLimit,
		MaxFilteredEventScanBatches: 16,
		TicketTTL:                   time.Minute,
		TicketTenant:                "telemetry",
		StreamPollInterval:          pollInterval,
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
		tb.Fatal(err)
	}
	authenticator := auth.AuthenticatorFunc(func(ctx context.Context, r *http.Request, token string) (*auth.Principal, error) {
		if token != "ok" {
			return nil, errors.New("bad token")
		}
		return &auth.Principal{Subject: "tester", Scopes: []string{"control:read", "control:write", "control:approve"}, Method: auth.MethodIntrospection}, nil
	})
	h, err := NewHandler(
		svc,
		authenticator,
		telemetry.Config{RingCapacity: ringCapacity},
		controlhttp.ScopePolicy{Read: []string{"control:read"}, Write: []string{"control:write"}, Approve: []string{"control:approve"}},
	)
	if err != nil {
		tb.Fatal(err)
	}
	if closer, ok := h.(io.Closer); ok {
		tb.Cleanup(func() { _ = closer.Close() })
	}
	srv := httptest.NewServer(h)
	tb.Cleanup(srv.Close)
	return srv, entities, h
}

func putTestEvent(tb testing.TB, entities *countingSyncEntities, id, eventType string) {
	tb.Helper()
	raw, err := json.Marshal(domain.Event{
		Envelope: envelope(id),
		Type:     eventType,
		Shard:    1,
		Data:     map[string]any{"event_id": id},
	})
	if err != nil {
		tb.Fatal(err)
	}
	if err := entities.Create(context.Background(), domain.KindEvent, raw); err != nil {
		tb.Fatal(err)
	}
}

func issueWSTicketTB(tb testing.TB, h http.Handler, idemKey string) string {
	tb.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/telemetry/ws-tickets", nil)
	req.Header.Set("Authorization", "Bearer ok")
	req.Header.Set("Idempotency-Key", idemKey)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		tb.Fatalf("ticket status=%d body=%s", rec.Code, rec.Body.String())
	}
	var ticket struct {
		Ticket string `json:"ticket"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &ticket); err != nil {
		tb.Fatal(err)
	}
	return ticket.Ticket
}

func readSSEEventID(r *bufio.Reader) (string, string, error) {
	var id, evType string
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return "", "", err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if id != "" || evType != "" {
				return id, evType, nil
			}
			continue
		}
		if strings.HasPrefix(line, "id: ") {
			id = strings.TrimPrefix(line, "id: ")
		} else if strings.HasPrefix(line, "event: ") {
			evType = strings.TrimPrefix(line, "event: ")
		}
	}
}

func TestEventHubSharedPolling50ConcurrentClients(t *testing.T) {
	const (
		numSSE       = 25
		numWS        = 25
		pollInterval = 25 * time.Millisecond
	)
	srv, entities, h := newHubTestServer(t, 20, pollInterval, 256)
	putTestEvent(t, entities, "evt_0001", "seed.initial")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sseReaders := make([]*bufio.Reader, numSSE)
	sseBodies := make([]io.ReadCloser, numSSE)
	for i := range numSSE {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/telemetry/events/stream?cursor=evt_0001", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer ok")
		res, err := srv.Client().Do(req)
		if err != nil {
			t.Fatalf("sse[%d] connect: %v", i, err)
		}
		sseBodies[i] = res.Body
		sseReaders[i] = bufio.NewReader(res.Body)
	}
	defer func() {
		for _, body := range sseBodies {
			_ = body.Close()
		}
	}()

	wsConns := make([]*websocket.Conn, numWS)
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/telemetry/ws"
	for i := range numWS {
		ticket := issueWSTicketTB(t, h, fmt.Sprintf("ws-50-%d", i))
		conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket." + ticket}})
		if err != nil {
			t.Fatalf("ws[%d] dial: %v", i, err)
		}
		wsConns[i] = conn
	}
	defer func() {
		for _, conn := range wsConns {
			_ = conn.CloseNow()
		}
	}()

	// Start readers immediately so WebSocket clients answer server Ping frames.
	var wg sync.WaitGroup
	errCh := make(chan error, numSSE+numWS)
	for i, reader := range sseReaders {
		wg.Add(1)
		go func(idx int, r *bufio.Reader) {
			defer wg.Done()
			for want := 2; want <= 4; want++ {
				id, _, err := readSSEEventID(r)
				if err != nil {
					errCh <- fmt.Errorf("sse[%d] read: %w", idx, err)
					return
				}
				wantID := fmt.Sprintf("evt_%04d", want)
				if id != wantID {
					errCh <- fmt.Errorf("sse[%d] got %q, want %q", idx, id, wantID)
					return
				}
			}
		}(i, reader)
	}
	for i, conn := range wsConns {
		wg.Add(1)
		go func(idx int, c *websocket.Conn) {
			defer wg.Done()
			readCtx, readCancel := context.WithTimeout(ctx, 2*time.Second)
			defer readCancel()
			for want := 2; want <= 4; want++ {
				_, raw, err := c.Read(readCtx)
				if err != nil {
					errCh <- fmt.Errorf("ws[%d] read: %w", idx, err)
					return
				}
				var meta struct {
					ID string `json:"id"`
				}
				if err := json.Unmarshal(raw, &meta); err != nil {
					errCh <- fmt.Errorf("ws[%d] decode: %w", idx, err)
					return
				}
				wantID := fmt.Sprintf("evt_%04d", want)
				if meta.ID != wantID {
					errCh <- fmt.Errorf("ws[%d] got %q, want %q", idx, meta.ID, wantID)
					return
				}
			}
		}(i, conn)
	}

	// Wait one poll interval so all 50 clients are settled in steady-state live delivery.
	time.Sleep(pollInterval)
	scansBefore := entities.scans.Load()

	// Emit 3 live events across ~4 poll intervals.
	for i := 2; i <= 4; i++ {
		putTestEvent(t, entities, fmt.Sprintf("evt_%04d", i), "live.broadcast")
		time.Sleep(pollInterval)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Regression guard: with 50 concurrent clients over ~4 poll intervals, per-client
	// polling would execute ~200+ Scans; shared O(1) polling executes ~4-15 Scans.
	scansDuring := entities.scans.Load() - scansBefore
	if scansDuring > 25 {
		t.Fatalf("expected O(1) shared Entities.Scan calls for 50 clients, got %d", scansDuring)
	}
}

func TestWebSocketDefaultLiveTailSkipsHistory(t *testing.T) {
	srv, entities, h := newHubTestServer(t, 20, 20*time.Millisecond, 64)
	for i := 1; i <= 5; i++ {
		putTestEvent(t, entities, fmt.Sprintf("evt_%04d", i), "historical.event")
	}

	ticket := issueWSTicketTB(t, h, "ws-live-tail")
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/telemetry/ws"
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket." + ticket}})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()

	// Emit a new event after the WebSocket connects without a cursor.
	putTestEvent(t, entities, "evt_0006", "live.only")
	_, raw, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read live event: %v", err)
	}
	var meta struct {
		ID   string `json:"id"`
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &meta); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if meta.ID != "evt_0006" || meta.Type != "live.only" {
		t.Fatalf("first WS event = %+v, want evt_0006 (historical events must not replay)", meta)
	}
}

func TestReconnectWithinRingBufferSkipsValkeyScan(t *testing.T) {
	// Long poll interval ensures background poller does not fire during reconnect assertions.
	srv, entities, h := newHubTestServer(t, 20, 5*time.Second, 64)
	for i := 1; i <= 5; i++ {
		putTestEvent(t, entities, fmt.Sprintf("evt_%04d", i), "ring.event")
	}

	// Prime the hub via one initial SSE connection and wait until evt_0005 is
	// delivered so the ring buffer is guaranteed to be populated before measuring.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	primeReq, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/telemetry/events/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	primeReq.Header.Set("Authorization", "Bearer ok")
	primeRes, err := srv.Client().Do(primeReq)
	if err != nil {
		t.Fatalf("prime sse: %v", err)
	}
	defer func() { _ = primeRes.Body.Close() }()
	primeReader := bufio.NewReader(primeRes.Body)
	for want := 1; want <= 5; want++ {
		id, _, err := readSSEEventID(primeReader)
		if err != nil {
			t.Fatalf("prime read %d: %v", want, err)
		}
		if id != fmt.Sprintf("evt_%04d", want) {
			t.Fatalf("prime event = %q, want evt_%04d", id, want)
		}
	}
	wsBase := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/telemetry/ws"

	scansBefore := entities.scans.Load()

	// 1. Reconnect via SSE with cursor=evt_0002 (inside ring buffer).
	sseReq, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/telemetry/events/stream?cursor=evt_0002", nil)
	if err != nil {
		t.Fatal(err)
	}
	sseReq.Header.Set("Authorization", "Bearer ok")
	sseRes, err := srv.Client().Do(sseReq)
	if err != nil {
		t.Fatalf("sse reconnect: %v", err)
	}
	defer func() { _ = sseRes.Body.Close() }()
	reader := bufio.NewReader(sseRes.Body)
	for want := 3; want <= 5; want++ {
		id, _, err := readSSEEventID(reader)
		if err != nil {
			t.Fatalf("sse read %d: %v", want, err)
		}
		if id != fmt.Sprintf("evt_%04d", want) {
			t.Fatalf("sse event = %q, want evt_%04d", id, want)
		}
	}

	// 2. Reconnect via WebSocket with cursor=evt_0002 (inside ring buffer).
	wsTicket := issueWSTicketTB(t, h, "ws-ring-reconnect")
	wsConn, _, err := websocket.Dial(ctx, wsBase+"?cursor=evt_0002", &websocket.DialOptions{Subprotocols: []string{"ticket." + wsTicket}})
	if err != nil {
		t.Fatalf("ws reconnect: %v", err)
	}
	defer func() { _ = wsConn.CloseNow() }()
	readCtx, readCancel := context.WithTimeout(ctx, time.Second)
	defer readCancel()
	for want := 3; want <= 5; want++ {
		_, raw, err := wsConn.Read(readCtx)
		if err != nil {
			t.Fatalf("ws read %d: %v", want, err)
		}
		var meta struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(raw, &meta); err != nil {
			t.Fatalf("ws decode: %v", err)
		}
		if meta.ID != fmt.Sprintf("evt_%04d", want) {
			t.Fatalf("ws event = %q, want evt_%04d", meta.ID, want)
		}
	}

	if got := entities.scans.Load(); got != scansBefore {
		t.Fatalf("ring-buffer reconnect triggered Valkey scan: before=%d after=%d", scansBefore, got)
	}
}

func TestOlderCursorUnthrottledCatchUpNoDuplicatesOrGaps(t *testing.T) {
	// Small PageLimit=5 and RingCapacity=4 with a long 2s poll interval:
	// 30 historical events span 6 pages. Sleeping between pages would take >=10s.
	const pollInterval = 2 * time.Second
	srv, entities, h := newHubTestServer(t, 5, pollInterval, 4)
	for i := 1; i <= 30; i++ {
		putTestEvent(t, entities, fmt.Sprintf("evt_%04d", i), "hist.event")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ticket := issueWSTicketTB(t, h, "ws-old-cursor")
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/telemetry/ws?cursor=evt_0001"
	started := time.Now()
	conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket." + ticket}})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()

	seen := make(map[string]bool, 29)
	for want := 2; want <= 30; want++ {
		_, raw, err := conn.Read(ctx)
		if err != nil {
			t.Fatalf("read %d: %v", want, err)
		}
		var meta struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(raw, &meta); err != nil {
			t.Fatalf("decode: %v", err)
		}
		wantID := fmt.Sprintf("evt_%04d", want)
		if seen[meta.ID] {
			t.Fatalf("duplicate event ID %q during catch-up", meta.ID)
		}
		seen[meta.ID] = true
		if meta.ID != wantID {
			t.Fatalf("event %d = %q, want %q", want, meta.ID, wantID)
		}
	}
	if elapsed := time.Since(started); elapsed >= pollInterval {
		t.Fatalf("multi-page catch-up took %v (>= pollInterval %v); expected unthrottled page drain", elapsed, pollInterval)
	}
}

func TestSlowConsumerDisconnectedWithoutBlockingOthers(t *testing.T) {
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
	hub := newEventHub(svc, 64, 4)
	defer func() { _ = hub.Close() }()

	fastSub, _, err := hub.subscribeLive(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer fastSub.Unsubscribe()

	slowSub, _, err := hub.subscribeLive(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer slowSub.Unsubscribe()

	fastReceived := make([]string, 0, 20)
	fastAck := make(chan struct{}, 20)
	fastDone := make(chan struct{})
	go func() {
		defer close(fastDone)
		for msg := range fastSub.ch {
			fastReceived = append(fastReceived, msg.event.ID)
			fastAck <- struct{}{}
			if len(fastReceived) == 20 {
				return
			}
		}
	}()

	for i := range 20 {
		id := fmt.Sprintf("evt_%04d", i+1)
		hub.broadcastBatch([]rawEvent{{
			ID:   id,
			Type: "burst",
			Raw:  []byte(`{"id":"` + id + `","type":"burst"}`),
		}})
		select {
		case <-fastAck:
		case <-time.After(time.Second):
			t.Fatalf("fast subscriber blocked on event %d/20", i+1)
		}
	}

	select {
	case <-fastDone:
	case <-time.After(time.Second):
		t.Fatal("fast subscriber goroutine did not exit after receiving 20 events")
	}
	if len(fastReceived) != 20 {
		t.Fatalf("fast subscriber received %d/20", len(fastReceived))
	}
	if fastSub.dropped.Load() {
		t.Fatal("expected fast subscriber not to be dropped")
	}
	if !slowSub.dropped.Load() {
		t.Fatal("expected slow subscriber to be marked dropped")
	}
	// Drain any buffered messages in slowSub.ch and confirm channel is closed.
	for range slowSub.ch {
	}
}

func TestEventHubPausesWhenIdleAndClosesCleanly(t *testing.T) {
	const pollInterval = 15 * time.Millisecond
	srv, entities, h := newHubTestServer(t, 20, pollInterval, 64)
	putTestEvent(t, entities, "evt_0001", "seed")

	ctx, cancel := context.WithCancel(context.Background())
	ticket := issueWSTicketTB(t, h, "ws-pause-1")
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/telemetry/ws"
	conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket." + ticket}})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	time.Sleep(2 * pollInterval)
	cancel()
	_ = conn.CloseNow()

	// Wait briefly for handler teardown, then confirm poller is paused (0 scans while idle).
	time.Sleep(2 * pollInterval)
	scansWhileIdle := entities.scans.Load()
	time.Sleep(4 * pollInterval)
	if got := entities.scans.Load(); got != scansWhileIdle {
		t.Fatalf("poller continued scanning while idle: before=%d after=%d", scansWhileIdle, got)
	}

	// Reconnect and verify io.Closer stops the hub and disconnects active stream cleanly.
	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	ticket2 := issueWSTicketTB(t, h, "ws-close-2")
	conn2, _, err := websocket.Dial(ctx2, wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket." + ticket2}})
	if err != nil {
		t.Fatalf("dial 2: %v", err)
	}
	defer func() { _ = conn2.CloseNow() }()

	closer, ok := h.(io.Closer)
	if !ok {
		t.Fatal("handler does not implement io.Closer")
	}
	if err := closer.Close(); err != nil {
		t.Fatalf("closer.Close: %v", err)
	}
	if _, _, err := conn2.Read(ctx2); err == nil {
		t.Fatal("expected WebSocket read error after hub Close()")
	}
	scansAfterClose := entities.scans.Load()
	time.Sleep(4 * pollInterval)
	if got := entities.scans.Load(); got != scansAfterClose {
		t.Fatalf("poller continued scanning after Close(): before=%d after=%d", scansAfterClose, got)
	}
}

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

	hub.broadcastBatch([]rawEvent{{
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
	hub.broadcastBatch(batch)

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
		tr.hub.broadcastBatch(burst)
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

func BenchmarkEventHub50Clients(b *testing.B) {
	const (
		numSSE       = 25
		numWS        = 25
		pollInterval = 10 * time.Millisecond
	)
	srv, entities, h := newHubTestServer(b, 20, pollInterval, 512)
	putTestEvent(b, entities, "evt_000000", "seed")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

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

	wsConns := make([]*websocket.Conn, numWS)
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/telemetry/ws"
	for i := range numWS {
		ticket := issueWSTicketTB(b, h, fmt.Sprintf("bench-ws-%d", i))
		conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket." + ticket}})
		if err != nil {
			b.Fatal(err)
		}
		wsConns[i] = conn
	}
	defer func() {
		for _, conn := range wsConns {
			_ = conn.CloseNow()
		}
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
		for _, c := range wsConns {
			wg.Add(1)
			go func(conn *websocket.Conn) {
				defer wg.Done()
				if _, _, err := conn.Read(ctx); err != nil {
					errCh <- err
				}
			}(c)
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

	hub.broadcastBatch([]rawEvent{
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

	hubSmall.broadcastBatch([]rawEvent{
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
				tr.hub.broadcastBatch(burst)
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
		tr.hub.broadcastBatch(burst)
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
			tr.hub.broadcastBatch(burst)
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
			tr.hub.broadcastBatch(burst)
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
