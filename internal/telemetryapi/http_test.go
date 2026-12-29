package telemetryapi

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/coder/websocket"
)

func authedHandler(t *testing.T, svc *Service) http.Handler {
	t.Helper()
	a := auth.AuthenticatorFunc(func(ctx context.Context, r *http.Request, token string) (*auth.Principal, error) {
		if token != "ok" {
			return nil, errors.New("bad token")
		}
		return &auth.Principal{Subject: "tester", Scopes: []string{"control:read", "control:write", "control:approve"}, Method: auth.MethodIntrospection}, nil
	})
	h, err := NewHandler(svc, a, telemetry.Config{}, controlhttp.ScopePolicy{Read: []string{"control:read"}, Write: []string{"control:write"}, Approve: []string{"control:approve"}})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func get(t *testing.T, h http.Handler, path string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest("GET", path, nil)
	req.Header.Set("Authorization", "Bearer ok")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestWriteProblemMappingsAndInternalDetail(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{ErrBadRequest, 400, "ERR_BAD_REQUEST"},
		{ErrUnauthorized, 401, "ERR_UNAUTHORIZED"},
		{ErrNotFound, 404, "ERR_NOT_FOUND"},
		{&http.MaxBytesError{Limit: 16}, 413, "ERR_BAD_REQUEST"},
		{ErrNotImplemented, 501, "ERR_NOT_IMPLEMENTED"},
		{ErrBadGateway, 502, "ERR_BAD_GATEWAY"},
		{redisstore.ErrIdempotencyInflight, 409, "ERR_IDEMPOTENCY_CONFLICT"},
		{redisstore.ErrIdempotencyMismatch, 422, "ERR_IDEMPOTENCY_MISMATCH"},
		{errors.New("store driver detail"), 500, "ERR_INTERNAL"},
	} {
		rec := httptest.NewRecorder()
		writeProblem(rec, tc.err)
		if rec.Code != tc.status || !strings.Contains(rec.Body.String(), tc.code) {
			t.Fatalf("%v status=%d body=%s", tc.err, rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
			t.Fatalf("%v Content-Type = %q; want application/problem+json", tc.err, got)
		}
		if tc.status == 500 && strings.Contains(rec.Body.String(), "store driver detail") {
			t.Fatalf("internal error detail leaked: %s", rec.Body.String())
		}
	}
	rec := httptest.NewRecorder()
	writeProblem(rec, badRequestDetail("limit must be between 1 and %d", 50))
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), `"detail":"limit must be between 1 and 50"`) {
		t.Fatalf("badRequestDetail status=%d body=%s", rec.Code, rec.Body.String())
	}
	recMasked := httptest.NewRecorder()
	writeProblem(recMasked, fmt.Errorf("%w: redisstore internal detail", ErrBadRequest))
	if recMasked.Code != http.StatusBadRequest || strings.Contains(recMasked.Body.String(), "redisstore internal detail") {
		t.Fatalf("wrapped internal ErrBadRequest leaked detail: status=%d body=%s", recMasked.Code, recMasked.Body.String())
	}
}

func TestHTTPEndpoints(t *testing.T) {
	svc, entities := env(t)
	seed(t, entities)
	h := authedHandler(t, svc)
	for path, want := range map[string]int{
		"/v1/telemetry/events":              200,
		"/v1/telemetry/audit":               200,
		"/v1/telemetry/ilb/insights":        200,
		"/v1/telemetry/ledger":              200,
		"/v1/telemetry/overview":            200,
		"/v1/telemetry/attempts/att_1/logs": 200,
	} {
		rec := get(t, h, path)
		if rec.Code != want {
			t.Fatalf("%s status=%d body=%s", path, rec.Code, rec.Body.String())
		}
	}
	server := httptest.NewServer(h)
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	reqSSE, err := http.NewRequestWithContext(ctx, "GET", server.URL+"/v1/telemetry/events/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	reqSSE.Header.Set("Authorization", "Bearer ok")
	res, err := server.Client().Do(reqSSE)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	buf := make([]byte, 4096)
	n, readErr := res.Body.Read(buf)
	cancel()
	if readErr != nil && n == 0 {
		t.Fatalf("sse read: %v", readErr)
	}
	body := string(buf[:n])
	if res.StatusCode != 200 || !strings.Contains(res.Header.Get("Content-Type"), "text/event-stream") || !strings.Contains(body, "event: attempt.offered") {
		t.Fatalf("bad SSE status=%d headers=%v body=%q", res.StatusCode, res.Header, body)
	}
	rec := get(t, h, "/v1/telemetry/attempts/missing/logs")
	if rec.Code != 404 {
		t.Fatalf("missing logs status=%d", rec.Code)
	}
	req := httptest.NewRequest("POST", "/v1/telemetry/dlq/sub_1/replay", strings.NewReader(`{"event_id":"evt_1"}`))
	req.Header.Set("Authorization", "Bearer ok")
	req.Header.Set("Idempotency-Key", "x")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 501 {
		t.Fatalf("dlq status=%d", rec.Code)
	}
	req = httptest.NewRequest("POST", "/v1/telemetry/ws-tickets", nil)
	req.Header.Set("Authorization", "Bearer ok")
	req.Header.Set("Idempotency-Key", "x")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("ticket status=%d body=%s", rec.Code, rec.Body.String())
	}
	firstBody := rec.Body.String()
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req)
	if rec2.Code != 200 || rec2.Body.String() != firstBody {
		t.Fatalf("ticket replay status=%d body=%s", rec2.Code, rec2.Body.String())
	}
	rec = get(t, h, "/v1/telemetry/ws")
	if rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Body.String(), "ERR_UNAUTHORIZED") {
		t.Fatalf("ws without ticket status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestHTTPAuthRequired(t *testing.T) {
	svc, entities := env(t)
	seed(t, entities)
	h := authedHandler(t, svc)
	req := httptest.NewRequest("GET", "/v1/telemetry/events", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 401 {
		t.Fatalf("unauthenticated status=%d", rec.Code)
	}
}

func TestTelemetryWebSocketConsumesTicketAndStreamsEvents(t *testing.T) {
	svc, entities := env(t)
	seed(t, entities)
	h := authedHandler(t, svc)
	req := httptest.NewRequest("POST", "/v1/telemetry/ws-tickets", nil)
	req.Header.Set("Authorization", "Bearer ok")
	req.Header.Set("Idempotency-Key", "ws-test")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("ticket status=%d body=%s", rec.Code, rec.Body.String())
	}
	var ticket struct {
		Ticket string `json:"ticket"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &ticket); err != nil {
		t.Fatal(err)
	}

	server := httptest.NewServer(h)
	defer server.Close()
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/telemetry/ws?cursor="
	conn, _, err := websocket.Dial(context.Background(), wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket." + ticket.Ticket}})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "test done") }()
	typ, raw, err := conn.Read(context.Background())
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if typ != websocket.MessageText || !strings.Contains(string(raw), "attempt.offered") {
		t.Fatalf("message type=%v body=%s", typ, raw)
	}

	if protocol, token, ok := websocketTicket(httptest.NewRequest("GET", "/", nil)); protocol != "" || token != "" || ok {
		t.Fatal("missing ticket accepted")
	}
}

type countingEntities struct {
	*memEntities
	scans atomic.Int64
}

func (c *countingEntities) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	c.scans.Add(1)
	return c.memEntities.Scan(ctx, kind, cursor, limit)
}

func issueTestWSTicket(t *testing.T, h http.Handler, idemKey string) string {
	t.Helper()
	req := httptest.NewRequest("POST", "/v1/telemetry/ws-tickets", nil)
	req.Header.Set("Authorization", "Bearer ok")
	req.Header.Set("Idempotency-Key", idemKey)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("ticket status=%d body=%s", rec.Code, rec.Body.String())
	}
	var ticket struct {
		Ticket string `json:"ticket"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &ticket); err != nil {
		t.Fatal(err)
	}
	return ticket.Ticket
}

func newTelemetryWSServer(t *testing.T, pollInterval time.Duration) (*httptest.Server, *countingEntities, http.Handler, <-chan struct{}) {
	t.Helper()
	entities := &countingEntities{memEntities: newMemEntities()}
	seed(t, entities.memEntities)
	svc, err := NewService(Config{
		PageLimit:                   2,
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
		Tickets:     &memTickets{},
		Idempotency: &memIdem{},
		Clock:       fixedClock{},
	})
	if err != nil {
		t.Fatal(err)
	}
	h := authedHandler(t, svc)
	done := make(chan struct{}, 1)
	wrapped := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if r.URL.Path == "/v1/telemetry/ws" {
				select {
				case done <- struct{}{}:
				default:
				}
			}
		}()
		h.ServeHTTP(w, r)
	})
	server := httptest.NewServer(wrapped)
	t.Cleanup(server.Close)
	return server, entities, h, done
}

func TestTelemetryWebSocketStopsPromptlyOnIdleClientClose(t *testing.T) {
	// Use a long poll interval so exit must come from CloseRead, not poll.C.
	server, entities, h, done := newTelemetryWSServer(t, 5*time.Second)
	ticket := issueTestWSTicket(t, h, "ws-idle-close")
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/telemetry/ws?cursor="
	conn, _, err := websocket.Dial(context.Background(), wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket." + ticket}})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if _, _, err := conn.Read(context.Background()); err != nil {
		t.Fatalf("read initial event: %v", err)
	}
	if err := conn.Close(websocket.StatusNormalClosure, "client closing while idle"); err != nil {
		t.Fatalf("close: %v", err)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("OpenTelemetryChannel did not stop promptly after idle client close")
	}
	afterExit := entities.scans.Load()
	time.Sleep(20 * time.Millisecond)
	if got := entities.scans.Load(); got != afterExit {
		t.Fatalf("poll loop continued after handler exit: before=%d after=%d", afterExit, got)
	}
}

func TestTelemetryWebSocketClosesUnresponsivePeerOnPingTimeout(t *testing.T) {
	server, entities, h, done := newTelemetryWSServer(t, 15*time.Millisecond)
	ticket := issueTestWSTicket(t, h, "ws-ping-timeout")
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/telemetry/ws"
	// Dial without reading so the peer never answers server Ping frames.
	conn, _, err := websocket.Dial(context.Background(), wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket." + ticket}})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("OpenTelemetryChannel did not stop promptly on unresponsive peer")
	}
	afterExit := entities.scans.Load()
	time.Sleep(45 * time.Millisecond)
	if got := entities.scans.Load(); got != afterExit {
		t.Fatalf("poll loop continued after ping timeout: before=%d after=%d", afterExit, got)
	}
}

type stallingWriteListener struct {
	net.Listener
	blockWrites *atomic.Bool
}

func (l *stallingWriteListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &stallingWriteConn{
		Conn:        conn,
		blockWrites: l.blockWrites,
		closed:      make(chan struct{}),
	}, nil
}

type stallingWriteConn struct {
	net.Conn
	blockWrites *atomic.Bool
	closed      chan struct{}
	closeOnce   sync.Once
	mu          sync.Mutex
	deadline    time.Time
	deadlineCh  chan struct{}
}

func (c *stallingWriteConn) SetDeadline(t time.Time) error {
	_ = c.SetWriteDeadline(t)
	return c.Conn.SetDeadline(t)
}

func (c *stallingWriteConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.deadline = t
	if c.deadlineCh != nil {
		close(c.deadlineCh)
		c.deadlineCh = nil
	}
	c.mu.Unlock()
	return c.Conn.SetWriteDeadline(t)
}

func (c *stallingWriteConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

func (c *stallingWriteConn) Write(p []byte) (int, error) {
	if !c.blockWrites.Load() {
		return c.Conn.Write(p)
	}
	for {
		c.mu.Lock()
		dl := c.deadline
		var dlCh chan struct{}
		if !dl.IsZero() {
			if !time.Now().Before(dl) {
				c.mu.Unlock()
				return 0, os.ErrDeadlineExceeded
			}
			dlCh = make(chan struct{})
			c.deadlineCh = dlCh
		}
		c.mu.Unlock()

		var timer *time.Timer
		var timerCh <-chan time.Time
		if !dl.IsZero() {
			timer = time.NewTimer(time.Until(dl))
			timerCh = timer.C
		}
		select {
		case <-c.closed:
			if timer != nil {
				timer.Stop()
			}
			return 0, net.ErrClosed
		case <-timerCh:
			return 0, os.ErrDeadlineExceeded
		case <-dlCh:
			if timer != nil {
				timer.Stop()
			}
		}
	}
}

func TestTelemetryWebSocketWriteTimeoutAndIOTimeoutBounds(t *testing.T) {
	if got := telemetryWSIOTimeout(20 * time.Millisecond); got != 100*time.Millisecond {
		t.Fatalf("telemetryWSIOTimeout(20ms) = %v, want 100ms", got)
	}
	if got := telemetryWSIOTimeout(math.MaxInt64); got != math.MaxInt64 {
		t.Fatalf("telemetryWSIOTimeout(MaxInt64) = %v, want MaxInt64", got)
	}
	var blockWrites atomic.Bool
	const writeTimeout = 50 * time.Millisecond
	type writeResult struct {
		err     error
		elapsed time.Duration
	}
	resCh := make(chan writeResult, 1)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			resCh <- writeResult{err: err}
			return
		}
		defer func() { _ = conn.CloseNow() }()
		raw, marshalErr := json.Marshal(map[string]any{"id": "evt_stalled", "type": "test", "pad": strings.Repeat("x", 1024)})
		if marshalErr != nil {
			resCh <- writeResult{err: marshalErr}
			return
		}
		ev := rawEvent{ID: "evt_stalled", Type: "test", Raw: raw}
		blockWrites.Store(true)
		start := time.Now()
		err = writeTelemetryEvent(r.Context(), conn, ev, writeTimeout)
		resCh <- writeResult{err: err, elapsed: time.Since(start)}
	}))
	srv.Listener = &stallingWriteListener{
		Listener:    srv.Listener,
		blockWrites: &blockWrites,
	}
	srv.Start()
	defer srv.Close()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	conn, _, err := websocket.Dial(context.Background(), wsURL, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()
	select {
	case res := <-resCh:
		if !errors.Is(res.err, context.DeadlineExceeded) {
			t.Fatalf("writeTelemetryEvent err = %v, want context.DeadlineExceeded", res.err)
		}
		if res.elapsed < writeTimeout/2 || res.elapsed > 2*time.Second {
			t.Fatalf("writeTelemetryEvent elapsed = %v, want bounded near %v", res.elapsed, writeTimeout)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("writeTelemetryEvent did not time out on stalled peer")
	}
}

func TestTelemetryWebSocketRejectsInvalidTicketsBeforeUpgrade(t *testing.T) {
	svc, entities := env(t)
	seed(t, entities)
	h := authedHandler(t, svc)
	server := httptest.NewServer(h)
	defer server.Close()
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/telemetry/ws"

	// Issue and consume one valid ticket so we can also verify replay rejection.
	req := httptest.NewRequest(http.MethodPost, "/v1/telemetry/ws-tickets", nil)
	req.Header.Set("Authorization", "Bearer ok")
	req.Header.Set("Idempotency-Key", "ws-replay-check")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("issue ticket status=%d body=%s", rec.Code, rec.Body.String())
	}
	var issued struct {
		Ticket string `json:"ticket"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &issued); err != nil {
		t.Fatal(err)
	}
	if err := svc.ConsumeTicket(context.Background(), issued.Ticket); err != nil {
		t.Fatalf("consume ticket: %v", err)
	}

	for _, tc := range []struct {
		name         string
		subprotocols []string
	}{
		{name: "missing ticket", subprotocols: nil},
		{name: "unknown ticket", subprotocols: []string{"ticket.unknown"}},
		{name: "reused ticket", subprotocols: []string{"ticket." + issued.Ticket}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, resp, err := websocket.Dial(context.Background(), wsURL, &websocket.DialOptions{Subprotocols: tc.subprotocols})
			if err == nil {
				_ = conn.Close(websocket.StatusNormalClosure, "unexpected upgrade")
				t.Fatal("expected pre-upgrade HTTP 401 rejection, got upgraded WebSocket")
			}
			if resp == nil {
				t.Fatalf("dial failed without HTTP response: %v", err)
			}
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("status=%d, want 401 (err=%v)", resp.StatusCode, err)
			}
			if got := resp.Header.Get("Content-Type"); !strings.Contains(got, "application/problem+json") {
				t.Fatalf("Content-Type=%q, want application/problem+json", got)
			}
		})
	}
}

func TestTelemetryScopeAuthorizationFailClosed(t *testing.T) {
	svc, entities := env(t)
	seed(t, entities)
	scopedPrincipal := func(scopes ...string) auth.Authenticator {
		return auth.AuthenticatorFunc(func(ctx context.Context, r *http.Request, token string) (*auth.Principal, error) {
			return &auth.Principal{Subject: "tester", Scopes: scopes, Method: auth.MethodIntrospection}, nil
		})
	}
	policy := controlhttp.ScopePolicy{Read: []string{"control:read"}, Write: []string{"control:write"}, Approve: []string{"control:approve"}}

	readOnly, err := NewHandler(svc, scopedPrincipal("control:read"), telemetry.Config{}, policy)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("POST", "/v1/telemetry/ws-tickets", nil)
	req.Header.Set("Authorization", "Bearer ok")
	req.Header.Set("Idempotency-Key", "scope-test")
	rec := httptest.NewRecorder()
	readOnly.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "ERR_FORBIDDEN") {
		t.Fatalf("read-only mutation status=%d body=%s", rec.Code, rec.Body.String())
	}

	writeOnly, err := NewHandler(svc, scopedPrincipal("control:write"), telemetry.Config{}, policy)
	if err != nil {
		t.Fatal(err)
	}
	req = httptest.NewRequest("GET", "/v1/telemetry/events", nil)
	req.Header.Set("Authorization", "Bearer ok")
	rec = httptest.NewRecorder()
	writeOnly.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "ERR_FORBIDDEN") {
		t.Fatalf("write-only read status=%d body=%s", rec.Code, rec.Body.String())
	}
	req = httptest.NewRequest("POST", "/v1/telemetry/ws-tickets", nil)
	req.Header.Set("Authorization", "Bearer ok")
	req.Header.Set("Idempotency-Key", "write-only-ticket")
	rec = httptest.NewRecorder()
	writeOnly.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "ERR_FORBIDDEN") {
		t.Fatalf("write-only ticket status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestReplayRequiresConfiguredApprovalScope(t *testing.T) {
	svc, _ := env(t)
	policy := controlhttp.ScopePolicy{Read: []string{"read"}, Write: []string{"write"}, Approve: []string{"incident:approve"}}
	for _, tc := range []struct {
		name   string
		scopes []string
		want   int
	}{
		{"read-only", []string{"read"}, http.StatusForbidden},
		{"ordinary writer", []string{"read", "write"}, http.StatusForbidden},
		{"configured approver reaches service", []string{"incident:approve"}, http.StatusNotImplemented},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := auth.AuthenticatorFunc(func(context.Context, *http.Request, string) (*auth.Principal, error) {
				return &auth.Principal{Subject: "tester", Scopes: tc.scopes}, nil
			})
			h, err := NewHandler(svc, a, telemetry.Config{}, policy)
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(http.MethodPost, "/v1/telemetry/dlq/sub_1/replay", strings.NewReader(`{"event_id":"evt_1"}`))
			req.Header.Set("Authorization", "Bearer ok")
			req.Header.Set("Idempotency-Key", "replay-scope-test")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("replay status=%d want=%d body=%s", rec.Code, tc.want, rec.Body.String())
			}
		})
	}
}

func TestListDeadLettersHTTPScopeAndRedaction(t *testing.T) {
	svc, _ := env(t)
	base := time.Date(2026, 12, 1, 11, 0, 0, 0, time.UTC)
	svc.deps.Replayer = &fakeDLQLister{
		bySub: map[string][]webhook.DeadLetter{
			"sub_1": {
				{
					ID:            "evt_1",
					Endpoint:      "https://receiver.example/hook",
					EventType:     "job.failed",
					Payload:       []byte(`{"secret":"never-expose-payload"}`),
					SecretRefs:    []string{"sec_ref_never_expose"},
					StatusCode:    503,
					LastError:     "downstream 503",
					Attempts:      3,
					FirstFailedAt: base,
					LastFailedAt:  base.Add(time.Minute),
				},
			},
		},
	}
	policy := controlhttp.ScopePolicy{Read: []string{"control:read"}, Write: []string{"control:write"}, Approve: []string{"control:approve"}}

	// Unauthenticated -> 401.
	hAuth := authedHandler(t, svc)
	req := httptest.NewRequest(http.MethodGet, "/v1/telemetry/dlq/sub_1", nil)
	rec := httptest.NewRecorder()
	hAuth.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Missing scopes.Read -> 403.
	writeOnlyAuth := auth.AuthenticatorFunc(func(context.Context, *http.Request, string) (*auth.Principal, error) {
		return &auth.Principal{Subject: "tester", Scopes: []string{"control:write"}}, nil
	})
	hWriteOnly, err := NewHandler(svc, writeOnlyAuth, telemetry.Config{}, policy)
	if err != nil {
		t.Fatal(err)
	}
	req = httptest.NewRequest(http.MethodGet, "/v1/telemetry/dlq/sub_1", nil)
	req.Header.Set("Authorization", "Bearer ok")
	rec = httptest.NewRecorder()
	hWriteOnly.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("missing read scope status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Authorized with scopes.Read -> 200 with redacted summary (no raw payload or secret refs).
	readOnlyAuth := auth.AuthenticatorFunc(func(context.Context, *http.Request, string) (*auth.Principal, error) {
		return &auth.Principal{Subject: "tester", Scopes: []string{"control:read"}}, nil
	})
	hReadOnly, err := NewHandler(svc, readOnlyAuth, telemetry.Config{}, policy)
	if err != nil {
		t.Fatal(err)
	}
	rec = get(t, hReadOnly, "/v1/telemetry/dlq/sub_1?limit=1")
	if rec.Code != http.StatusOK {
		t.Fatalf("authorized list status=%d body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if strings.Contains(body, "never-expose-payload") || strings.Contains(body, "sec_ref_never_expose") {
		t.Fatalf("DLQ list leaked sensitive fields: %s", body)
	}
	if !strings.Contains(body, `"event_id":"evt_1"`) || !strings.Contains(body, `"total_depth":1`) || !strings.Contains(body, `"payload_sha256"`) {
		t.Fatalf("unexpected DLQ list body: %s", body)
	}

	// Invalid cursor -> 400.
	rec = get(t, hReadOnly, "/v1/telemetry/dlq/sub_1?cursor=invalid")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid cursor status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestTelemetryHandlerConstructorValidation(t *testing.T) {
	scopes := controlhttp.ScopePolicy{Read: []string{"control:read"}, Write: []string{"control:write"}, Approve: []string{"control:approve"}}
	if _, err := NewHandler(nil, nil, telemetry.Config{}, scopes); err == nil {
		t.Fatal("nil service accepted")
	}
	svc, _ := env(t)
	if _, err := NewHandler(svc, nil, telemetry.Config{}, scopes); err == nil {
		t.Fatal("nil authenticator accepted")
	}
	if _, err := NewHandler(svc, auth.AuthenticatorFunc(func(context.Context, *http.Request, string) (*auth.Principal, error) { return &auth.Principal{}, nil }), telemetry.Config{}, controlhttp.ScopePolicy{}); err == nil {
		t.Fatal("empty scopes accepted")
	}
}

func TestReplayDeadLetterRejectsOversizedBodyWith413(t *testing.T) {
	svc, _ := env(t)
	svc.cfg.MaxBodyBytes = 32
	h := authedHandler(t, svc)
	oversized := `{"event_id":"` + strings.Repeat("a", 64) + `"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/telemetry/dlq/sub_1/replay", strings.NewReader(oversized))
	req.Header.Set("Authorization", "Bearer ok")
	req.Header.Set("Idempotency-Key", "oversized-replay")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized replay status=%d body=%s; want 413", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
		t.Fatalf("Content-Type=%q; want application/problem+json", got)
	}
	if !strings.Contains(rec.Body.String(), "request body exceeds configured limit") {
		t.Fatalf("unexpected body=%s", rec.Body.String())
	}
}

func TestListEventsHTTPFiltersAndValidation(t *testing.T) {
	svc, entities := env(t) // PageLimit = 2
	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_01"), Type: "system.heartbeat", Shard: 0, Data: map[string]any{}})
	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_02"), Type: "job.queued", Shard: 1, Data: map[string]any{"job_id": "job_A"}})
	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_03"), Type: "attempt.started", Shard: 1, Data: map[string]any{"job_id": "job_A"}})
	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_04"), Type: "job.queued", Shard: 2, Data: map[string]any{"job_id": "job_B"}})
	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_05"), Type: "job.queued", Shard: 1, Data: map[string]any{"job_id": "job_A"}})
	h := authedHandler(t, svc)

	// Invalid limit <= 0 returns 400 Problem JSON.
	for _, path := range []string{
		"/v1/telemetry/events?limit=0",
		"/v1/telemetry/events?limit=-2",
		"/v1/telemetry/events?type=",
		"/v1/telemetry/events?job_id=",
	} {
		rec := get(t, h, path)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s status=%d body=%s; want 400", path, rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("Content-Type"); !strings.Contains(got, "application/problem+json") {
			t.Fatalf("%s Content-Type=%q; want application/problem+json", path, got)
		}
	}

	// Combined filter + limit=1 returns first matching event with next_cursor.
	rec := get(t, h, "/v1/telemetry/events?type=job.queued&job_id=job_A&limit=1")
	if rec.Code != http.StatusOK {
		t.Fatalf("filtered list status=%d body=%s", rec.Code, rec.Body.String())
	}
	var p1 telemetryhttp.ListEvents200JSONResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &p1); err != nil {
		t.Fatal(err)
	}
	if len(p1.Items) != 1 || p1.Items[0].Id != "evt_02" || p1.NextCursor == nil || *p1.NextCursor != "evt_02" {
		t.Fatalf("p1 = %+v; want [evt_02] next=evt_02", p1)
	}

	// Follow next_cursor to get second matching event.
	rec2 := get(t, h, "/v1/telemetry/events?type=job.queued&job_id=job_A&cursor="+*p1.NextCursor)
	if rec2.Code != http.StatusOK {
		t.Fatalf("filtered list page2 status=%d body=%s", rec2.Code, rec2.Body.String())
	}
	var p2 telemetryhttp.ListEvents200JSONResponse
	if err := json.Unmarshal(rec2.Body.Bytes(), &p2); err != nil {
		t.Fatal(err)
	}
	if len(p2.Items) != 1 || p2.Items[0].Id != "evt_05" || p2.NextCursor != nil {
		t.Fatalf("p2 = %+v; want [evt_05] next=nil", p2)
	}
}

func TestStreamEventsHTTPFiltersLimitAndPreHeaderValidation(t *testing.T) {
	svc, entities := env(t) // PageLimit = 2
	// Seed 40 non-matching events followed by 3 matching events to verify
	// sparse cursor progression and limit > PageLimit (3 > 2).
	for i := range 40 {
		id := "evt_" + string(rune('a'+i/26)) + string(rune('a'+i%26))
		entities.put(t, domain.KindEvent, domain.Event{
			Envelope: envelope(id),
			Type:     "system.heartbeat",
			Shard:    0,
			Data:     map[string]any{"job_id": "job_noise"},
		})
	}
	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_z1"), Type: "job.queued", Shard: 1, Data: map[string]any{"job_id": "job_target"}})
	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_z2"), Type: "job.queued", Shard: 1, Data: map[string]any{"job_id": "job_target"}})
	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_z3"), Type: "job.queued", Shard: 1, Data: map[string]any{"job_id": "job_target"}})
	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_z4"), Type: "job.queued", Shard: 1, Data: map[string]any{"job_id": "job_target"}})
	h := authedHandler(t, svc)

	// Invalid limit <= 0 returns 400 Problem JSON before SSE headers.
	for _, path := range []string{
		"/v1/telemetry/events/stream?limit=0",
		"/v1/telemetry/events/stream?limit=-1",
		"/v1/telemetry/events/stream?type=",
		"/v1/telemetry/events/stream?job_id=",
	} {
		rec := get(t, h, path)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s status=%d body=%s; want 400", path, rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("Content-Type"); !strings.Contains(got, "application/problem+json") {
			t.Fatalf("%s Content-Type=%q; want application/problem+json", path, got)
		}
	}

	// Filtered SSE stream with limit=3 skips non-matching batches, emits 3 matching events, and closes cleanly.
	server := httptest.NewServer(h)
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/v1/telemetry/events/stream?type=job.queued&job_id=job_target&limit=3", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer ok")
	res, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("stream status=%d; want 200", res.StatusCode)
	}
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("read SSE body: %v", err)
	}
	body := string(raw)
	for _, want := range []string{"id: evt_z1", "id: evt_z2", "id: evt_z3"} {
		if !strings.Contains(body, want) {
			t.Fatalf("SSE body missing %q:\n%s", want, body)
		}
	}
	if strings.Contains(body, "evt_z4") || strings.Contains(body, "system.heartbeat") {
		t.Fatalf("SSE body leaked extra/unmatched events:\n%s", body)
	}
}

type syncMemEntities struct {
	mu       sync.Mutex
	inner    *memEntities
	arrivals []string
}

func newSyncMemEntities() *syncMemEntities {
	return &syncMemEntities{inner: newMemEntities()}
}

func (s *syncMemEntities) recordEventArrivalLocked(kind domain.EntityKind, payload json.RawMessage) {
	if kind != domain.KindEvent {
		return
	}
	var env struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(payload, &env); err == nil && env.ID != "" {
		s.arrivals = append(s.arrivals, env.ID)
	}
}

func (s *syncMemEntities) put(t *testing.T, kind domain.EntityKind, v any) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inner.put(t, kind, v)
	if raw, err := json.Marshal(v); err == nil {
		s.recordEventArrivalLocked(kind, raw)
	}
}

func (s *syncMemEntities) Load(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inner.Load(ctx, kind, id)
}

func (s *syncMemEntities) LoadWithLifecycle(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inner.LoadWithLifecycle(ctx, kind, id)
}

func (s *syncMemEntities) LoadLifecycle(ctx context.Context, kind domain.EntityKind, id string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inner.LoadLifecycle(ctx, kind, id)
}

func (s *syncMemEntities) Create(ctx context.Context, kind domain.EntityKind, payload json.RawMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.inner.Create(ctx, kind, payload); err != nil {
		return err
	}
	s.recordEventArrivalLocked(kind, payload)
	return nil
}

func (s *syncMemEntities) Save(ctx context.Context, kind domain.EntityKind, payload json.RawMessage, ifMatch int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inner.Save(ctx, kind, payload, ifMatch)
}

func (s *syncMemEntities) Remove(ctx context.Context, kind domain.EntityKind, id string, ifMatch int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.inner.Remove(ctx, kind, id, ifMatch); err != nil {
		return err
	}
	if kind == domain.KindEvent {
		for i, aid := range s.arrivals {
			if aid == id {
				s.arrivals[i] = ""
			}
		}
	}
	return nil
}

func (s *syncMemEntities) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inner.Scan(ctx, kind, cursor, limit)
}

func (s *syncMemEntities) LatestEventArrivalSeq(_ context.Context) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return int64(len(s.arrivals)), nil
}

func (s *syncMemEntities) LatestEventID(_ context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inner == nil {
		return "", nil
	}
	latest := ""
	for id := range s.inner.items[domain.KindEvent] {
		if latest == "" || id > latest {
			latest = id
		}
	}
	return latest, nil
}

func (s *syncMemEntities) ScanEventArrivals(_ context.Context, afterSeq int64, limit int) ([]string, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if afterSeq < 0 || limit < 1 {
		return nil, afterSeq, redisstore.ErrBadInput
	}
	var ids []string
	lastSeq := afterSeq
	for idx := int(afterSeq); idx < len(s.arrivals) && len(ids) < limit; idx++ {
		id := s.arrivals[idx]
		if id == "" {
			continue
		}
		ids = append(ids, id)
		lastSeq = int64(idx + 1)
	}
	return ids, lastSeq, nil
}

func (s *syncMemEntities) LoadEventsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]redisstore.LoadedEntity, len(ids))
	for i, id := range ids {
		raw, rev, err := s.inner.Load(ctx, domain.KindEvent, id)
		if err != nil {
			out[i] = redisstore.LoadedEntity{ID: id, Found: false}
			continue
		}
		out[i] = redisstore.LoadedEntity{ID: id, Payload: raw, Revision: rev, Found: true}
	}
	return out, nil
}

func readSSEUntil(t *testing.T, r *bufio.Reader, match string, timeout time.Duration) string {
	t.Helper()
	type result struct {
		text string
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		var sb strings.Builder
		for {
			line, err := r.ReadString('\n')
			sb.WriteString(line)
			if strings.Contains(sb.String(), match) {
				ch <- result{text: sb.String()}
				return
			}
			if err != nil {
				ch <- result{text: sb.String(), err: err}
				return
			}
		}
	}()
	select {
	case res := <-ch:
		if res.err != nil {
			t.Fatalf("reading SSE waiting for %q: %v (got %q)", match, res.err, res.text)
		}
		return res.text
	case <-time.After(timeout):
		t.Fatalf("timed out waiting for SSE substring %q", match)
		return ""
	}
}

func TestStreamEventsObservabilityMiddlewareAndWriteTimeout(t *testing.T) {
	entities := newSyncMemEntities()
	entities.put(t, domain.KindEvent, domain.Event{
		Envelope: envelope("evt_1"),
		Type:     "attempt.offered",
		Shard:    1,
		Data:     map[string]any{"attempt_id": "att_1"},
	})
	svc, err := NewService(Config{
		PageLimit:                   10,
		MaxFilteredEventScanBatches: 16,
		TicketTTL:                   time.Minute,
		TicketTenant:                "telemetry",
		StreamPollInterval:          25 * time.Millisecond,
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
		t.Fatal(err)
	}
	authenticator := auth.AuthenticatorFunc(func(ctx context.Context, r *http.Request, token string) (*auth.Principal, error) {
		if token != "ok" {
			return nil, errors.New("bad token")
		}
		return &auth.Principal{Subject: "tester", Scopes: []string{"control:read", "control:write", "control:approve"}, Method: auth.MethodIntrospection}, nil
	})
	baseHandler, err := NewHandler(
		svc,
		authenticator,
		telemetry.Config{RetryDelay: 250 * time.Millisecond},
		controlhttp.ScopePolicy{Read: []string{"control:read"}, Write: []string{"control:write"}, Approve: []string{"control:approve"}},
	)
	if err != nil {
		t.Fatal(err)
	}

	metrics := observability.NewMetrics(observability.MetricsConfig{Version: "test", Planes: []string{"telemetry"}})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	tracker, err := observability.NewErrorTracker(observability.ErrorTrackingConfig{
		DSN:         "https://abc@example.invalid/1",
		Release:     "test",
		HTTPTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracker.Close)

	done := make(chan struct{}, 1)
	tracked := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			select {
			case done <- struct{}{}:
			default:
			}
		}()
		baseHandler.ServeHTTP(w, r)
	})
	// Mirror cmd/chef-server/main.go middleware stack with all four observability layers.
	handler := metrics.Instrument(tracked)
	handler = observability.LogRequests(logger)(handler)
	handler = tracker.Middleware()(handler)
	handler = observability.Trace(nil)(handler)

	const serverWriteTimeout = 40 * time.Millisecond
	srv := httptest.NewUnstartedServer(handler)
	srv.Config.WriteTimeout = serverWriteTimeout
	srv.Start()
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/telemetry/events/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer ok")

	started := time.Now()
	res, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("GET stream: %v", err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", res.StatusCode)
	}

	reader := bufio.NewReader(res.Body)
	initial := readSSEUntil(t, reader, "event: attempt.offered", time.Second)
	if !strings.Contains(initial, "retry: 250") {
		t.Fatalf("initial SSE payload missing retry hint: %q", initial)
	}

	// Hold the stream open across multiple idle poll ticks past http.Server.WriteTimeout.
	for i := range 3 {
		_ = readSSEUntil(t, reader, ": keepalive", time.Second)
		if i == 2 && time.Since(started) <= serverWriteTimeout {
			time.Sleep(serverWriteTimeout)
			_ = readSSEUntil(t, reader, ": keepalive", time.Second)
		}
	}
	if elapsed := time.Since(started); elapsed <= serverWriteTimeout {
		t.Fatalf("elapsed = %v, expected stream to stay open past WriteTimeout (%v)", elapsed, serverWriteTimeout)
	}

	// Publish a new event after idle ticks and verify immediate delivery.
	entities.put(t, domain.KindEvent, domain.Event{
		Envelope: envelope("evt_2"),
		Type:     "job.queued",
		Shard:    1,
		Data:     map[string]any{"job_id": "job_live"},
	})
	live := readSSEUntil(t, reader, `"job_live"`, time.Second)
	if !strings.Contains(live, "event: job.queued") {
		t.Fatalf("live SSE payload missing event type: %q", live)
	}

	cancel()
	_ = res.Body.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("StreamEvents handler did not exit promptly after client disconnect")
	}
}

type failingResponseWriter struct {
	header   http.Header
	writeErr error
	flushErr error
}

func (f *failingResponseWriter) Header() http.Header {
	if f.header == nil {
		f.header = make(http.Header)
	}
	return f.header
}

func (f *failingResponseWriter) WriteHeader(int) {}

func (f *failingResponseWriter) Write(p []byte) (int, error) {
	if f.writeErr != nil {
		return 0, f.writeErr
	}
	return len(p), nil
}

func (f *failingResponseWriter) FlushError() error {
	return f.flushErr
}

func TestStreamEventsResponseRecorderAndWriteFlushErrors(t *testing.T) {
	svc, entities := env(t)
	seed(t, entities)
	h := authedHandler(t, svc)

	// httptest.ResponseRecorder returns http.ErrNotSupported for SetWriteDeadline.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest(http.MethodGet, "/v1/telemetry/events/stream", nil).WithContext(ctx)
	req.Header.Set("Authorization", "Bearer ok")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("ResponseRecorder status = %d, want 200", rec.Code)
	}

	// Write failure must terminate StreamEvents immediately.
	fw := &failingResponseWriter{writeErr: errors.New("broken pipe")}
	req2 := httptest.NewRequest(http.MethodGet, "/v1/telemetry/events/stream", nil)
	req2.Header.Set("Authorization", "Bearer ok")
	h.ServeHTTP(fw, req2)

	// Flush failure must terminate StreamEvents immediately.
	ffw := &failingResponseWriter{flushErr: errors.New("flush failed")}
	req3 := httptest.NewRequest(http.MethodGet, "/v1/telemetry/events/stream", nil)
	req3.Header.Set("Authorization", "Bearer ok")
	h.ServeHTTP(ffw, req3)
}

func TestStreamEventsExitsOnStalledClientWriteDeadline(t *testing.T) {
	entities := newSyncMemEntities()
	pad := strings.Repeat("x", 64*1024)
	for i := range 256 {
		id := fmt.Sprintf("evt_%04d", i)
		entities.put(t, domain.KindEvent, domain.Event{
			Envelope: envelope(id),
			Type:     "attempt.offered",
			Shard:    1,
			Data:     map[string]any{"pad": pad},
		})
	}
	svc, err := NewService(Config{
		PageLimit:                   256,
		MaxFilteredEventScanBatches: 16,
		TicketTTL:                   time.Minute,
		TicketTenant:                "telemetry",
		StreamPollInterval:          15 * time.Millisecond,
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
		t.Fatal(err)
	}
	baseHandler := authedHandler(t, svc)
	done := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			select {
			case done <- struct{}{}:
			default:
			}
		}()
		baseHandler.ServeHTTP(w, r)
	}))
	defer srv.Close()

	req, err := http.NewRequest(http.MethodGet, srv.URL+"/v1/telemetry/events/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer ok")
	// Connect and deliberately never read from res.Body so the TCP send buffer fills
	// and the bounded per-write deadline expires.
	res, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("GET stream: %v", err)
	}
	defer func() { _ = res.Body.Close() }()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("StreamEvents did not exit within bounded write deadline for stalled client")
	}
}

func TestReplayDeadLetterHTTPErrorMappingAndIsolation(t *testing.T) {
	postReplay := func(h http.Handler, subID, idemKey, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/telemetry/dlq/"+subID+"/replay", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer ok")
		req.Header.Set("Idempotency-Key", idemKey)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	for _, tc := range []struct {
		name       string
		result     webhook.Result
		wantStatus int
		wantCode   string
	}{
		{
			name:       "not_found_404",
			result:     webhook.Result{DeliveryID: "evt_1", Err: fmt.Errorf("webhook: replay: %w", webhook.ErrNotFound)},
			wantStatus: http.StatusNotFound,
			wantCode:   "ERR_NOT_FOUND",
		},
		{
			name:       "bad_key_400",
			result:     webhook.Result{DeliveryID: "evt_1", Err: fmt.Errorf("webhook: %w", redisstore.ErrKey)},
			wantStatus: http.StatusBadRequest,
			wantCode:   "ERR_BAD_REQUEST",
		},
		{
			name:       "downstream_503_maps_to_502",
			result:     webhook.Result{DeliveryID: "evt_1", StatusCode: 503, Retryable: true, Err: errors.New("endpoint returned 503")},
			wantStatus: http.StatusBadGateway,
			wantCode:   "ERR_BAD_GATEWAY",
		},
		{
			name:       "storage_error_500",
			result:     webhook.Result{DeliveryID: "evt_1", Err: errors.New("secret valkey internal detail")},
			wantStatus: http.StatusInternalServerError,
			wantCode:   "ERR_INTERNAL",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, _ := env(t)
			svc.deps.Replayer = funcReplayer{fn: func(_ context.Context, _, _ string) webhook.Result {
				return tc.result
			}}
			h := authedHandler(t, svc)
			rec := postReplay(h, "sub_1", "k-"+tc.name, `{"event_id":"evt_1"}`)
			if rec.Code != tc.wantStatus || !strings.Contains(rec.Body.String(), tc.wantCode) {
				t.Fatalf("status=%d body=%s; want %d %s", rec.Code, rec.Body.String(), tc.wantStatus, tc.wantCode)
			}
			if tc.wantStatus == http.StatusInternalServerError && strings.Contains(rec.Body.String(), "secret valkey internal detail") {
				t.Fatalf("internal error detail leaked: %s", rec.Body.String())
			}
		})
	}

	// Cross-subscription replay with identical Idempotency-Key executes both subscriptions,
	// while same-subscription reuse with a different body returns 422 ERR_IDEMPOTENCY_MISMATCH.
	svc, _ := env(t)
	replayer := &okReplayer{}
	svc.deps.Replayer = replayer
	h := authedHandler(t, svc)
	rec1 := postReplay(h, "sub_1", "shared-idem", `{"event_id":"evt_9"}`)
	rec2 := postReplay(h, "sub_2", "shared-idem", `{"event_id":"evt_9"}`)
	if rec1.Code != http.StatusAccepted || rec2.Code != http.StatusAccepted || replayer.called != 2 {
		t.Fatalf("cross-sub replay rec1=%d rec2=%d calls=%d", rec1.Code, rec2.Code, replayer.called)
	}
	recMismatch := postReplay(h, "sub_1", "shared-idem", `{"event_id":"evt_other"}`)
	if recMismatch.Code != http.StatusUnprocessableEntity || !strings.Contains(recMismatch.Body.String(), "ERR_IDEMPOTENCY_MISMATCH") {
		t.Fatalf("mismatch status=%d body=%s; want 422 ERR_IDEMPOTENCY_MISMATCH", recMismatch.Code, recMismatch.Body.String())
	}

	// Ticket issuance failure aborts inflight idempotency so HTTP retry succeeds instead of 409.
	svcTicket, _ := env(t)
	svcTicket.deps.Tickets = &failOnceTickets{memTickets: &memTickets{}, err: errors.New("temporary ticket store error")}
	hTicket := authedHandler(t, svcTicket)
	req1 := httptest.NewRequest(http.MethodPost, "/v1/telemetry/ws-tickets", nil)
	req1.Header.Set("Authorization", "Bearer ok")
	req1.Header.Set("Idempotency-Key", "ticket-http-retry")
	tRec1 := httptest.NewRecorder()
	hTicket.ServeHTTP(tRec1, req1)
	if tRec1.Code != http.StatusInternalServerError {
		t.Fatalf("first ticket attempt status=%d body=%s; want 500", tRec1.Code, tRec1.Body.String())
	}
	req2 := httptest.NewRequest(http.MethodPost, "/v1/telemetry/ws-tickets", nil)
	req2.Header.Set("Authorization", "Bearer ok")
	req2.Header.Set("Idempotency-Key", "ticket-http-retry")
	tRec2 := httptest.NewRecorder()
	hTicket.ServeHTTP(tRec2, req2)
	if tRec2.Code != http.StatusOK {
		t.Fatalf("retry ticket attempt status=%d body=%s; want 200", tRec2.Code, tRec2.Body.String())
	}
}
