package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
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
		{ErrNotFound, 404, "ERR_NOT_FOUND"},
		{ErrNotImplemented, 501, "ERR_NOT_IMPLEMENTED"},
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
	if rec.Code != 400 {
		t.Fatalf("ws without ticket status=%d", rec.Code)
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
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/telemetry/ws"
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

func TestTelemetryWebSocketRejectsUnknownTicketAfterUpgrade(t *testing.T) {
	svc, entities := env(t)
	seed(t, entities)
	h := authedHandler(t, svc)
	server := httptest.NewServer(h)
	defer server.Close()
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/telemetry/ws"
	conn, _, err := websocket.Dial(context.Background(), wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket.unknown"}})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "test done") }()
	if _, _, err := conn.Read(context.Background()); err == nil {
		t.Fatal("unknown ticket stream stayed open")
	} else if got := websocket.CloseStatus(err); got != websocket.StatusPolicyViolation {
		t.Fatalf("close status=%v, want policy violation", got)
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
