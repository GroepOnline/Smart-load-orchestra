package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/coder/websocket"
	"github.com/getkin/kin-openapi/openapi3"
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
		{ErrUnprocessable, 422, "ERR_UNPROCESSABLE"},
		{fmt.Errorf("%w: %w", ErrUnprocessable, errReplayEndpointRejected), 422, "ERR_UNPROCESSABLE"},
		{fmt.Errorf("%w: %w", ErrUnprocessable, errReplayDownstreamRejected), 422, "ERR_UNPROCESSABLE"},
		{ErrServiceUnavailable, 503, "ERR_SERVICE_UNAVAILABLE"},
		{fmt.Errorf("%w: %w", ErrServiceUnavailable, errReplayTemporarilyUnavailable), 503, "ERR_SERVICE_UNAVAILABLE"},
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

func TestReplayDeadLetterHTTPOutcomesAndOpenAPIProblemValidation(t *testing.T) {
	doc, err := openapi3.NewLoader().LoadFromFile(filepath.Join("..", "..", "api", "openapi", "telemetry-v1.yaml"))
	if err != nil {
		t.Fatalf("load telemetry openapi spec: %v", err)
	}
	problemSchema := doc.Components.Schemas["Problem"].Value
	if problemSchema == nil {
		t.Fatal("Problem schema missing in telemetry-v1.yaml")
	}

	const (
		leakedSecret  = "signing-material-sentinel"
		leakedPayload = `{"raw_payload_field":"payload-sentinel"}`
		leakedKey     = "{dlq:sub_1}:internal-redis-key"
	)

	cases := []struct {
		name       string
		result     webhook.Result
		wantStatus int
		wantCode   string
		wantDetail string
	}{
		{
			name:       "202 accepted on successful replay",
			result:     webhook.Result{DeliveryID: "evt_1", StatusCode: 200, OK: true},
			wantStatus: http.StatusAccepted,
		},
		{
			name:       "400 bad request on redisstore.ErrKey",
			result:     webhook.Result{DeliveryID: "evt_1", Err: fmt.Errorf("%w: %s %s %s", redisstore.ErrKey, leakedSecret, leakedPayload, leakedKey)},
			wantStatus: http.StatusBadRequest,
			wantCode:   "ERR_BAD_REQUEST",
			wantDetail: "bad request",
		},
		{
			name:       "404 not found on webhook.ErrNotFound",
			result:     webhook.Result{DeliveryID: "evt_1", Err: fmt.Errorf("%w: %s %s %s", webhook.ErrNotFound, leakedSecret, leakedPayload, leakedKey)},
			wantStatus: http.StatusNotFound,
			wantCode:   "ERR_NOT_FOUND",
			wantDetail: "not found",
		},
		{
			name:       "422 unprocessable on downstream 400 rejection",
			result:     webhook.Result{DeliveryID: "evt_1", StatusCode: 400, Retryable: false, Err: fmt.Errorf("400: %s %s %s", leakedSecret, leakedPayload, leakedKey)},
			wantStatus: http.StatusUnprocessableEntity,
			wantCode:   "ERR_UNPROCESSABLE",
			wantDetail: "downstream rejected replay delivery",
		},
		{
			name:       "422 unprocessable on blocked endpoint",
			result:     webhook.Result{DeliveryID: "evt_1", Err: fmt.Errorf("%w: %s %s %s", webhook.ErrBlockedAddress, leakedSecret, leakedPayload, leakedKey)},
			wantStatus: http.StatusUnprocessableEntity,
			wantCode:   "ERR_UNPROCESSABLE",
			wantDetail: "replay endpoint rejected by policy",
		},
		{
			name:       "503 service unavailable on downstream 503",
			result:     webhook.Result{DeliveryID: "evt_1", StatusCode: 503, Retryable: true, Err: fmt.Errorf("503: %s %s %s", leakedSecret, leakedPayload, leakedKey)},
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   "ERR_SERVICE_UNAVAILABLE",
			wantDetail: "downstream replay delivery temporarily unavailable",
		},
		{
			name:       "503 service unavailable on network timeout",
			result:     webhook.Result{DeliveryID: "evt_1", StatusCode: 0, Retryable: true, Err: fmt.Errorf("%w: %s %s %s", context.DeadlineExceeded, leakedSecret, leakedPayload, leakedKey)},
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   "ERR_SERVICE_UNAVAILABLE",
			wantDetail: "downstream replay delivery temporarily unavailable",
		},
		{
			name:       "500 internal error on unexpected storage failure",
			result:     webhook.Result{DeliveryID: "evt_1", Err: fmt.Errorf("valkey read failed: %s %s %s", leakedSecret, leakedPayload, leakedKey)},
			wantStatus: http.StatusInternalServerError,
			wantCode:   "ERR_INTERNAL",
		},
		{
			name:       "500 internal error on delete failure after 200 OK",
			result:     webhook.Result{DeliveryID: "evt_1", StatusCode: 200, OK: true, Err: fmt.Errorf("valkey del failed: %s %s %s", leakedSecret, leakedPayload, leakedKey)},
			wantStatus: http.StatusInternalServerError,
			wantCode:   "ERR_INTERNAL",
		},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc, _ := env(t)
			svc.deps.Replayer = funcReplayer(func(context.Context, string, string) webhook.Result {
				return tc.result
			})
			h := authedHandler(t, svc)
			req := httptest.NewRequest(http.MethodPost, "/v1/telemetry/dlq/sub_1/replay", strings.NewReader(`{"event_id":"evt_1"}`))
			req.Header.Set("Authorization", "Bearer ok")
			req.Header.Set("Idempotency-Key", fmt.Sprintf("replay-http-%d", i))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d; body = %s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			body := rec.Body.String()
			for _, sensitive := range []string{leakedSecret, leakedPayload, leakedKey} {
				if strings.Contains(body, sensitive) {
					t.Fatalf("response leaked sensitive value %q: %s", sensitive, body)
				}
			}
			if tc.wantStatus == http.StatusAccepted {
				if !strings.Contains(body, `"id":"evt_1"`) || !strings.Contains(body, `"state":"accepted"`) {
					t.Fatalf("unexpected 202 body: %s", body)
				}
				return
			}
			if ct := rec.Header().Get("Content-Type"); ct != "application/problem+json" {
				t.Fatalf("Content-Type = %q, want application/problem+json", ct)
			}
			var rawProblem map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &rawProblem); err != nil {
				t.Fatalf("decode problem json: %v (%s)", err, body)
			}
			if err := problemSchema.VisitJSON(rawProblem); err != nil {
				t.Fatalf("problem failed OpenAPI schema validation: %v (body=%s)", err, body)
			}
			if gotCode, _ := rawProblem["code"].(string); gotCode != tc.wantCode {
				t.Fatalf("code = %q, want %q (body=%s)", gotCode, tc.wantCode, body)
			}
			if tc.wantDetail != "" {
				if gotDetail, _ := rawProblem["detail"].(string); gotDetail != tc.wantDetail {
					t.Fatalf("detail = %q, want %q (body=%s)", gotDetail, tc.wantDetail, body)
				}
			}
		})
	}
}
