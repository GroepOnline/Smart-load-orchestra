package telemetryapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/coder/websocket"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/authz"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
)

func TestReadOnlyPrincipalCanIssueTicketAndConnectWebSocket(t *testing.T) {
	svc, entities := env(t)
	seed(t, entities)
	readAuth := auth.AuthenticatorFunc(func(context.Context, *http.Request, string) (*auth.Principal, error) {
		return &auth.Principal{Subject: "mobile-reader", Scopes: []string{"control:read"}, Method: auth.MethodIntrospection}, nil
	})
	policy := authz.ScopePolicy{Read: []string{"control:read"}, Write: []string{"control:write"}, Approve: []string{"control:approve"}}
	ingestCalled := false
	ingestHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		ingestCalled = true
		w.WriteHeader(http.StatusAccepted)
	})
	handler, err := NewHandler(svc, readAuth, telemetry.Config{}, policy, WithEventIngest(ingestHandler))
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/telemetry/ws-tickets", nil)
	req.Header.Set("Authorization", "Bearer read-only-token")
	req.Header.Set("Idempotency-Key", "read-only-ws-connect")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("read-only ws-ticket status=%d body=%s", rec.Code, rec.Body.String())
	}
	var issued telemetryhttp.Ticket
	if err := json.Unmarshal(rec.Body.Bytes(), &issued); err != nil || issued.Ticket == "" {
		t.Fatalf("decode ticket err=%v body=%s", err, rec.Body.String())
	}

	srv := httptest.NewServer(handler)
	defer srv.Close()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/telemetry/ws"
	conn, resp, err := websocket.Dial(context.Background(), wsURL, &websocket.DialOptions{
		Subprotocols: []string{"ticket." + issued.Ticket},
	})
	if err != nil {
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		t.Fatalf("read-only ws dial err=%v status=%d", err, status)
	}
	_ = conn.Close(websocket.StatusNormalClosure, "done")

	for _, tc := range []struct {
		name string
		path string
		body string
	}{
		{name: "dlq replay", path: "/v1/telemetry/dlq/sub_1/replay", body: `{"event_id":"evt_1"}`},
		{name: "event ingest", path: "/v1/telemetry/events/ingest", body: `{}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mReq := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
			mReq.Header.Set("Authorization", "Bearer read-only-token")
			mReq.Header.Set("Idempotency-Key", "read-only-denied-"+tc.name)
			mRec := httptest.NewRecorder()
			handler.ServeHTTP(mRec, mReq)
			if mRec.Code != http.StatusForbidden || !strings.Contains(mRec.Body.String(), "ERR_FORBIDDEN") {
				t.Fatalf("%s status=%d body=%s, want 403 ERR_FORBIDDEN", tc.name, mRec.Code, mRec.Body.String())
			}
		})
	}
	if ingestCalled {
		t.Fatal("read-only principal unexpectedly reached event ingest handler")
	}
}
