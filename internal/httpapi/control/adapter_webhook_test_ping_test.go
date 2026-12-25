package control

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
)

type webhookTestStubService struct {
	lastID   string
	lastOpts controlsvc.MutateOptions
	result   controlsvc.WebhookTestResult
	err      error
}

func (s *webhookTestStubService) TestWebhookDestination(_ context.Context, opts controlsvc.MutateOptions, id string) (controlsvc.WebhookTestResult, error) {
	s.lastID = id
	s.lastOpts = opts
	return s.result, s.err
}

type webhookTestCompositeServer struct {
	strictFixture
	testTransport *WebhookDestinationTestTransport
}

func (c webhookTestCompositeServer) TestWebhookDestination(ctx context.Context, request TestWebhookDestinationRequestObject) (TestWebhookDestinationResponseObject, error) {
	return c.testTransport.TestWebhookDestination(ctx, request)
}

func TestWebhookDestinationTestHTTPContractAndScopes(t *testing.T) {
	stub := &webhookTestStubService{
		result: controlsvc.WebhookTestResult{
			DeliveryID:      "evt_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			EventType:       controlsvc.WebhookPingEventType,
			OK:              true,
			StatusCode:      http.StatusOK,
			LatencyMS:       17,
			Retryable:       false,
			ResponseSnippet: "ok",
		},
	}
	policy := ScopePolicy{
		Read:        []string{"control:read"},
		Write:       []string{"control:write"},
		Approve:     []string{"control:approve"},
		LeaseWrite:  []string{"control:lease:deploy"},
		WorkerLease: []string{"control:lease:worker"},
	}
	core := NewStrictHTTPHandler(webhookTestCompositeServer{
		testTransport: NewWebhookDestinationTestTransport(stub),
	})
	handler := RequireScopeAuthorization(policy, core)

	withPrincipal := func(req *http.Request, scopes ...string) *http.Request {
		return req.WithContext(auth.WithPrincipal(req.Context(), &auth.Principal{
			Subject: "op-1",
			Scopes:  scopes,
		}))
	}

	t.Run("read-only scope returns 403", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/out/sub_01ARZ3NDEKTSV4RRFFQ69G5FAV/test", nil)
		req.Header.Set("Idempotency-Key", "idem-1")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, withPrincipal(req, "control:read"))
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status = %d; want 403 (body=%s)", rec.Code, rec.Body.String())
		}
	})

	t.Run("missing Idempotency-Key returns 400", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/out/sub_01ARZ3NDEKTSV4RRFFQ69G5FAV/test", nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, withPrincipal(req, "control:write"))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d; want 400 (body=%s)", rec.Code, rec.Body.String())
		}
	})

	t.Run("write scope returns 200 with structured JSON", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/out/sub_01ARZ3NDEKTSV4RRFFQ69G5FAV/test", nil)
		req.Header.Set("Idempotency-Key", "idem-2")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, withPrincipal(req, "control:write"))
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d; want 200 (body=%s)", rec.Code, rec.Body.String())
		}
		if stub.lastID != "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV" || stub.lastOpts.IdempotencyKey != "idem-2" {
			t.Fatalf("unexpected stub call: id=%q opts=%+v", stub.lastID, stub.lastOpts)
		}
		var got WebhookTestResult
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatalf("unmarshal response: %v", err)
		}
		if !got.Ok || got.StatusCode != 200 || got.EventType != "webhook.ping" || got.LatencyMs != 17 || got.ResponseSnippet == nil || *got.ResponseSnippet != "ok" {
			t.Fatalf("unexpected response body: %+v", got)
		}
	})

	t.Run("service error maps to RFC 9457 problem", func(t *testing.T) {
		stub.err = &controlsvc.ControlError{
			Code:       controlsvc.ErrCodeServiceUnavailable,
			StatusHint: http.StatusServiceUnavailable,
			Title:      "Service Unavailable",
			Detail:     "webhook prober is not configured",
		}
		req := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/out/sub_01ARZ3NDEKTSV4RRFFQ69G5FAV/test", nil)
		req.Header.Set("Idempotency-Key", "idem-3")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, withPrincipal(req, "control:write"))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d; want 503 (body=%s)", rec.Code, rec.Body.String())
		}
	})
}
