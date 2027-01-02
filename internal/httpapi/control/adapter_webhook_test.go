package control

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/authz"
)

type stubWebhookTestService struct {
	lastOpts            controlsvc.MutateOptions
	lastID              string
	lastPreview         controlsvc.WebhookPreviewInput
	lastSourcePreview   controlsvc.SourceIngestPreviewInput
	result              controlsvc.WebhookProbeResult
	previewResult       controlsvc.WebhookPreviewResult
	sourcePreviewResult controlsvc.SourceIngestPreviewResult
	err                 error
}

func (s *stubWebhookTestService) TestWebhookDestination(_ context.Context, opts controlsvc.MutateOptions, id string) (controlsvc.WebhookProbeResult, error) {
	s.lastOpts = opts
	s.lastID = id
	return s.result, s.err
}

func (s *stubWebhookTestService) PreviewWebhookDestination(_ context.Context, id string, input controlsvc.WebhookPreviewInput) (controlsvc.WebhookPreviewResult, error) {
	s.lastID = id
	s.lastPreview = input
	return s.previewResult, s.err
}

func (s *stubWebhookTestService) PreviewSourceIngest(_ context.Context, id string, input controlsvc.SourceIngestPreviewInput) (controlsvc.SourceIngestPreviewResult, error) {
	s.lastID = id
	s.lastSourcePreview = input
	return s.sourcePreviewResult, s.err
}

func TestWebhookTestTransportAdapter(t *testing.T) {
	t.Parallel()
	svc := &stubWebhookTestService{
		result: controlsvc.WebhookProbeResult{
			DeliveryID:      "evt_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			EventType:       "webhook.ping",
			OK:              false,
			StatusCode:      502,
			LatencyMS:       23,
			Retryable:       true,
			Error:           "upstream returned 502",
			ResponseSnippet: "bad gateway",
		},
	}
	tr := NewWebhookTestTransport(svc)
	resp, err := tr.TestWebhookDestination(context.Background(), TestWebhookDestinationRequestObject{
		Id:     "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Params: TestWebhookDestinationParams{IdempotencyKey: "key-1"},
	})
	if err != nil {
		t.Fatalf("TestWebhookDestination: %v", err)
	}
	if svc.lastID != "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV" || svc.lastOpts.IdempotencyKey != "key-1" {
		t.Fatalf("unexpected service call: id=%q opts=%+v", svc.lastID, svc.lastOpts)
	}
	rec := httptest.NewRecorder()
	if err := resp.VisitTestWebhookDestinationResponse(rec); err != nil {
		t.Fatalf("VisitTestWebhookDestinationResponse: %v", err)
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200", rec.Code)
	}
	var got WebhookTestResult
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if got.DeliveryId != svc.result.DeliveryID || got.EventType != "webhook.ping" || got.Ok || got.StatusCode != 502 || got.LatencyMs != 23 || !got.Retryable {
		t.Fatalf("unexpected body: %+v", got)
	}
	if got.Error == nil || *got.Error != "upstream returned 502" {
		t.Fatalf("unexpected error field: %v", got.Error)
	}
	if got.ResponseSnippet == nil || *got.ResponseSnippet != "bad gateway" {
		t.Fatalf("unexpected response_snippet field: %v", got.ResponseSnippet)
	}
}

func TestWebhookTestEndpointScopeAndHeaderContract(t *testing.T) {
	t.Parallel()
	policy := authz.ScopePolicy{
		Read:        []string{"control:read"},
		Write:       []string{"control:write"},
		Approve:     []string{"control:approve"},
		LeaseWrite:  []string{"lease:write"},
		WorkerLease: []string{"worker:lease"},
	}

	t.Run("requires write scope", func(t *testing.T) {
		t.Parallel()
		handler := authz.RequireScopeAuthorization(policy, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))

		readReq := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/out/sub_01ARZ3NDEKTSV4RRFFQ69G5FAV/test", nil)
		readReq = readReq.WithContext(auth.WithPrincipal(readReq.Context(), &auth.Principal{Subject: "reader", Scopes: []string{"control:read"}}))
		readRec := httptest.NewRecorder()
		handler.ServeHTTP(readRec, readReq)
		if readRec.Code != http.StatusForbidden {
			t.Fatalf("read-only scope status = %d; want 403", readRec.Code)
		}

		writeReq := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/out/sub_01ARZ3NDEKTSV4RRFFQ69G5FAV/test", nil)
		writeReq = writeReq.WithContext(auth.WithPrincipal(writeReq.Context(), &auth.Principal{Subject: "writer", Scopes: []string{"control:write"}}))
		writeRec := httptest.NewRecorder()
		handler.ServeHTTP(writeRec, writeReq)
		if writeRec.Code != http.StatusOK {
			t.Fatalf("write scope status = %d; want 200", writeRec.Code)
		}
	})

	t.Run("missing Idempotency-Key returns 400 problem", func(t *testing.T) {
		t.Parallel()
		svc := &stubWebhookTestService{}
		strict := NewStrictHTTPHandler(&Transport{WebhookTestTransport: NewWebhookTestTransport(svc)})
		req := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/out/sub_01ARZ3NDEKTSV4RRFFQ69G5FAV/test", nil)
		rec := httptest.NewRecorder()
		strict.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("missing Idempotency-Key status = %d; want 400", rec.Code)
		}
	})

	t.Run("unwired prober error renders 503 RFC 9457 problem", func(t *testing.T) {
		t.Parallel()
		svc := &stubWebhookTestService{
			err: &controlsvc.ControlError{
				Code:       controlsvc.ErrCodeServiceUnavailable,
				StatusHint: http.StatusServiceUnavailable,
				Title:      "Service Unavailable",
				Detail:     "webhook prober is not configured",
			},
		}
		strict := NewStrictHTTPHandler(&Transport{WebhookTestTransport: NewWebhookTestTransport(svc)})
		req := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/out/sub_01ARZ3NDEKTSV4RRFFQ69G5FAV/test", nil)
		req.Header.Set("Idempotency-Key", "probe-key-503")
		rec := httptest.NewRecorder()
		strict.ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d; want 503", rec.Code)
		}
		var prob Problem
		if err := json.Unmarshal(rec.Body.Bytes(), &prob); err != nil {
			t.Fatalf("unmarshal problem: %v", err)
		}
		if prob.Code == nil || string(*prob.Code) != "ERR_SERVICE_UNAVAILABLE" {
			t.Fatalf("unexpected problem code: %v", prob.Code)
		}
	})
}

func TestWebhookPreviewTransportAdapter(t *testing.T) {
	t.Parallel()
	svc := &stubWebhookTestService{
		previewResult: controlsvc.WebhookPreviewResult{
			WebhookID:        "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			Endpoint:         "https://hooks.example.test/linear",
			ConnectorKind:    "linear",
			EventID:          "evt_1",
			EventType:        "job.failed",
			EventTypeMatched: true,
			Variables:        map[string]string{"event.id": "evt_1"},
			RenderedPayload:  map[string]any{"connector": "linear", "dedupe_key": "job:1"},
		},
	}
	tr := NewWebhookTestTransport(svc)
	evID := "evt_1"
	evType := "job.failed"
	resp, err := tr.PreviewWebhookDestination(context.Background(), PreviewWebhookDestinationRequestObject{
		Id:   "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Body: &PreviewWebhookDestinationJSONRequestBody{EventId: &evID, EventType: &evType},
	})
	if err != nil {
		t.Fatalf("PreviewWebhookDestination: %v", err)
	}
	rec := httptest.NewRecorder()
	if err := resp.VisitPreviewWebhookDestinationResponse(rec); err != nil {
		t.Fatalf("visit: %v", err)
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200", rec.Code)
	}
	var got WebhookPreviewResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.ConnectorKind != "linear" || !got.EventTypeMatched || got.WebhookId != "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV" {
		t.Fatalf("unexpected preview response: %+v", got)
	}
}
