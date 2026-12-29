package webhook

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

type spyTriggerEvaluator struct {
	calls         atomic.Int32
	lastEventID   string
	lastCanonical string
	lastTenantID  string
	returnJobs    int
	returnErr     error
}

func (s *spyTriggerEvaluator) EvaluateWebhookEvent(_ context.Context, eventID, canonicalType string, _ IngestEvent, tenantID string) (int, error) {
	s.calls.Add(1)
	s.lastEventID = eventID
	s.lastCanonical = canonicalType
	s.lastTenantID = tenantID
	return s.returnJobs, s.returnErr
}

func TestIngestHandlerEventTriggerAfterSignatureVerification(t *testing.T) {
	fixedNow := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	verifier, err := NewSigner([]string{testSecret})
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	slots := newIngestTestSlots()
	disp, err := NewSubscriptionDispatcherWithClient(http.DefaultClient, testSecrets, slots, testDLQWritePin, func() time.Time { return fixedNow })
	if err != nil {
		t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
	}
	spy := &spyTriggerEvaluator{returnJobs: 3}
	handler, err := NewIngestHandler(IngestConfig{
		Deliverer:               disp,
		Subscriptions:           staticSubscriptionSource{},
		TriggerEvaluator:        spy,
		Verifier:                verifier,
		MaxBodyBytes:            64 << 10,
		MaxDeliveryAttempts:     1,
		MaxConcurrentDeliveries: 2,
		Now:                     func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewIngestHandler: %v", err)
	}

	body := []byte(`{"schema_version":"1","tenant_id":"tenant-a","source":"spoor","type":"alert.fired","subject":"prod-api"}`)

	// Unauthenticated / unsigned request MUST return 401 and NEVER invoke TriggerEvaluator.
	unsignedReq := httptest.NewRequest(http.MethodPost, "/v1/telemetry/events/ingest", nil)
	unsignedReq.Header.Set("Content-Type", "application/json")
	badSigReq := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", body, testSecret2, "", "msg_bad_sig", fixedNow)
	for _, req := range []*http.Request{unsignedReq, badSigReq} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized && rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 401/400 on rejected request, got %d", rec.Code)
		}
		if spy.calls.Load() != 0 {
			t.Fatalf("TriggerEvaluator must not be called on unverified request, calls=%d", spy.calls.Load())
		}
	}

	// Verified signed request invokes TriggerEvaluator and reports triggered_jobs.
	goodReq := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", body, testSecret, "", "msg_verified_1", fixedNow)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, goodReq)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d body=%s, want 202", rec.Code, rec.Body.String())
	}
	if spy.calls.Load() != 1 || spy.lastEventID != "msg_verified_1" || spy.lastCanonical != "spoor.alert.fired" || spy.lastTenantID != "tenant-a" {
		t.Fatalf("unexpected spy state: calls=%d id=%q type=%q tenant=%q", spy.calls.Load(), spy.lastEventID, spy.lastCanonical, spy.lastTenantID)
	}
	var result IngestResult
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatalf("decode result: %v", err)
	}
	if result.TriggeredJobs != 3 {
		t.Fatalf("TriggeredJobs = %d, want 3", result.TriggeredJobs)
	}
}
