package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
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

	// Fail closed: TriggerEvaluator without bound tenant must be rejected at config time.
	if _, err := NewIngestHandler(IngestConfig{
		Deliverer:               disp,
		Subscriptions:           staticSubscriptionSource{},
		TriggerEvaluator:        spy,
		Verifier:                verifier,
		MaxBodyBytes:            64 << 10,
		MaxDeliveryAttempts:     1,
		MaxConcurrentDeliveries: 2,
		Now:                     func() time.Time { return fixedNow },
	}); err == nil {
		t.Fatal("expected NewIngestHandler to fail closed when TriggerEvaluator has no bound tenant")
	}

	handler, err := NewIngestHandler(IngestConfig{
		Deliverer:               disp,
		Subscriptions:           staticSubscriptionSource{},
		TriggerEvaluator:        spy,
		DefaultTenantID:         "tenant-a",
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

	// Cross-tenant payload MUST be rejected with 403 and NEVER invoke TriggerEvaluator.
	spoofBody := []byte(`{"schema_version":"1","tenant_id":"tenant-b","source":"spoor","type":"alert.fired"}`)
	spoofReq := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", spoofBody, testSecret, "", "msg_spoof", fixedNow)
	spoofRec := httptest.NewRecorder()
	handler.ServeHTTP(spoofRec, spoofReq)
	if spoofRec.Code != http.StatusForbidden {
		t.Fatalf("cross-tenant payload status = %d, want 403", spoofRec.Code)
	}
	if spy.calls.Load() != 0 {
		t.Fatalf("TriggerEvaluator must not be called on cross-tenant payload, calls=%d", spy.calls.Load())
	}

	// Verified signed request invokes TriggerEvaluator with bound tenant and ignores X-Chef-Tenant-ID header.
	goodReq := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", body, testSecret, "", "msg_verified_1", fixedNow)
	goodReq.Header.Set("X-Chef-Tenant-ID", "tenant-evil")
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

func TestIngestHandlerBearerTenantBindingAndTriggerBeforeFanOut(t *testing.T) {
	fixedNow := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	var deliveryHits atomic.Int32
	destSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		deliveryHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer destSrv.Close()

	slots := newIngestTestSlots()
	disp, err := NewSubscriptionDispatcherWithClient(destSrv.Client(), testSecrets, slots, testDLQWritePin, func() time.Time { return fixedNow })
	if err != nil {
		t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
	}
	subs := staticSubscriptionSource{
		subs: []domain.WebhookDestination{
			{
				Envelope:   domain.Envelope{ID: "sub_dest"},
				Endpoint:   destSrv.URL + "/hooks",
				SecretRefs: []string{"sec_primary"},
				EventTypes: []string{"spoor.*"},
			},
		},
	}

	failingSpy := &spyTriggerEvaluator{returnErr: errors.New("valkey unavailable")}

	// Fail closed: plain BearerTokens alongside BearerTokenTenants still requires DefaultTenantID.
	if _, err := NewIngestHandler(IngestConfig{
		Deliverer:               disp,
		Subscriptions:           subs,
		TriggerEvaluator:        failingSpy,
		BearerTokens:            []string{"plain-tok"},
		BearerTokenTenants:      map[string]string{"tok-a": "tenant-a"},
		MaxBodyBytes:            64 << 10,
		MaxDeliveryAttempts:     1,
		MaxConcurrentDeliveries: 2,
		Now:                     func() time.Time { return fixedNow },
	}); err == nil {
		t.Fatal("expected NewIngestHandler to reject plain BearerTokens without DefaultTenantID when TriggerEvaluator is set")
	}

	// Trigger failure returns 503 BEFORE outbound webhook fan-out runs.
	handler, err := NewIngestHandler(IngestConfig{
		Deliverer:               disp,
		Subscriptions:           subs,
		TriggerEvaluator:        failingSpy,
		BearerTokenTenants:      map[string]string{"tok-a": "tenant-a"},
		MaxBodyBytes:            64 << 10,
		MaxDeliveryAttempts:     1,
		MaxConcurrentDeliveries: 2,
		Now:                     func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewIngestHandler: %v", err)
	}

	body := []byte(`{"schema_version":"1","source":"spoor","type":"alert.fired"}`)
	req := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", body, "", "tok-a", "msg_fail_before_fanout", fixedNow)
	req.Header.Set("X-Chef-Tenant-ID", "tenant-b")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if failingSpy.lastTenantID != "tenant-a" {
		t.Fatalf("expected bearer-bound tenant-a, got %q", failingSpy.lastTenantID)
	}
	if deliveryHits.Load() != 0 {
		t.Fatalf("expected 0 outbound webhook deliveries when trigger evaluation fails, got %d", deliveryHits.Load())
	}
}
