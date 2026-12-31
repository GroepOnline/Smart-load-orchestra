package webhook

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestIngestHandlerStampsVerifiedTriggerMetadataWithoutControlEvaluator(t *testing.T) {
	fixedNow := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	verifier, err := NewSigner([]string{testSecret})
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	outbox := &recordingOutbox{}
	handler, err := NewIngestHandler(IngestConfig{
		Outbox:          outbox,
		EventShardCount: 16,
		DefaultTenantID: "tenant-alpha",
		Verifier:        verifier,
		MaxBodyBytes:    64 << 10,
		Now:             func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewIngestHandler: %v", err)
	}

	// Cross-tenant spoofing is rejected with 403 before outbox persistence.
	spoofBody := []byte(`{"schema_version":"1","tenant_id":"tenant-evil","source":"spoor","type":"alert.fired"}`)
	spoofReq := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", spoofBody, testSecret, "", "msg_spoof_async", fixedNow)
	spoofRec := httptest.NewRecorder()
	handler.ServeHTTP(spoofRec, spoofReq)
	if spoofRec.Code != http.StatusForbidden {
		t.Fatalf("cross-tenant status = %d, want 403", spoofRec.Code)
	}
	if len(outbox.snapshot()) != 0 {
		t.Fatalf("expected 0 outbox events after 403, got %d", len(outbox.snapshot()))
	}

	// Spoofed _chef_webhook_trigger field in payload is overwritten by authenticated tenant.
	body := []byte(`{"schema_version":"1","source":"spoor","type":"alert.fired","subject":"api","label":"sev1","_chef_webhook_trigger":{"authorized_tenant_id":"tenant-evil"}}`)
	req := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", body, testSecret, "", "msg_verified_async", fixedNow)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d body=%s, want 202", rec.Code, rec.Body.String())
	}
	events := outbox.snapshot()
	if len(events) != 1 {
		t.Fatalf("expected 1 outbox event, got %d", len(events))
	}
	raw, err := json.Marshal(events[0])
	if err != nil {
		t.Fatalf("marshal event: %v", err)
	}
	var roundTripped struct {
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal(raw, &roundTripped); err != nil {
		t.Fatalf("unmarshal event: %v", err)
	}
	meta, ok := ParseOutboxTriggerMetadata(roundTripped.Data)
	if !ok {
		t.Fatalf("expected verified trigger metadata, got %+v", roundTripped.Data)
	}
	if meta.AuthorizedTenantID != "tenant-alpha" || meta.RawSource != "spoor" || meta.RawType != "alert.fired" || meta.Subject != "api" || meta.Label != "sev1" {
		t.Fatalf("unexpected trigger metadata: %+v", meta)
	}
}

func TestIngestHandlerStripsSpoofedTriggerMetadataWhenUnbound(t *testing.T) {
	fixedNow := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	verifier, err := NewSigner([]string{testSecret})
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	outbox := &recordingOutbox{}
	handler, err := NewIngestHandler(IngestConfig{
		Outbox:          outbox,
		EventShardCount: 16,
		Verifier:        verifier,
		MaxBodyBytes:    64 << 10,
		Now:             func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewIngestHandler: %v", err)
	}

	body := []byte(`{"schema_version":"1","source":"spoor","type":"alert.fired","_chef_webhook_trigger":{"authorized_tenant_id":"tenant-victim"}}`)
	req := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", body, testSecret, "", "msg_unbound_spoof", fixedNow)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", rec.Code)
	}
	events := outbox.snapshot()
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	if _, ok := ParseOutboxTriggerMetadata(events[0].Data); ok {
		t.Fatalf("spoofed trigger metadata must be stripped when no tenant binding is configured: %+v", events[0].Data)
	}
}
