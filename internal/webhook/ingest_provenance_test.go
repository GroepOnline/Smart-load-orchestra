package webhook

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestIngestHandlerRejectsReservedInternalEventPrefixes(t *testing.T) {
	fixedNow := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	verifier, err := NewSigner([]string{testSecret})
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	outbox := &recordingOutbox{}
	h, err := NewIngestHandler(IngestConfig{
		Outbox:          outbox,
		EventShardCount: 16,
		DefaultTenantID: "tenant-a",
		Verifier:        verifier,
		MaxBodyBytes:    64 << 10,
		Now:             func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewIngestHandler: %v", err)
	}

	cases := []struct {
		name string
		body string
	}{
		{"job failed", `{"schema_version":"1","source":"job","type":"failed"}`},
		{"attempt completed", `{"schema_version":"1","source":"attempt","type":"completed"}`},
		{"uppercase job", `{"schema_version":"1","source":"JOB","type":"dependency_failed"}`},
		{"mixed-case system", `{"schema_version":"1","source":"SyStEm","type":"heartbeat"}`},
		{"unicode-normalized ilb", `{"schema_version":"1","source":"İLB","type":"score"}`},
		{"prefixed source", `{"schema_version":"1","source":"job.failed","type":"alert"}`},
		{"system prefix", `{"schema_version":"1","source":"system","type":"heartbeat"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", []byte(tc.body), testSecret, "", "msg_"+tc.name, fixedNow)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body=%s", rec.Code, rec.Body.String())
			}
		})
	}
	if got := len(outbox.snapshot()); got != 0 {
		t.Fatalf("reserved internal prefixes must append 0 outbox events, got %d", got)
	}
}

func TestIngestHandlerRejectsDuplicateCaseCollidingAndUntrustedKeys(t *testing.T) {
	fixedNow := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	verifier, err := NewSigner([]string{testSecret})
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	outbox := &recordingOutbox{}
	h, err := NewIngestHandler(IngestConfig{
		Outbox:          outbox,
		EventShardCount: 16,
		DefaultTenantID: "tenant-a",
		Verifier:        verifier,
		MaxBodyBytes:    64 << 10,
		Now:             func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewIngestHandler: %v", err)
	}

	cases := []struct {
		name string
		body string
	}{
		{"case-colliding tenant_id", `{"TENANT_ID":"tenant-b","tenant_id":"tenant-a","source":"spoor","type":"alert.fired"}`},
		{"non-canonical tenant_id only", `{"TENANT_ID":"tenant-b","source":"spoor","type":"alert.fired"}`},
		{"duplicate top-level key", `{"source":"spoor","source":"spoor","type":"alert.fired"}`},
		{"case-colliding detail keys", `{"source":"spoor","type":"alert.fired","detail":{"TENANT_ID":"tenant-b","tenant_id":"tenant-a"}}`},
		{"duplicate nested detail key", `{"source":"spoor","type":"alert.fired","detail":{"labels":{"env":"prod","ENV":"staging"}}}`},
		{"top-level job_id", `{"source":"spoor","type":"alert.fired","job_id":"job_01ARZ3NDEKTSV4RRFFQ69G5FAV"}`},
		{"detail job_id", `{"source":"spoor","type":"alert.fired","detail":{"JOB_ID":"job_01ARZ3NDEKTSV4RRFFQ69G5FAV"}}`},
		{"non-string detail tenant_id", `{"source":"spoor","type":"alert.fired","detail":{"tenant_id":123}}`},
		{"trailing json token", `{"source":"spoor","type":"alert.fired"}{"extra":true}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", []byte(tc.body), testSecret, "", "msg_"+tc.name, fixedNow)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body=%s", rec.Code, rec.Body.String())
			}
		})
	}
	if got := len(outbox.snapshot()); got != 0 {
		t.Fatalf("invalid payloads must append 0 outbox events, got %d", got)
	}
}

func TestIngestHandlerCanonicalDataWebhookProvenanceAndUnboundTenantGuard(t *testing.T) {
	fixedNow := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	verifier, err := NewSigner([]string{testSecret})
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	outbox := &recordingOutbox{}
	// TriggerEvaluator == nil and DefaultTenantID == "" (webhook triggers disabled).
	h, err := NewIngestHandler(IngestConfig{
		Outbox:          outbox,
		EventShardCount: 16,
		Verifier:        verifier,
		MaxBodyBytes:    64 << 10,
		Now:             func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewIngestHandler: %v", err)
	}

	// Unbound ingest MUST reject caller-supplied tenant_id with 403.
	for _, body := range []string{
		`{"schema_version":"1","tenant_id":"tenant-victim","source":"spoor","type":"alert.fired"}`,
		`{"schema_version":"1","source":"spoor","type":"alert.fired","detail":{"tenant_id":"tenant-victim"}}`,
	} {
		req := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", []byte(body), testSecret, "", "msg_unbound_tid", fixedNow)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("unbound tenant_id status = %d, want 403; body=%s", rec.Code, rec.Body.String())
		}
	}

	// Valid non-internal alert with spoofed provenance and extra unvalidated keys.
	body := []byte(`{"schema_version":"1","source":"spoor","type":"alert.fired","subject":"edge-gw","provenance":"internal","untrusted_extra":"drop-me","detail":{"env":"prod"}}`)
	req := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", body, testSecret, "", "msg_canonical_ok", fixedNow)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}

	events := outbox.snapshot()
	if len(events) != 1 {
		t.Fatalf("expected 1 outbox event, got %d", len(events))
	}
	ev := events[0]
	if ev.Provenance != domain.EventProvenanceWebhook {
		t.Fatalf("event provenance = %q, want %q", ev.Provenance, domain.EventProvenanceWebhook)
	}
	for _, forbidden := range []string{"provenance", "untrusted_extra", OutboxTriggerMetaKey} {
		if _, exists := ev.Data[forbidden]; exists {
			t.Fatalf("persisted event.Data must not contain %q: %+v", forbidden, ev.Data)
		}
	}
	raw, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal event: %v", err)
	}
	var decoded domain.Event
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal event: %v", err)
	}
	if decoded.Provenance != domain.EventProvenanceWebhook {
		t.Fatalf("round-tripped provenance = %q, want %q", decoded.Provenance, domain.EventProvenanceWebhook)
	}
}
