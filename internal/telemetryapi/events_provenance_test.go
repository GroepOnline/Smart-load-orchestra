package telemetryapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
)

func TestEventsProvenanceFilteringHTTPAndStream(t *testing.T) {
	t.Parallel()
	svc, store := env(t)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	seedEvent := func(id, typ string, prov domain.EventProvenance) {
		ev := domain.Event{
			Type:       typ,
			Provenance: prov,
			Shard:      0,
			Data:       map[string]any{"job_id": "job_1"},

			ID:            id,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now}
		store.put(t, domain.KindEvent, ev)
	}
	seedEvent("evt_01A", "job.completed", domain.EventProvenanceInternal)
	seedEvent("evt_01B", "spoor.alert.fired", domain.EventProvenanceWebhook)
	seedEvent("evt_01C", "job.failed", domain.EventProvenanceInternal)

	h := authedHandler(t, svc)
	if closer, ok := h.(interface{ Close() error }); ok {
		defer func() { _ = closer.Close() }()
	}

	// 1. GET /v1/telemetry/events?provenance=webhook
	rec := get(t, h, "/v1/telemetry/events?provenance=webhook")
	if rec.Code != http.StatusOK {
		t.Fatalf("webhook list status = %d; want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var page telemetryhttp.ListEvents200JSONResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(page.Items) != 1 || page.Items[0].Id != "evt_01B" {
		t.Fatalf("expected only evt_01B, got %+v", page.Items)
	}

	// 2. GET /v1/telemetry/events?provenance=internal
	rec = get(t, h, "/v1/telemetry/events?provenance=internal")
	if rec.Code != http.StatusOK {
		t.Fatalf("internal list status = %d; want 200", rec.Code)
	}
	page = telemetryhttp.ListEvents200JSONResponse{}
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(page.Items) != 2 || page.Items[0].Id != "evt_01A" || page.Items[1].Id != "evt_01C" {
		t.Fatalf("expected evt_01A and evt_01C, got %+v", page.Items)
	}

	// 3. Invalid provenance returns 400
	rec = get(t, h, "/v1/telemetry/events?provenance=bogus")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid provenance status = %d; want 400", rec.Code)
	}

	// 4. GET /v1/telemetry/events/stream?provenance=internal&limit=2
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/telemetry/events/stream?provenance=internal&limit=2", nil)
	req.Header.Set("Authorization", "Bearer ok")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("stream status = %d; want 200", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "evt_01A") || !strings.Contains(body, "evt_01C") || strings.Contains(body, "evt_01B") {
		t.Fatalf("unexpected stream output for provenance=internal:\n%s", body)
	}
}
