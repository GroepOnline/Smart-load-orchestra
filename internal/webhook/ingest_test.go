package webhook

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type recordingOutbox struct {
	mu     sync.Mutex
	events []domain.Event
	err    error
}

func (o *recordingOutbox) Append(_ context.Context, event domain.Event) error {
	if err := event.Validate(); err != nil {
		return err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.err != nil {
		return o.err
	}
	o.events = append(o.events, event)
	return nil
}

func (o *recordingOutbox) Pending(_ context.Context, _ int64, _ string, _ int) ([]domain.Event, error) {
	return nil, nil
}

func (o *recordingOutbox) Ack(_ context.Context, _ []string) error { return nil }

func (o *recordingOutbox) snapshot() []domain.Event {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]domain.Event, len(o.events))
	copy(out, o.events)
	return out
}

func newSignedSpoorRequest(t *testing.T, url string, body []byte, secret, bearer, msgID string, ts time.Time) *http.Request {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(HeaderSpoorEventVersion, "1")
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	if secret != "" {
		signer, err := NewSigner([]string{secret})
		if err != nil {
			t.Fatalf("NewSigner: %v", err)
		}
		if err := signer.ApplyHeaders(req.Header, msgID, ts, body); err != nil {
			t.Fatalf("ApplyHeaders: %v", err)
		}
	}
	return req
}

func TestIngestConfigValidation(t *testing.T) {
	verifier, err := NewSigner([]string{testSecret})
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	outbox := &recordingOutbox{}

	cases := []struct {
		name string
		cfg  IngestConfig
	}{
		{"nil outbox", IngestConfig{EventShardCount: 16, Verifier: verifier, MaxBodyBytes: 1024}},
		{"zero shards", IngestConfig{Outbox: outbox, EventShardCount: 0, Verifier: verifier, MaxBodyBytes: 1024}},
		{"too many shards", IngestConfig{Outbox: outbox, EventShardCount: domain.EventShardCount + 1, Verifier: verifier, MaxBodyBytes: 1024}},
		{"no auth", IngestConfig{Outbox: outbox, EventShardCount: 16, MaxBodyBytes: 1024}},
		{"zero max body", IngestConfig{Outbox: outbox, EventShardCount: 16, Verifier: verifier, MaxBodyBytes: 0}},
		{"empty bearer token", IngestConfig{Outbox: outbox, EventShardCount: 16, Verifier: verifier, BearerTokens: []string{"  "}, MaxBodyBytes: 1024}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewIngestHandler(tc.cfg); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestIngestHandlerPersistsToOutboxWithoutOutboundHTTP(t *testing.T) {
	fixedNow := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	outbox := &recordingOutbox{}
	ingestVerifier, err := NewSigner([]string{testSecret})
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}

	h, err := NewIngestHandler(IngestConfig{
		Outbox:          outbox,
		EventShardCount: 16,
		Verifier:        ingestVerifier,
		BearerTokens:    []string{"spoor-service-token"},
		MaxBodyBytes:    64 * 1024,
		Now:             func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewIngestHandler: %v", err)
	}

	spoorPayload := []byte(`{"schema_version":"1","source":"spoor","type":"device.new","subject":"aa:bb:cc:dd:ee:01","label":"Kitchen Plug","ts":"2026-12-22T10:00:00Z","detail":{"mac":"aa:bb:cc:dd:ee:01"}}`)
	req := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", spoorPayload, testSecret, "spoor-service-token", "msg_spoor_001", fixedNow)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}

	var rawResp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &rawResp); err != nil {
		t.Fatalf("unmarshal raw response: %v", err)
	}
	for _, forbidden := range []string{"matched_subscriptions", "delivered", "dead_lettered", "failed"} {
		if _, exists := rawResp[forbidden]; exists {
			t.Fatalf("HTTP 202 response must not include synchronous delivery count %q: %v", forbidden, rawResp)
		}
	}

	var got IngestResult
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if !got.Accepted || got.EventType != "spoor.device.new" {
		t.Fatalf("unexpected result fields: %+v", got)
	}
	if err := domain.ValidateEntityID(domain.KindEvent, got.EventID); err != nil {
		t.Fatalf("invalid event_id %q: %v", got.EventID, err)
	}
	if got.Shard < 0 || got.Shard >= 16 {
		t.Fatalf("shard %d out of range [0, 16)", got.Shard)
	}

	events := outbox.snapshot()
	if len(events) != 1 {
		t.Fatalf("outbox events = %d, want 1", len(events))
	}
	ev := events[0]
	if ev.ID != got.EventID || ev.Type != "spoor.device.new" || ev.Shard != got.Shard {
		t.Fatalf("persisted event mismatch: %+v vs %+v", ev, got)
	}
	if ev.Data["source"] != "spoor" || ev.Data["type"] != "device.new" || ev.Data["webhook_id"] != "msg_spoor_001" {
		t.Fatalf("unexpected event data: %+v", ev.Data)
	}

	// Deterministic shard and event ID for repeated webhook-id and routing key.
	req2 := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", spoorPayload, testSecret, "spoor-service-token", "msg_spoor_001", fixedNow)
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusAccepted {
		t.Fatalf("second status = %d, want 202", rec2.Code)
	}
	var got2 IngestResult
	if err := json.Unmarshal(rec2.Body.Bytes(), &got2); err != nil {
		t.Fatalf("unmarshal second response: %v", err)
	}
	if got2.EventID != got.EventID || got2.Shard != got.Shard {
		t.Fatalf("expected deterministic event_id and shard: first=%+v second=%+v", got, got2)
	}
}

func TestIngestHandlerOutboxFailureReturns503(t *testing.T) {
	fixedNow := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	outbox := &recordingOutbox{err: errors.New("waitaof timeout")}
	verifier, err := NewSigner([]string{testSecret})
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	h, err := NewIngestHandler(IngestConfig{
		Outbox:          outbox,
		EventShardCount: 8,
		Verifier:        verifier,
		MaxBodyBytes:    4096,
		Now:             func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewIngestHandler: %v", err)
	}
	body := []byte(`{"source":"spoor","type":"device.new"}`)
	req := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", body, testSecret, "", "msg_fail_001", fixedNow)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503; body=%s", rec.Code, rec.Body.String())
	}
}

func TestIngestHandlerAuthAndValidationFailures(t *testing.T) {
	fixedNow := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	outbox := &recordingOutbox{}
	verifier, _ := NewSigner([]string{testSecret})
	h, err := NewIngestHandler(IngestConfig{
		Outbox:          outbox,
		EventShardCount: 16,
		Verifier:        verifier,
		BearerTokens:    []string{"valid-token"},
		MaxBodyBytes:    256,
		Now:             func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewIngestHandler: %v", err)
	}

	validBody := []byte(`{"source":"spoor","type":"device.new"}`)

	t.Run("method not allowed", func(t *testing.T) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/telemetry/events/ingest", nil))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("status = %d, want 405", rec.Code)
		}
	})

	t.Run("missing bearer", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", validBody, testSecret, "", "msg_1", fixedNow)
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
	})

	t.Run("bad signature", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", validBody, testSecret2, "valid-token", "msg_1", fixedNow)
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
	})

	t.Run("unsupported schema version", func(t *testing.T) {
		rec := httptest.NewRecorder()
		body := []byte(`{"schema_version":"2","source":"spoor","type":"device.new"}`)
		req := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", body, testSecret, "valid-token", "msg_2", fixedNow)
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})

	t.Run("unsupported header schema version", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", validBody, testSecret, "valid-token", "msg_hdr", fixedNow)
		req.Header.Set(HeaderSpoorEventVersion, "2")
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})

	t.Run("missing event type", func(t *testing.T) {
		rec := httptest.NewRecorder()
		body := []byte(`{"source":"spoor"}`)
		req := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", body, testSecret, "valid-token", "msg_3", fixedNow)
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})

	t.Run("body too large", func(t *testing.T) {
		rec := httptest.NewRecorder()
		big := []byte(`{"source":"spoor","type":"device.new","message":"` + strings.Repeat("a", 300) + `"}`)
		req := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", big, testSecret, "valid-token", "msg_4", fixedNow)
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d, want 413", rec.Code)
		}
	})

	if len(outbox.snapshot()) != 0 {
		t.Fatalf("rejected requests must not enqueue outbox events, got %d", len(outbox.snapshot()))
	}
}

func TestLoadIngestSecrets(t *testing.T) {
	if got, err := LoadIngestSecrets("", ""); err != nil || len(got) != 0 {
		t.Fatalf("empty inputs: got=%v err=%v", got, err)
	}
	if got, err := LoadIngestSecrets("sec1, , sec2 \n", ""); err != nil || len(got) != 2 || got[0] != "sec1" || got[1] != "sec2" {
		t.Fatalf("raw csv: got=%v err=%v", got, err)
	}
	dir := t.TempDir()
	validPath := filepath.Join(dir, "ingest.secret")
	if err := os.WriteFile(validPath, []byte("secA,secB\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if got, err := LoadIngestSecrets("", validPath); err != nil || len(got) != 2 || got[0] != "secA" || got[1] != "secB" {
		t.Fatalf("secret file: got=%v err=%v", got, err)
	}
	emptyPath := filepath.Join(dir, "empty.secret")
	if err := os.WriteFile(emptyPath, []byte("  \n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := LoadIngestSecrets("", emptyPath); err == nil {
		t.Fatal("expected error for empty secret file")
	}
	if _, err := LoadIngestSecrets("", filepath.Join(dir, "missing.secret")); err == nil {
		t.Fatal("expected error for missing secret file")
	}
}
