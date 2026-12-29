package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

type testIngestOutbox struct {
	events []domain.Event
}

func (o *testIngestOutbox) Append(_ context.Context, event domain.Event) error {
	if err := event.Validate(); err != nil {
		return err
	}
	o.events = append(o.events, event)
	return nil
}

func (o *testIngestOutbox) Pending(_ context.Context, _ int64, _ string, _ int) ([]domain.Event, error) {
	return nil, nil
}

func (o *testIngestOutbox) Ack(_ context.Context, _ []string) error { return nil }

func TestReadIngestSecretsFromEnv(t *testing.T) {
	secret1 := "whsec_" + base64.StdEncoding.EncodeToString([]byte("test-ingest-secret-1"))
	secret2 := "whsec_" + base64.StdEncoding.EncodeToString([]byte("test-ingest-secret-2"))

	t.Run("unset returns nil", func(t *testing.T) {
		t.Setenv("CHEF_SPOOR_INGEST_SECRET", "")
		t.Setenv("CHEF_SPOOR_INGEST_SECRET_FILE", "")
		got, err := readIngestSecretsFromEnv()
		if err != nil || len(got) != 0 {
			t.Fatalf("got=%v err=%v, want nil nil", got, err)
		}
	})

	t.Run("comma-separated env secrets", func(t *testing.T) {
		t.Setenv("CHEF_SPOOR_INGEST_SECRET", secret1+", "+secret2+" ")
		t.Setenv("CHEF_SPOOR_INGEST_SECRET_FILE", "")
		got, err := readIngestSecretsFromEnv()
		if err != nil || len(got) != 2 {
			t.Fatalf("got=%v err=%v, want 2 secrets", got, err)
		}
	})

	t.Run("secret file", func(t *testing.T) {
		dir := t.TempDir()
		p := filepath.Join(dir, "ingest.secret")
		if err := os.WriteFile(p, []byte(secret1+"\n"), 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		t.Setenv("CHEF_SPOOR_INGEST_SECRET", "")
		t.Setenv("CHEF_SPOOR_INGEST_SECRET_FILE", p)
		got, err := readIngestSecretsFromEnv()
		if err != nil || len(got) != 1 || got[0] != secret1 {
			t.Fatalf("got=%v err=%v", got, err)
		}
	})

	t.Run("empty secret file errors", func(t *testing.T) {
		dir := t.TempDir()
		p := filepath.Join(dir, "empty.secret")
		if err := os.WriteFile(p, []byte("  \n"), 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		t.Setenv("CHEF_SPOOR_INGEST_SECRET", "")
		t.Setenv("CHEF_SPOOR_INGEST_SECRET_FILE", p)
		if _, err := readIngestSecretsFromEnv(); err == nil {
			t.Fatal("expected error for empty secret file")
		}
	})
}

func TestControlPlaneWebhookRetryConfigValidation(t *testing.T) {
	cfgPath := filepath.Join("..", "..", "configs", "control-plane.json")
	cfg, err := loadControlPlaneFile(cfgPath)
	if err != nil {
		t.Fatalf("load canonical control-plane.json: %v", err)
	}
	if cfg.WebhookMaxDeliveryAttempts <= 0 ||
		cfg.WebhookRetryInitialBackoffMS <= 0 ||
		cfg.WebhookRetryMaxBackoffMS < cfg.WebhookRetryInitialBackoffMS ||
		cfg.WebhookRetryMaxRetryAfterMS <= 0 {
		t.Fatalf("unexpected canonical webhook retry config: %+v", cfg)
	}

	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	cases := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{"missing max attempts", func(m map[string]any) { delete(m, "webhook_max_delivery_attempts") }},
		{"zero initial backoff", func(m map[string]any) { m["webhook_retry_initial_backoff_ms"] = 0 }},
		{"max backoff below initial", func(m map[string]any) {
			m["webhook_retry_initial_backoff_ms"] = 500
			m["webhook_retry_max_backoff_ms"] = 100
		}},
		{"zero max retry-after", func(m map[string]any) { m["webhook_retry_max_retry_after_ms"] = 0 }},
		{"zero delivery timeout", func(m map[string]any) { m["webhook_delivery_timeout_ms"] = 0 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var doc map[string]any
			if err := json.Unmarshal(raw, &doc); err != nil {
				t.Fatalf("Unmarshal: %v", err)
			}
			tc.mutate(doc)
			data, err := json.Marshal(doc)
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			p := filepath.Join(t.TempDir(), "control-plane.json")
			if err := os.WriteFile(p, data, 0o600); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			if _, err := loadControlPlaneFile(p); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestBuildTelemetryWebhookDispatcherWiresRetryPolicy(t *testing.T) {
	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatalf("loadControlPlaneFile: %v", err)
	}
	pin := redisstore.NewStandalonePin(nil)
	writePin := redisstore.Pin{Local: 1, Timeout: time.Second}
	entities, err := redisstore.NewEntityStore(pin, systemClock{}, writePin)
	if err != nil {
		t.Fatalf("NewEntityStore: %v", err)
	}

	disp, resolver, err := buildTelemetryWebhookDispatcher(entities, pin, writePin, cfg)
	if err != nil {
		t.Fatalf("buildTelemetryWebhookDispatcher: %v", err)
	}
	defer func() { _ = resolver.Close() }()
	if disp == nil {
		t.Fatal("expected non-nil dispatcher")
	}

	invalidCfg := cfg
	invalidCfg.WebhookRetryInitialBackoffMS = 0
	if _, _, err := buildTelemetryWebhookDispatcher(entities, pin, writePin, invalidCfg); err == nil {
		t.Fatal("expected error when webhook retry policy is invalid")
	}
}

func TestBuildSpoorEventIngestUsesOutboxAndIgnoresJobCancellationAttempts(t *testing.T) {
	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatalf("loadControlPlaneFile: %v", err)
	}
	zero := 0
	cfg.JobCancellationMaxAttempts = &zero

	secret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("test-spoor-outbox-secret"))
	t.Setenv("CHEF_SPOOR_INGEST_SECRET", secret)
	t.Setenv("CHEF_SPOOR_INGEST_SECRET_FILE", "")

	outbox := &testIngestOutbox{}
	handler, err := buildSpoorEventIngest(cfg, outbox)
	if err != nil {
		t.Fatalf("buildSpoorEventIngest: %v", err)
	}
	if handler == nil {
		t.Fatal("expected non-nil ingest handler")
	}

	signer, err := webhook.NewSigner([]string{secret})
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	body := []byte(`{"schema_version":"1","source":"spoor","type":"device.new","subject":"aa:bb:cc:dd:ee:02"}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/telemetry/events/ingest", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(webhook.HeaderSpoorEventVersion, "1")
	if err := signer.ApplyHeaders(req.Header, "msg_spoor_tp_1", time.Now().UTC(), body); err != nil {
		t.Fatalf("ApplyHeaders: %v", err)
	}

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}
	if len(outbox.events) != 1 || outbox.events[0].Type != "spoor.device.new" {
		t.Fatalf("expected 1 enqueued spoor.device.new event, got %+v", outbox.events)
	}
}
