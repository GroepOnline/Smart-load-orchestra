package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
)

func TestControlPlaneRetentionConfigValidation(t *testing.T) {
	cfgPath := filepath.Join("..", "..", "configs", "control-plane.json")
	cfg, err := loadControlPlaneFile(cfgPath)
	if err != nil {
		t.Fatalf("loadControlPlaneFile canonical: %v", err)
	}
	if cfg.Retention.SweeperIntervalMS <= 0 || cfg.Retention.SweeperBatchSize <= 0 ||
		cfg.Retention.EventMaxAgeMS <= 0 || cfg.Retention.EventMaxEntries <= 0 ||
		cfg.Retention.DecisionTraceMaxAgeMS <= 0 || cfg.Retention.DecisionTraceMaxEntries <= 0 ||
		cfg.Retention.DecisionTraceMinRetentionMS <= 0 ||
		cfg.Retention.WebhookDLQMaxAgeMS <= 0 || cfg.Retention.WebhookDLQMaxEntries <= 0 {
		t.Fatalf("unexpected canonical retention config: %+v", cfg.Retention)
	}

	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	writeVariant := func(mutate func(map[string]any)) string {
		t.Helper()
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		mutate(doc)
		data, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(t.TempDir(), "control-plane.json")
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}

	// Missing retention block fails fast.
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		delete(doc, "retention")
	})); err == nil {
		t.Fatal("missing retention block accepted")
	}

	// Zero or negative values for each field fail fast.
	for _, field := range []string{
		"sweeper_interval_ms",
		"sweeper_batch_size",
		"event_max_age_ms",
		"event_max_entries",
		"decision_trace_max_age_ms",
		"decision_trace_max_entries",
		"decision_trace_min_retention_ms",
		"webhook_dlq_max_age_ms",
		"webhook_dlq_max_entries",
	} {
		for _, badVal := range []int64{0, -1} {
			path := writeVariant(func(doc map[string]any) {
				doc["retention"].(map[string]any)[field] = badVal
			})
			if _, err := loadControlPlaneFile(path); err == nil {
				t.Errorf("retention.%s = %d accepted", field, badVal)
			}
		}
	}

	// decision_trace_min_retention_ms > decision_trace_max_age_ms fails fast.
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		r := doc["retention"].(map[string]any)
		r["decision_trace_max_age_ms"] = 60000
		r["decision_trace_min_retention_ms"] = 120000
	})); err == nil {
		t.Fatal("decision_trace_min_retention_ms > decision_trace_max_age_ms accepted")
	}

	// validateRetentionAgainstContract rejects floor <= accept_ttl_ms.
	if err := validateRetentionAgainstContract(cfg, offlineContract{AcceptTTLMS: cfg.Retention.DecisionTraceMinRetentionMS}); err == nil {
		t.Fatal("decision_trace_min_retention_ms == accept_ttl_ms accepted")
	}
	if err := validateRetentionAgainstContract(cfg, offlineContract{AcceptTTLMS: cfg.Retention.DecisionTraceMinRetentionMS + 1}); err == nil {
		t.Fatal("decision_trace_min_retention_ms < accept_ttl_ms accepted")
	}
	if err := validateRetentionAgainstContract(cfg, offlineContract{AcceptTTLMS: 20000}); err != nil {
		t.Fatalf("valid contract rejected: %v", err)
	}
}

func TestRetentionMetricsExposedOnServeMetrics(t *testing.T) {
	rm := observability.NewRetentionMetrics()
	rm.RecordEventsPruned(7)
	rm.RecordDecisionTracesPruned(2)
	rm.RecordWebhookDLQEvicted(4)
	rm.RecordSweeperPass(10*time.Millisecond, false)

	health, err := observability.NewHealth([]string{"control"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	metrics := newServeMetrics(serverConfig{
		planes: []string{"control"},
		handlers: planeHandlers{
			retentionMetrics: rm,
		},
	}, health)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	metrics.Handler().ServeHTTP(rec, req)
	body := rec.Body.String()
	for _, want := range []string{
		"chef_orchestrator_retention_events_pruned_total 7\n",
		"chef_orchestrator_retention_decision_traces_pruned_total 2\n",
		"chef_orchestrator_retention_webhook_dlq_evicted_total 4\n",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q in /metrics exposition:\n%s", want, body)
		}
	}
}

func TestStartRetentionMaintenanceShutdownDrainsCleanly(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	workers := startServeMaintenanceWorkers(ctx, slog.Default(), planeHandlers{
		retentionConfig: retentionRuntimeConfig{
			SweeperInterval:  10 * time.Millisecond,
			SweeperBatchSize: 10,
		},
	})
	cancel()
	drain, drainCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer drainCancel()
	if err := workers.Shutdown(drain); err != nil {
		t.Fatalf("worker shutdown failed: %v", err)
	}
}
