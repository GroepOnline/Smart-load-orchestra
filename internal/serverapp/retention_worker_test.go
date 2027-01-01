package serverapp

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/retention"
)

func TestControlPlaneRetentionConfigValidation(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatalf("read control-plane.json: %v", err)
	}
	var base map[string]any
	if err := json.Unmarshal(raw, &base); err != nil {
		t.Fatalf("decode control-plane.json: %v", err)
	}

	writeModified := func(t *testing.T, mutate func(m map[string]any)) string {
		t.Helper()
		clonedRaw, _ := json.Marshal(base)
		var cloned map[string]any
		_ = json.Unmarshal(clonedRaw, &cloned)
		mutate(cloned)
		out, _ := json.Marshal(cloned)
		p := filepath.Join(t.TempDir(), "control-plane.json")
		if err := os.WriteFile(p, out, 0o600); err != nil {
			t.Fatalf("write temp config: %v", err)
		}
		return p
	}

	t.Run("missing retention block fails fast", func(t *testing.T) {
		p := writeModified(t, func(m map[string]any) { delete(m, "retention") })
		if _, err := loadControlPlaneFile(p); err == nil {
			t.Fatal("expected missing retention block to fail")
		}
	})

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
		t.Run("zero "+field+" fails fast", func(t *testing.T) {
			p := writeModified(t, func(m map[string]any) {
				m["retention"].(map[string]any)[field] = 0
			})
			if _, err := loadControlPlaneFile(p); err == nil {
				t.Fatalf("expected zero %s to fail", field)
			}
		})
		t.Run("negative "+field+" fails fast", func(t *testing.T) {
			p := writeModified(t, func(m map[string]any) {
				m["retention"].(map[string]any)[field] = -1
			})
			if _, err := loadControlPlaneFile(p); err == nil {
				t.Fatalf("expected negative %s to fail", field)
			}
		})
	}

	t.Run("min retention exceeding max age fails fast", func(t *testing.T) {
		p := writeModified(t, func(m map[string]any) {
			r := m["retention"].(map[string]any)
			r["decision_trace_max_age_ms"] = 1000
			r["decision_trace_min_retention_ms"] = 2000
		})
		if _, err := loadControlPlaneFile(p); err == nil {
			t.Fatal("expected min_retention_ms > max_age_ms to fail")
		}
	})

	t.Run("min retention not above accept_ttl_ms fails contract check", func(t *testing.T) {
		cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
		if err != nil {
			t.Fatalf("load canonical control-plane.json: %v", err)
		}
		if err := cfg.Retention.ValidateAgainstAcceptTTL(cfg.Retention.DecisionTraceMinRetentionMS); err == nil {
			t.Fatal("expected decision_trace_min_retention_ms == accept_ttl_ms to fail")
		}
		if err := cfg.Retention.ValidateAgainstAcceptTTL(20000); err != nil {
			t.Fatalf("expected valid contract check to pass, got: %v", err)
		}
	})
}

type fakeRetentionReaper struct {
	eventPasses atomic.Int64
	tracePasses atomic.Int64
}

func (f *fakeRetentionReaper) ReapEvents(_ context.Context, _ redisstore.EventRetentionConfig, _ int) (redisstore.EventReapResult, error) {
	f.eventPasses.Add(1)
	return redisstore.EventReapResult{Reaped: 3, FloorSeq: 10, FloorID: "evt_00000000000000000000000010"}, nil
}

func (f *fakeRetentionReaper) ReapDecisionTraces(_ context.Context, _ redisstore.DecisionTraceRetentionConfig, _ string, _ int) (int64, string, error) {
	f.tracePasses.Add(1)
	return 2, "", nil
}

func (f *fakeRetentionReaper) Scan(_ context.Context, _ domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
	return nil, "", nil
}

func TestStartRetentionMaintenanceRunsAndDrainsCleanly(t *testing.T) {
	reaper := &fakeRetentionReaper{}
	metrics := observability.NewRetentionMetrics()
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	handlers := planeHandlers{
		retentionMetrics: metrics,
		retentionSweeper: retention.NewSweeper(
			reaper,
			nil,
			redisstore.Pin{},
			retention.WorkerConfig{
				Interval:  10 * time.Millisecond,
				BatchSize: 10,
			},
			metrics,
			systemClock{},
		),
	}

	ctx, cancel := context.WithCancel(context.Background())
	workers := startServeMaintenanceWorkers(ctx, logger, nil, handlers)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if reaper.eventPasses.Load() > 0 && reaper.tracePasses.Load() > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if reaper.eventPasses.Load() == 0 || reaper.tracePasses.Load() == 0 {
		cancel()
		_ = workers.Shutdown(context.Background())
		t.Fatalf("retention worker did not run: events=%d traces=%d", reaper.eventPasses.Load(), reaper.tracePasses.Load())
	}

	cancel()
	drain, drainCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer drainCancel()
	if err := workers.Shutdown(drain); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	var prom strings.Builder
	metrics.WritePrometheus(context.Background(), &prom)
	if !strings.Contains(prom.String(), "chef_orchestrator_retention_events_pruned_total ") ||
		!strings.Contains(prom.String(), "chef_orchestrator_retention_decision_traces_pruned_total ") {
		t.Fatalf("expected retention metrics to be populated:\n%s", prom.String())
	}
	if !strings.Contains(logBuf.String(), "retention sweeper pass completed") {
		t.Fatalf("expected structured retention log, got %q", logBuf.String())
	}
}
