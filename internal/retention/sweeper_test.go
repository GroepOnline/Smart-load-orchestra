package retention

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/redis/go-redis/v9"
)

type fixedClock struct{ now time.Time }

func (c fixedClock) Now() time.Time { return c.now }

func validPolicyConfig() PolicyConfig {
	return PolicyConfig{
		SweeperIntervalMS:           1000,
		SweeperBatchSize:            50,
		EventMaxAgeMS:               60000,
		EventMaxEntries:             1000,
		DecisionTraceMaxAgeMS:       60000,
		DecisionTraceMaxEntries:     1000,
		DecisionTraceMinRetentionMS: 30000,
		WebhookDLQMaxAgeMS:          60000,
		WebhookDLQMaxEntries:        500,
	}
}

func TestPolicyConfigValidationAndConversion(t *testing.T) {
	p := validPolicyConfig()
	if err := p.Validate(); err != nil {
		t.Fatalf("valid policy failed: %v", err)
	}
	if err := p.ValidateAgainstAcceptTTL(0); err != nil {
		t.Fatalf("zero accept_ttl_ms should pass: %v", err)
	}
	if err := p.ValidateAgainstAcceptTTL(20000); err != nil {
		t.Fatalf("accept_ttl_ms < min retention should pass: %v", err)
	}
	if err := p.ValidateAgainstAcceptTTL(30000); err == nil {
		t.Fatal("accept_ttl_ms == min retention should fail")
	}

	wc := p.WorkerConfig()
	if wc.Interval != time.Second || wc.BatchSize != 50 || wc.Events.MaxEntries != 1000 || wc.DecisionTrace.MinRetention != 30*time.Second || wc.WebhookDLQ.MaxEntries != 500 {
		t.Fatalf("unexpected WorkerConfig: %+v", wc)
	}

	for name, mutate := range map[string]func(*PolicyConfig){
		"sweeper_interval_ms":       func(c *PolicyConfig) { c.SweeperIntervalMS = 0 },
		"sweeper_batch_size":        func(c *PolicyConfig) { c.SweeperBatchSize = 0 },
		"event_max_age_ms":          func(c *PolicyConfig) { c.EventMaxAgeMS = 0 },
		"event_max_entries":         func(c *PolicyConfig) { c.EventMaxEntries = 0 },
		"decision_trace_max_age_ms": func(c *PolicyConfig) { c.DecisionTraceMaxAgeMS = 0 },
		"decision_trace_max_entries": func(c *PolicyConfig) {
			c.DecisionTraceMaxEntries = 0
		},
		"decision_trace_min_retention_ms": func(c *PolicyConfig) {
			c.DecisionTraceMinRetentionMS = 0
		},
		"webhook_dlq_max_age_ms":  func(c *PolicyConfig) { c.WebhookDLQMaxAgeMS = 0 },
		"webhook_dlq_max_entries": func(c *PolicyConfig) { c.WebhookDLQMaxEntries = 0 },
		"min_gt_max_age": func(c *PolicyConfig) {
			c.DecisionTraceMaxAgeMS = 1000
			c.DecisionTraceMinRetentionMS = 2000
		},
	} {
		t.Run(name, func(t *testing.T) {
			bad := validPolicyConfig()
			mutate(&bad)
			if err := bad.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", name)
			}
		})
	}
}

func TestSweeperLifecycleAndErrorPaths(t *testing.T) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	var nilSweeper *Sweeper
	if nilSweeper.Ready(logger) {
		t.Fatal("nil sweeper should not be ready")
	}

	bad := NewSweeper(&fakeRetentionReaper{}, nil, redisstore.Pin{}, WorkerConfig{}, nil, nil)
	if bad.Ready(logger) {
		t.Fatal("sweeper with zero interval/batch should not be ready")
	}

	reaper := &fakeRetentionReaper{}
	metrics := observability.NewRetentionMetrics()
	cfg := validPolicyConfig().WorkerConfig()
	s := NewSweeper(reaper, nil, redisstore.Pin{}, cfg, metrics, fixedClock{now: time.Unix(1700000000, 0).UTC()})
	if !s.Ready(logger) || s.Interval() != time.Second {
		t.Fatalf("expected ready sweeper with 1s interval, got ready=%v interval=%v", s.Ready(logger), s.Interval())
	}

	// Migration deferral skips reaping.
	s.Configure(logger, func() error { return errors.New("pending") })
	s.RunPass(context.Background())
	if reaper.eventPasses.Load() != 0 {
		t.Fatalf("expected pass deferred during migration, got %d event passes", reaper.eventPasses.Load())
	}

	// Cleared migration runs full pass and logs completion.
	s.Configure(logger, func() error { return nil })
	s.RunPass(context.Background())
	if reaper.eventPasses.Load() != 1 || reaper.tracePasses.Load() != 1 {
		t.Fatalf("expected 1 event and 1 trace pass, got %d and %d", reaper.eventPasses.Load(), reaper.tracePasses.Load())
	}
	if !strings.Contains(logBuf.String(), "retention sweeper pass completed") {
		t.Fatalf("expected completion log, got %q", logBuf.String())
	}

	// Canceled context returns immediately.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	s.RunPass(canceledCtx)
	if reaper.eventPasses.Load() != 1 {
		t.Fatalf("expected canceled context to skip pass")
	}

	// Event and decision trace errors are logged and recorded without panicking.
	errReaper := &errorRetentionReaper{err: errors.New("valkey unavailable")}
	errSweeper := NewSweeper(errReaper, nil, redisstore.Pin{}, cfg, metrics, fixedClock{now: time.Unix(1700000000, 0).UTC()})
	errSweeper.Configure(logger, nil)
	errSweeper.RunPass(context.Background())
	if !strings.Contains(logBuf.String(), "retention event reap pass failed") ||
		!strings.Contains(logBuf.String(), "retention decision trace reap pass failed") {
		t.Fatalf("expected error logs, got %q", logBuf.String())
	}
}

type errorRetentionReaper struct {
	err error
}

func (e *errorRetentionReaper) ReapEvents(_ context.Context, _ redisstore.EventRetentionConfig, _ int) (redisstore.EventReapResult, error) {
	return redisstore.EventReapResult{}, e.err
}

func (e *errorRetentionReaper) ReapDecisionTraces(_ context.Context, _ redisstore.DecisionTraceRetentionConfig, _ string, _ int) (int64, string, error) {
	return 0, "", e.err
}

func (e *errorRetentionReaper) Scan(_ context.Context, _ domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
	return nil, "", e.err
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

type dlqWorkerTestReaper struct {
	fakeRetentionReaper
	raws   []json.RawMessage
	next   string
	scanFn func(cursor string) ([]json.RawMessage, string, error)
}

func (r *dlqWorkerTestReaper) Scan(_ context.Context, _ domain.EntityKind, cursor string, _ int) ([]json.RawMessage, string, error) {
	if r.scanFn != nil {
		return r.scanFn(cursor)
	}
	return r.raws, r.next, nil
}

type dlqWorkerTestSlots struct {
	redisstore.SlotClientProvider
	runFn func(ctx context.Context, script *redisstore.Script, keys []string, args []any, pin redisstore.Pin) (any, error)
}

func (s *dlqWorkerTestSlots) Cmdable(_ context.Context, _ string) (redis.Cmdable, error) {
	return &dlqWorkerTestCmdable{}, nil
}

func (s *dlqWorkerTestSlots) Run(ctx context.Context, script *redisstore.Script, keys []string, args []any, pin redisstore.Pin) (any, error) {
	return s.runFn(ctx, script, keys, args, pin)
}

type dlqWorkerTestCmdable struct {
	redis.Cmdable
	depth int64
}

func (c *dlqWorkerTestCmdable) HLen(_ context.Context, _ string) *redis.IntCmd {
	if c.depth > 0 {
		return redis.NewIntResult(c.depth, nil)
	}
	return redis.NewIntResult(15, nil)
}

func (c *dlqWorkerTestCmdable) Exists(_ context.Context, _ ...string) *redis.IntCmd {
	return redis.NewIntResult(1, nil)
}

func TestRetentionWorkerDLQRetryOnErrorAndShutdownCancellation(t *testing.T) {
	t.Run("failed destination is retried on next pass without starving later pages", func(t *testing.T) {
		var seen []string
		reaper := &dlqWorkerTestReaper{
			scanFn: func(cursor string) ([]json.RawMessage, string, error) {
				if cursor == "sub_start" {
					return []json.RawMessage{json.RawMessage(`{"id":"sub_fail"}`)}, "sub_page2", nil
				}
				return []json.RawMessage{json.RawMessage(`{"id":"sub_ok"}`)}, "", nil
			},
		}
		slots := &dlqWorkerTestSlots{
			runFn: func(_ context.Context, _ *redisstore.Script, keys []string, _ []any, _ redisstore.Pin) (any, error) {
				if len(keys) > 0 {
					seen = append(seen, keys[0])
					if keys[0] == "{dlq:sub_fail}" {
						return nil, context.DeadlineExceeded
					}
				}
				return int64(2), nil
			},
		}
		state := &Sweeper{
			reaper:   reaper,
			slots:    slots,
			writePin: redisstore.Pin{Local: 1, Timeout: time.Second},
			cfg: WorkerConfig{
				BatchSize:  10,
				WebhookDLQ: webhook.DLQRetentionConfig{MaxAge: time.Hour, MaxEntries: 10},
			},
			metrics:   observability.NewRetentionMetrics(),
			dlqCursor: "sub_start",
		}
		if _, hadErr := state.runWebhookDLQPass(context.Background(), state.fenceGuard); !hadErr {
			t.Fatal("expected hadErr=true when destination reap fails")
		}
		if state.dlqCursor != "sub_page2" {
			t.Fatalf("dlqCursor = %q, want %q so later pages are not starved", state.dlqCursor, "sub_page2")
		}
		if len(state.dlqRetryIDs) != 1 || state.dlqRetryIDs[0] != "sub_fail" {
			t.Fatalf("dlqRetryIDs = %v, want [sub_fail]", state.dlqRetryIDs)
		}
		// Second pass must retry sub_fail AND reap sub_ok from the next page.
		evicted, hadErr := state.runWebhookDLQPass(context.Background(), state.fenceGuard)
		if !hadErr || evicted != 2 {
			t.Fatalf("second pass = (evicted=%d, hadErr=%v), want (2, true)", evicted, hadErr)
		}
		if len(seen) != 3 || seen[0] != "{dlq:sub_fail}" || seen[1] != "{dlq:sub_fail}" || seen[2] != "{dlq:sub_ok}" {
			t.Fatalf("reap sequence = %v, want [sub_fail, sub_fail, sub_ok]", seen)
		}
	})

	t.Run("shutdown cancellation preserves partial eviction count and does not mark pass failed", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		reaper := &dlqWorkerTestReaper{
			raws: []json.RawMessage{
				json.RawMessage(`{"id":"sub_1"}`),
				json.RawMessage(`{"id":"sub_2"}`),
			},
			next: "sub_next",
		}
		slots := &dlqWorkerTestSlots{
			runFn: func(_ context.Context, _ *redisstore.Script, _ []string, _ []any, _ redisstore.Pin) (any, error) {
				cancel()
				return int64(4), nil
			},
		}
		metrics := observability.NewRetentionMetrics()
		state := &Sweeper{
			reaper:   reaper,
			slots:    slots,
			writePin: redisstore.Pin{Local: 1, Timeout: time.Second},
			cfg: WorkerConfig{
				BatchSize:  10,
				WebhookDLQ: webhook.DLQRetentionConfig{MaxAge: time.Hour, MaxEntries: 10},
			},
			metrics: metrics,
		}
		evicted, hadErr := state.runWebhookDLQPass(ctx, state.fenceGuard)
		if hadErr {
			t.Fatal("expected hadErr=false on graceful context cancellation")
		}
		if evicted != 4 {
			t.Fatalf("evicted = %d, want 4", evicted)
		}
		var prom strings.Builder
		metrics.WritePrometheus(context.Background(), &prom)
		if !strings.Contains(prom.String(), `chef_orchestrator_retention_webhook_dlq_evicted_total{source="sweeper"} 4`) {
			t.Fatalf("expected partial eviction count recorded in metrics, got:\n%s", prom.String())
		}
	})
}
