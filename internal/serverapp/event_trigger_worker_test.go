package serverapp

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestControlPlaneConfigDecodesAndValidatesEventTriggerStream(t *testing.T) {
	cfgPath := filepath.Join("..", "..", "configs", "control-plane.json")
	cfg, err := loadControlPlaneFile(cfgPath)
	if err != nil {
		t.Fatalf("loadControlPlaneFile(%s): %v", cfgPath, err)
	}
	if cfg.EventTriggerStream.StreamGroup != "chef-event-triggers" {
		t.Fatalf("StreamGroup = %q, want chef-event-triggers", cfg.EventTriggerStream.StreamGroup)
	}
	if cfg.EventTriggerStream.BootstrapPolicy != string(controlsvc.EventTriggerBootstrapTail) {
		t.Fatalf("BootstrapPolicy = %q, want tail", cfg.EventTriggerStream.BootstrapPolicy)
	}
	if cfg.EventTriggerStream.MaxDeliveryAttempts < 1 {
		t.Fatalf("MaxDeliveryAttempts = %d, want >= 1", cfg.EventTriggerStream.MaxDeliveryAttempts)
	}

	// Fail closed when replay window exceeds idempotency_done_ttl_ms.
	bad := cfg
	bad.EventTriggerStream.BootstrapPolicy = string(controlsvc.EventTriggerBootstrapBoundedReplay)
	bad.EventTriggerStream.BootstrapReplayWindowMS = bad.IdempotencyDoneTTLMS + 1
	if err := validateControlPlaneFile(bad); err == nil {
		t.Fatal("expected validateControlPlaneFile to reject bootstrap_replay_window_ms > idempotency_done_ttl_ms")
	}

	// Fail closed on missing stream_group.
	badGroup := cfg
	badGroup.EventTriggerStream.StreamGroup = ""
	if err := validateControlPlaneFile(badGroup); err == nil {
		t.Fatal("expected validateControlPlaneFile to reject empty stream_group")
	}
}

type stubTriggerStreamSlotProvider struct {
	redisstore.SlotClientProvider
	cmd redis.Cmdable
}

func (s stubTriggerStreamSlotProvider) Cmdable(context.Context, string) (redis.Cmdable, error) {
	return s.cmd, nil
}

type stubTriggerStreamOutbox struct{}

func (stubTriggerStreamOutbox) Pending(context.Context, int64, string, int) ([]domain.Event, error) {
	return nil, nil
}

func (stubTriggerStreamOutbox) BridgeToStream(context.Context, int, []domain.Event, int64) (int64, error) {
	return 0, nil
}

func (stubTriggerStreamOutbox) DeadLetterTriggerEvent(context.Context, int, string, string, int64, string, string, string, string, int64) (string, error) {
	return "", nil
}

type stubTriggerStreamEvaluator struct{}

func (stubTriggerStreamEvaluator) EvaluateInternalEventsBatch(context.Context, []domain.Event) ([]controlsvc.InternalEventEvalOutcome, error) {
	return nil, nil
}

type stubTriggerStreamCmdable struct {
	redis.Cmdable
}

func (stubTriggerStreamCmdable) XInfoGroups(ctx context.Context, key string) *redis.XInfoGroupsCmd {
	cmd := redis.NewXInfoGroupsCmd(ctx, key)
	cmd.SetVal([]redis.XInfoGroup{{Name: "chef-event-triggers", Pending: 2, Lag: 3}})
	return cmd
}

func (stubTriggerStreamCmdable) XLen(ctx context.Context, key string) *redis.IntCmd {
	cmd := redis.NewIntCmd(ctx, "xlen", key)
	cmd.SetVal(4)
	return cmd
}

func TestServeMetricsExposesEventTriggerStreamMetrics(t *testing.T) {
	consumer, err := controlsvc.NewEventTriggerStreamConsumer(controlsvc.EventTriggerStreamConfig{
		EventShardCount:       1,
		StreamGroup:           "chef-event-triggers",
		ConsumerName:          "chef-server-test",
		OutboxPollInterval:    10 * time.Millisecond,
		OutboxBatchSize:       8,
		StreamMaxLen:          100,
		StreamReadBlock:       10 * time.Millisecond,
		StreamReadBatchSize:   8,
		StreamClaimMinIdle:    10 * time.Millisecond,
		StreamClaimInterval:   10 * time.Millisecond,
		StreamClaimBatchSize:  8,
		MaxDeliveryAttempts:   3,
		BootstrapPolicy:       controlsvc.EventTriggerBootstrapTail,
		IdempotencyDoneTTL:    time.Hour,
		DLQMaxLen:             100,
		WorkerShutdownTimeout: time.Second,
	}, controlsvc.EventTriggerStreamDeps{
		Slots:     stubTriggerStreamSlotProvider{cmd: stubTriggerStreamCmdable{}},
		Outbox:    stubTriggerStreamOutbox{},
		Evaluator: stubTriggerStreamEvaluator{},
		Clock:     systemClock{},
	})
	if err != nil {
		t.Fatalf("NewEventTriggerStreamConsumer: %v", err)
	}
	consumer.Metrics().RecordReclaimed(0, 1)
	consumer.Metrics().RecordEvalError(0, controlsvc.TriggerEvalErrorEvalFailed)
	consumer.Metrics().RecordDLQRouted(0)

	health, err := observability.NewHealth([]string{domain.Control}, nil)
	if err != nil {
		t.Fatalf("NewHealth: %v", err)
	}
	metrics := newServeMetrics(serverConfig{
		planes:   []string{domain.Control},
		buckets:  []float64{0.01, 0.1, 1},
		handlers: planeHandlers{eventTriggerConsumer: consumer},
	}, health)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	metrics.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		`chef_control_event_trigger_stream_lag{shard="0"} 5`,
		`chef_control_event_trigger_dlq_depth{shard="0"} 4`,
		`chef_control_event_trigger_reclaimed_total{shard="0"} 1`,
		`chef_control_event_trigger_eval_errors_total{reason="eval_error",shard="0"} 1`,
		`chef_control_event_trigger_dlq_routed_total{shard="0"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics output missing %q:\n%s", want, body)
		}
	}
}
