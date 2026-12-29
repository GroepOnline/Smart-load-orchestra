package retention

import (
	"fmt"
	"math"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

const maxDurationMillis = math.MaxInt64 / int64(time.Millisecond)

// PolicyConfig holds the Class-C retention policy parameters loaded from
// configs/control-plane.json.
type PolicyConfig struct {
	SweeperIntervalMS           int64 `json:"sweeper_interval_ms"`
	SweeperBatchSize            int   `json:"sweeper_batch_size"`
	EventMaxAgeMS               int64 `json:"event_max_age_ms"`
	EventMaxEntries             int64 `json:"event_max_entries"`
	DecisionTraceMaxAgeMS       int64 `json:"decision_trace_max_age_ms"`
	DecisionTraceMaxEntries     int64 `json:"decision_trace_max_entries"`
	DecisionTraceMinRetentionMS int64 `json:"decision_trace_min_retention_ms"`
	WebhookDLQMaxAgeMS          int64 `json:"webhook_dlq_max_age_ms"`
	WebhookDLQMaxEntries        int64 `json:"webhook_dlq_max_entries"`
}

// WorkerConfig holds the parsed durations and bounds used by the periodic
// retention sweeper worker.
type WorkerConfig struct {
	Interval      time.Duration
	BatchSize     int
	Events        redisstore.EventRetentionConfig
	DecisionTrace redisstore.DecisionTraceRetentionConfig
	WebhookDLQ    webhook.DLQRetentionConfig
}

// Validate enforces fail-fast bounds on all retention policy parameters.
func (p PolicyConfig) Validate() error {
	for _, field := range []struct {
		name  string
		value int64
		maxV  int64
	}{
		{"sweeper_interval_ms", p.SweeperIntervalMS, maxDurationMillis},
		{"event_max_age_ms", p.EventMaxAgeMS, maxDurationMillis},
		{"decision_trace_max_age_ms", p.DecisionTraceMaxAgeMS, maxDurationMillis},
		{"decision_trace_min_retention_ms", p.DecisionTraceMinRetentionMS, maxDurationMillis},
		{"webhook_dlq_max_age_ms", p.WebhookDLQMaxAgeMS, maxDurationMillis},
	} {
		if field.value < 1 || field.value > field.maxV {
			return fmt.Errorf("control plane config retention.%s must be between 1 and %d", field.name, field.maxV)
		}
	}
	if p.SweeperBatchSize < 1 {
		return fmt.Errorf("control plane config retention.sweeper_batch_size must be positive")
	}
	if p.EventMaxEntries < 1 {
		return fmt.Errorf("control plane config retention.event_max_entries must be positive")
	}
	if p.DecisionTraceMaxEntries < 1 {
		return fmt.Errorf("control plane config retention.decision_trace_max_entries must be positive")
	}
	if p.WebhookDLQMaxEntries < 1 {
		return fmt.Errorf("control plane config retention.webhook_dlq_max_entries must be positive")
	}
	if p.DecisionTraceMinRetentionMS > p.DecisionTraceMaxAgeMS {
		return fmt.Errorf(
			"control plane config retention.decision_trace_min_retention_ms (%d) must be <= retention.decision_trace_max_age_ms (%d)",
			p.DecisionTraceMinRetentionMS,
			p.DecisionTraceMaxAgeMS,
		)
	}
	return nil
}

// ValidateAgainstAcceptTTL ensures KindDecisionTrace records are never pruned
// while still inside an active accept lease recovery window.
func (p PolicyConfig) ValidateAgainstAcceptTTL(acceptTTLMS int64) error {
	if acceptTTLMS <= 0 {
		return nil
	}
	if p.DecisionTraceMinRetentionMS <= acceptTTLMS {
		return fmt.Errorf(
			"control plane config retention.decision_trace_min_retention_ms (%d) must be > offline contract accept_ttl_ms (%d)",
			p.DecisionTraceMinRetentionMS,
			acceptTTLMS,
		)
	}
	return nil
}

// WorkerConfig converts PolicyConfig into typed durations and bounds.
func (p PolicyConfig) WorkerConfig() WorkerConfig {
	return WorkerConfig{
		Interval:  time.Duration(p.SweeperIntervalMS) * time.Millisecond,
		BatchSize: p.SweeperBatchSize,
		Events: redisstore.EventRetentionConfig{
			MaxAge:     time.Duration(p.EventMaxAgeMS) * time.Millisecond,
			MaxEntries: p.EventMaxEntries,
		},
		DecisionTrace: redisstore.DecisionTraceRetentionConfig{
			MaxAge:       time.Duration(p.DecisionTraceMaxAgeMS) * time.Millisecond,
			MaxEntries:   p.DecisionTraceMaxEntries,
			MinRetention: time.Duration(p.DecisionTraceMinRetentionMS) * time.Millisecond,
		},
		WebhookDLQ: p.DLQRetention(),
	}
}

// DLQRetention returns the webhook dead-letter queue retention configuration.
func (p PolicyConfig) DLQRetention() webhook.DLQRetentionConfig {
	return webhook.DLQRetentionConfig{
		MaxAge:     time.Duration(p.WebhookDLQMaxAgeMS) * time.Millisecond,
		MaxEntries: p.WebhookDLQMaxEntries,
	}
}
