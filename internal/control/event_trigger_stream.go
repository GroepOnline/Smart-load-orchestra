package control

import "github.com/GroepOnline/Smart-load-orchestra/internal/control/triggers"

// TriggerEvalResult summarizes the outcome of evaluating EventTrigger rules.
type TriggerEvalResult = triggers.TriggerEvalResult

// InternalEventEvalOutcome captures the evaluation result for one event in a batch.
type InternalEventEvalOutcome = triggers.InternalEventEvalOutcome

// EventTriggerBootstrapPolicy controls the starting offset when initializing a
// missing Valkey Streams consumer group on "{ev:<shard>}:stream".
type EventTriggerBootstrapPolicy = triggers.EventTriggerBootstrapPolicy

const (
	// EventTriggerBootstrapTail starts new consumer groups at "$" (stream tail).
	EventTriggerBootstrapTail = triggers.EventTriggerBootstrapTail
	// EventTriggerBootstrapBoundedReplay starts new consumer groups at
	// (now - bootstrap_replay_window_ms).
	EventTriggerBootstrapBoundedReplay = triggers.EventTriggerBootstrapBoundedReplay

	// TriggerEvalErrorMalformedPayload marks stream entries with missing or invalid JSON payloads.
	TriggerEvalErrorMalformedPayload = triggers.TriggerEvalErrorMalformedPayload
	// TriggerEvalErrorEvalFailed marks EvaluateInternalEvent failures.
	TriggerEvalErrorEvalFailed = triggers.TriggerEvalErrorEvalFailed
	// TriggerEvalErrorBatchPrefetch marks transient batch job prefetch failures.
	TriggerEvalErrorBatchPrefetch = triggers.TriggerEvalErrorBatchPrefetch
	// TriggerEvalErrorMaxDeliveryExceeded marks entries reclaimed past MaxDeliveryAttempts.
	TriggerEvalErrorMaxDeliveryExceeded = triggers.TriggerEvalErrorMaxDeliveryExceeded
)

// EventTriggerStreamFileConfig is the Class-C JSON configuration block for the
// internal event trigger stream consumer.
type EventTriggerStreamFileConfig = triggers.EventTriggerStreamFileConfig

// EventTriggerStreamConfig configures EventTriggerStreamConsumer.
type EventTriggerStreamConfig = triggers.EventTriggerStreamConfig

// EventTriggerOutbox is the subset of redisstore.OutboxStore required by
// EventTriggerStreamConsumer.
type EventTriggerOutbox = triggers.EventTriggerOutbox

// InternalEventBatchEvaluator evaluates a batch of internal domain events
// against persisted EventTrigger rules.
type InternalEventBatchEvaluator = triggers.InternalEventBatchEvaluator

// EventTriggerStreamDeps wires dependencies into EventTriggerStreamConsumer.
type EventTriggerStreamDeps = triggers.EventTriggerStreamDeps

// EventTriggerStreamConsumer bridges outbox shards into Valkey Streams and
// evaluates internal event triggers.
type EventTriggerStreamConsumer = triggers.EventTriggerStreamConsumer

// EventTriggerStreamMetrics tracks internal event trigger stream counters and
// renders Prometheus metrics.
type EventTriggerStreamMetrics = triggers.EventTriggerStreamMetrics

// NewEventTriggerStreamConsumer validates cfg and deps and returns a ready consumer.
func NewEventTriggerStreamConsumer(cfg EventTriggerStreamConfig, deps EventTriggerStreamDeps) (*EventTriggerStreamConsumer, error) {
	return triggers.NewEventTriggerStreamConsumer(cfg, deps)
}

// NewEventTriggerStreamMetrics returns an empty metrics collector.
func NewEventTriggerStreamMetrics() *EventTriggerStreamMetrics {
	return triggers.NewEventTriggerStreamMetrics()
}
