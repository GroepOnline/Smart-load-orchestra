package control

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
)

const (
	// TriggerEvalErrorMalformedPayload marks stream entries with missing or invalid JSON payloads.
	TriggerEvalErrorMalformedPayload = "malformed_payload"
	// TriggerEvalErrorEvalFailed marks EvaluateInternalEvent failures.
	TriggerEvalErrorEvalFailed = "eval_error"
	// TriggerEvalErrorBatchPrefetch marks transient batch job prefetch failures.
	TriggerEvalErrorBatchPrefetch = "batch_prefetch_error"
	// TriggerEvalErrorMaxDeliveryExceeded marks entries reclaimed past MaxDeliveryAttempts.
	TriggerEvalErrorMaxDeliveryExceeded = "max_delivery_exceeded"
)

type triggerEvalErrKey struct {
	shard  int
	reason string
}

// EventTriggerStreamMetrics tracks internal event trigger stream consumer
// counters and renders Prometheus 0.0.4 exposition lines for per-shard lag,
// reclaimed entries, evaluation errors, and dead-letter depth.
type EventTriggerStreamMetrics struct {
	mu         sync.Mutex
	reclaimed  map[int]uint64
	evalErrors map[triggerEvalErrKey]uint64
	dlqRouted  map[int]uint64
}

// NewEventTriggerStreamMetrics returns an empty metrics collector.
func NewEventTriggerStreamMetrics() *EventTriggerStreamMetrics {
	return &EventTriggerStreamMetrics{
		reclaimed:  make(map[int]uint64),
		evalErrors: make(map[triggerEvalErrKey]uint64),
		dlqRouted:  make(map[int]uint64),
	}
}

// RecordReclaimed adds n reclaimed pending entries for shard.
func (m *EventTriggerStreamMetrics) RecordReclaimed(shard int, n int) {
	if m == nil || n <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reclaimed[shard] += uint64(n)
}

// RecordEvalError increments the trigger evaluation error counter for (shard, reason).
func (m *EventTriggerStreamMetrics) RecordEvalError(shard int, reason string) {
	if m == nil {
		return
	}
	if reason == "" {
		reason = TriggerEvalErrorEvalFailed
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.evalErrors[triggerEvalErrKey{shard: shard, reason: reason}]++
}

// RecordDLQRouted increments the dead-lettered entry counter for shard.
func (m *EventTriggerStreamMetrics) RecordDLQRouted(shard int) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dlqRouted[shard]++
}

// WritePrometheus appends consumer group lag, reclaimed entries, evaluation
// errors, dead-letter counters, and per-shard DLQ depth in Prometheus 0.0.4
// text format. Scrape errors emit explicit sentinel gauges.
func (m *EventTriggerStreamMetrics) WritePrometheus(
	ctx context.Context,
	out *strings.Builder,
	lagFn func(context.Context) (map[int]int64, error),
	dlqFn func(context.Context) (map[int]int64, error),
) {
	if m == nil || out == nil {
		return
	}
	var (
		lags   map[int]int64
		lagErr error
		depths map[int]int64
		dlqErr error
	)
	if lagFn != nil {
		lags, lagErr = lagFn(ctx)
	}
	if dlqFn != nil {
		depths, dlqErr = dlqFn(ctx)
	}
	if lagFn != nil || dlqFn != nil {
		out.WriteString("# HELP chef_control_event_trigger_scrape_error Event trigger stream metrics collection failure by scope.\n")
		out.WriteString("# TYPE chef_control_event_trigger_scrape_error gauge\n")
		if lagFn != nil {
			writeTriggerScrapeError(out, "stream_lag", lagErr)
		}
		if dlqFn != nil {
			writeTriggerScrapeError(out, "dlq_depth", dlqErr)
		}
	}

	if lagFn != nil {
		shards := sortedIntKeys(lags)
		out.WriteString("# HELP chef_control_event_trigger_stream_lag Pending and unacknowledged Valkey Stream entries per event shard for internal triggers.\n")
		out.WriteString("# TYPE chef_control_event_trigger_stream_lag gauge\n")
		for _, shard := range shards {
			fmt.Fprintf(out, "chef_control_event_trigger_stream_lag{shard=%q} %d\n", strconv.Itoa(shard), lags[shard])
		}
	}

	m.mu.Lock()
	reclaimedSnap := make(map[int]uint64, len(m.reclaimed))
	maps.Copy(reclaimedSnap, m.reclaimed)
	evalErrSnap := make(map[triggerEvalErrKey]uint64, len(m.evalErrors))
	maps.Copy(evalErrSnap, m.evalErrors)
	dlqRoutedSnap := make(map[int]uint64, len(m.dlqRouted))
	maps.Copy(dlqRoutedSnap, m.dlqRouted)
	m.mu.Unlock()

	out.WriteString("# HELP chef_control_event_trigger_reclaimed_total Total pending internal trigger stream entries reclaimed via XAUTOCLAIM per shard.\n")
	out.WriteString("# TYPE chef_control_event_trigger_reclaimed_total counter\n")
	for _, shard := range sortedUintKeys(reclaimedSnap) {
		fmt.Fprintf(out, "chef_control_event_trigger_reclaimed_total{shard=%q} %d\n", strconv.Itoa(shard), reclaimedSnap[shard])
	}

	errKeys := make([]triggerEvalErrKey, 0, len(evalErrSnap))
	for k := range evalErrSnap {
		errKeys = append(errKeys, k)
	}
	slices.SortFunc(errKeys, func(a, b triggerEvalErrKey) int {
		if a.shard != b.shard {
			if a.shard < b.shard {
				return -1
			}
			return 1
		}
		return strings.Compare(a.reason, b.reason)
	})
	out.WriteString("# HELP chef_control_event_trigger_eval_errors_total Total internal event trigger evaluation errors by shard and reason.\n")
	out.WriteString("# TYPE chef_control_event_trigger_eval_errors_total counter\n")
	for _, k := range errKeys {
		fmt.Fprintf(out, "chef_control_event_trigger_eval_errors_total{reason=%q,shard=%q} %d\n", k.reason, strconv.Itoa(k.shard), evalErrSnap[k])
	}

	out.WriteString("# HELP chef_control_event_trigger_dlq_routed_total Total internal event trigger entries routed to per-shard dead-letter streams.\n")
	out.WriteString("# TYPE chef_control_event_trigger_dlq_routed_total counter\n")
	for _, shard := range sortedUintKeys(dlqRoutedSnap) {
		fmt.Fprintf(out, "chef_control_event_trigger_dlq_routed_total{shard=%q} %d\n", strconv.Itoa(shard), dlqRoutedSnap[shard])
	}

	if dlqFn != nil {
		shards := sortedIntKeys(depths)
		out.WriteString("# HELP chef_control_event_trigger_dlq_depth Current dead-letter stream length per event shard for internal triggers.\n")
		out.WriteString("# TYPE chef_control_event_trigger_dlq_depth gauge\n")
		for _, shard := range shards {
			fmt.Fprintf(out, "chef_control_event_trigger_dlq_depth{shard=%q} %d\n", strconv.Itoa(shard), depths[shard])
		}
	}
}

func writeTriggerScrapeError(out *strings.Builder, scope string, scrapeErr error) {
	value := 0
	if scrapeErr != nil {
		value = 1
	}
	fmt.Fprintf(out, "chef_control_event_trigger_scrape_error{scope=%q} %d\n", scope, value)
}

func sortedIntKeys(m map[int]int64) []int {
	keys := make([]int, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func sortedUintKeys(m map[int]uint64) []int {
	keys := make([]int, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
