package relay

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
)

const (
	// OutcomeOK marks a 2xx webhook delivery.
	OutcomeOK = "ok"
	// OutcomeRetryableDLQ marks a retryable failure persisted to {dlq:<subId>}.
	OutcomeRetryableDLQ = "retryable_dlq"
	// OutcomePermanentError marks a non-retryable failure (4xx, 3xx, SSRF).
	OutcomePermanentError = "permanent_error"
)

type deliveryMetricKey struct {
	subscription string
	outcome      string
}

// Metrics tracks relay delivery outcomes and formats Prometheus exposition
// lines for stream lag, delivery outcomes, and per-subscription DLQ depth.
type Metrics struct {
	mu         sync.Mutex
	deliveries map[deliveryMetricKey]uint64
}

// NewMetrics returns an empty relay metrics tracker.
func NewMetrics() *Metrics {
	return &Metrics{deliveries: make(map[deliveryMetricKey]uint64)}
}

// RecordDelivery increments the delivery outcome counter for one subscription.
func (m *Metrics) RecordDelivery(subscriptionID, outcome string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deliveries[deliveryMetricKey{subscription: subscriptionID, outcome: outcome}]++
}

// WritePrometheus appends relay stream lag, delivery outcome counters, and
// per-subscription DLQ depth gauges in Prometheus 0.0.4 text format.
func (m *Metrics) WritePrometheus(
	ctx context.Context,
	out *strings.Builder,
	lagFn func(context.Context) map[int]int64,
	dlqFn func(context.Context) map[string]int64,
) {
	if lagFn != nil {
		lags := lagFn(ctx)
		shards := make([]int, 0, len(lags))
		for shard := range lags {
			shards = append(shards, shard)
		}
		slices.Sort(shards)
		out.WriteString("# HELP chef_relay_stream_lag Pending and unacknowledged Valkey Stream entries per event shard.\n")
		out.WriteString("# TYPE chef_relay_stream_lag gauge\n")
		for _, shard := range shards {
			fmt.Fprintf(out, "chef_relay_stream_lag{shard=%q} %d\n", strconv.Itoa(shard), lags[shard])
		}
	}

	m.mu.Lock()
	snapshot := make(map[deliveryMetricKey]uint64, len(m.deliveries))
	for k, v := range m.deliveries {
		snapshot[k] = v
	}
	m.mu.Unlock()

	keys := make([]deliveryMetricKey, 0, len(snapshot))
	for k := range snapshot {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b deliveryMetricKey) int {
		if c := strings.Compare(a.subscription, b.subscription); c != 0 {
			return c
		}
		return strings.Compare(a.outcome, b.outcome)
	})
	out.WriteString("# HELP chef_relay_deliveries_total Outbound webhook deliveries partitioned by subscription and outcome.\n")
	out.WriteString("# TYPE chef_relay_deliveries_total counter\n")
	for _, k := range keys {
		fmt.Fprintf(out, "chef_relay_deliveries_total{outcome=%q,subscription=%q} %d\n", k.outcome, k.subscription, snapshot[k])
	}

	if dlqFn != nil {
		depths := dlqFn(ctx)
		subs := make([]string, 0, len(depths))
		for sub := range depths {
			subs = append(subs, sub)
		}
		slices.Sort(subs)
		out.WriteString("# HELP chef_relay_dlq_depth Current dead-letter queue entries per webhook subscription.\n")
		out.WriteString("# TYPE chef_relay_dlq_depth gauge\n")
		for _, sub := range subs {
			fmt.Fprintf(out, "chef_relay_dlq_depth{subscription=%q} %d\n", sub, depths[sub])
		}
	}
}
