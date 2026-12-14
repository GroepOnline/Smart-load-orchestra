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
// per-subscription DLQ depth gauges in Prometheus 0.0.4 text format. Scrape
// failures are explicit sentinel gauges instead of false zero-valued lag or
// depth series.
func (m *Metrics) WritePrometheus(
	ctx context.Context,
	out *strings.Builder,
	lagFn func(context.Context) (map[int]int64, error),
	dlqFn func(context.Context) (map[string]int64, error),
) {
	snap := collectScrapes(ctx, lagFn, dlqFn)
	writeScrapeErrors(out, lagFn != nil, snap.lagErr, dlqFn != nil, snap.dlqErr)

	if lagFn != nil {
		shards := make([]int, 0, len(snap.lags))
		for shard := range snap.lags {
			shards = append(shards, shard)
		}
		slices.Sort(shards)
		out.WriteString("# HELP chef_relay_stream_lag Pending and unacknowledged Valkey Stream entries per event shard.\n")
		out.WriteString("# TYPE chef_relay_stream_lag gauge\n")
		for _, shard := range shards {
			fmt.Fprintf(out, "chef_relay_stream_lag{shard=%q} %d\n", strconv.Itoa(shard), snap.lags[shard])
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
		subs := make([]string, 0, len(snap.depths))
		for sub := range snap.depths {
			subs = append(subs, sub)
		}
		slices.Sort(subs)
		out.WriteString("# HELP chef_relay_dlq_depth Current dead-letter queue entries per webhook subscription.\n")
		out.WriteString("# TYPE chef_relay_dlq_depth gauge\n")
		for _, sub := range subs {
			fmt.Fprintf(out, "chef_relay_dlq_depth{subscription=%q} %d\n", sub, snap.depths[sub])
		}
	}
}

type scrapeSnapshot struct {
	lags   map[int]int64
	lagErr error
	depths map[string]int64
	dlqErr error
}

func collectScrapes(
	ctx context.Context,
	lagFn func(context.Context) (map[int]int64, error),
	dlqFn func(context.Context) (map[string]int64, error),
) scrapeSnapshot {
	var snap scrapeSnapshot
	if lagFn != nil {
		snap.lags, snap.lagErr = lagFn(ctx)
	}
	if dlqFn != nil {
		snap.depths, snap.dlqErr = dlqFn(ctx)
	}
	return snap
}

func writeScrapeErrors(out *strings.Builder, includeLag bool, lagErr error, includeDLQ bool, dlqErr error) {
	if !includeLag && !includeDLQ {
		return
	}
	out.WriteString("# HELP chef_relay_scrape_error Relay metrics collection failure by scope.\n")
	out.WriteString("# TYPE chef_relay_scrape_error gauge\n")
	if includeLag {
		writeScrapeError(out, "stream_lag", lagErr)
	}
	if includeDLQ {
		writeScrapeError(out, "dlq_depth", dlqErr)
	}
}

func writeScrapeError(out *strings.Builder, scope string, scrapeErr error) {
	value := 0
	if scrapeErr != nil {
		value = 1
	}
	fmt.Fprintf(out, "chef_relay_scrape_error{scope=%q} %d\n", scope, value)
}
