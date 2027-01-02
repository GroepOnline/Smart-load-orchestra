package relay

import (
	"context"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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

type deliveryMetricSnapshot struct {
	counters map[deliveryMetricKey]*atomic.Uint64
	sorted   []deliveryMetricKey
}

// Metrics tracks relay delivery outcomes and formats Prometheus exposition
// lines for stream lag, delivery outcomes, and per-subscription DLQ depth.
type Metrics struct {
	fast atomic.Pointer[deliveryMetricSnapshot]
	mu   sync.Mutex
}

// NewMetrics returns an empty relay metrics tracker.
func NewMetrics() *Metrics {
	m := &Metrics{}
	m.fast.Store(&deliveryMetricSnapshot{
		counters: make(map[deliveryMetricKey]*atomic.Uint64),
	})
	return m
}

// RecordDelivery increments the delivery outcome counter for one subscription.
func (m *Metrics) RecordDelivery(subscriptionID, outcome string) {
	key := deliveryMetricKey{subscription: subscriptionID, outcome: outcome}
	if snap := m.fast.Load(); snap != nil {
		if ctr, ok := snap.counters[key]; ok {
			ctr.Add(1)
			return
		}
	}
	m.recordDeliverySlow(key)
}

func (m *Metrics) recordDeliverySlow(key deliveryMetricKey) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur := m.fast.Load()
	if cur != nil {
		if ctr, ok := cur.counters[key]; ok {
			ctr.Add(1)
			return
		}
	}
	var nextMap map[deliveryMetricKey]*atomic.Uint64
	var nextSorted []deliveryMetricKey
	if cur != nil {
		nextMap = make(map[deliveryMetricKey]*atomic.Uint64, len(cur.counters)+1)
		maps.Copy(nextMap, cur.counters)
		nextSorted = make([]deliveryMetricKey, len(cur.sorted)+1)
		copy(nextSorted, cur.sorted)
		nextSorted[len(cur.sorted)] = key
	} else {
		nextMap = make(map[deliveryMetricKey]*atomic.Uint64, 1)
		nextSorted = []deliveryMetricKey{key}
	}
	ctr := &atomic.Uint64{}
	ctr.Store(1)
	nextMap[key] = ctr
	slices.SortFunc(nextSorted, compareDeliveryMetricKey)
	m.fast.Store(&deliveryMetricSnapshot{
		counters: nextMap,
		sorted:   nextSorted,
	})
}

func compareDeliveryMetricKey(a, b deliveryMetricKey) int {
	if c := strings.Compare(a.subscription, b.subscription); c != 0 {
		return c
	}
	return strings.Compare(a.outcome, b.outcome)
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
	deliverySnap := m.fast.Load()
	deliveryCount := 0
	if deliverySnap != nil {
		deliveryCount = len(deliverySnap.sorted)
	}
	out.Grow(512 + len(snap.lags)*48 + deliveryCount*96 + len(snap.depths)*64)

	var scratch [64]byte
	writeScrapeErrors(out, lagFn != nil, snap.lagErr, dlqFn != nil, snap.dlqErr)

	if lagFn != nil {
		var shardBuf [32]int
		shards := shardBuf[:0]
		if len(snap.lags) > len(shardBuf) {
			shards = make([]int, 0, len(snap.lags))
		}
		for shard := range snap.lags {
			shards = append(shards, shard)
		}
		slices.Sort(shards)
		out.WriteString("# HELP chef_relay_stream_lag Pending and unacknowledged Valkey Stream entries per event shard.\n")
		out.WriteString("# TYPE chef_relay_stream_lag gauge\n")
		for _, shard := range shards {
			out.WriteString("chef_relay_stream_lag{shard=\"")
			out.Write(strconv.AppendInt(scratch[:0], int64(shard), 10))
			out.WriteString("\"} ")
			out.Write(strconv.AppendInt(scratch[:0], snap.lags[shard], 10))
			out.WriteByte('\n')
		}
	}

	out.WriteString("# HELP chef_relay_deliveries_total Outbound webhook deliveries partitioned by subscription and outcome.\n")
	out.WriteString("# TYPE chef_relay_deliveries_total counter\n")
	if deliverySnap != nil {
		for _, k := range deliverySnap.sorted {
			out.WriteString("chef_relay_deliveries_total{outcome=")
			out.Write(strconv.AppendQuote(scratch[:0], k.outcome))
			out.WriteString(",subscription=")
			out.Write(strconv.AppendQuote(scratch[:0], k.subscription))
			out.WriteString("} ")
			out.Write(strconv.AppendUint(scratch[:0], deliverySnap.counters[k].Load(), 10))
			out.WriteByte('\n')
		}
	}

	if dlqFn != nil {
		var subBuf [32]string
		subs := subBuf[:0]
		if len(snap.depths) > len(subBuf) {
			subs = make([]string, 0, len(snap.depths))
		}
		for sub := range snap.depths {
			subs = append(subs, sub)
		}
		slices.Sort(subs)
		out.WriteString("# HELP chef_relay_dlq_depth Current dead-letter queue entries per webhook subscription.\n")
		out.WriteString("# TYPE chef_relay_dlq_depth gauge\n")
		for _, sub := range subs {
			out.WriteString("chef_relay_dlq_depth{subscription=")
			out.Write(strconv.AppendQuote(scratch[:0], sub))
			out.WriteString("} ")
			out.Write(strconv.AppendInt(scratch[:0], snap.depths[sub], 10))
			out.WriteByte('\n')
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
	var scratch [64]byte
	out.WriteString("chef_relay_scrape_error{scope=")
	out.Write(strconv.AppendQuote(scratch[:0], scope))
	if scrapeErr != nil {
		out.WriteString("} 1\n")
	} else {
		out.WriteString("} 0\n")
	}
}
