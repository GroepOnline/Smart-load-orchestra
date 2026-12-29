package webhook

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
)

func (p *fakeSlotProvider) evictExpiredLocked(hashKey, idxKey, cutoffMember string, limit int) int64 {
	if cutoffMember == "" || limit < 1 {
		return 0
	}
	zs := p.ensureZSet(idxKey)
	var expired []string
	for m := range zs {
		if m < cutoffMember {
			expired = append(expired, m)
		}
	}
	slices.Sort(expired)
	if len(expired) > limit {
		expired = expired[:limit]
	}
	for _, m := range expired {
		delete(zs, m)
		if _, id, ok := strings.Cut(m, "|"); ok && id != "" {
			delete(p.hashes[hashKey], id)
		}
	}
	return int64(len(expired))
}

func (p *fakeSlotProvider) evictExcessLocked(hashKey, idxKey string, maxEntries int64, limit int) int64 {
	if maxEntries <= 0 || limit < 1 {
		return 0
	}
	zs := p.ensureZSet(idxKey)
	if int64(len(zs)) <= maxEntries {
		return 0
	}
	excess := int(int64(len(zs)) - maxEntries)
	if excess > limit {
		excess = limit
	}
	members := make([]string, 0, len(zs))
	for m := range zs {
		members = append(members, m)
	}
	slices.Sort(members)
	for _, m := range members[:excess] {
		delete(zs, m)
		if _, id, ok := strings.Cut(m, "|"); ok && id != "" {
			delete(p.hashes[hashKey], id)
		}
	}
	return int64(excess)
}

func TestRedisDeadLetterQueuePutEnforcesDepthAndAgeAtomically(t *testing.T) {
	ctx := context.Background()
	slots := &fakeSlotProvider{}
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	metrics := observability.NewRetentionMetrics()
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	dlq, err := NewRedisDeadLetterQueueWithRetention(slots, "sub_bounded", testDLQWritePin, DeadLetterRetentionConfig{
		MaxEntries: 2,
		MaxAge:     30 * time.Minute,
		Clock:      func() time.Time { return now },
		Metrics:    metrics,
		Logger:     logger,
	})
	if err != nil {
		t.Fatalf("NewRedisDeadLetterQueueWithRetention: %v", err)
	}

	// Insert an old entry (already > 30m old) plus 3 recent entries.
	entries := []DeadLetter{
		{ID: "dl_old", FirstFailedAt: now.Add(-45 * time.Minute), LastFailedAt: now.Add(-45 * time.Minute)},
		{ID: "dl_1", FirstFailedAt: now.Add(-10 * time.Minute), LastFailedAt: now.Add(-10 * time.Minute)},
		{ID: "dl_2", FirstFailedAt: now.Add(-5 * time.Minute), LastFailedAt: now.Add(-5 * time.Minute)},
		{ID: "dl_3", FirstFailedAt: now.Add(-1 * time.Minute), LastFailedAt: now.Add(-1 * time.Minute)},
	}
	for _, e := range entries {
		if err := dlq.Put(ctx, e); err != nil {
			t.Fatalf("Put %s: %v", e.ID, err)
		}
	}

	listed, err := dlq.List(ctx)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(listed) != 2 || listed[0].ID != "dl_2" || listed[1].ID != "dl_3" {
		t.Fatalf("unexpected remaining dead letters: %+v", listed)
	}
	if len(slots.zsets["{dlq:sub_bounded}:idx"]) != 2 {
		t.Fatalf("index cardinality = %d, want 2", len(slots.zsets["{dlq:sub_bounded}:idx"]))
	}

	var prom strings.Builder
	metrics.WritePrometheus(ctx, &prom)
	if !strings.Contains(prom.String(), "chef_orchestrator_retention_webhook_dlq_evicted_total 2\n") {
		t.Fatalf("expected 2 evicted dead letters in metrics, got:\n%s", prom.String())
	}
	if !strings.Contains(logBuf.String(), "webhook dead-letter entries evicted on write") {
		t.Fatalf("expected structured eviction log, got: %s", logBuf.String())
	}
}

func TestReapDeadLetterQueueEvictsIdleExpiredAndExcess(t *testing.T) {
	ctx := context.Background()
	slots := &fakeSlotProvider{}
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)

	dlq, err := NewRedisDeadLetterQueue(slots, "sub_idle", testDLQWritePin)
	if err != nil {
		t.Fatalf("NewRedisDeadLetterQueue: %v", err)
	}
	for i, age := range []time.Duration{2 * time.Hour, 90 * time.Minute, 10 * time.Minute} {
		id := "dl_" + string(rune('a'+i))
		if err := dlq.Put(ctx, DeadLetter{ID: id, FirstFailedAt: now.Add(-age), LastFailedAt: now.Add(-age)}); err != nil {
			t.Fatalf("Put %s: %v", id, err)
		}
	}

	evicted, err := ReapDeadLetterQueue(ctx, slots, testDLQWritePin, "sub_idle", 10, time.Hour, now, 10)
	if err != nil {
		t.Fatalf("ReapDeadLetterQueue: %v", err)
	}
	if evicted != 2 {
		t.Fatalf("evicted = %d, want 2", evicted)
	}
	listed, err := dlq.List(ctx)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(listed) != 1 || listed[0].ID != "dl_c" {
		t.Fatalf("unexpected remaining dead letters: %+v", listed)
	}
}
