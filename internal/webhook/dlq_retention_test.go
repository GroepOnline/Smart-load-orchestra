package webhook

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"
)

func (p *fakeSlotProvider) evictDLQBounds(hashKey, idxKey, readyKey string, maxEntries int64, cutoffTS string, limit int64, excludeMember string) int64 {
	var evicted int64
	z := p.ensureZSet(idxKey)
	h := p.hashes[hashKey]

	if cutoffTS != "" && (limit <= 0 || evicted < limit) {
		bound := cutoffTS + "|"
		members := make([]string, 0, len(z))
		for m := range z {
			if m < bound {
				members = append(members, m)
			}
		}
		slices.Sort(members)
		for _, m := range members {
			if limit > 0 && evicted >= limit {
				break
			}
			delete(z, m)
			if _, id, ok := strings.Cut(m, "|"); ok && id != "" {
				delete(h, id)
			}
			evicted++
		}
	}

	if maxEntries > 0 && (limit <= 0 || evicted < limit) {
		excess := int64(len(z)) - maxEntries
		if excess > 0 {
			if limit > 0 && excess > limit-evicted {
				excess = limit - evicted
			}
			members := make([]string, 0, len(z))
			for m := range z {
				members = append(members, m)
			}
			slices.Sort(members)
			toEvict := excess
			for _, m := range members {
				if toEvict <= 0 {
					break
				}
				if excludeMember != "" && m == excludeMember {
					continue
				}
				delete(z, m)
				if _, id, ok := strings.Cut(m, "|"); ok && id != "" {
					delete(h, id)
				}
				evicted++
				toEvict--
			}
		}
	}

	if len(h) == 0 && p.hashes[readyKey] != nil {
		delete(p.hashes[readyKey], "v")
	}
	return evicted
}

func TestRedisDeadLetterQueuePutEnforcesDepthAndAgeBounds(t *testing.T) {
	ctx := context.Background()
	slots := &fakeSlotProvider{}
	base := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	now := base

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	var observedSub string
	var observedEvicted int64

	dlq, err := NewRedisDeadLetterQueue(
		slots,
		"sub_bounded",
		testDLQWritePin,
		WithDLQQueueRetention(DLQRetentionConfig{
			MaxAge:     10 * time.Minute,
			MaxEntries: 3,
		}),
		WithDLQQueueClock(func() time.Time { return now }),
		WithDLQQueueLogger(logger),
		WithDLQQueueEvictionObserver(func(subID string, evicted int64) {
			observedSub = subID
			observedEvicted += evicted
		}),
	)
	if err != nil {
		t.Fatalf("NewRedisDeadLetterQueue: %v", err)
	}

	// Write 5 entries within the age window: depth cap=3 must evict the 2 oldest.
	for i := range 5 {
		ts := base.Add(time.Duration(i) * time.Second)
		now = ts
		if err := dlq.Put(ctx, DeadLetter{
			ID:            "del_" + string(rune('a'+i)),
			Endpoint:      "https://example.invalid/hook",
			EventType:     "job.failed",
			FirstFailedAt: ts,
			LastFailedAt:  ts,
		}); err != nil {
			t.Fatalf("Put(%d): %v", i, err)
		}
	}
	items, err := dlq.List(ctx)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(items) != 3 {
		t.Fatalf("len(items) = %d, want 3", len(items))
	}
	wantIDs := []string{"del_c", "del_d", "del_e"}
	for i, want := range wantIDs {
		if items[i].ID != want {
			t.Fatalf("items[%d].ID = %q, want %q", i, items[i].ID, want)
		}
	}
	if observedSub != "sub_bounded" || observedEvicted != 2 {
		t.Fatalf("observed sub=%q evicted=%d, want sub_bounded and 2", observedSub, observedEvicted)
	}
	if !strings.Contains(logBuf.String(), "webhook dead-letter entries evicted") {
		t.Fatalf("expected structured eviction log, got %q", logBuf.String())
	}

	// Advance clock past MaxAge (10m) and write one fresh entry: old 3 must evict.
	now = base.Add(15 * time.Minute)
	if err := dlq.Put(ctx, DeadLetter{
		ID:            "del_fresh",
		Endpoint:      "https://example.invalid/hook",
		EventType:     "job.failed",
		FirstFailedAt: now,
		LastFailedAt:  now,
	}); err != nil {
		t.Fatalf("Put(fresh): %v", err)
	}
	items, err = dlq.List(ctx)
	if err != nil {
		t.Fatalf("List after age eviction: %v", err)
	}
	if len(items) != 1 || items[0].ID != "del_fresh" {
		t.Fatalf("items after age eviction = %+v, want only del_fresh", items)
	}
	if observedEvicted != 5 {
		t.Fatalf("observedEvicted = %d, want 5", observedEvicted)
	}
}

func TestReapDeadLetterQueueIdleSubscription(t *testing.T) {
	ctx := context.Background()
	slots := &fakeSlotProvider{}
	base := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)

	dlq, err := NewRedisDeadLetterQueue(slots, "sub_idle", testDLQWritePin)
	if err != nil {
		t.Fatalf("NewRedisDeadLetterQueue: %v", err)
	}
	for i := range 4 {
		ts := base.Add(time.Duration(i) * time.Minute)
		if err := dlq.Put(ctx, DeadLetter{
			ID:            "del_" + string(rune('a'+i)),
			FirstFailedAt: ts,
			LastFailedAt:  ts,
		}); err != nil {
			t.Fatalf("Put(%d): %v", i, err)
		}
	}

	// Reap with MaxAge=10m at base+12m: del_a (t=0) and del_b (t=1m) are < base+2m.
	evicted, err := ReapDeadLetterQueue(
		ctx,
		slots,
		"sub_idle",
		testDLQWritePin,
		DLQRetentionConfig{MaxAge: 10 * time.Minute, MaxEntries: 10},
		base.Add(12*time.Minute),
		10,
	)
	if err != nil {
		t.Fatalf("ReapDeadLetterQueue: %v", err)
	}
	if evicted != 2 {
		t.Fatalf("evicted = %d, want 2", evicted)
	}
	items, err := dlq.List(ctx)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(items) != 2 || items[0].ID != "del_c" || items[1].ID != "del_d" {
		t.Fatalf("remaining items = %+v, want [del_c, del_d]", items)
	}
}

func TestDLQRetentionConfigValidate(t *testing.T) {
	if err := (DLQRetentionConfig{MaxAge: -time.Second}).Validate(); err == nil {
		t.Fatal("expected negative MaxAge to fail")
	}
	if err := (DLQRetentionConfig{MaxEntries: -1}).Validate(); err == nil {
		t.Fatal("expected negative MaxEntries to fail")
	}
	if err := (DLQRetentionConfig{MaxAge: time.Minute, MaxEntries: 10}).Validate(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestRedisDeadLetterQueuePutPreservesJustStoredOldestEntry(t *testing.T) {
	ctx := context.Background()
	slots := &fakeSlotProvider{}
	base := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)

	dlq, err := NewRedisDeadLetterQueue(
		slots,
		"sub_preserve_new",
		testDLQWritePin,
		WithDLQQueueRetention(DLQRetentionConfig{MaxEntries: 2}),
		WithDLQQueueClock(func() time.Time { return base.Add(10 * time.Second) }),
	)
	if err != nil {
		t.Fatalf("NewRedisDeadLetterQueue: %v", err)
	}

	for _, entry := range []DeadLetter{
		{ID: "del_b", FirstFailedAt: base.Add(2 * time.Second), LastFailedAt: base.Add(2 * time.Second)},
		{ID: "del_c", FirstFailedAt: base.Add(3 * time.Second), LastFailedAt: base.Add(3 * time.Second)},
		// Older timestamp than existing entries: must NOT evict itself under MaxEntries=2.
		{ID: "del_a", FirstFailedAt: base.Add(1 * time.Second), LastFailedAt: base.Add(1 * time.Second)},
	} {
		if err := dlq.Put(ctx, entry); err != nil {
			t.Fatalf("Put(%s): %v", entry.ID, err)
		}
	}

	items, err := dlq.List(ctx)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(items) != 2 || items[0].ID != "del_a" || items[1].ID != "del_c" {
		t.Fatalf("remaining items = %+v, want [del_a, del_c]", items)
	}
}

func TestReapDeadLetterQueueBackfillsLegacyUnindexedHash(t *testing.T) {
	ctx := context.Background()
	slots := &fakeSlotProvider{}
	base := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)

	// Populate legacy hash directly without :idx or :idx:ready.
	key := "{dlq:sub_legacy}"
	slots.hashes = map[string]map[string]string{key: {}}
	oldRaw := `{"ID":"del_old","FirstFailedAt":"2026-12-29T12:00:00Z","LastFailedAt":"2026-12-29T12:00:00Z"}`
	newRaw := `{"ID":"del_new","FirstFailedAt":"2026-12-29T12:11:00Z","LastFailedAt":"2026-12-29T12:11:00Z"}`
	slots.hashes[key]["del_old"] = oldRaw
	slots.hashes[key]["del_new"] = newRaw

	evicted, err := ReapDeadLetterQueue(
		ctx,
		slots,
		"sub_legacy",
		testDLQWritePin,
		DLQRetentionConfig{MaxAge: 10 * time.Minute, MaxEntries: 10},
		base.Add(12*time.Minute),
		10,
	)
	if err != nil {
		t.Fatalf("ReapDeadLetterQueue(legacy): %v", err)
	}
	if evicted != 1 {
		t.Fatalf("evicted = %d, want 1", evicted)
	}
	if _, exists := slots.hashes[key]["del_old"]; exists {
		t.Fatal("expected expired legacy entry del_old to be evicted")
	}
	if _, exists := slots.hashes[key]["del_new"]; !exists {
		t.Fatal("expected fresh legacy entry del_new to be retained")
	}
}

func TestReapDeadLetterQueuePreflightSkipsWaitAOFWhenNothingQualifies(t *testing.T) {
	ctx := context.Background()
	slots := &fakeSlotProvider{}
	base := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)

	// 1. Empty queue must skip ControlWebhookDLQReap completely.
	evicted, err := ReapDeadLetterQueue(
		ctx,
		slots,
		"sub_empty",
		testDLQWritePin,
		DLQRetentionConfig{MaxAge: 10 * time.Minute, MaxEntries: 10},
		base,
		10,
	)
	if err != nil {
		t.Fatalf("ReapDeadLetterQueue(empty): %v", err)
	}
	if evicted != 0 {
		t.Fatalf("evicted(empty) = %d, want 0", evicted)
	}
	if len(slots.runs) != 0 {
		t.Fatalf("script runs for empty queue = %d, want 0", len(slots.runs))
	}

	// 2. Non-empty queue with fresh entries under MaxEntries must skip ControlWebhookDLQReap.
	dlq, err := NewRedisDeadLetterQueue(slots, "sub_fresh", testDLQWritePin)
	if err != nil {
		t.Fatalf("NewRedisDeadLetterQueue: %v", err)
	}
	for i := range 3 {
		ts := base.Add(time.Duration(i) * time.Minute)
		if err := dlq.Put(ctx, DeadLetter{
			ID:            "del_fresh_" + string(rune('a'+i)),
			FirstFailedAt: ts,
			LastFailedAt:  ts,
		}); err != nil {
			t.Fatalf("Put(%d): %v", i, err)
		}
	}
	runsBefore := len(slots.runs)
	evicted, err = ReapDeadLetterQueue(
		ctx,
		slots,
		"sub_fresh",
		testDLQWritePin,
		DLQRetentionConfig{MaxAge: 10 * time.Minute, MaxEntries: 10},
		base.Add(5*time.Minute),
		10,
	)
	if err != nil {
		t.Fatalf("ReapDeadLetterQueue(fresh): %v", err)
	}
	if evicted != 0 {
		t.Fatalf("evicted(fresh) = %d, want 0", evicted)
	}
	if len(slots.runs) != runsBefore {
		t.Fatalf("script runs for fresh queue = %d, want 0 new runs", len(slots.runs)-runsBefore)
	}

	// 3. Depth exceeding MaxEntries (even with MaxAge=0) must invoke ControlWebhookDLQReap.
	evicted, err = ReapDeadLetterQueue(
		ctx,
		slots,
		"sub_fresh",
		testDLQWritePin,
		DLQRetentionConfig{MaxAge: 0, MaxEntries: 2},
		base.Add(5*time.Minute),
		10,
	)
	if err != nil {
		t.Fatalf("ReapDeadLetterQueue(excess): %v", err)
	}
	if evicted != 1 {
		t.Fatalf("evicted(excess) = %d, want 1", evicted)
	}
	if len(slots.runs) != runsBefore+1 {
		t.Fatalf("script runs after excess reap = %d, want 1 new run", len(slots.runs)-runsBefore)
	}
}
