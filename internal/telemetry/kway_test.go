package telemetry

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func newStore(t *testing.T, cfg Config) *MemoryShardStore {
	t.Helper()
	store, err := NewMemoryShardStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func newMerger(t *testing.T, reader ShardReader, cfg Config) *Merger {
	t.Helper()
	m, err := NewMerger(reader, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func appendAt(t *testing.T, store *MemoryShardStore, shard int, ms int64, name string) StreamID {
	t.Helper()
	id, err := store.Append(context.Background(), StreamEvent{
		EventID: name,
		Type:    "test.event",
		Shard:   shard,
		ID:      StreamID{MS: ms},
		Data:    []byte(strconv.Itoa(int(ms))),
	})
	if err != nil {
		t.Fatalf("Append(%s, shard %d, ms %d): %v", name, shard, ms, err)
	}
	return id
}

func TestAppendAssignsSequences(t *testing.T) {
	store := newStore(t, Config{})
	if got := appendAt(t, store, 3, 50, "a"); got != (StreamID{MS: 50, Seq: 0}) {
		t.Fatalf("first seq = %v, want 50-0", got)
	}
	if got := appendAt(t, store, 3, 50, "b"); got != (StreamID{MS: 50, Seq: 1}) {
		t.Fatalf("same-ms seq = %v, want 50-1", got)
	}
	if got := appendAt(t, store, 3, 51, "c"); got != (StreamID{MS: 51, Seq: 0}) {
		t.Fatalf("new-ms seq = %v, want 51-0", got)
	}
	if got := appendAt(t, store, 0, 50, "other-shard"); got != (StreamID{MS: 50, Seq: 0}) {
		t.Fatalf("other shard seq = %v, want 50-0", got)
	}
	if got := appendAt(t, store, 4, 0, "epoch"); got != (StreamID{MS: 0, Seq: 1}) {
		t.Fatalf("zero-ms seq = %v, want 0-1", got)
	}
}

func TestAppendValidation(t *testing.T) {
	store := newStore(t, Config{ShardCount: 4})
	appendAt(t, store, 1, 100, "a")
	for _, tt := range []struct {
		name string
		ev   StreamEvent
	}{
		{"shard high", StreamEvent{Shard: 4, ID: StreamID{MS: 1}}},
		{"shard negative", StreamEvent{Shard: -1, ID: StreamID{MS: 1}}},
		{"negative ms", StreamEvent{Shard: 0, ID: StreamID{MS: -3}}},
		{"non-monotonic", StreamEvent{Shard: 1, ID: StreamID{MS: 99}}},
	} {
		if _, err := store.Append(context.Background(), tt.ev); err == nil {
			t.Errorf("Append(%s) should fail", tt.name)
		}
	}
	if _, err := store.Append(cancelledCtx(), StreamEvent{Shard: 0, ID: StreamID{MS: 1}}); err == nil {
		t.Error("Append with cancelled context should fail")
	}
}

func cancelledCtx() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func TestReadAfterWindow(t *testing.T) {
	store := newStore(t, Config{ShardCount: 2})
	for i := int64(0); i < 5; i++ {
		appendAt(t, store, 1, 10+i, fmt.Sprintf("e%d", i))
	}
	all, err := store.ReadAfter(context.Background(), 1, StreamID{}, 10)
	if err != nil || len(all) != 5 {
		t.Fatalf("ReadAfter start = %d events, %v", len(all), err)
	}
	mid, err := store.ReadAfter(context.Background(), 1, StreamID{MS: 12, Seq: 0}, 10)
	if err != nil || len(mid) != 2 || mid[0].EventID != "e3" {
		t.Fatalf("ReadAfter mid = %v, %v", mid, err)
	}
	capped, err := store.ReadAfter(context.Background(), 1, StreamID{}, 2)
	if err != nil || len(capped) != 2 || capped[1].EventID != "e1" {
		t.Fatalf("ReadAfter capped = %v, %v", capped, err)
	}
	none, err := store.ReadAfter(context.Background(), 1, StreamID{MS: 14, Seq: 0}, 10)
	if err != nil || len(none) != 0 {
		t.Fatalf("ReadAfter tail = %v, %v", none, err)
	}
	for _, tt := range []struct {
		shard int
		limit int
	}{
		{-1, 1}, {2, 1}, {0, 0}, {0, -3},
	} {
		if _, err := store.ReadAfter(context.Background(), tt.shard, StreamID{}, tt.limit); err == nil {
			t.Errorf("ReadAfter(shard %d, limit %d) should fail", tt.shard, tt.limit)
		}
	}
	if _, err := store.ReadAfter(cancelledCtx(), 0, StreamID{}, 1); err == nil {
		t.Error("ReadAfter with cancelled context should fail")
	}
}

func TestRingEvictsOldest(t *testing.T) {
	store := newStore(t, Config{ShardCount: 2, RingCapacity: 3})
	for i := int64(0); i < 5; i++ {
		appendAt(t, store, 0, i+1, fmt.Sprintf("e%d", i))
	}
	got, err := store.ReadAfter(context.Background(), 0, StreamID{}, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0].EventID != "e2" || got[2].EventID != "e4" {
		t.Fatalf("ring retained %v, want e2..e4", got)
	}
	tails := store.Tails()
	if tails.ShardCount() != 2 || tails.At(0) != (StreamID{MS: 5, Seq: 0}) {
		t.Fatalf("Tails = %v", tails)
	}
	if tails.At(1) != (StreamID{}) {
		t.Fatalf("empty shard tail = %v, want zero", tails.At(1))
	}
}

func TestMergeDeterministicTotalOrder(t *testing.T) {
	store := newStore(t, Config{})
	var want []StreamEvent
	for shard := 0; shard < domain.EventShardCount; shard++ {
		for _, ms := range []int64{int64(shard), 50, 50, 100 + int64(shard)} {
			id := appendAt(t, store, shard, ms, fmt.Sprintf("s%02d-%d", shard, ms))
			want = append(want, StreamEvent{EventID: id.String(), Shard: shard, ID: id})
		}
	}
	slices.SortFunc(want, func(a, b StreamEvent) int {
		if a.ID.MS != b.ID.MS {
			return int(a.ID.MS - b.ID.MS)
		}
		if a.Shard != b.Shard {
			return a.Shard - b.Shard
		}
		return int(a.ID.Seq - b.ID.Seq)
	})
	m := newMerger(t, store, Config{})
	page, err := m.Merge(context.Background(), NewCursor(domain.EventShardCount), 0)
	if err != nil {
		t.Fatal(err)
	}
	if !page.Done || len(page.Events) != len(want) {
		t.Fatalf("Merge = %d events done=%v, want %d", len(page.Events), page.Done, len(want))
	}
	for i, ev := range page.Events {
		wantKey := fmt.Sprintf("%d-%d-%d", want[i].ID.MS, want[i].Shard, want[i].ID.Seq)
		gotKey := fmt.Sprintf("%d-%d-%d", ev.ID.MS, ev.Shard, ev.ID.Seq)
		if gotKey != wantKey {
			t.Fatalf("event %d = %s, want %s", i, gotKey, wantKey)
		}
		if i > 0 {
			prev := page.Events[i-1]
			less := prev.ID.MS < ev.ID.MS ||
				(prev.ID.MS == ev.ID.MS && prev.Shard < ev.Shard) ||
				(prev.ID.MS == ev.ID.MS && prev.Shard == ev.Shard && prev.ID.Seq < ev.ID.Seq)
			if !less {
				t.Fatalf("event %d out of order: %v then %v", i, prev.ID, ev.ID)
			}
		}
	}
}

func TestMergePaginationNoDuplicatesNoGaps(t *testing.T) {
	store := newStore(t, Config{})
	total := 0
	for shard := 0; shard < domain.EventShardCount; shard++ {
		for i := 0; i <= shard%4; i++ {
			appendAt(t, store, shard, int64(100+10*i+shard), fmt.Sprintf("s%02d-e%d", shard, i))
			total++
		}
	}
	m := newMerger(t, store, Config{PageSize: 7})
	seen := map[string]bool{}
	var prev *StreamEvent
	cursor := NewCursor(domain.EventShardCount)
	pages := 0
	for {
		page, err := m.Merge(context.Background(), cursor, 0)
		if err != nil {
			t.Fatal(err)
		}
		pages++
		for _, ev := range page.Events {
			key := fmt.Sprintf("%d:%s", ev.Shard, ev.ID)
			if seen[key] {
				t.Fatalf("duplicate event %s", key)
			}
			seen[key] = true
			if prev != nil {
				less := prev.ID.MS < ev.ID.MS ||
					(prev.ID.MS == ev.ID.MS && prev.Shard < ev.Shard) ||
					(prev.ID.MS == ev.ID.MS && prev.Shard == ev.Shard && prev.ID.Seq < ev.ID.Seq)
				if !less {
					t.Fatalf("order violated at %v after %v", ev.ID, prev.ID)
				}
			}
			ev := ev
			prev = &ev
		}
		if page.Done {
			if len(page.Events) == 0 && len(seen) == 0 {
				t.Fatal("empty merge reported done without events")
			}
			break
		}
		if len(page.Events) == 0 {
			t.Fatal("merge returned empty page without Done")
		}
		cursor = page.Next
	}
	if len(seen) != total {
		t.Fatalf("merged %d events, want %d", len(seen), total)
	}
	if pages < 2 {
		t.Fatalf("pagination did not engage: %d pages", pages)
	}
}

func TestMergeResumeCursors(t *testing.T) {
	store := newStore(t, Config{})
	for shard := 0; shard < 4; shard++ {
		for i := int64(0); i < 3; i++ {
			appendAt(t, store, shard, 10+10*i, fmt.Sprintf("s%d-e%d", shard, i))
		}
	}
	m := newMerger(t, store, Config{})
	first, err := m.Merge(context.Background(), NewCursor(domain.EventShardCount), 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Events) != 5 || len(first.Resume) != 5 {
		t.Fatalf("first page = %d events, %d cursors", len(first.Events), len(first.Resume))
	}
	if first.Done {
		t.Fatal("first page should not be done")
	}
	if first.Next.At(first.Events[4].Shard) != first.Events[4].ID {
		t.Fatalf("Next mark = %v, want last event %v", first.Next, first.Events[4].ID)
	}
	decoded, err := ParseCursor(first.Resume[0].Encode(), domain.EventShardCount)
	if err != nil {
		t.Fatal(err)
	}
	resumed, err := m.Merge(context.Background(), decoded, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(resumed.Events) == 0 || resumed.Events[0].EventID != first.Events[1].EventID {
		t.Fatalf("resume after event 0 returned %v, want start at event 1", resumed.Events)
	}
	second, err := m.Merge(context.Background(), first.Next, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(second.Events) != 7 || !second.Done {
		t.Fatalf("second page = %d events done=%v", len(second.Events), second.Done)
	}
}

func TestMergePartialAndEmptyShards(t *testing.T) {
	store := newStore(t, Config{})
	appendAt(t, store, 5, 20, "only")
	m := newMerger(t, store, Config{})
	page, err := m.Merge(context.Background(), NewCursor(domain.EventShardCount), 0)
	if err != nil {
		t.Fatal(err)
	}
	if !page.Done || len(page.Events) != 1 || page.Events[0].EventID != "only" {
		t.Fatalf("page = %v", page.Events)
	}
	empty, err := m.Merge(context.Background(), page.Next, 0)
	if err != nil || !empty.Done || len(empty.Events) != 0 {
		t.Fatalf("empty merge = %v, %v", empty.Events, err)
	}
	if empty.Next.At(5) != page.Next.At(5) {
		t.Error("empty merge should preserve the input cursor")
	}
}

func TestMergeLimitClamps(t *testing.T) {
	store := newStore(t, Config{})
	for i := int64(0); i < 20; i++ {
		appendAt(t, store, 0, i+1, fmt.Sprintf("e%d", i))
	}
	m := newMerger(t, store, Config{PageSize: 6})
	page, err := m.Merge(context.Background(), NewCursor(domain.EventShardCount), 100)
	if err != nil || len(page.Events) != 6 {
		t.Fatalf("limit clamp = %d events, %v", len(page.Events), err)
	}
	if _, err := m.Merge(context.Background(), NewCursor(0), 0); err == nil {
		t.Error("cursor with no shards should fail")
	}
	if _, err := m.Merge(cancelledCtx(), NewCursor(domain.EventShardCount), 0); err == nil {
		t.Error("cancelled context should fail")
	}
}

type failReader struct{ err error }

func (r failReader) ReadAfter(context.Context, int, StreamID, int) ([]StreamEvent, error) {
	return nil, r.err
}

func TestMergePropagatesReaderError(t *testing.T) {
	want := fmt.Errorf("backend down")
	m, err := NewMerger(failReader{err: want}, Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Merge(context.Background(), NewCursor(domain.EventShardCount), 0); err == nil || err.Error() != want.Error() {
		t.Fatalf("Merge err = %v, want %v", err, want)
	}
	if _, err := NewMerger(nil, Config{}); err == nil {
		t.Error("nil reader should fail")
	}
	if _, err := NewMerger(failReader{}, Config{ShardCount: -1}); err == nil {
		t.Error("invalid config should fail")
	}
}

func TestStoreConcurrentAccess(t *testing.T) {
	store := newStore(t, Config{})
	m := newMerger(t, store, Config{PageSize: 1000})
	var wg sync.WaitGroup
	for shard := 0; shard < domain.EventShardCount; shard++ {
		wg.Add(1)
		go func(shard int) {
			defer wg.Done()
			for i := int64(0); i < 40; i++ {
				_, _ = store.Append(context.Background(), StreamEvent{
					EventID: fmt.Sprintf("s%d-e%d", shard, i),
					Shard:   shard,
					ID:      StreamID{MS: i},
				})
			}
		}(shard)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			_, _ = m.Merge(context.Background(), NewCursor(domain.EventShardCount), 10)
			_ = store.Tails()
		}
	}()
	wg.Wait()
	page, err := m.Merge(context.Background(), NewCursor(domain.EventShardCount), 1000)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Events) != 40*domain.EventShardCount {
		t.Fatalf("merged %d events, want %d", len(page.Events), 40*domain.EventShardCount)
	}
}

type telemetryReaderFunc func(context.Context, int, StreamID, int) ([]StreamEvent, error)

func (f telemetryReaderFunc) ReadAfter(ctx context.Context, shard int, after StreamID, limit int) ([]StreamEvent, error) {
	return f(ctx, shard, after, limit)
}

func TestMergeUsesFeedShard(t *testing.T) {
	reader := telemetryReaderFunc(func(_ context.Context, shard int, after StreamID, _ int) ([]StreamEvent, error) {
		if after != (StreamID{}) {
			return nil, nil
		}
		return []StreamEvent{{ID: StreamID{MS: 1, Seq: int64(2 - shard)}}}, nil
	})
	m := newMerger(t, reader, Config{ShardCount: 2})
	for _, count := range []int{1, 3} {
		if _, err := m.Merge(context.Background(), NewCursor(count), 0); err == nil {
			t.Errorf("accepted %d-shard cursor", count)
		}
	}
	page, err := m.Merge(context.Background(), NewCursor(2), 0)
	if err != nil || len(page.Events) != 2 || page.Events[0].Shard != 0 || page.Events[1].Shard != 1 {
		t.Fatalf("unexpected merge: %+v, %v", page, err)
	}
}

func TestMergeRejectsRegressingBatch(t *testing.T) {
	reader := telemetryReaderFunc(func(context.Context, int, StreamID, int) ([]StreamEvent, error) {
		return []StreamEvent{{ID: StreamID{MS: 2}}, {ID: StreamID{MS: 1}}}, nil
	})
	m := newMerger(t, reader, Config{ShardCount: 1})
	if _, err := m.Merge(context.Background(), NewCursor(1), 1); err == nil {
		t.Fatal("accepted out-of-order reader batch")
	}
}

func TestStoreOwnsPayload(t *testing.T) {
	ctx := context.Background()
	store := newStore(t, Config{ShardCount: 1})
	payload := []byte("original")
	if _, err := store.Append(ctx, StreamEvent{Data: payload}); err != nil {
		t.Fatal(err)
	}
	payload[0] = 'X'
	for range 2 {
		events, err := store.ReadAfter(ctx, 0, StreamID{}, 1)
		if err != nil || len(events) != 1 || string(events[0].Data) != "original" {
			t.Fatalf("payload changed: %+v, %v", events, err)
		}
		events[0].Data[0] = 'Y'
	}
}
