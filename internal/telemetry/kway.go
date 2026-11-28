package telemetry

import (
	"container/heap"
	"context"
	"fmt"
	"slices"
	"sync"
)

// StreamEvent is one record stored on exactly one shard.
type StreamEvent struct {
	EventID string
	Type    string
	Shard   int
	ID      StreamID
	Data    []byte
}

// ShardReader serves a shard's stream strictly after a watermark, oldest
// first, bounded by limit.
type ShardReader interface {
	ReadAfter(ctx context.Context, shard int, after StreamID, limit int) ([]StreamEvent, error)
}

// ShardWriter appends a record to its shard and assigns the next sequence.
type ShardWriter interface {
	Append(ctx context.Context, ev StreamEvent) (StreamID, error)
}

// MemoryShardStore is a bounded in-memory ring per shard implementing the
// ShardReader/ShardWriter ports so replay paths run without Redis.
type MemoryShardStore struct {
	mu       sync.Mutex
	shards   int
	capacity int
	started  []bool
	last     []StreamID
	rings    [][]StreamEvent
}

func NewMemoryShardStore(cfg Config) (*MemoryShardStore, error) {
	cfg = cfg.normalized()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &MemoryShardStore{
		shards:   cfg.ShardCount,
		capacity: cfg.RingCapacity,
		started:  make([]bool, cfg.ShardCount),
		last:     make([]StreamID, cfg.ShardCount),
		rings:    make([][]StreamEvent, cfg.ShardCount),
	}, nil
}

func (s *MemoryShardStore) ShardCount() int {
	return s.shards
}

func (s *MemoryShardStore) Append(ctx context.Context, ev StreamEvent) (StreamID, error) {
	if err := ctx.Err(); err != nil {
		return StreamID{}, err
	}
	if ev.Shard < 0 || ev.Shard >= s.shards {
		return StreamID{}, fmt.Errorf("telemetry: shard %d out of range", ev.Shard)
	}
	if ev.ID.MS < 0 {
		return StreamID{}, fmt.Errorf("telemetry: negative stream timestamp")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var seq int64
	if s.started[ev.Shard] {
		last := s.last[ev.Shard]
		if ev.ID.MS < last.MS {
			return StreamID{}, fmt.Errorf("telemetry: non-monotonic append on shard %d", ev.Shard)
		}
		if ev.ID.MS == last.MS {
			seq = last.Seq + 1
		}
	} else if ev.ID.MS == 0 {
		seq = 1
	}
	ev.ID.Seq = seq
	s.started[ev.Shard] = true
	s.last[ev.Shard] = ev.ID
	ev.Data = slices.Clone(ev.Data)
	ring := append(s.rings[ev.Shard], ev)
	if len(ring) > s.capacity {
		ring = slices.Delete(ring, 0, len(ring)-s.capacity)
	}
	s.rings[ev.Shard] = ring
	return ev.ID, nil
}

func (s *MemoryShardStore) ReadAfter(ctx context.Context, shard int, after StreamID, limit int) ([]StreamEvent, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if shard < 0 || shard >= s.shards {
		return nil, fmt.Errorf("telemetry: shard %d out of range", shard)
	}
	if limit < 1 {
		return nil, fmt.Errorf("telemetry: read limit %d out of range", limit)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ring := s.rings[shard]
	start, found := slices.BinarySearchFunc(ring, after, func(ev StreamEvent, mark StreamID) int {
		return ev.ID.Compare(mark)
	})
	if found {
		start++
	}
	if remaining := len(ring) - start; remaining < limit {
		limit = remaining
	}
	if limit < 1 {
		return nil, nil
	}
	events := slices.Clone(ring[start : start+limit])
	for i := range events {
		events[i].Data = slices.Clone(events[i].Data)
	}
	return events, nil
}

// Tails snapshots the newest watermark of every shard, the resume point for a
// live tail that must skip already stored history.
func (s *MemoryShardStore) Tails() Cursor {
	s.mu.Lock()
	defer s.mu.Unlock()
	marks := make([]StreamID, s.shards)
	for i, ring := range s.rings {
		if n := len(ring); n > 0 {
			marks[i] = ring[n-1].ID
		}
	}
	return Cursor{marks: marks}
}

// ReplayPage is one bounded merge result; Resume[i] resumes strictly after
// Events[i] and doubles as the SSE Last-Event-ID for that frame.
type ReplayPage struct {
	Events []StreamEvent
	Resume []Cursor
	Next   Cursor
	Done   bool
}

// Merger drains up to domain.EventShardCount shard streams through a min-heap ordered by
// (timestamp_ms, shard_id, sequence_id), bit-identical on amd64 and arm64.
type Merger struct {
	reader ShardReader
	shards int
	page   int
	batch  int
}

func NewMerger(reader ShardReader, cfg Config) (*Merger, error) {
	cfg = cfg.normalized()
	if reader == nil {
		return nil, fmt.Errorf("telemetry: nil shard reader")
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &Merger{reader: reader, shards: cfg.ShardCount, page: cfg.PageSize, batch: cfg.ReadBatch}, nil
}

func (m *Merger) Merge(ctx context.Context, after Cursor, limit int) (ReplayPage, error) {
	if limit <= 0 || limit > m.page {
		limit = m.page
	}
	shards := m.shards
	if after.ShardCount() != shards {
		return ReplayPage{}, fmt.Errorf("telemetry: cursor shard count %d, want %d", after.ShardCount(), shards)
	}
	feeds, h, err := m.openFeeds(ctx, after, shards)
	if err != nil {
		return ReplayPage{}, err
	}
	var events []StreamEvent
	var resume []Cursor
	for h.Len() > 0 && len(events) < limit {
		if err := ctx.Err(); err != nil {
			return ReplayPage{}, err
		}
		feed := heap.Pop(h).(*shardFeed)
		ev := feed.pending[0]
		feed.pending = feed.pending[1:]
		feed.after = ev.ID
		ev.Shard = feed.shard
		events = append(events, ev)
		marks := make([]StreamID, shards)
		for i, other := range feeds {
			marks[i] = other.after
		}
		resume = append(resume, Cursor{marks: marks})
		if err := feed.fill(ctx, m.reader, m.batch); err != nil {
			return ReplayPage{}, err
		}
		if len(feed.pending) > 0 {
			heap.Push(h, feed)
		}
	}
	next := after
	if len(resume) > 0 {
		next = resume[len(resume)-1]
	}
	return ReplayPage{Events: events, Resume: resume, Next: next, Done: h.Len() == 0}, nil
}

type shardFeed struct {
	shard   int
	after   StreamID
	pending []StreamEvent
	drained bool
}

// openFeeds primes one feed per shard and pushes the non-empty ones onto the heap.
func (m *Merger) openFeeds(ctx context.Context, after Cursor, shards int) ([]*shardFeed, *mergeHeap, error) {
	feeds := make([]*shardFeed, shards)
	h := &mergeHeap{}
	for i := range feeds {
		mark := after.At(i)
		if mark.MS < 0 || mark.Seq < 0 {
			return nil, nil, fmt.Errorf("telemetry: invalid cursor watermark on shard %d", i)
		}
		feeds[i] = &shardFeed{shard: i, after: mark}
		if err := feeds[i].fill(ctx, m.reader, m.batch); err != nil {
			return nil, nil, err
		}
		if len(feeds[i].pending) > 0 {
			heap.Push(h, feeds[i])
		}
	}
	return feeds, h, nil
}

func (f *shardFeed) fill(ctx context.Context, reader ShardReader, batch int) error {
	if f.drained || len(f.pending) > 0 {
		return nil
	}
	events, err := reader.ReadAfter(ctx, f.shard, f.after, batch)
	if err != nil {
		return err
	}
	if len(events) == 0 {
		f.drained = true
		return nil
	}
	if len(events) > batch {
		return fmt.Errorf("telemetry: reader exceeded batch limit on shard %d", f.shard)
	}
	prev := f.after
	for _, ev := range events {
		if ev.ID.MS < 0 || ev.ID.Seq < 0 || ev.ID.Compare(prev) <= 0 {
			return fmt.Errorf("telemetry: invalid or non-increasing reader ID on shard %d", f.shard)
		}
		prev = ev.ID
	}
	f.pending = events
	return nil
}

type mergeHeap []*shardFeed

func (h mergeHeap) Len() int {
	return len(h)
}

func (h mergeHeap) Less(i, j int) bool {
	a, b := h[i].pending[0], h[j].pending[0]
	if a.ID.MS != b.ID.MS {
		return a.ID.MS < b.ID.MS
	}
	if h[i].shard != h[j].shard {
		return h[i].shard < h[j].shard
	}
	return a.ID.Seq < b.ID.Seq
}

func (h mergeHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
}

func (h *mergeHeap) Push(x any) {
	*h = append(*h, x.(*shardFeed))
}

func (h *mergeHeap) Pop() any {
	old := *h
	n := len(old)
	feed := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return feed
}
