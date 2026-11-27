package runtime

import (
	"fmt"
	"math"
	"sync"
	"testing"
)

func TestNewLogBufferCapacity(t *testing.T) {
	if _, err := NewLogBuffer(0); err == nil {
		t.Fatal("zero capacity accepted")
	}
	if _, err := NewLogBuffer(-5); err == nil {
		t.Fatal("negative capacity accepted")
	}
	if _, err := NewLogBuffer(1); err != nil {
		t.Fatalf("capacity 1 rejected: %v", err)
	}
}

func TestLogBufferAppendAndSnapshot(t *testing.T) {
	b, err := NewLogBuffer(1024)
	if err != nil {
		t.Fatal(err)
	}
	b.Append([]byte("one"))
	b.Append([]byte("two"))
	b.Append(nil) // no-op
	b.Append([]byte{})
	snap := b.Snapshot()
	if len(snap) != 2 || string(snap[0]) != "one" || string(snap[1]) != "two" {
		t.Fatalf("snapshot = %q", snap)
	}
	st := b.Stats()
	if st.BufferedBytes != 6 || st.BufferedChunks != 2 || st.DroppedBytes != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestLogBufferWrite(t *testing.T) {
	b, _ := NewLogBuffer(64)
	n, err := b.Write([]byte("hello"))
	if err != nil || n != 5 {
		t.Fatalf("Write = %d, %v", n, err)
	}
}

func TestLogBufferEvictsOldest(t *testing.T) {
	b, _ := NewLogBuffer(10)
	b.Append([]byte("aaaaa")) // 5
	b.Append([]byte("bbbbb")) // 10 total, full
	b.Append([]byte("cc"))    // evicts aaaaa -> used 7
	st := b.Stats()
	if st.BufferedBytes != 7 {
		t.Fatalf("buffered = %d; want 7", st.BufferedBytes)
	}
	if st.DroppedBytes != 5 || st.DroppedChunks != 1 {
		t.Fatalf("dropped = %d bytes/%d chunks; want 5/1", st.DroppedBytes, st.DroppedChunks)
	}
	snap := b.Snapshot()
	if len(snap) != 2 || string(snap[0]) != "bbbbb" || string(snap[1]) != "cc" {
		t.Fatalf("order after eviction wrong: %q", snap)
	}
}

func TestLogBufferEvictsMultiple(t *testing.T) {
	b, _ := NewLogBuffer(6)
	b.Append([]byte("aa"))
	b.Append([]byte("bb"))
	b.Append([]byte("cc"))
	b.Append([]byte("dddddd")) // needs 6: evicts aa,bb,cc
	st := b.Stats()
	if st.BufferedBytes != 6 || st.DroppedChunks != 3 || st.DroppedBytes != 6 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestLogBufferOversizedChunk(t *testing.T) {
	b, _ := NewLogBuffer(4)
	b.Append([]byte("tiny"))
	b.Append([]byte("waytoolongchunk"))
	st := b.Stats()
	if st.DroppedBytes != uint64(len("waytoolongchunk")) || st.DroppedChunks != 1 {
		t.Fatalf("oversized chunk not accounted: %+v", st)
	}
	if st.BufferedBytes != 4 {
		t.Fatalf("existing chunk lost: %+v", st)
	}
	snap := b.Snapshot()
	if len(snap) != 1 || string(snap[0]) != "tiny" {
		t.Fatalf("snapshot = %q", snap)
	}
}

func TestLogBufferDrain(t *testing.T) {
	b, _ := NewLogBuffer(64)
	b.Append([]byte("x"))
	b.Append([]byte("yy"))
	out := b.Drain()
	if len(out) != 2 {
		t.Fatalf("drain = %d chunks", len(out))
	}
	if st := b.Stats(); st.BufferedBytes != 0 || st.BufferedChunks != 0 {
		t.Fatalf("stats after drain = %+v", st)
	}
	if b.Snapshot() != nil && len(b.Snapshot()) != 0 {
		t.Fatal("snapshot not empty after drain")
	}
}

func TestLogBufferDroppedSurvivesDrain(t *testing.T) {
	b, _ := NewLogBuffer(2)
	b.Append([]byte("aaa")) // dropped (oversized)
	b.Drain()
	if st := b.Stats(); st.DroppedBytes != 3 {
		t.Fatalf("dropped reset by drain: %+v", st)
	}
}

func TestLogBufferConcurrent(t *testing.T) {
	b, _ := NewLogBuffer(4096)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				b.Append([]byte(fmt.Sprintf("g%d-i%d", g, i)))
			}
		}(g)
	}
	wg.Wait()
	st := b.Stats()
	if st.BufferedBytes > st.CapacityBytes {
		t.Fatalf("buffered %d exceeds capacity %d", st.BufferedBytes, st.CapacityBytes)
	}
	if st.BufferedBytes+int64(st.DroppedBytes) <= 0 {
		t.Fatal("no bytes accounted")
	}
}

// TestLogBufferAccountingAtInt64Ceiling pins the overflow-safe capacity check.
// With the accounting sitting at the top of the int64 range, the old
// "used + size > capacity" comparison wrapped negative: eviction was skipped,
// the append went through and BufferedBytes turned negative. The white-box
// setup reaches that state without allocating an exabyte-sized chunk.
func TestLogBufferAccountingAtInt64Ceiling(t *testing.T) {
	b, err := NewLogBuffer(math.MaxInt64)
	if err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	b.chunks = [][]byte{make([]byte, 1)}
	b.used = math.MaxInt64 - 1
	b.mu.Unlock()

	b.Append([]byte("xy"))

	st := b.Stats()
	if st.BufferedBytes != math.MaxInt64 {
		t.Fatalf("buffered = %d; want %d (the old sum wrapped negative)", st.BufferedBytes, int64(math.MaxInt64))
	}
	if st.BufferedBytes < 0 || st.BufferedBytes > st.CapacityBytes {
		t.Fatalf("buffered = %d outside [0, %d]", st.BufferedBytes, st.CapacityBytes)
	}
	if st.DroppedBytes != 1 || st.DroppedChunks != 1 {
		t.Fatalf("dropped = %d/%d; want 1/1 (oldest chunk evicted)", st.DroppedBytes, st.DroppedChunks)
	}
	if snap := b.Snapshot(); len(snap) != 1 || string(snap[0]) != "xy" {
		t.Fatalf("snapshot = %q; want the new chunk only", snap)
	}
}
