package runtime

import (
	"bytes"
	"errors"
	"sync"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

// LogStats is a point-in-time accounting of a LogBuffer, used for telemetry
// reconciliation once connectivity returns.
type LogStats struct {
	CapacityBytes  int64  `json:"capacity_bytes"`
	BufferedBytes  int64  `json:"buffered_bytes"`
	BufferedChunks int64  `json:"buffered_chunks"`
	DroppedBytes   uint64 `json:"dropped_bytes"`
	DroppedChunks  uint64 `json:"dropped_chunks"`
}

// LogBuffer is a bounded in-memory FIFO of log chunks for offline buffering.
// The capacity is Class-C data (offline_log_buffer_bytes) supplied to
// NewLogBuffer; the buffer never grows past it. Under backpressure the oldest
// chunks are evicted first; a single chunk larger than the whole capacity is
// dropped entirely. All counts are cumulative for the buffer's lifetime.
type LogBuffer struct {
	capacity int64

	mu           sync.Mutex
	chunks       [][]byte
	used         int64
	droppedBytes uint64
	droppedN     uint64
	stream       *redact.StreamRedactor
}

// NewLogBuffer returns a buffer bounded to capacityBytes.
func NewLogBuffer(capacityBytes int64) (*LogBuffer, error) {
	if capacityBytes < 1 {
		return nil, errInvalidLogBufferCapacity
	}
	return &LogBuffer{capacity: capacityBytes}, nil
}

var errInvalidLogBufferCapacity = errors.New("runtime: log buffer capacity must be >= 1")

// SetRedactor attaches a streaming multi-pattern redactor bounded to the
// buffer's capacity. Passing nil flushes any pending redacted tail and clears
// the active stream redactor.
func (b *LogBuffer) SetRedactor(r *redact.LogRedactor) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.stream != nil {
		if tail := b.stream.Flush(); len(tail) > 0 {
			b.appendLocked(tail)
		}
		b.stream = nil
	}
	if r != nil {
		b.stream = redact.NewStreamRedactor(r, byteCountForInt64(b.capacity))
	}
}

// FlushRedactor flushes any remaining holdback bytes from the active streaming
// redactor into the buffer after scrubbing.
func (b *LogBuffer) FlushRedactor() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.stream == nil {
		return
	}
	if tail := b.stream.Flush(); len(tail) > 0 {
		b.appendLocked(tail)
	}
}

// Append copies p into the buffer as one chunk after scrubbing secrets,
// evicting oldest chunks until it fits. Empty input is a no-op. Always
// succeeds: overflow is recorded as drops, never as an error.
func (b *LogBuffer) Append(p []byte) {
	if len(p) == 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.stream != nil {
		if emitted := b.stream.Write(p); len(emitted) > 0 {
			b.appendLocked(emitted)
		}
		return
	}
	b.appendLocked(redact.DefaultPatternRedactor().ScrubBytes(p))
}

func (b *LogBuffer) appendLocked(chunk []byte) {
	if len(chunk) == 0 {
		return
	}
	size := int64(len(chunk))
	if size > b.capacity {
		b.droppedBytes += uint64(size)
		b.droppedN++
		return
	}
	// Compare size against the remaining room (capacity - used) instead of
	// used + size: the sum can overflow for a capacity near MaxInt64, and a
	// wrapped negative would skip eviction and corrupt the accounting.
	// used <= capacity is an invariant here, so the subtraction cannot wrap.
	for size > b.capacity-b.used && len(b.chunks) > 0 {
		old := b.chunks[0]
		b.chunks[0] = nil
		b.chunks = b.chunks[1:]
		b.used -= int64(len(old))
		b.droppedBytes += uint64(len(old))
		b.droppedN++
	}
	b.chunks = append(b.chunks, chunk)
	b.used += size
}

// Write implements io.Writer; every byte is accepted (loss is tracked via
// Stats, not via short writes).
func (b *LogBuffer) Write(p []byte) (int, error) {
	b.Append(p)
	return len(p), nil
}

// Snapshot returns the buffered chunks oldest-first without removing them.
func (b *LogBuffer) Snapshot() [][]byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([][]byte, 0, len(b.chunks)+1)
	for _, c := range b.chunks {
		out = append(out, bytes.Clone(c))
	}
	if b.stream != nil {
		if peek := b.stream.PeekRedacted(); len(peek) > 0 {
			out = append(out, peek)
		}
	}
	return out
}

// Drain returns all buffered chunks oldest-first and empties the buffer.
// Unlike Snapshot the chunks are not cloned: ownership of the returned slices
// transfers to the caller and the buffer keeps no references. Dropped counters
// are cumulative and survive the drain.
func (b *LogBuffer) Drain() [][]byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := b.chunks
	b.chunks = nil
	b.used = 0
	return out
}

// restore puts a drained batch back ahead of chunks appended while that batch
// was in flight. If the batch no longer fits, eviction follows the same
// oldest-first rule as Append and is counted in the drop accounting.
func (b *LogBuffer) restore(chunks [][]byte) {
	if len(chunks) == 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	combined := make([][]byte, 0, len(chunks)+len(b.chunks))
	combined = append(combined, chunks...)
	combined = append(combined, b.chunks...)
	var used int64
	for _, chunk := range combined {
		used += int64(len(chunk))
	}
	for used > b.capacity && len(combined) > 0 {
		old := combined[0]
		combined[0] = nil
		combined = combined[1:]
		used -= int64(len(old))
		b.droppedBytes += uint64(len(old))
		b.droppedN++
	}
	b.chunks = combined
	b.used = used
}

// Stats returns the current accounting snapshot.
func (b *LogBuffer) Stats() LogStats {
	b.mu.Lock()
	defer b.mu.Unlock()
	return LogStats{
		CapacityBytes:  b.capacity,
		BufferedBytes:  b.used,
		BufferedChunks: int64(len(b.chunks)),
		DroppedBytes:   b.droppedBytes,
		DroppedChunks:  b.droppedN,
	}
}
