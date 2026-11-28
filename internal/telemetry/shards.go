package telemetry

import (
	"cmp"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// Config carries the Class-C telemetry knobs; zero fields fall back to
// validated defaults and every constructor rejects out-of-range values.
type Config struct {
	ShardCount   int
	PageSize     int
	ReadBatch    int
	RingCapacity int
	RetryDelay   time.Duration
}

func (c Config) normalized() Config {
	if c.ShardCount == 0 {
		c.ShardCount = domain.EventShardCount
	}
	if c.PageSize == 0 {
		c.PageSize = 100
	}
	if c.ReadBatch == 0 {
		c.ReadBatch = c.PageSize
	}
	if c.RingCapacity == 0 {
		c.RingCapacity = 4096
	}
	return c
}

func (c Config) validate() error {
	switch {
	case !domain.ValidEventShardCount(c.ShardCount):
		return fmt.Errorf("telemetry: shard count %d out of range [1,%d]", c.ShardCount, domain.EventShardCount)
	case c.PageSize < 1:
		return fmt.Errorf("telemetry: page size %d out of range", c.PageSize)
	case c.ReadBatch < 1:
		return fmt.Errorf("telemetry: read batch %d out of range", c.ReadBatch)
	case c.RingCapacity < 1:
		return fmt.Errorf("telemetry: ring capacity %d out of range", c.RingCapacity)
	case c.RetryDelay != 0 && c.RetryDelay < time.Millisecond:
		return fmt.Errorf("telemetry: retry delay must be zero or at least one millisecond, got %s", c.RetryDelay)
	}
	return nil
}

// StreamID is one position inside a shard stream, written "<ms>-<seq>".
type StreamID struct {
	MS  int64
	Seq int64
}

func (id StreamID) Compare(other StreamID) int {
	if c := cmp.Compare(id.MS, other.MS); c != 0 {
		return c
	}
	return cmp.Compare(id.Seq, other.Seq)
}

func (id StreamID) String() string {
	return strconv.FormatInt(id.MS, 10) + "-" + strconv.FormatInt(id.Seq, 10)
}

func ParseStreamID(raw string) (StreamID, error) {
	ms, seq, ok := strings.Cut(raw, "-")
	if !ok || ms == "" || seq == "" {
		return StreamID{}, fmt.Errorf("telemetry: malformed stream id %q", raw)
	}
	msv, err := strconv.ParseInt(ms, 10, 64)
	if err != nil || msv < 0 {
		return StreamID{}, fmt.Errorf("telemetry: malformed stream id %q", raw)
	}
	sqv, err := strconv.ParseInt(seq, 10, 64)
	if err != nil || sqv < 0 {
		return StreamID{}, fmt.Errorf("telemetry: malformed stream id %q", raw)
	}
	return StreamID{MS: msv, Seq: sqv}, nil
}

// Router maps tenant or entity ids onto the hash-tagged shard stream keys
// deterministically on every architecture.
type Router struct {
	count int
}

func NewRouter(cfg Config) (*Router, error) {
	cfg = cfg.normalized()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &Router{count: cfg.ShardCount}, nil
}

func (r *Router) ShardCount() int {
	return r.count
}

func (r *Router) ShardFor(id string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(id))
	return int(h.Sum32() % uint32(r.count))
}

func (r *Router) StreamKey(shard int) string {
	return "{ev:" + strconv.Itoa(shard) + "}"
}

func (r *Router) KeyFor(id string) string {
	return r.StreamKey(r.ShardFor(id))
}

// Cursor is the opaque Last-Event-ID snapshot: one exclusive watermark per
// shard, serialized URL-safe for query and header transport.
type Cursor struct {
	marks []StreamID
}

func NewCursor(shards int) Cursor {
	return Cursor{marks: make([]StreamID, shards)}
}

func CursorFromMarks(marks []StreamID) Cursor {
	return Cursor{marks: append([]StreamID(nil), marks...)}
}

func (c Cursor) ShardCount() int {
	return len(c.marks)
}

func (c Cursor) At(shard int) StreamID {
	return c.marks[shard]
}

func (c Cursor) Encode() string {
	payload := []byte{cursorVersion(), byte(len(c.marks))}
	for _, m := range c.marks {
		payload = binary.AppendUvarint(payload, uint64(m.MS))
		payload = binary.AppendUvarint(payload, uint64(m.Seq))
	}
	return base64.RawURLEncoding.EncodeToString(payload)
}

func ParseCursor(raw string, shards int) (Cursor, error) {
	if !domain.ValidEventShardCount(shards) {
		return Cursor{}, fmt.Errorf("telemetry: shard count %d out of range [1,%d]", shards, domain.EventShardCount)
	}
	maxLen := base64.RawURLEncoding.EncodedLen(2 + shards*2*binary.MaxVarintLen64)
	if len(raw) == 0 || len(raw) > maxLen || strings.ContainsAny(raw, "\r\n") {
		return Cursor{}, fmt.Errorf("telemetry: invalid cursor encoding")
	}
	payload, err := base64.RawURLEncoding.Strict().DecodeString(raw)
	if err != nil {
		return Cursor{}, fmt.Errorf("telemetry: corrupt cursor: %w", err)
	}
	if len(payload) < 2 || payload[0] != cursorVersion() {
		return Cursor{}, fmt.Errorf("telemetry: corrupt cursor version")
	}
	if int(payload[1]) != shards {
		return Cursor{}, fmt.Errorf("telemetry: cursor shard count %d, want %d", payload[1], shards)
	}
	marks, rest, err := decodeMarks(payload[2:], shards)
	if err != nil {
		return Cursor{}, err
	}
	if len(rest) != 0 {
		return Cursor{}, fmt.Errorf("telemetry: corrupt cursor trailing bytes")
	}
	return Cursor{marks: marks}, nil
}

// decodeMarks reads one timestamp/sequence pair per shard and returns the
// unconsumed tail so the caller can reject trailing bytes.
func decodeMarks(payload []byte, shards int) ([]StreamID, []byte, error) {
	marks := make([]StreamID, shards)
	rest := payload
	for i := range marks {
		ms, n := binary.Uvarint(rest)
		if n <= 0 || ms > uint64(math.MaxInt64) {
			return nil, nil, fmt.Errorf("telemetry: corrupt cursor timestamp")
		}
		rest = rest[n:]
		seq, n := binary.Uvarint(rest)
		if n <= 0 || seq > uint64(math.MaxInt64) {
			return nil, nil, fmt.Errorf("telemetry: corrupt cursor sequence")
		}
		rest = rest[n:]
		marks[i] = StreamID{MS: int64(ms), Seq: int64(seq)}
	}
	return marks, rest, nil
}

func cursorVersion() byte {
	return 1
}
