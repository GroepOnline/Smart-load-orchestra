package telemetry

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestNewRouterValidation(t *testing.T) {
	r, err := NewRouter(Config{})
	if err != nil {
		t.Fatal(err)
	}
	if r.ShardCount() != domain.EventShardCount {
		t.Fatalf("default shard count = %d, want %d", r.ShardCount(), domain.EventShardCount)
	}
	if r, err = NewRouter(Config{ShardCount: 8}); err != nil || r.ShardCount() != 8 {
		t.Fatalf("explicit shard count = %v, %v", r, err)
	}
	for _, n := range []int{-1, domain.EventShardCount + 1, 200} {
		if _, err := NewRouter(Config{ShardCount: n}); err == nil {
			t.Errorf("NewRouter(%d) should fail", n)
		}
	}
}

func TestRouterDeterministicMapping(t *testing.T) {
	r, err := NewRouter(Config{})
	if err != nil {
		t.Fatal(err)
	}
	seen := map[int]bool{}
	for i := 0; i < 512; i++ {
		id := fmt.Sprintf("tnt_%026d", i)
		shard := r.ShardFor(id)
		h := fnv.New32a()
		_, _ = h.Write([]byte(id))
		if want := int(h.Sum32() % uint32(domain.EventShardCount)); shard != want {
			t.Fatalf("ShardFor(%q) = %d, want %d", id, shard, want)
		}
		if !domain.ValidEventShard(shard) {
			t.Fatalf("ShardFor(%q) = %d out of range", id, shard)
		}
		if r.ShardFor(id) != shard {
			t.Fatalf("ShardFor(%q) is not deterministic", id)
		}
		seen[shard] = true
	}
	if len(seen) < 12 {
		t.Fatalf("poor shard spread: %d distinct shards", len(seen))
	}
}

func TestRouterStreamKeys(t *testing.T) {
	r, err := NewRouter(Config{})
	if err != nil {
		t.Fatal(err)
	}
	for shard := domain.EventShardMin; shard <= domain.EventShardMax; shard++ {
		if key := r.StreamKey(shard); key != fmt.Sprintf("{ev:%d}", shard) {
			t.Errorf("StreamKey(%d) = %q", shard, key)
		}
	}
	if key := r.KeyFor("tnt_00000000000000000000000000"); !strings.HasPrefix(key, "{ev:") || !strings.HasSuffix(key, "}") {
		t.Errorf("KeyFor returned %q, want hash-tagged key", key)
	}
}

func TestStreamIDRoundTrip(t *testing.T) {
	for _, id := range []StreamID{{0, 0}, {1, 0}, {1700000000123, 42}, {math.MaxInt64, math.MaxInt64}} {
		parsed, err := ParseStreamID(id.String())
		if err != nil || parsed != id {
			t.Errorf("ParseStreamID(%q) = %v, %v; want %v", id.String(), parsed, err, id)
		}
	}
	for _, raw := range []string{"", "-", "1", "1-", "-2", "a-1", "1-b", "1-2-3", "-1-0", "0--1", "0x1-0", " 1-0", "99999999999999999999-0", "1.5-0"} {
		if _, err := ParseStreamID(raw); err == nil {
			t.Errorf("ParseStreamID(%q) should fail", raw)
		}
	}
}

func TestStreamIDCompare(t *testing.T) {
	ordered := []StreamID{{0, 0}, {1, 0}, {1, 1}, {2, 0}, {10, 3}}
	for i := 0; i < len(ordered); i++ {
		for j := 0; j < len(ordered); j++ {
			got := ordered[i].Compare(ordered[j])
			want := i - j
			if (got == 0) != (want == 0) || (got < 0) != (want < 0) {
				t.Errorf("%v.Compare(%v) = %d, want sign of %d", ordered[i], ordered[j], got, want)
			}
		}
	}
}

func TestCursorRoundTrip(t *testing.T) {
	marks := make([]StreamID, 16)
	for i := range marks {
		marks[i] = StreamID{MS: int64(1000 + i), Seq: int64(i * 7)}
	}
	cur := CursorFromMarks(marks)
	if cur.ShardCount() != 16 {
		t.Fatalf("ShardCount = %d", cur.ShardCount())
	}
	if got := cur.At(5); got != marks[5] {
		t.Fatalf("At(5) = %v, want %v", got, marks[5])
	}
	decoded, err := ParseCursor(cur.Encode(), 16)
	if err != nil {
		t.Fatal(err)
	}
	for i := range marks {
		if decoded.At(i) != marks[i] {
			t.Fatalf("decoded mark %d = %v, want %v", i, decoded.At(i), marks[i])
		}
	}
	empty := NewCursor(16)
	if decoded, err := ParseCursor(empty.Encode(), 16); err != nil {
		t.Fatal(err)
	} else {
		for i := 0; i < 16; i++ {
			if decoded.At(i) != (StreamID{}) {
				t.Fatalf("decoded empty mark %d = %v", i, decoded.At(i))
			}
		}
	}
}

func TestParseCursorCorruption(t *testing.T) {
	good := CursorFromMarks([]StreamID{{1, 2}, {3, 4}})
	raw, err := base64.RawURLEncoding.DecodeString(good.Encode())
	if err != nil {
		t.Fatal(err)
	}
	truncated := base64.RawURLEncoding.EncodeToString(raw[:len(raw)-2])
	trailing := base64.RawURLEncoding.EncodeToString(append(append([]byte(nil), raw...), 0))
	badVersion := base64.RawURLEncoding.EncodeToString([]byte{9, 2})
	tooFew := base64.RawURLEncoding.EncodeToString(raw[:2])
	var overflow []byte
	overflow = append(overflow, raw[:2]...)
	overflow = binary.AppendUvarint(overflow, math.MaxUint64)
	overshot := base64.RawURLEncoding.EncodeToString(overflow)
	var garbage []byte
	garbage = append(garbage, raw[:2]...)
	garbage = append(garbage, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF)
	garbled := base64.RawURLEncoding.EncodeToString(garbage)
	for _, tt := range []struct {
		name   string
		raw    string
		shards int
	}{
		{"empty", "", 2},
		{"not base64", "!!illegal!!", 2},
		{"short payload", tooFew, 2},
		{"version", badVersion, 2},
		{"shard mismatch", good.Encode(), 16},
		{"truncated varint", truncated, 2},
		{"trailing bytes", trailing, 2},
		{"timestamp overflow", overshot, 2},
		{"varint garbage", garbled, 2},
	} {
		if _, err := ParseCursor(tt.raw, tt.shards); err == nil {
			t.Errorf("ParseCursor(%s) should fail", tt.name)
		}
	}
}

func TestCursorAtPanicsOutOfRange(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("At out of range should panic")
		}
	}()
	NewCursor(2).At(2)
}

func TestConfigValidation(t *testing.T) {
	for _, tt := range []struct {
		cfg  Config
		fail bool
	}{
		{Config{}, false},
		{Config{ShardCount: -1}, true},
		{Config{ShardCount: domain.EventShardCount + 1}, true},
		{Config{PageSize: -5}, true},
		{Config{ReadBatch: -1}, true},
		{Config{RingCapacity: -2}, true},
		{Config{RetryDelay: -time.Second}, true},
	} {
		if err := tt.cfg.normalized().validate(); (err != nil) != tt.fail {
			t.Errorf("validate(%+v) err = %v, want fail %v", tt.cfg, err, tt.fail)
		}
	}
}

func TestCursorConfiguredBounds(t *testing.T) {
	raw := NewCursor(domain.EventShardCount).Encode()
	if _, err := ParseCursor(raw, domain.EventShardCount); err != nil {
		t.Fatal(err)
	}
	for _, count := range []int{0, domain.EventShardCount - 1, domain.EventShardCount + 1} {
		if _, err := ParseCursor(raw, count); err == nil {
			t.Errorf("accepted cursor for %d shards", count)
		}
	}
	if _, err := NewRouter(Config{PageSize: -1}); err == nil {
		t.Fatal("accepted invalid configuration")
	}
}
