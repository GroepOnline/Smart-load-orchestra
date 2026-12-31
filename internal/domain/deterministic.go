package domain

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"strconv"
	"strings"
)

func writeLengthPrefixed(h hash.Hash, part string) {
	var size [8]byte
	binary.BigEndian.PutUint64(size[:], uint64(len(part)))
	_, _ = h.Write(size[:])
	_, _ = h.Write([]byte(part))
}

// DeterministicEntityID derives a stable canonical entity ID from length-separated parts.
func DeterministicEntityID(kind EntityKind, parts ...string) string {
	h := sha256.New()
	for _, part := range parts {
		writeLengthPrefixed(h, part)
	}
	sum := h.Sum(nil)
	ms := int64(binary.BigEndian.Uint64(sum[:8]) & 0x000007ffffffffff)
	var entropy [ulidEntropyLen]byte
	copy(entropy[:], sum[8:18])
	var u ULID
	u[0] = byte(ms >> 40)
	u[1] = byte(ms >> 32) //nolint:gosec // ULID timestamp byte extraction via bit shift
	u[2] = byte(ms >> 24) //nolint:gosec // ULID timestamp byte extraction via bit shift
	u[3] = byte(ms >> 16) //nolint:gosec // ULID timestamp byte extraction via bit shift
	u[4] = byte(ms >> 8)  //nolint:gosec // ULID timestamp byte extraction via bit shift
	u[5] = byte(ms)       //nolint:gosec // ULID timestamp byte extraction via bit shift
	copy(u[6:], entropy[:])
	return kind.Prefix() + "_" + u.String()
}

// DeterministicGenerationEntityID derives a stable, lexicographically monotonic
// canonical entity ID for generation >= 0 relative to baseID (generation 0).
// Generation 0 returns baseID unchanged; generations >= 1 advance the 48-bit
// ULID timestamp by generation (guarded against 48-bit overflow) and populate
// the lower 80 bits from SHA-256 over baseID, generation, and parts.
func DeterministicGenerationEntityID(kind EntityKind, baseID string, generation int64, parts ...string) (string, error) {
	if err := ValidateEntityID(kind, baseID); err != nil {
		return "", err
	}
	if generation < 0 {
		return "", fmt.Errorf("%w: generation %d must be non-negative", ErrInvalidULID, generation)
	}
	if generation == 0 {
		return baseID, nil
	}
	body, _ := strings.CutPrefix(baseID, kind.Prefix()+"_")
	baseULID, err := ParseULID(body)
	if err != nil {
		return "", err
	}
	baseMs := baseULID.timestampMs()
	if generation > ulidMaxTimeMs-baseMs {
		return "", fmt.Errorf("%w: generation %d overflows 48-bit ULID timestamp", ErrInvalidULID, generation)
	}
	ms := baseMs + generation
	h := sha256.New()
	writeLengthPrefixed(h, baseID)
	writeLengthPrefixed(h, strconv.FormatInt(generation, 10))
	for _, part := range parts {
		writeLengthPrefixed(h, part)
	}
	sum := h.Sum(nil)
	var entropy [ulidEntropyLen]byte
	copy(entropy[:], sum[8:18])
	u, err := NewULID(ms, entropy)
	if err != nil {
		return "", err
	}
	return kind.Prefix() + "_" + u.String(), nil
}
