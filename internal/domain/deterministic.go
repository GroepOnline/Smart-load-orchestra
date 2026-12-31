package domain

import (
	"crypto/sha256"
	"encoding/binary"
	"hash"
	"strconv"
)

func writeDeterministicHashParts(h hash.Hash, parts ...string) {
	for _, part := range parts {
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(len(part)))
		_, _ = h.Write(size[:])
		_, _ = h.Write([]byte(part))
	}
}

func deterministicHashParts(parts ...string) [32]byte {
	h := sha256.New()
	writeDeterministicHashParts(h, parts...)
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

func encodeDeterministicULID(kind EntityKind, ms int64, entropy []byte) string {
	var u ULID
	u[0] = byte(ms >> 40) //nolint:gosec // ULID timestamp byte extraction via bit shift
	u[1] = byte(ms >> 32) //nolint:gosec // ULID timestamp byte extraction via bit shift
	u[2] = byte(ms >> 24) //nolint:gosec // ULID timestamp byte extraction via bit shift
	u[3] = byte(ms >> 16) //nolint:gosec // ULID timestamp byte extraction via bit shift
	u[4] = byte(ms >> 8)  //nolint:gosec // ULID timestamp byte extraction via bit shift
	u[5] = byte(ms)       //nolint:gosec // ULID timestamp byte extraction via bit shift
	copy(u[6:], entropy[:10])
	return kind.Prefix() + "_" + u.String()
}

// DeterministicEntityID derives a stable canonical entity ID from length-separated parts.
func DeterministicEntityID(kind EntityKind, parts ...string) string {
	sum := deterministicHashParts(parts...)
	ms := int64(binary.BigEndian.Uint64(sum[:8]) & 0x000007ffffffffff)
	return encodeDeterministicULID(kind, ms, sum[8:18])
}

// DeterministicNumberedEntityID derives a stable canonical entity ID for
// 1-based attempt/sequence number seq. seq <= 1 returns the exact
// backward-compatible DeterministicEntityID(kind, baseParts...), while seq > 1
// increments the 43-bit base ULID timestamp monotonically so lexicographical
// attempt indexes always order newer attempts after earlier ones.
func DeterministicNumberedEntityID(kind EntityKind, seq int64, baseParts ...string) string {
	if seq <= 1 {
		return DeterministicEntityID(kind, baseParts...)
	}
	baseSum := deterministicHashParts(baseParts...)
	baseMs := int64(binary.BigEndian.Uint64(baseSum[:8]) & 0x000007ffffffffff)
	h := sha256.New()
	writeDeterministicHashParts(h, baseParts...)
	writeDeterministicHashParts(h, "attempt", strconv.FormatInt(seq, 10))
	var seqSum [32]byte
	copy(seqSum[:], h.Sum(nil))
	return encodeDeterministicULID(kind, baseMs+(seq-1), seqSum[8:18])
}
