package domain

import (
	"crypto/sha256"
	"encoding/binary"
)

// DeterministicEntityID derives a stable canonical entity ID from length-separated parts.
func DeterministicEntityID(kind EntityKind, parts ...string) string {
	h := sha256.New()
	for _, part := range parts {
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(len(part)))
		_, _ = h.Write(size[:])
		_, _ = h.Write([]byte(part))
	}
	sum := h.Sum(nil)
	ms := int64(binary.BigEndian.Uint64(sum[:8]) & 0x000007ffffffffff)
	var entropy [10]byte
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
