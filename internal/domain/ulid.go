package domain

import (
	"fmt"
	"io"
	"sync"
	"time"
)

// ULID is a 128-bit lexicographically sortable identifier: 48 bits of
// millisecond timestamp plus 80 bits of randomness, Crockford base32 encoded
// to 26 characters. All entropy and time are injected; never time.Now.
type ULID [16]byte

const (
	ulidTextLen    = 26
	ulidMaxTimeMs  = 0xFFFFFFFFFFFF // 48-bit timestamp ceiling
	ulidEntropyLen = 10             // 80 bits
	ulidAlphabet   = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
)

var ulidDecode = func() [256]byte {
	var m [256]byte
	for i := range m {
		m[i] = 0xFF
	}
	for i := range len(ulidAlphabet) {
		m[ulidAlphabet[i]] = byte(i)
	}
	// Crockford maps lowercase to upper and the look-alikes O,o->0, I,L,i,l->1.
	for c := byte('a'); c <= 'z'; c++ {
		if v := m[c-32]; v != 0xFF {
			m[c] = v
		}
	}
	m['o'], m['O'] = 0, 0
	m['i'], m['I'], m['l'], m['L'] = 1, 1, 1, 1
	return m
}()

// NewULID renders a ULID from a millisecond timestamp and 10 entropy bytes.
func NewULID(ms int64, entropy [ulidEntropyLen]byte) (ULID, error) {
	if ms < 0 || ms > ulidMaxTimeMs {
		return ULID{}, fmt.Errorf("%w: timestamp %d out of 48-bit range", ErrInvalidULID, ms)
	}
	var u ULID
	u[0] = byte(ms >> 40)
	u[1] = byte(ms >> 32) //nolint:gosec // ULID timestamp byte extraction via bit shift
	u[2] = byte(ms >> 24) //nolint:gosec // ULID timestamp byte extraction via bit shift
	u[3] = byte(ms >> 16) //nolint:gosec // ULID timestamp byte extraction via bit shift
	u[4] = byte(ms >> 8)  //nolint:gosec // ULID timestamp byte extraction via bit shift
	u[5] = byte(ms)       //nolint:gosec // ULID timestamp byte extraction via bit shift
	copy(u[6:], entropy[:])
	return u, nil
}

func (u ULID) timestampMs() int64 {
	return int64(u[0])<<40 | int64(u[1])<<32 | int64(u[2])<<24 |
		int64(u[3])<<16 | int64(u[4])<<8 | int64(u[5])
}

// Time extracts the millisecond timestamp as a UTC time.
func (u ULID) Time() time.Time {
	return time.UnixMilli(u.timestampMs()).UTC()
}

var ulidCanonicalValid = func() [256]bool {
	var m [256]bool
	for i := range len(ulidAlphabet) {
		m[ulidAlphabet[i]] = true
	}
	return m
}()

// encodeULID writes the 26-character Crockford base32 encoding of u into dst.
func encodeULID(dst *[ulidTextLen]byte, u ULID) {
	// 10-byte timestamp (48 bits -> 10 chars)
	dst[0] = ulidAlphabet[(u[0]&224)>>5]
	dst[1] = ulidAlphabet[u[0]&31]
	dst[2] = ulidAlphabet[(u[1]&248)>>3]
	dst[3] = ulidAlphabet[((u[1]&7)<<2)|((u[2]&192)>>6)]
	dst[4] = ulidAlphabet[(u[2]&62)>>1]
	dst[5] = ulidAlphabet[((u[2]&1)<<4)|((u[3]&240)>>4)]
	dst[6] = ulidAlphabet[((u[3]&15)<<1)|((u[4]&128)>>7)]
	dst[7] = ulidAlphabet[(u[4]&124)>>2]
	dst[8] = ulidAlphabet[((u[4]&3)<<3)|((u[5]&224)>>5)]
	dst[9] = ulidAlphabet[u[5]&31]

	// 16-byte entropy (80 bits -> 16 chars)
	dst[10] = ulidAlphabet[(u[6]&248)>>3]
	dst[11] = ulidAlphabet[((u[6]&7)<<2)|((u[7]&192)>>6)]
	dst[12] = ulidAlphabet[(u[7]&62)>>1]
	dst[13] = ulidAlphabet[((u[7]&1)<<4)|((u[8]&240)>>4)]
	dst[14] = ulidAlphabet[((u[8]&15)<<1)|((u[9]&128)>>7)]
	dst[15] = ulidAlphabet[(u[9]&124)>>2]
	dst[16] = ulidAlphabet[((u[9]&3)<<3)|((u[10]&224)>>5)]
	dst[17] = ulidAlphabet[u[10]&31]
	dst[18] = ulidAlphabet[(u[11]&248)>>3]
	dst[19] = ulidAlphabet[((u[11]&7)<<2)|((u[12]&192)>>6)]
	dst[20] = ulidAlphabet[(u[12]&62)>>1]
	dst[21] = ulidAlphabet[((u[12]&1)<<4)|((u[13]&240)>>4)]
	dst[22] = ulidAlphabet[((u[13]&15)<<1)|((u[14]&128)>>7)]
	dst[23] = ulidAlphabet[(u[14]&124)>>2]
	dst[24] = ulidAlphabet[((u[14]&3)<<3)|((u[15]&224)>>5)]
	dst[25] = ulidAlphabet[u[15]&31]
}

// String encodes the ULID as 26 Crockford base32 characters.
func (u ULID) String() string {
	var out [ulidTextLen]byte
	encodeULID(&out, u)
	return string(out[:])
}

// MarshalText emits the canonical text form.
func (u ULID) MarshalText() ([]byte, error) {
	var out [ulidTextLen]byte
	encodeULID(&out, u)
	return out[:], nil
}

// UnmarshalText parses the canonical text form.
func (u *ULID) UnmarshalText(text []byte) error {
	parsed, err := parseULIDBytes(text)
	if err != nil {
		return err
	}
	*u = parsed
	return nil
}

// ParseULID decodes a 26-character Crockford string. The first character must
// be in [0-7] so the value fits 128 bits.
func ParseULID(text string) (ULID, error) {
	if len(text) != ulidTextLen {
		return ULID{}, fmt.Errorf("%w: length %d", ErrInvalidULID, len(text))
	}
	var buf [ulidTextLen]byte
	copy(buf[:], text)
	return parseULIDArray(&buf)
}

func parseULIDBytes(text []byte) (ULID, error) {
	if len(text) != ulidTextLen {
		return ULID{}, fmt.Errorf("%w: length %d", ErrInvalidULID, len(text))
	}
	return parseULIDArray((*[ulidTextLen]byte)(text))
}

func parseULIDArray(text *[ulidTextLen]byte) (ULID, error) {
	v0 := ulidDecode[text[0]]
	if v0 >= 8 {
		return ULID{}, fmt.Errorf("%w: leading character out of range", ErrInvalidULID)
	}
	v1, v2, v3, v4 := ulidDecode[text[1]], ulidDecode[text[2]], ulidDecode[text[3]], ulidDecode[text[4]]
	v5, v6, v7, v8 := ulidDecode[text[5]], ulidDecode[text[6]], ulidDecode[text[7]], ulidDecode[text[8]]
	v9, v10, v11, v12 := ulidDecode[text[9]], ulidDecode[text[10]], ulidDecode[text[11]], ulidDecode[text[12]]
	v13, v14, v15, v16 := ulidDecode[text[13]], ulidDecode[text[14]], ulidDecode[text[15]], ulidDecode[text[16]]
	v17, v18, v19, v20 := ulidDecode[text[17]], ulidDecode[text[18]], ulidDecode[text[19]], ulidDecode[text[20]]
	v21, v22, v23, v24 := ulidDecode[text[21]], ulidDecode[text[22]], ulidDecode[text[23]], ulidDecode[text[24]]
	v25 := ulidDecode[text[25]]

	if (v1|v2|v3|v4|v5|v6|v7|v8|v9|v10|v11|v12|v13|v14|v15|v16|v17|v18|v19|v20|v21|v22|v23|v24|v25)&0x80 != 0 {
		for i := 1; i < ulidTextLen; i++ {
			if ulidDecode[text[i]] == 0xFF {
				return ULID{}, fmt.Errorf("%w: character %q", ErrInvalidULID, string(text[i]))
			}
		}
	}

	return ULID{
		(v0 << 5) | v1,
		(v2 << 3) | (v3 >> 2),
		(v3 << 6) | (v4 << 1) | (v5 >> 4),
		(v5 << 4) | (v6 >> 1),
		(v6 << 7) | (v7 << 2) | (v8 >> 3),
		(v8 << 5) | v9,
		(v10 << 3) | (v11 >> 2),
		(v11 << 6) | (v12 << 1) | (v13 >> 4),
		(v13 << 4) | (v14 >> 1),
		(v14 << 7) | (v15 << 2) | (v16 >> 3),
		(v16 << 5) | v17,
		(v18 << 3) | (v19 >> 2),
		(v19 << 6) | (v20 << 1) | (v21 >> 4),
		(v21 << 4) | (v22 >> 1),
		(v22 << 7) | (v23 << 2) | (v24 >> 3),
		(v24 << 5) | v25,
	}, nil
}

// ULIDGenerator mints monotonic ULIDs from an injected Clock and entropy
// source. Within one millisecond the random component is incremented, keeping
// ids strictly increasing; a backwards clock clamps to the last timestamp.
type ULIDGenerator struct {
	clock      Clock
	entropy    io.Reader
	mu         sync.Mutex
	lastMs     int64
	last       ULID
	hasLast    bool
	entropyBuf [ulidEntropyLen]byte
}

// NewULIDGenerator requires a Clock and an entropy source such as
// crypto/rand.Reader or a deterministic test reader.
func NewULIDGenerator(clock Clock, entropy io.Reader) (*ULIDGenerator, error) {
	if clock == nil || entropy == nil {
		return nil, fmt.Errorf("ulid generator requires a clock and entropy reader")
	}
	return &ULIDGenerator{clock: clock, entropy: entropy}, nil
}

// New mints the next monotonic ULID.
func (g *ULIDGenerator) New() (ULID, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	ms := g.clock.Now().UnixMilli()
	if ms < 0 || ms > ulidMaxTimeMs {
		return ULID{}, fmt.Errorf("%w: clock timestamp %d out of range", ErrInvalidULID, ms)
	}
	if g.hasLast && ms <= g.lastMs {
		ms = g.lastMs
		copy(g.entropyBuf[:], g.last[6:])
		if increment(g.entropyBuf[:]) {
			// Entropy exhausted: move to the next millisecond and re-randomize.
			ms = g.lastMs + 1
			if ms > ulidMaxTimeMs {
				return ULID{}, fmt.Errorf("%w: timestamp overflow", ErrInvalidULID)
			}
			if err := g.readEntropy(g.entropyBuf[:]); err != nil {
				return ULID{}, err
			}
		}
		u, err := NewULID(ms, g.entropyBuf)
		if err != nil {
			return ULID{}, err
		}
		g.lastMs, g.last = ms, u
		return u, nil
	}
	if err := g.readEntropy(g.entropyBuf[:]); err != nil {
		return ULID{}, err
	}
	u, err := NewULID(ms, g.entropyBuf)
	if err != nil {
		return ULID{}, err
	}
	g.lastMs, g.last, g.hasLast = ms, u, true
	return u, nil
}

func (g *ULIDGenerator) readEntropy(dst []byte) error {
	if _, err := io.ReadFull(g.entropy, dst); err != nil {
		return fmt.Errorf("ulid entropy: %w", err)
	}
	return nil
}

// NewEntityID mints a prefixed entity id of the given kind.
func (g *ULIDGenerator) NewEntityID(kind EntityKind) (string, error) {
	prefix := kind.Prefix()
	if prefix == "" {
		return "", fmt.Errorf("%w: %q", ErrUnknownEntityKind, kind)
	}
	u, err := g.New()
	if err != nil {
		return "", err
	}
	var buf [32]byte
	n := copy(buf[:], prefix)
	buf[n] = '_'
	encodeULID((*[ulidTextLen]byte)(buf[n+1:n+1+ulidTextLen]), u)
	return string(buf[:n+1+ulidTextLen]), nil
}

// increment adds one to a big-endian byte counter; reports carry-out.
func increment(b []byte) bool {
	for i := len(b) - 1; i >= 0; i-- {
		if b[i]++; b[i] != 0 {
			return false
		}
	}
	return true
}

// validULIDText reports whether s is a 26-char ULID body (first char [0-7]).
func validULIDText(s string) bool {
	if len(s) != ulidTextLen || s[0] < '0' || s[0] > '7' {
		return false
	}
	for i := 1; i < ulidTextLen; i++ {
		if !ulidCanonicalValid[s[i]] {
			return false
		}
	}
	return true
}

// ValidateEntityID checks that id is "<prefix>_<ulid>" for the given kind.
func ValidateEntityID(kind EntityKind, id string) error {
	prefix := kind.Prefix()
	if prefix == "" {
		return fmt.Errorf("%w: %q", ErrUnknownEntityKind, kind)
	}
	plen := len(prefix)
	if len(id) != plen+1+ulidTextLen || id[plen] != '_' || id[:plen] != prefix || !validULIDText(id[plen+1:]) {
		return fmt.Errorf("%w: %q is not a %s id", ErrInvalidULID, id, kind)
	}
	return nil
}
