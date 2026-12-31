package domain

import (
	"fmt"
	"io"
	"strings"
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

// String encodes the ULID as 26 Crockford base32 characters.
func (u ULID) String() string {
	var out [ulidTextLen]byte
	for i := range ulidTextLen {
		shift := 125 - 5*i
		var v byte
		for j := range 5 {
			p := shift + j
			if p > 127 {
				continue // only the leading char reaches past the 128-bit value
			}
			if u[15-p/8]&(1<<uint(p%8)) != 0 {
				v |= 1 << uint(j)
			}
		}
		out[i] = ulidAlphabet[v]
	}
	return string(out[:])
}

// MarshalText emits the canonical text form.
func (u ULID) MarshalText() ([]byte, error) { return []byte(u.String()), nil }

// UnmarshalText parses the canonical text form.
func (u *ULID) UnmarshalText(text []byte) error {
	parsed, err := ParseULID(string(text))
	if err != nil {
		return err
	}
	*u = parsed
	return nil
}

// ParseULID decodes a 26-character Crockford string. The first character must
// be in [0-7] so the value fits 128 bits.
func ParseULID(text string) (ULID, error) {
	var u ULID
	if len(text) != ulidTextLen {
		return u, fmt.Errorf("%w: length %d", ErrInvalidULID, len(text))
	}
	if first := ulidDecode[text[0]]; first == 0xFF || first >= 8 {
		return u, fmt.Errorf("%w: leading character out of range", ErrInvalidULID)
	}
	for i := range ulidTextLen {
		v := ulidDecode[text[i]]
		if v == 0xFF {
			return ULID{}, fmt.Errorf("%w: character %q", ErrInvalidULID, string(text[i]))
		}
		shift := 125 - 5*i
		for j := range 5 {
			p := shift + j
			if p > 127 {
				continue
			}
			if v&(1<<uint(j)) != 0 {
				u[15-p/8] |= 1 << uint(p%8)
			}
		}
	}
	return u, nil
}

// ULIDGenerator mints monotonic ULIDs from an injected Clock and entropy
// source. Within one millisecond the random component is incremented, keeping
// ids strictly increasing; a backwards clock clamps to the last timestamp.
type ULIDGenerator struct {
	clock   Clock
	entropy io.Reader
	mu      sync.Mutex
	lastMs  int64
	last    ULID
	hasLast bool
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
		var entropy [ulidEntropyLen]byte
		copy(entropy[:], g.last[6:])
		if increment(entropy[:]) {
			// Entropy exhausted: move to the next millisecond and re-randomize.
			ms = g.lastMs + 1
			if ms > ulidMaxTimeMs {
				return ULID{}, fmt.Errorf("%w: timestamp overflow", ErrInvalidULID)
			}
			if err := g.readEntropy(entropy[:]); err != nil {
				return ULID{}, err
			}
		}
		u, err := NewULID(ms, entropy)
		if err != nil {
			return ULID{}, err
		}
		g.lastMs, g.last = ms, u
		return u, nil
	}
	var entropy [ulidEntropyLen]byte
	if err := g.readEntropy(entropy[:]); err != nil {
		return ULID{}, err
	}
	u, err := NewULID(ms, entropy)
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
	if !kind.Valid() {
		return "", fmt.Errorf("%w: %q", ErrUnknownEntityKind, kind)
	}
	u, err := g.New()
	if err != nil {
		return "", err
	}
	return kind.Prefix() + "_" + u.String(), nil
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
	for i := range ulidTextLen {
		if !strings.ContainsRune(ulidAlphabet, rune(s[i])) {
			return false
		}
	}
	return true
}

// ValidateEntityID checks that id is "<prefix>_<ulid>" for the given kind.
func ValidateEntityID(kind EntityKind, id string) error {
	if !kind.Valid() {
		return fmt.Errorf("%w: %q", ErrUnknownEntityKind, kind)
	}
	body, ok := strings.CutPrefix(id, kind.Prefix()+"_")
	if !ok || !validULIDText(body) {
		return fmt.Errorf("%w: %q is not a %s id", ErrInvalidULID, id, kind)
	}
	return nil
}
