package domain

import (
	"errors"
	"strings"
	"testing"
	"time"
)

type fixedClock struct{ t time.Time }

func (c fixedClock) Now() time.Time { return c.t }

type seqReader struct{ b byte }

func (r *seqReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = r.b
		r.b++
	}
	return len(p), nil
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("entropy dry") }

func TestNewULIDAndRoundTrip(t *testing.T) {
	var entropy [ulidEntropyLen]byte
	for i := range entropy {
		entropy[i] = byte(i * 7)
	}
	u, err := NewULID(1577836800000, entropy)
	if err != nil {
		t.Fatal(err)
	}
	if got := u.Time(); !got.Equal(time.UnixMilli(1577836800000).UTC()) {
		t.Fatalf("Time() = %v", got)
	}
	text := u.String()
	if len(text) != ulidTextLen {
		t.Fatalf("len = %d", len(text))
	}
	if text[0] < '0' || text[0] > '7' {
		t.Fatalf("leading char %q out of [0-7]", text[0])
	}
	parsed, err := ParseULID(text)
	if err != nil {
		t.Fatal(err)
	}
	if parsed != u {
		t.Fatalf("round trip mismatch: %s vs %s", parsed, u)
	}
	lower, err := ParseULID(strings.ToLower(text))
	if err != nil || lower != u {
		t.Fatalf("lowercase parse = %v, %v", lower, err)
	}
}

func TestNewULIDBounds(t *testing.T) {
	var entropy [ulidEntropyLen]byte
	if _, err := NewULID(-1, entropy); !errors.Is(err, ErrInvalidULID) {
		t.Fatalf("negative ms: %v", err)
	}
	if _, err := NewULID(ulidMaxTimeMs+1, entropy); !errors.Is(err, ErrInvalidULID) {
		t.Fatalf("overflow ms: %v", err)
	}
	if _, err := NewULID(ulidMaxTimeMs, entropy); err != nil {
		t.Fatalf("max ms: %v", err)
	}
}

func TestParseULIDInvalid(t *testing.T) {
	for _, in := range []string{
		"",
		"01ARZ3NDEKTSV4RRFFQ69G5FA",   // 25 chars
		"81ARZ3NDEKTSV4RRFFQ69G5FAV",  // leading 8 out of range
		"01ARZ3NDEKTSV4RRFFQ69G5FA!",  // bad char
		"01ARZ3NDEKTSV4RRFFQ69G5FAXX", // 27 chars
	} {
		if _, err := ParseULID(in); !errors.Is(err, ErrInvalidULID) {
			t.Errorf("ParseULID(%q) = %v, want ErrInvalidULID", in, err)
		}
	}
}

func TestULIDTextMarshal(t *testing.T) {
	u, err := ParseULID("01ARZ3NDEKTSV4RRFFQ69G5FAV")
	if err != nil {
		t.Fatal(err)
	}
	text, err := u.MarshalText()
	if err != nil {
		t.Fatal(err)
	}
	var back ULID
	if err := back.UnmarshalText(text); err != nil {
		t.Fatal(err)
	}
	if back != u {
		t.Fatal("text round trip mismatch")
	}
	if err := back.UnmarshalText([]byte("bogus")); err == nil {
		t.Fatal("expected unmarshal error")
	}
}

func TestULIDGeneratorMonotonic(t *testing.T) {
	gen, err := NewULIDGenerator(fixedClock{time.UnixMilli(1000)}, &seqReader{})
	if err != nil {
		t.Fatal(err)
	}
	var prev ULID
	for i := 0; i < 300; i++ {
		u, err := gen.New()
		if err != nil {
			t.Fatal(err)
		}
		if i > 0 && u.String() <= prev.String() {
			t.Fatalf("non-monotonic: %s <= %s", u, prev)
		}
		prev = u
	}
}

func TestULIDGeneratorBackwardsClock(t *testing.T) {
	clock := &stepClock{t: time.UnixMilli(5000)}
	gen, _ := NewULIDGenerator(clock, &seqReader{})
	first, err := gen.New()
	if err != nil {
		t.Fatal(err)
	}
	clock.t = time.UnixMilli(4000) // clock jumps backwards
	second, err := gen.New()
	if err != nil {
		t.Fatal(err)
	}
	if second.String() <= first.String() {
		t.Fatal("backwards clock broke monotonicity")
	}
	if !second.Time().Equal(first.Time()) {
		t.Fatalf("expected clamp to %v, got %v", first.Time(), second.Time())
	}
}

type stepClock struct{ t time.Time }

func (c *stepClock) Now() time.Time { return c.t }

func TestULIDGeneratorEntropyCarry(t *testing.T) {
	// Entropy reader that always returns 0xFF forces the counter to carry,
	// pushing the generator into the next millisecond.
	gen, err := NewULIDGenerator(fixedClock{time.UnixMilli(1000)}, &ffReader{})
	if err != nil {
		t.Fatal(err)
	}
	first, err := gen.New()
	if err != nil {
		t.Fatal(err)
	}
	second, err := gen.New()
	if err != nil {
		t.Fatal(err)
	}
	if second.Time().UnixMilli() != 1001 {
		t.Fatalf("carry should move to ms 1001, got %d", second.Time().UnixMilli())
	}
	if second.String() <= first.String() {
		t.Fatal("carry broke ordering")
	}
}

type ffReader struct{}

func (ffReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 0xFF
	}
	return len(p), nil
}

func TestULIDGeneratorErrors(t *testing.T) {
	if _, err := NewULIDGenerator(nil, &seqReader{}); err == nil {
		t.Fatal("nil clock accepted")
	}
	if _, err := NewULIDGenerator(fixedClock{}, nil); err == nil {
		t.Fatal("nil entropy accepted")
	}
	gen, _ := NewULIDGenerator(fixedClock{time.UnixMilli(-5)}, &seqReader{})
	if _, err := gen.New(); !errors.Is(err, ErrInvalidULID) {
		t.Fatalf("negative clock: %v", err)
	}
	gen, _ = NewULIDGenerator(fixedClock{time.UnixMilli(ulidMaxTimeMs + 1)}, &seqReader{})
	if _, err := gen.New(); !errors.Is(err, ErrInvalidULID) {
		t.Fatalf("overflow clock: %v", err)
	}
	gen, _ = NewULIDGenerator(fixedClock{time.UnixMilli(1)}, errReader{})
	if _, err := gen.New(); err == nil || !strings.Contains(err.Error(), "entropy") {
		t.Fatalf("entropy error: %v", err)
	}
	// Carry overflow at the top of the timestamp range.
	gen, _ = NewULIDGenerator(fixedClock{time.UnixMilli(ulidMaxTimeMs)}, &ffReader{})
	if _, err := gen.New(); err != nil {
		t.Fatal(err)
	}
	if _, err := gen.New(); !errors.Is(err, ErrInvalidULID) {
		t.Fatalf("expected timestamp overflow error, got %v", err)
	}
}

func TestNewEntityID(t *testing.T) {
	gen, err := NewULIDGenerator(fixedClock{time.UnixMilli(1000)}, &seqReader{})
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range EntityKinds() {
		id, err := gen.NewEntityID(kind)
		if err != nil {
			t.Fatalf("%s: %v", kind, err)
		}
		if err := ValidateEntityID(kind, id); err != nil {
			t.Fatalf("%s id %q rejected: %v", kind, id, err)
		}
		got, err := KindForID(id)
		if err != nil || got != kind {
			t.Fatalf("KindForID(%q) = %s, %v", id, got, err)
		}
	}
	if _, err := gen.NewEntityID("bogus"); !errors.Is(err, ErrUnknownEntityKind) {
		t.Fatalf("bogus kind: %v", err)
	}
}

func TestValidateEntityID(t *testing.T) {
	valid := "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	if err := ValidateEntityID(KindPool, valid); err != nil {
		t.Fatal(err)
	}
	if err := ValidateEntityID(KindSystem, valid); !errors.Is(err, ErrInvalidULID) {
		t.Fatalf("wrong kind accepted: %v", err)
	}
	if err := ValidateEntityID(KindPool, "polp_short"); !errors.Is(err, ErrInvalidULID) {
		t.Fatalf("short: %v", err)
	}
	if err := ValidateEntityID("nope", valid); !errors.Is(err, ErrUnknownEntityKind) {
		t.Fatalf("unknown kind: %v", err)
	}
	if err := ValidateEntityID(KindPool, "noprefix_01ARZ3NDEKTSV4RRFFQ69G5FAV"); err == nil {
		t.Fatal("bad prefix accepted")
	}
}

func TestParseULIDKnownVector(t *testing.T) {
	// Timestamp 1469918176385 with zero entropy encodes per the canonical
	// Crockford layout (verified against the reference byte-table encoder).
	u, err := NewULID(1469918176385, [ulidEntropyLen]byte{})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(u.String(), "01ARYZ6S41") {
		t.Fatalf("expected 01ARYZ6S41 prefix, got %s", u.String())
	}
	if u.String() != "01ARYZ6S410000000000000000" {
		t.Fatalf("got %s", u.String())
	}
}

func TestCanonicalEntityID(t *testing.T) {
	for _, body := range []string{"01arz3ndektsv4rrffq69g5fav", "O1ARZ3NDEKTSV4RRFFQ69G5FAV", "01IRZ3NDEKTSV4RRFFQ69G5FAV", "01LRZ3NDEKTSV4RRFFQ69G5FAV", "01URZ3NDEKTSV4RRFFQ69G5FAV"} {
		if err := ValidateEntityID(KindSystem, "sys_"+body); !errors.Is(err, ErrInvalidULID) {
			t.Errorf("%s: %v", body, err)
		}
	}
}

type advancingClock struct{ ms int64 }

func (c *advancingClock) Now() time.Time { c.ms++; return time.UnixMilli(c.ms) }

func TestULIDGeneratorConcurrentClock(t *testing.T) {
	g, err := NewULIDGenerator(&advancingClock{}, ffReader{})
	if err != nil {
		t.Fatal(err)
	}
	const workers = 16
	results := make(chan ULID, workers)
	for range workers {
		go func() {
			id, err := g.New()
			if err != nil {
				t.Error(err)
			}
			results <- id
		}()
	}
	seen := make(map[ULID]bool)
	for range workers {
		id := <-results
		if seen[id] {
			t.Errorf("duplicate ID %s", id)
		}
		seen[id] = true
	}
}
