package domain

import (
	"errors"
	"fmt"
	"math"
	"testing"
)

func TestDeterministicGenerationEntityIDMonotonicAndDeterministic(t *testing.T) {
	seeds := []string{"job-alpha", "job-beta", "job-gamma", "job-01ARZ3NDEKTSV4RRFFQ69G5FAV"}
	for _, seed := range seeds {
		baseID := DeterministicEntityID(KindAttempt, "dispatch", "attempt", seed)
		if err := ValidateEntityID(KindAttempt, baseID); err != nil {
			t.Fatalf("baseID %q invalid: %v", baseID, err)
		}
		prev, err := DeterministicGenerationEntityID(KindAttempt, baseID, 0, "dispatch", "attempt", seed)
		if err != nil {
			t.Fatalf("generation 0: %v", err)
		}
		if prev != baseID {
			t.Fatalf("generation 0 = %q, want baseID %q", prev, baseID)
		}
		for gen := int64(1); gen <= 100; gen++ {
			id, err := DeterministicGenerationEntityID(KindAttempt, baseID, gen, "dispatch", "attempt", seed)
			if err != nil {
				t.Fatalf("seed=%s gen=%d: %v", seed, gen, err)
			}
			if err := ValidateEntityID(KindAttempt, id); err != nil {
				t.Fatalf("seed=%s gen=%d invalid id %q: %v", seed, gen, id, err)
			}
			again, err := DeterministicGenerationEntityID(KindAttempt, baseID, gen, "dispatch", "attempt", seed)
			if err != nil || again != id {
				t.Fatalf("non-deterministic gen=%d: %q vs %q err=%v", gen, id, again, err)
			}
			if id <= prev {
				t.Fatalf("seed=%s non-monotonic at gen=%d: %q <= %q", seed, gen, id, prev)
			}
			prev = id
		}
	}
}

func TestDeterministicGenerationEntityIDValidationAndOverflow(t *testing.T) {
	baseID := DeterministicEntityID(KindAttempt, "dispatch", "attempt", "job-overflow")

	if _, err := DeterministicGenerationEntityID(EntityKind("unknown"), baseID, 1); !errors.Is(err, ErrUnknownEntityKind) {
		t.Fatalf("unknown kind err=%v, want ErrUnknownEntityKind", err)
	}
	if _, err := DeterministicGenerationEntityID(KindAttempt, "job_01ARZ3NDEKTSV4RRFFQ69G5FAV", 1); !errors.Is(err, ErrInvalidULID) {
		t.Fatalf("mismatched prefix err=%v, want ErrInvalidULID", err)
	}
	if _, err := DeterministicGenerationEntityID(KindAttempt, baseID, -1); !errors.Is(err, ErrInvalidULID) {
		t.Fatalf("negative generation err=%v, want ErrInvalidULID", err)
	}
	if _, err := DeterministicGenerationEntityID(KindAttempt, baseID, math.MaxInt64); !errors.Is(err, ErrInvalidULID) {
		t.Fatalf("MaxInt64 generation err=%v, want ErrInvalidULID", err)
	}

	var entropy [ulidEntropyLen]byte
	nearMax, err := NewULID(ulidMaxTimeMs-1, entropy)
	if err != nil {
		t.Fatalf("NewULID: %v", err)
	}
	nearMaxID := fmt.Sprintf("%s_%s", KindAttempt.Prefix(), nearMax.String())

	// +1 reaches exact 48-bit ceiling (ulidMaxTimeMs) and succeeds.
	atMaxID, err := DeterministicGenerationEntityID(KindAttempt, nearMaxID, 1, "edge")
	if err != nil {
		t.Fatalf("gen 1 at ulidMaxTimeMs failed: %v", err)
	}
	if err := ValidateEntityID(KindAttempt, atMaxID); err != nil {
		t.Fatalf("atMaxID %q invalid: %v", atMaxID, err)
	}
	if atMaxID <= nearMaxID {
		t.Fatalf("atMaxID %q must sort > nearMaxID %q", atMaxID, nearMaxID)
	}

	// +2 overflows 48-bit timestamp and must fail closed with ErrInvalidULID.
	if _, err := DeterministicGenerationEntityID(KindAttempt, nearMaxID, 2, "edge"); !errors.Is(err, ErrInvalidULID) {
		t.Fatalf("overflow generation err=%v, want ErrInvalidULID", err)
	}
}
