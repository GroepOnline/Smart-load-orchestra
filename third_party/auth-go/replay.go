package authgo

import (
	"context"
	"strings"
	"sync"
	"time"
)

// ReplayOutcome describes the decision returned by a ReplayStore.
type ReplayOutcome uint8

const (
	// ReplayFresh means the (jti, thumbprint) tuple was unseen and has been recorded.
	ReplayFresh ReplayOutcome = iota
	// ReplayDuplicate means the (jti, thumbprint) tuple was already seen within its TTL.
	ReplayDuplicate
	// ReplayCapacityExceeded means the store is saturated with unexpired entries.
	ReplayCapacityExceeded
	// ReplayUnavailable means the backing store failed and the verifier must fail closed.
	ReplayUnavailable
)

// ReplayStore tracks seen (jti, thumbprint) tuples for RFC 9449 DPoP proof replay protection.
type ReplayStore interface {
	CheckAndRecord(ctx context.Context, jti, thumbprint string, ttl time.Duration) (ReplayOutcome, error)
}

// MemoryReplayStore is a bounded, fail-closed in-memory ReplayStore safe for concurrent use.
type MemoryReplayStore struct {
	mu         sync.Mutex
	maxEntries int
	now        func() time.Time
	entries    map[string]time.Time
}

// NewMemoryReplayStore creates a bounded in-memory replay store.
// maxEntries defaults to 10000 when <= 0.
func NewMemoryReplayStore(maxEntries int, now func() time.Time) *MemoryReplayStore {
	if maxEntries <= 0 {
		maxEntries = 10000
	}
	if now == nil {
		now = time.Now //nolint:forbidigo // fallback default clock when caller omits now
	}
	return &MemoryReplayStore{
		maxEntries: maxEntries,
		now:        now,
		entries:    make(map[string]time.Time),
	}
}

// CheckAndRecord records (jti, thumbprint) for ttl if unseen.
func (s *MemoryReplayStore) CheckAndRecord(_ context.Context, jti, thumbprint string, ttl time.Duration) (ReplayOutcome, error) {
	if strings.TrimSpace(jti) == "" || strings.TrimSpace(thumbprint) == "" {
		return ReplayUnavailable, ErrInvalidDPoPProof
	}
	if ttl <= 0 {
		ttl = 121 * time.Second
	}
	now := s.now()
	key := thumbprint + "\x00" + jti

	s.mu.Lock()
	defer s.mu.Unlock()

	if exp, ok := s.entries[key]; ok {
		if now.Before(exp) {
			return ReplayDuplicate, nil
		}
		delete(s.entries, key)
	}
	if len(s.entries) >= s.maxEntries {
		for k, exp := range s.entries {
			if !now.Before(exp) {
				delete(s.entries, k)
			}
		}
	}
	if len(s.entries) >= s.maxEntries {
		return ReplayCapacityExceeded, nil
	}
	s.entries[key] = now.Add(ttl)
	return ReplayFresh, nil
}
