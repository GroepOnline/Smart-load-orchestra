package authstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// RedisDPoPReplayConfig configures a Valkey-backed distributed DPoP replay store.
// All policy durations (TTL, Timeout) are Class-C parameters and must be positive.
type RedisDPoPReplayConfig struct {
	Slots   redisstore.SlotClientProvider
	Plane   string
	TTL     time.Duration
	Timeout time.Duration
}

// RedisDPoPReplayStore tracks seen DPoP proof (jti, thumbprint) tuples in Valkey
// using atomic SET ... NX PX commands under plane-scoped, shard-tagged keys
// ({dpop:<plane>:<shard>}:<sha256-digest>) without WAITAOF blocking.
type RedisDPoPReplayStore struct {
	slots   redisstore.SlotClientProvider
	plane   string
	ttl     time.Duration
	timeout time.Duration
}

var _ auth.DPoPReplayStore = (*RedisDPoPReplayStore)(nil)

// NewRedisDPoPReplayStore validates cfg and returns a Valkey-backed DPoPReplayStore.
func NewRedisDPoPReplayStore(cfg RedisDPoPReplayConfig) (*RedisDPoPReplayStore, error) {
	if cfg.Slots == nil {
		return nil, errors.New("auth: DPoP replay Valkey slot client provider is required")
	}
	plane := strings.TrimSpace(cfg.Plane)
	if plane == "" || strings.ContainsAny(plane, "{} \t\r\n:") {
		return nil, fmt.Errorf("auth: invalid DPoP replay plane %q", cfg.Plane)
	}
	if cfg.TTL <= 0 {
		return nil, errors.New("auth: DPoP replay TTL must be positive (Class-C policy)")
	}
	if cfg.Timeout <= 0 {
		return nil, errors.New("auth: DPoP replay timeout must be positive (Class-C policy)")
	}
	return &RedisDPoPReplayStore{
		slots:   cfg.Slots,
		plane:   plane,
		ttl:     cfg.TTL,
		timeout: cfg.Timeout,
	}, nil
}

// DPoPReplayKey builds the plane-scoped, thumbprint-sharded Valkey key for
// (plane, jti, thumbprint) using SHA-256 so raw jti and thumbprint values never
// appear in Valkey keys or logs.
func DPoPReplayKey(plane, jti, thumbprint string) string {
	shardSum := sha256.Sum256([]byte(thumbprint))
	shard := hex.EncodeToString(shardSum[:1])

	h := sha256.New()
	_, _ = h.Write([]byte(plane))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(thumbprint))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(jti))
	digest := hex.EncodeToString(h.Sum(nil))
	return "{dpop:" + plane + ":" + shard + "}:" + digest
}

// CheckAndRecord atomically records the SHA-256 digest of (jti, thumbprint)
// in Valkey using SET ... NX PX without WAITAOF blocking. Any Valkey transport,
// timeout, or ACL failure fails closed with DPoPReplayUnavailable.
func (s *RedisDPoPReplayStore) CheckAndRecord(ctx context.Context, jti, thumbprint string) (auth.DPoPReplayOutcome, error) {
	if s == nil || s.slots == nil {
		return auth.DPoPReplayUnavailable, errors.New("auth: DPoP replay store is not initialized")
	}
	if ctx == nil {
		return auth.DPoPReplayUnavailable, errors.New("auth: nil context for DPoP replay check")
	}
	jti = strings.TrimSpace(jti)
	thumbprint = strings.TrimSpace(thumbprint)
	if jti == "" || thumbprint == "" {
		return auth.DPoPReplayUnavailable, fmt.Errorf("%w: empty jti or thumbprint", auth.ErrInvalidDPoPProof)
	}

	opCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	key := DPoPReplayKey(s.plane, jti, thumbprint)
	client, err := s.slots.Cmdable(opCtx, key)
	if err != nil {
		return auth.DPoPReplayUnavailable, fmt.Errorf("auth: DPoP replay store resolve slot: %w", err)
	}
	type setResult struct {
		set bool
		err error
	}
	done := make(chan setResult, 1)
	go func() {
		set, setErr := client.SetNX(opCtx, key, "1", s.ttl).Result()
		done <- setResult{set: set, err: setErr}
	}()
	select {
	case <-opCtx.Done():
		return auth.DPoPReplayUnavailable, fmt.Errorf("auth: DPoP replay store timeout: %w", opCtx.Err())
	case res := <-done:
		if res.err != nil {
			return auth.DPoPReplayUnavailable, fmt.Errorf("auth: DPoP replay store write failed: %w", res.err)
		}
		if !res.set {
			return auth.DPoPReplayDuplicate, nil
		}
		return auth.DPoPReplayFresh, nil
	}
}
