package redisstore_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestIdempotencyStoreSagaAndRecovery(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	if _, err := redisstore.NewIdempotencyStore(nil, env.clock, redisstore.Pin{}); err == nil {
		t.Fatal("nil pin accepted")
	}
	if _, err := redisstore.NewIdempotencyStore(env.pin, nil, redisstore.Pin{}); err == nil {
		t.Fatal("nil clock accepted")
	}
	if _, err := redisstore.NewIdempotencyStore(env.pin, env.clock, redisstore.Pin{Local: 2, Timeout: time.Second}); !errors.Is(err, redisstore.ErrPinConfig) {
		t.Fatalf("bad pin err=%v", err)
	}

	inflightTTL := 30 * time.Second
	doneTTL := 24 * time.Hour

	// Phase 1: Begin -> STARTED
	rec, err := env.idem.Begin(ctx, "tenant-a", "CreateJob:k1", "hash1", "job_1", "polp_1", inflightTTL)
	if err != nil || rec.Outcome != redisstore.IdemStarted || rec.ResourceID != "job_1" || rec.PoolID != "polp_1" {
		t.Fatalf("Begin 1 = %+v err=%v", rec, err)
	}

	// Concurrent retry with same hash while inflight -> ErrIdempotencyInflight
	if _, err := env.idem.Begin(ctx, "tenant-a", "CreateJob:k1", "hash1", "job_2", "polp_1", inflightTTL); !errors.Is(err, redisstore.ErrIdempotencyInflight) {
		t.Fatalf("inflight Begin err=%v", err)
	}
	// Retry with different hash while inflight -> ErrIdempotencyMismatch
	if _, err := env.idem.Begin(ctx, "tenant-a", "CreateJob:k1", "hash2", "job_2", "polp_1", inflightTTL); !errors.Is(err, redisstore.ErrIdempotencyMismatch) {
		t.Fatalf("mismatch inflight Begin err=%v", err)
	}

	// Simulate crash after Phase 1 lock expires (>30s) -> RECOVER preserving job_1 + polp_1
	env.clock.Advance(31 * time.Second)
	rec, err = env.idem.Begin(ctx, "tenant-a", "CreateJob:k1", "hash1", "job_new", "polp_1", inflightTTL)
	if err != nil || rec.Outcome != redisstore.IdemRecover || rec.ResourceID != "job_1" || rec.PoolID != "polp_1" {
		t.Fatalf("Recover Begin = %+v err=%v", rec, err)
	}

	// Phase 3: Commit -> DONE
	if err := env.idem.Commit(ctx, "tenant-a", "CreateJob:k1", "hash1", 201, `"rev-1"`, []byte(`{"id":"job_1"}`), doneTTL); err != nil {
		t.Fatal(err)
	}

	// Replay with same hash -> REPLAY
	rec, err = env.idem.Begin(ctx, "tenant-a", "CreateJob:k1", "hash1", "job_3", "polp_1", inflightTTL)
	if err != nil || rec.Outcome != redisstore.IdemReplay || rec.StatusCode != 201 || rec.ETag != `"rev-1"` || string(rec.Body) != `{"id":"job_1"}` {
		t.Fatalf("Replay Begin = %+v err=%v", rec, err)
	}
	// Replay with different hash -> ErrIdempotencyMismatch
	if _, err := env.idem.Begin(ctx, "tenant-a", "CreateJob:k1", "hash2", "job_3", "polp_1", inflightTTL); !errors.Is(err, redisstore.ErrIdempotencyMismatch) {
		t.Fatalf("mismatch DONE Begin err=%v", err)
	}

	// After 24h TTL expires -> STARTED fresh
	env.clock.Advance(25 * time.Hour)
	rec, err = env.idem.Begin(ctx, "tenant-a", "CreateJob:k1", "hash2", "job_4", "polp_1", inflightTTL)
	if err != nil || rec.Outcome != redisstore.IdemStarted || rec.ResourceID != "job_4" {
		t.Fatalf("expired DONE Begin = %+v err=%v", rec, err)
	}

	// Abort releases inflight lock so key can be reused cleanly
	if err := env.idem.Abort(ctx, "tenant-a", "CreateJob:k1", "hash2"); err != nil {
		t.Fatal(err)
	}
	rec, err = env.idem.Begin(ctx, "tenant-a", "CreateJob:k1", "hash3", "job_5", "polp_1", inflightTTL)
	if err != nil || rec.Outcome != redisstore.IdemStarted || rec.ResourceID != "job_5" {
		t.Fatalf("post-Abort Begin = %+v err=%v", rec, err)
	}

	// Input validation branches
	if _, err := env.idem.Begin(ctx, "tenant-a", "k", "", "j1", "p1", inflightTTL); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("Begin empty hash err=%v", err)
	}
	if _, err := env.idem.Begin(ctx, "", "k", "h", "j1", "p1", inflightTTL); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("Begin empty tenant err=%v", err)
	}
	if err := env.idem.Commit(ctx, "tenant-a", "k", "", 201, "", nil, doneTTL); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("Commit empty hash err=%v", err)
	}
	if err := env.idem.Commit(ctx, "", "k", "h", 201, "", nil, doneTTL); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("Commit empty tenant err=%v", err)
	}
	if err := env.idem.Abort(ctx, "tenant-a", "k", ""); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("Abort empty hash err=%v", err)
	}
	if err := env.idem.Abort(ctx, "", "k", "h"); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("Abort empty tenant err=%v", err)
	}
}
