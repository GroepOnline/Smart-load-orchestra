package redisstore_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestExclusiveLeaseStoreLifecycle(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	now := env.clock.Now()
	exp1 := now.Add(10 * time.Second)
	exp2 := now.Add(20 * time.Second)

	if _, err := redisstore.NewExclusiveLeaseStore(nil, env.clock, redisstore.Pin{}); err == nil {
		t.Fatal("nil pin accepted")
	}
	if _, err := redisstore.NewExclusiveLeaseStore(env.pin, nil, redisstore.Pin{}); err == nil {
		t.Fatal("nil clock accepted")
	}
	if _, err := redisstore.NewExclusiveLeaseStore(env.pin, env.clock, redisstore.Pin{Local: 2, Timeout: time.Second}); !errors.Is(err, redisstore.ErrPinConfig) {
		t.Fatalf("bad pin err=%v", err)
	}

	created, err := env.leases.Acquire(ctx, "deploy:prod:api", "holder-a", 1, exp1)
	if err != nil || !created {
		t.Fatalf("Acquire created=%v err=%v", created, err)
	}
	// Idempotent re-acquire by same holder and fence returns created=false.
	created, err = env.leases.Acquire(ctx, "deploy:prod:api", "holder-a", 1, exp1)
	if err != nil || created {
		t.Fatalf("idempotent Acquire created=%v err=%v", created, err)
	}
	// Different holder with higher fence while active -> ErrLeaseHeld.
	if _, err := env.leases.Acquire(ctx, "deploy:prod:api", "holder-b", 2, exp1); !errors.Is(err, redisstore.ErrLeaseHeld) {
		t.Fatalf("held Acquire err=%v, want ErrLeaseHeld", err)
	}
	// Stale fence -> ErrFenceMismatch.
	if _, err := env.leases.Acquire(ctx, "deploy:prod:api", "holder-b", 1, exp1); !errors.Is(err, redisstore.ErrFenceMismatch) {
		t.Fatalf("stale fence Acquire err=%v, want ErrFenceMismatch", err)
	}

	// Renew checks
	if err := env.leases.Renew(ctx, "deploy:prod:api", "holder-b", 1, exp2); !errors.Is(err, redisstore.ErrNotHolder) {
		t.Fatalf("wrong holder Renew err=%v", err)
	}
	if err := env.leases.Renew(ctx, "deploy:prod:api", "holder-a", 99, exp2); !errors.Is(err, redisstore.ErrFenceMismatch) {
		t.Fatalf("wrong fence Renew err=%v", err)
	}
	if err := env.leases.Renew(ctx, "deploy:prod:api", "holder-a", 1, exp1); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("non-extending Renew err=%v", err)
	}
	if err := env.leases.Renew(ctx, "deploy:prod:api", "holder-a", 1, exp2); err != nil {
		t.Fatal(err)
	}

	// Release checks
	if err := env.leases.Release(ctx, "deploy:prod:api", "holder-b", 1); !errors.Is(err, redisstore.ErrNotHolder) {
		t.Fatalf("wrong holder Release err=%v", err)
	}
	if err := env.leases.Release(ctx, "deploy:prod:api", "holder-a", 99); !errors.Is(err, redisstore.ErrFenceMismatch) {
		t.Fatalf("wrong fence Release err=%v", err)
	}
	if err := env.leases.Release(ctx, "deploy:prod:api", "holder-a", 1); err != nil {
		t.Fatal(err)
	}
	if err := env.leases.Renew(ctx, "deploy:prod:api", "holder-a", 1, exp2); !errors.Is(err, redisstore.ErrNoLease) {
		t.Fatalf("released Renew err=%v", err)
	}
	if err := env.leases.Release(ctx, "deploy:prod:api", "holder-a", 1); !errors.Is(err, redisstore.ErrNoLease) {
		t.Fatalf("double Release err=%v", err)
	}

	// Acquire after release must still require strictly increasing fence.
	if _, err := env.leases.Acquire(ctx, "deploy:prod:api", "holder-b", 1, exp2); !errors.Is(err, redisstore.ErrFenceMismatch) {
		t.Fatalf("reuse fence after release err=%v", err)
	}
	if created, err := env.leases.Acquire(ctx, "deploy:prod:api", "holder-b", 2, exp2); err != nil || !created {
		t.Fatalf("next fence Acquire created=%v err=%v", created, err)
	}

	// Expiry + ReapExpired
	if reaped, err := env.leases.ReapExpired(ctx, env.clock.Now(), 10); err != nil || reaped != 0 {
		t.Fatalf("early ReapExpired=%d err=%v", reaped, err)
	}
	env.clock.Advance(25 * time.Second)
	if err := env.leases.Renew(ctx, "deploy:prod:api", "holder-b", 2, env.clock.Now().Add(time.Minute)); !errors.Is(err, domain.ErrLeaseExpired) {
		t.Fatalf("expired Renew err=%v", err)
	}
	if err := env.leases.Release(ctx, "deploy:prod:api", "holder-b", 2); !errors.Is(err, domain.ErrLeaseExpired) {
		t.Fatalf("expired Release err=%v", err)
	}
	reaped, err := env.leases.ReapExpired(ctx, env.clock.Now(), 10)
	if err != nil || reaped != 1 {
		t.Fatalf("ReapExpired=%d err=%v", reaped, err)
	}
	if _, err := env.leases.ReapExpired(ctx, env.clock.Now(), 0); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("limit=0 ReapExpired err=%v", err)
	}

	// Input validation branches
	if _, err := env.leases.Acquire(ctx, "deploy:prod:api", "", 1, exp2); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("Acquire empty holder err=%v", err)
	}
	if _, err := env.leases.Acquire(ctx, "bad{k", "h1", 1, exp2); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("Acquire bad key err=%v", err)
	}
	if err := env.leases.Renew(ctx, "deploy:prod:api", "", 1, exp2); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("Renew empty holder err=%v", err)
	}
	if err := env.leases.Renew(ctx, "bad{k", "h1", 1, exp2); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("Renew bad key err=%v", err)
	}
	if err := env.leases.Release(ctx, "deploy:prod:api", "", 1); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("Release empty holder err=%v", err)
	}
	if err := env.leases.Release(ctx, "bad{k", "h1", 1); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("Release bad key err=%v", err)
	}
}

func TestExclusiveLeaseStoreAcquireNextAtomicFenceLifecycle(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	key := "worker:smart-ci-evidence:projection"
	exp1 := env.clock.Now().Add(10 * time.Second)

	fence, err := env.leases.AcquireNext(ctx, key, "holder-a", exp1)
	if err != nil || fence != 1 {
		t.Fatalf("AcquireNext fence=%d err=%v", fence, err)
	}
	if _, err := env.leases.AcquireNext(ctx, key, "holder-a", exp1); !errors.Is(err, redisstore.ErrLeaseHeld) {
		t.Fatalf("same-holder reentry err=%v, want ErrLeaseHeld", err)
	}
	if _, err := env.leases.AcquireNext(ctx, key, "holder-b", exp1); !errors.Is(err, redisstore.ErrLeaseHeld) {
		t.Fatalf("contending AcquireNext err=%v, want ErrLeaseHeld", err)
	}
	if err := env.leases.Release(ctx, key, "holder-a", fence); err != nil {
		t.Fatal(err)
	}
	fence, err = env.leases.AcquireNext(ctx, key, "holder-b", exp1)
	if err != nil || fence != 2 {
		t.Fatalf("post-release AcquireNext fence=%d err=%v", fence, err)
	}
	env.clock.Advance(11 * time.Second)
	fence, err = env.leases.AcquireNext(ctx, key, "holder-c", env.clock.Now().Add(10*time.Second))
	if err != nil || fence != 3 {
		t.Fatalf("post-expiry AcquireNext fence=%d err=%v", fence, err)
	}
	if _, err := env.leases.AcquireNext(ctx, "", "holder-d", env.clock.Now().Add(time.Second)); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("empty key AcquireNext err=%v", err)
	}
}
