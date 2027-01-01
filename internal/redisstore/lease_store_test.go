package redisstore

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestExclusiveLeaseStoreLifecycle(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	now := env.clock.Now()
	exp1 := now.Add(10 * time.Second)
	exp2 := now.Add(20 * time.Second)

	if _, err := NewExclusiveLeaseStore(nil, env.clock, Pin{}); err == nil {
		t.Fatal("nil pin accepted")
	}
	if _, err := NewExclusiveLeaseStore(env.pin, nil, Pin{}); err == nil {
		t.Fatal("nil clock accepted")
	}
	if _, err := NewExclusiveLeaseStore(env.pin, env.clock, Pin{Local: 2, Timeout: time.Second}); !errors.Is(err, ErrPinConfig) {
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
	if _, err := env.leases.Acquire(ctx, "deploy:prod:api", "holder-b", 2, exp1); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("held Acquire err=%v, want ErrLeaseHeld", err)
	}
	// Stale fence -> ErrFenceMismatch.
	if _, err := env.leases.Acquire(ctx, "deploy:prod:api", "holder-b", 1, exp1); !errors.Is(err, ErrFenceMismatch) {
		t.Fatalf("stale fence Acquire err=%v, want ErrFenceMismatch", err)
	}

	// Renew checks
	if err := env.leases.Renew(ctx, "deploy:prod:api", "holder-b", 1, exp2); !errors.Is(err, ErrNotHolder) {
		t.Fatalf("wrong holder Renew err=%v", err)
	}
	if err := env.leases.Renew(ctx, "deploy:prod:api", "holder-a", 99, exp2); !errors.Is(err, ErrFenceMismatch) {
		t.Fatalf("wrong fence Renew err=%v", err)
	}
	if err := env.leases.Renew(ctx, "deploy:prod:api", "holder-a", 1, exp1); !errors.Is(err, ErrBadInput) {
		t.Fatalf("non-extending Renew err=%v", err)
	}
	if err := env.leases.Renew(ctx, "deploy:prod:api", "holder-a", 1, exp2); err != nil {
		t.Fatal(err)
	}

	// Release checks
	if err := env.leases.Release(ctx, "deploy:prod:api", "holder-b", 1); !errors.Is(err, ErrNotHolder) {
		t.Fatalf("wrong holder Release err=%v", err)
	}
	if err := env.leases.Release(ctx, "deploy:prod:api", "holder-a", 99); !errors.Is(err, ErrFenceMismatch) {
		t.Fatalf("wrong fence Release err=%v", err)
	}
	if err := env.leases.Release(ctx, "deploy:prod:api", "holder-a", 1); err != nil {
		t.Fatal(err)
	}
	if err := env.leases.Renew(ctx, "deploy:prod:api", "holder-a", 1, exp2); !errors.Is(err, ErrNoLease) {
		t.Fatalf("released Renew err=%v", err)
	}
	if err := env.leases.Release(ctx, "deploy:prod:api", "holder-a", 1); !errors.Is(err, ErrNoLease) {
		t.Fatalf("double Release err=%v", err)
	}

	// Acquire after release must still require strictly increasing fence.
	if _, err := env.leases.Acquire(ctx, "deploy:prod:api", "holder-b", 1, exp2); !errors.Is(err, ErrFenceMismatch) {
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
	if _, err := env.leases.ReapExpired(ctx, env.clock.Now(), 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("limit=0 ReapExpired err=%v", err)
	}

	// Input validation branches
	if _, err := env.leases.Acquire(ctx, "deploy:prod:api", "", 1, exp2); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Acquire empty holder err=%v", err)
	}
	if _, err := env.leases.Acquire(ctx, "bad{k", "h1", 1, exp2); !errors.Is(err, ErrKey) {
		t.Fatalf("Acquire bad key err=%v", err)
	}
	if err := env.leases.Renew(ctx, "deploy:prod:api", "", 1, exp2); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Renew empty holder err=%v", err)
	}
	if err := env.leases.Renew(ctx, "bad{k", "h1", 1, exp2); !errors.Is(err, ErrKey) {
		t.Fatalf("Renew bad key err=%v", err)
	}
	if err := env.leases.Release(ctx, "deploy:prod:api", "", 1); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Release empty holder err=%v", err)
	}
	if err := env.leases.Release(ctx, "bad{k", "h1", 1); !errors.Is(err, ErrKey) {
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
	if _, err := env.leases.AcquireNext(ctx, key, "holder-a", exp1); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("same-holder reentry err=%v, want ErrLeaseHeld", err)
	}
	if _, err := env.leases.AcquireNext(ctx, key, "holder-b", exp1); !errors.Is(err, ErrLeaseHeld) {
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
	if _, err := env.leases.AcquireNext(ctx, "", "holder-d", env.clock.Now().Add(time.Second)); !errors.Is(err, ErrKey) {
		t.Fatalf("empty key AcquireNext err=%v", err)
	}
}

func TestExclusiveLeaseStoreVerify(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	key := "worker:control:maintenance"
	exp := env.clock.Now().Add(10 * time.Second)

	if err := env.leases.Verify(ctx, key, "", 1); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty holder Verify err=%v", err)
	}
	if err := env.leases.Verify(ctx, key, "holder-a", 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("zero fence Verify err=%v", err)
	}
	if err := env.leases.Verify(ctx, "bad{k", "holder-a", 1); !errors.Is(err, ErrKey) {
		t.Fatalf("bad key Verify err=%v", err)
	}
	if err := env.leases.Verify(ctx, key, "holder-a", 1); !errors.Is(err, ErrNoLease) {
		t.Fatalf("unheld Verify err=%v, want ErrNoLease", err)
	}

	fence1, err := env.leases.AcquireNext(ctx, key, "holder-a", exp)
	if err != nil || fence1 != 1 {
		t.Fatalf("AcquireNext fence=%d err=%v", fence1, err)
	}
	if err := env.leases.Verify(ctx, key, "holder-a", fence1); err != nil {
		t.Fatalf("valid Verify err=%v", err)
	}
	if err := env.leases.Verify(ctx, key, "holder-b", fence1); !errors.Is(err, ErrNotHolder) {
		t.Fatalf("wrong holder Verify err=%v, want ErrNotHolder", err)
	}
	if err := env.leases.Verify(ctx, key, "holder-a", fence1+1); !errors.Is(err, ErrFenceMismatch) {
		t.Fatalf("wrong fence Verify err=%v, want ErrFenceMismatch", err)
	}

	// Expire and let holder-b take over with fence 2: stale holder-a with fence 1 must fail.
	env.clock.Advance(11 * time.Second)
	if err := env.leases.Verify(ctx, key, "holder-a", fence1); !errors.Is(err, domain.ErrLeaseExpired) {
		t.Fatalf("expired Verify err=%v, want ErrLeaseExpired", err)
	}
	fence2, err := env.leases.AcquireNext(ctx, key, "holder-b", env.clock.Now().Add(10*time.Second))
	if err != nil || fence2 != 2 {
		t.Fatalf("takeover AcquireNext fence=%d err=%v", fence2, err)
	}
	if err := env.leases.Verify(ctx, key, "holder-a", fence1); !errors.Is(err, ErrFenceMismatch) {
		t.Fatalf("stale fence Verify err=%v, want ErrFenceMismatch", err)
	}
	if err := env.leases.Verify(ctx, key, "holder-b", fence2); err != nil {
		t.Fatalf("new leader Verify err=%v", err)
	}
}
