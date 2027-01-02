package workerlease_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

type stubFenceVerifier struct {
	err error
}

func (v stubFenceVerifier) Verify(_ context.Context, _, _ string, _ int64) error {
	return v.err
}

func TestFenceContextAndVerification(t *testing.T) {
	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	valid := workerlease.Fence{
		Key:       workerlease.KeySnapshotPush,
		HolderID:  "replica-a",
		Token:     1,
		ExpiresAt: now.Add(15 * time.Second),
	}
	if !valid.Valid() || valid.Expired(now) {
		t.Fatalf("expected valid unexpired fence: %+v", valid)
	}
	if !valid.Expired(now.Add(15 * time.Second)) {
		t.Fatal("expected fence to be expired at exact ExpiresAt")
	}

	if _, ok := workerlease.FenceFromContext(context.Background()); ok {
		t.Fatal("unexpected fence in bare context")
	}
	if err := workerlease.VerifyContextFence(context.Background(), stubFenceVerifier{err: redisstore.ErrFenceMismatch}, now); err != nil {
		t.Fatalf("bare context without fence should pass: %v", err)
	}

	ctx := workerlease.WithFence(context.Background(), valid)
	got, ok := workerlease.FenceFromContext(ctx)
	if !ok || got != valid {
		t.Fatalf("FenceFromContext = (%+v, %v); want (%+v, true)", got, ok, valid)
	}

	if err := workerlease.VerifyContextFence(ctx, stubFenceVerifier{}, now); err != nil {
		t.Fatalf("valid fence failed verification: %v", err)
	}

	// Non-zero now fails closed on an expired static fence even with a verifier.
	if err := workerlease.VerifyContextFence(ctx, stubFenceVerifier{}, now.Add(20*time.Second)); !errors.Is(err, workerlease.ErrLeaseLost) {
		t.Fatalf("expired fence with non-zero now err = %v; want ErrLeaseLost", err)
	}

	// Zero now delegates authoritative expiration to verifier.Verify (used by
	// Coordinator.NewFenceGuard after local deadline validation).
	if err := workerlease.VerifyContextFence(ctx, stubFenceVerifier{}, time.Time{}); err != nil {
		t.Fatalf("authoritative verifier with zero now should pass: %v", err)
	}
	if err := workerlease.VerifyContextFence(ctx, stubFenceVerifier{err: domain.ErrLeaseExpired}, time.Time{}); !errors.Is(err, workerlease.ErrLeaseLost) || !errors.Is(err, domain.ErrLeaseExpired) {
		t.Fatalf("authoritative expiry err = %v; want ErrLeaseLost + ErrLeaseExpired", err)
	}

	// Offline callers (nil verifier) still fail closed on local expiration.
	if err := workerlease.VerifyContextFence(ctx, nil, now.Add(20*time.Second)); !errors.Is(err, workerlease.ErrLeaseLost) {
		t.Fatalf("offline expired fence err = %v; want ErrLeaseLost", err)
	}
	if err := workerlease.VerifyContextFence(ctx, nil, now); err != nil {
		t.Fatalf("offline unexpired fence err = %v; want nil", err)
	}

	// Authoritative fence mismatch wraps ErrLeaseLost.
	err := workerlease.VerifyContextFence(ctx, stubFenceVerifier{err: redisstore.ErrFenceMismatch}, now)
	if !errors.Is(err, workerlease.ErrLeaseLost) || !errors.Is(err, redisstore.ErrFenceMismatch) {
		t.Fatalf("stale fence err = %v; want ErrLeaseLost + ErrFenceMismatch", err)
	}

	// Transient store error propagates without wrapping ErrLeaseLost.
	errTransient := errors.New("valkey timeout")
	err = workerlease.VerifyContextFence(ctx, stubFenceVerifier{err: errTransient}, now)
	if !errors.Is(err, errTransient) || errors.Is(err, workerlease.ErrLeaseLost) {
		t.Fatalf("transient err = %v; want transient only", err)
	}

	// Self-fenced context returns ErrLeaseLost immediately.
	cCtx, cancel := context.WithCancelCause(ctx)
	cancel(workerlease.ErrLeaseLost)
	if err := workerlease.VerifyContextFence(cCtx, stubFenceVerifier{}, now); !errors.Is(err, workerlease.ErrLeaseLost) {
		t.Fatalf("cancelled context err = %v; want ErrLeaseLost", err)
	}
}

func TestSafetyMarginValidationAndMetricsExposition(t *testing.T) {
	clk := &fakeClock{now: time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)}
	store := newFakeLeaseStore(clk)

	if _, err := workerlease.New(store, workerlease.Config{
		Key:          workerlease.KeyNodeReaper,
		HolderID:     "replica-a",
		LeaseWindow:  10 * time.Second,
		SafetyMargin: -1 * time.Second,
	}); err == nil {
		t.Fatal("expected error for negative safety margin")
	}
	if _, err := workerlease.New(store, workerlease.Config{
		Key:          workerlease.KeyNodeReaper,
		HolderID:     "replica-a",
		LeaseWindow:  10 * time.Second,
		SafetyMargin: 10 * time.Second,
	}); err == nil {
		t.Fatal("expected error for safety margin >= lease window")
	}

	m := workerlease.NewMetrics()
	m.RecordRenewal(workerlease.KeyControlRetention, "ok")
	m.RecordSelfFence(workerlease.KeyControlBacklog, "deadline_margin")
	m.RecordFenceRejection(workerlease.KeySnapshotPush, "snapshot_push")
	m.RecordFailoverTransition(workerlease.KeyNodeReaper, "acquired")

	var out strings.Builder
	m.WritePrometheus(context.Background(), &out)
	body := out.String()
	for _, want := range []string{
		`chef_orchestrator_worker_lease_renewals_total{lease_key="worker:control:retention",result="ok"} 1`,
		`chef_orchestrator_worker_lease_self_fences_total{lease_key="worker:control:backlog",reason="deadline_margin"} 1`,
		`chef_orchestrator_worker_lease_fence_rejections_total{lease_key="worker:snapshot:push",boundary="snapshot_push"} 1`,
		`chef_orchestrator_worker_lease_failover_transitions_total{lease_key="worker:node:reaper",transition="acquired"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %q in prometheus output:\n%s", want, body)
		}
	}

	// Nil receiver safety.
	var nilMetrics *workerlease.Metrics
	nilMetrics.RecordRenewal(workerlease.KeyNodeReaper, "ok")
	nilMetrics.WritePrometheus(context.Background(), &out)
	_ = domain.ErrLeaseExpired
}
