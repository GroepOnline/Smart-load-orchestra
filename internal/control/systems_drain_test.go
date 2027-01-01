package control

import (
	"context"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type recordingDrainPush struct {
	signals []redisstore.NodePushSignal
}

func (p *recordingDrainPush) Publish(_ context.Context, _ string, payload string) error {
	sig, err := redisstore.DecodeNodePushSignal(payload)
	if err == nil {
		p.signals = append(p.signals, sig)
	}
	return nil
}

func TestSystemDrainMetadataAndAuditEvents(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	_, sys, _, _, _ := seedBasicInfra(t, h)

	deadlineSec := int64(300)
	force := false
	res, err := h.svc.DrainSystem(ctx, MutateOptions{IdempotencyKey: "drain-meta-1"}, sys.ID, SystemActionOptions{
		Reason:          "  kernel security patch  ",
		DeadlineSeconds: &deadlineSec,
		Force:           &force,
	})
	if err != nil || res.State != string(domain.SystemDraining) {
		t.Fatalf("DrainSystem=%+v err=%v", res, err)
	}

	stored, _, err := h.svc.GetSystem(ctx, sys.ID)
	if err != nil {
		t.Fatalf("GetSystem: %v", err)
	}
	wantDeadline := stored.UpdatedAt.Add(300 * time.Second)
	if stored.MaintenanceReason == nil || *stored.MaintenanceReason != "kernel security patch" {
		t.Fatalf("MaintenanceReason=%v; want 'kernel security patch'", stored.MaintenanceReason)
	}
	if stored.DrainDeadlineAt == nil || !stored.DrainDeadlineAt.Equal(wantDeadline) {
		t.Fatalf("DrainDeadlineAt=%v; want %v", stored.DrainDeadlineAt, wantDeadline)
	}
	if stored.DrainForce == nil || *stored.DrainForce {
		t.Fatalf("DrainForce=%v; want false", stored.DrainForce)
	}

	events := h.store.outboxEvents("system.drain")
	if len(events) != 1 {
		t.Fatalf("drain events=%d; want 1", len(events))
	}
	evData := events[0].Data
	if evData["maintenance_reason"] != "kernel security patch" {
		t.Fatalf("event maintenance_reason=%v", evData["maintenance_reason"])
	}
	if evData["drain_deadline_at"] != wantDeadline.UTC().Format(time.RFC3339Nano) {
		t.Fatalf("event drain_deadline_at=%v; want %v", evData["drain_deadline_at"], wantDeadline.UTC().Format(time.RFC3339Nano))
	}
	if evData["drain_force"] != false {
		t.Fatalf("event drain_force=%v; want false", evData["drain_force"])
	}

	// Idempotent replay with identical payload succeeds.
	replayed, err := h.svc.DrainSystem(ctx, MutateOptions{IdempotencyKey: "drain-meta-1"}, sys.ID, SystemActionOptions{
		Reason:          "kernel security patch",
		DeadlineSeconds: &deadlineSec,
		Force:           &force,
	})
	if err != nil || replayed != res {
		t.Fatalf("replay=%+v err=%v", replayed, err)
	}

	// Replay with mismatched payload returns 422 ERR_IDEMPOTENCY_MISMATCH.
	otherDeadline := int64(600)
	if _, err := h.svc.DrainSystem(ctx, MutateOptions{IdempotencyKey: "drain-meta-1"}, sys.ID, SystemActionOptions{
		Reason:          "kernel security patch",
		DeadlineSeconds: &otherDeadline,
		Force:           &force,
	}); err == nil {
		t.Fatal("expected 422 idempotency mismatch on mismatched deadline_seconds")
	} else if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodeIdempotencyMismatch || ce.StatusHint != 422 {
		t.Fatalf("err=%v; want 422 ERR_IDEMPOTENCY_MISMATCH", err)
	}
}

func TestSystemDrainForceImmediateDeadlineAndWhitespaceReason(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	_, sys, _, _, _ := seedBasicInfra(t, h)

	force := true
	if _, err := h.svc.DrainSystem(ctx, MutateOptions{IdempotencyKey: "drain-force-1"}, sys.ID, SystemActionOptions{
		Reason: "   \t\n  ",
		Force:  &force,
	}); err != nil {
		t.Fatalf("DrainSystem force: %v", err)
	}

	stored, _, err := h.svc.GetSystem(ctx, sys.ID)
	if err != nil {
		t.Fatalf("GetSystem: %v", err)
	}
	if stored.MaintenanceReason != nil {
		t.Fatalf("MaintenanceReason=%v; want nil for whitespace-only reason", *stored.MaintenanceReason)
	}
	if stored.DrainForce == nil || !*stored.DrainForce {
		t.Fatalf("DrainForce=%v; want true", stored.DrainForce)
	}
	if stored.DrainDeadlineAt == nil || !stored.DrainDeadlineAt.Equal(stored.UpdatedAt) {
		t.Fatalf("DrainDeadlineAt=%v; want immediate UTC timestamp %v", stored.DrainDeadlineAt, stored.UpdatedAt)
	}
}

func TestSystemPauseResumeAndRecoverClearMetadata(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	_, sys, _, _, _ := seedBasicInfra(t, h)

	if _, err := h.svc.PauseSystem(ctx, MutateOptions{IdempotencyKey: "pause-meta-1"}, sys.ID, SystemActionOptions{
		Reason: "  disk maintenance  ",
	}); err != nil {
		t.Fatalf("PauseSystem: %v", err)
	}
	paused, _, err := h.svc.GetSystem(ctx, sys.ID)
	if err != nil {
		t.Fatalf("GetSystem paused: %v", err)
	}
	if paused.MaintenanceReason == nil || *paused.MaintenanceReason != "disk maintenance" {
		t.Fatalf("paused MaintenanceReason=%v", paused.MaintenanceReason)
	}
	pauseEvents := h.store.outboxEvents("system.pause")
	if len(pauseEvents) != 1 || pauseEvents[0].Data["maintenance_reason"] != "disk maintenance" {
		t.Fatalf("pause events=%+v", pauseEvents)
	}

	// Resume clears maintenance metadata.
	if _, err := h.svc.ResumeSystem(ctx, MutateOptions{IdempotencyKey: "resume-meta-1"}, sys.ID); err != nil {
		t.Fatalf("ResumeSystem: %v", err)
	}
	resumed, _, err := h.svc.GetSystem(ctx, sys.ID)
	if err != nil {
		t.Fatalf("GetSystem resumed: %v", err)
	}
	if resumed.MaintenanceReason != nil || resumed.DrainDeadlineAt != nil || resumed.DrainForce != nil {
		t.Fatalf("expected cleared metadata on resume, got reason=%v deadline=%v force=%v",
			resumed.MaintenanceReason, resumed.DrainDeadlineAt, resumed.DrainForce)
	}

	// Seed metadata on an unhealthy system and verify SystemRecover clears it.
	if _, err := h.svc.transitionSystem(ctx, MutateOptions{IdempotencyKey: "unhealthy-1"}, sys.ID, domain.SystemMarkUnhealth); err != nil {
		t.Fatalf("MarkUnhealthy: %v", err)
	}
	unhealthy, rev, err := h.svc.GetSystem(ctx, sys.ID)
	if err != nil {
		t.Fatalf("GetSystem unhealthy: %v", err)
	}
	reason := "stale maintenance"
	now := h.svc.nowUTC()
	force := true
	unhealthy.MaintenanceReason = &reason
	unhealthy.DrainDeadlineAt = &now
	unhealthy.DrainForce = &force
	unhealthy.Revision = rev + 1
	unhealthy.UpdatedAt = now
	if _, _, err := h.svc.PutSystem(ctx, sys.ID, MutateOptions{Precondition: Precondition{IfMatch: new(fmt.Sprintf(`"rev-%d"`, rev))}}, unhealthy); err != nil {
		t.Fatalf("PutSystem unhealthy metadata: %v", err)
	}
	if _, err := h.svc.transitionSystem(ctx, MutateOptions{IdempotencyKey: "recover-1"}, sys.ID, domain.SystemRecover); err != nil {
		t.Fatalf("RecoverSystem: %v", err)
	}
	recovered, _, err := h.svc.GetSystem(ctx, sys.ID)
	if err != nil {
		t.Fatalf("GetSystem recovered: %v", err)
	}
	if recovered.MaintenanceReason != nil || recovered.DrainDeadlineAt != nil || recovered.DrainForce != nil {
		t.Fatalf("expected cleared metadata on recover, got reason=%v deadline=%v force=%v",
			recovered.MaintenanceReason, recovered.DrainDeadlineAt, recovered.DrainForce)
	}
}

func TestSystemActionValidationErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	_, sys, _, _, _ := seedBasicInfra(t, h)

	neg := int64(-1)
	zero := int64(0)
	overflow := int64(math.MaxInt64)
	forceFalse := false
	forceTrue := true
	tooLong := strings.Repeat("x", 513)

	cases := []struct {
		name string
		call func() error
	}{
		{
			name: "pause_rejects_deadline_seconds",
			call: func() error {
				_, err := h.svc.PauseSystem(ctx, MutateOptions{IdempotencyKey: "bad-1"}, sys.ID, SystemActionOptions{DeadlineSeconds: &zero})
				return err
			},
		},
		{
			name: "pause_rejects_force_true",
			call: func() error {
				_, err := h.svc.PauseSystem(ctx, MutateOptions{IdempotencyKey: "bad-2"}, sys.ID, SystemActionOptions{Force: &forceTrue})
				return err
			},
		},
		{
			name: "pause_rejects_force_false",
			call: func() error {
				_, err := h.svc.PauseSystem(ctx, MutateOptions{IdempotencyKey: "bad-3"}, sys.ID, SystemActionOptions{Force: &forceFalse})
				return err
			},
		},
		{
			name: "pause_rejects_overlong_reason",
			call: func() error {
				_, err := h.svc.PauseSystem(ctx, MutateOptions{IdempotencyKey: "bad-4"}, sys.ID, SystemActionOptions{Reason: tooLong})
				return err
			},
		},
		{
			name: "drain_rejects_negative_deadline",
			call: func() error {
				_, err := h.svc.DrainSystem(ctx, MutateOptions{IdempotencyKey: "bad-5"}, sys.ID, SystemActionOptions{DeadlineSeconds: &neg})
				return err
			},
		},
		{
			name: "drain_rejects_overflow_deadline",
			call: func() error {
				_, err := h.svc.DrainSystem(ctx, MutateOptions{IdempotencyKey: "bad-6"}, sys.ID, SystemActionOptions{DeadlineSeconds: &overflow})
				return err
			},
		},
		{
			name: "drain_rejects_overlong_reason",
			call: func() error {
				_, err := h.svc.DrainSystem(ctx, MutateOptions{IdempotencyKey: "bad-7"}, sys.ID, SystemActionOptions{Reason: tooLong})
				return err
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call()
			if err == nil {
				t.Fatalf("%s: expected 400 error, got nil", tc.name)
			}
			if ce, ok := AsControlError(err); !ok || ce.StatusHint != 400 {
				t.Fatalf("%s: err=%v; want 400", tc.name, err)
			}
		})
	}
}

func TestApplySystemActionMetadataDrainClearsStaleAndPausePreservesDrain(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	existingDeadline := now.Add(5 * time.Minute)
	existingReason := "initial maintenance"
	existingForce := true

	t.Run("drain_without_options_clears_stale_fields", func(t *testing.T) {
		t.Parallel()
		sys := domain.System{
			MaintenanceReason: new(existingReason),
			DrainDeadlineAt:   new(existingDeadline),
			DrainForce:        new(existingForce),
		}
		applySystemActionMetadataForTransition(&sys, sys.Status, domain.SystemDrain, normalizedSystemAction{}, now.Add(time.Minute))
		if sys.MaintenanceReason != nil {
			t.Fatalf("MaintenanceReason=%q; want nil", *sys.MaintenanceReason)
		}
		if sys.DrainDeadlineAt != nil {
			t.Fatalf("DrainDeadlineAt=%v; want nil", *sys.DrainDeadlineAt)
		}
		if sys.DrainForce != nil {
			t.Fatalf("DrainForce=%v; want nil", *sys.DrainForce)
		}
	})

	t.Run("drain_with_force_false_and_no_deadline_clears_stale_deadline", func(t *testing.T) {
		t.Parallel()
		sys := domain.System{
			MaintenanceReason: new("previous pause"),
			DrainDeadlineAt:   new(existingDeadline),
			DrainForce:        new(true),
		}
		applySystemActionMetadataForTransition(&sys, sys.Status, domain.SystemDrain, normalizedSystemAction{force: new(false)}, now.Add(time.Minute))
		if sys.MaintenanceReason != nil {
			t.Fatalf("MaintenanceReason=%q; want nil", *sys.MaintenanceReason)
		}
		if sys.DrainDeadlineAt != nil {
			t.Fatalf("DrainDeadlineAt=%v; want nil", *sys.DrainDeadlineAt)
		}
		if sys.DrainForce == nil || *sys.DrainForce {
			t.Fatalf("DrainForce=%v; want false", sys.DrainForce)
		}
	})

	t.Run("pause_preserves_drain_fields", func(t *testing.T) {
		t.Parallel()
		sys := domain.System{
			MaintenanceReason: new(existingReason),
			DrainDeadlineAt:   new(existingDeadline),
			DrainForce:        new(existingForce),
		}
		applySystemActionMetadataForTransition(&sys, sys.Status, domain.SystemPause, normalizedSystemAction{reason: "paused for inspection"}, now.Add(time.Minute))
		if sys.MaintenanceReason == nil || *sys.MaintenanceReason != "paused for inspection" {
			t.Fatalf("MaintenanceReason=%v; want 'paused for inspection'", sys.MaintenanceReason)
		}
		if sys.DrainDeadlineAt == nil || !sys.DrainDeadlineAt.Equal(existingDeadline) {
			t.Fatalf("DrainDeadlineAt=%v; want preserved %v", sys.DrainDeadlineAt, existingDeadline)
		}
		if sys.DrainForce == nil || !*sys.DrainForce {
			t.Fatalf("DrainForce=%v; want preserved true", sys.DrainForce)
		}
	})
}

func TestSystemDrainEscalationPreservesReasonAndNotifiesRunner(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	_, sys, _, _, _ := seedBasicInfra(t, h)

	push := &recordingDrainPush{}
	h.svc.deps.Push = push

	initialDeadline := int64(300)
	forceFalse := false
	if _, err := h.svc.DrainSystem(ctx, MutateOptions{IdempotencyKey: "drain-esc-1"}, sys.ID, SystemActionOptions{
		Reason:          "planned kernel upgrade",
		DeadlineSeconds: &initialDeadline,
		Force:           &forceFalse,
	}); err != nil {
		t.Fatalf("initial DrainSystem: %v", err)
	}

	// Escalate while already draining: tighten deadline without re-specifying reason.
	shorterDeadline := int64(30)
	res2, err := h.svc.DrainSystem(ctx, MutateOptions{IdempotencyKey: "drain-esc-2"}, sys.ID, SystemActionOptions{
		DeadlineSeconds: &shorterDeadline,
	})
	if err != nil || res2.State != string(domain.SystemDraining) {
		t.Fatalf("tighten DrainSystem=%+v err=%v", res2, err)
	}
	mid, _, err := h.svc.GetSystem(ctx, sys.ID)
	if err != nil {
		t.Fatalf("GetSystem after tighten: %v", err)
	}
	if mid.MaintenanceReason == nil || *mid.MaintenanceReason != "planned kernel upgrade" {
		t.Fatalf("MaintenanceReason=%v; want preserved 'planned kernel upgrade'", mid.MaintenanceReason)
	}
	wantTightened := mid.UpdatedAt.Add(30 * time.Second)
	if mid.DrainDeadlineAt == nil || !mid.DrainDeadlineAt.Equal(wantTightened) {
		t.Fatalf("DrainDeadlineAt=%v; want %v", mid.DrainDeadlineAt, wantTightened)
	}
	if mid.DrainForce == nil || *mid.DrainForce {
		t.Fatalf("DrainForce=%v; want preserved false", mid.DrainForce)
	}

	// Escalate again to force=true without reason.
	forceTrue := true
	res3, err := h.svc.DrainSystem(ctx, MutateOptions{IdempotencyKey: "drain-esc-3"}, sys.ID, SystemActionOptions{
		Force: &forceTrue,
	})
	if err != nil || res3.State != string(domain.SystemDraining) {
		t.Fatalf("force DrainSystem=%+v err=%v", res3, err)
	}
	forced, _, err := h.svc.GetSystem(ctx, sys.ID)
	if err != nil {
		t.Fatalf("GetSystem after force: %v", err)
	}
	if forced.MaintenanceReason == nil || *forced.MaintenanceReason != "planned kernel upgrade" {
		t.Fatalf("MaintenanceReason=%v; want preserved 'planned kernel upgrade'", forced.MaintenanceReason)
	}
	if forced.DrainForce == nil || !*forced.DrainForce {
		t.Fatalf("DrainForce=%v; want true", forced.DrainForce)
	}
	if forced.DrainDeadlineAt == nil || !forced.DrainDeadlineAt.Equal(forced.UpdatedAt) {
		t.Fatalf("DrainDeadlineAt=%v; want immediate %v", forced.DrainDeadlineAt, forced.UpdatedAt)
	}

	events := h.store.outboxEvents("system.drain")
	if len(events) != 3 {
		t.Fatalf("system.drain audit events=%d; want 3", len(events))
	}
	if len(push.signals) != 3 {
		t.Fatalf("pushed drain frames=%d; want 3", len(push.signals))
	}
	if push.signals[2].DrainForce == nil || !*push.signals[2].DrainForce {
		t.Fatalf("last pushed DrainForce=%v; want true", push.signals[2].DrainForce)
	}
	if push.signals[2].Reason != "planned kernel upgrade" {
		t.Fatalf("last pushed Reason=%q; want 'planned kernel upgrade'", push.signals[2].Reason)
	}
}
