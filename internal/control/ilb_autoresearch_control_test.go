package control

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

func setupAutoresearchTriggerHarness(t *testing.T) (*testControlHarness, int) {
	t.Helper()
	payload, count := sampleAutoresearchReplayJSONL(t)
	exporter := ILBReplayExporterFunc(func(_ context.Context, w io.Writer, _ ILBReplayExportParams) (int, error) {
		if _, err := io.WriteString(w, payload); err != nil {
			return 0, err
		}
		return count, nil
	})
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	suboptimal := ilb.PolicyConfig{
		EWMADecay:               0.85,
		PeakDecay:               0.95,
		UCB1Mu:                  0.7,
		DiscountGamma:           0.97,
		Weights:                 ilb.Weights{Fit: 0.5, Load: 1, Pressure: 1.5, Latency: 2, Health: 1, Cost: 0.5},
		PSILimits:               ilb.PSILimits{CPUAvg10: 80_000_000, MemoryAvg10: 85_000_000, IOAvg10: 90_000_000},
		MaxErrorStreak:          3,
		ErrorStreakCooldownMs:   3_000,
		LatencySaturationMs:     500,
		CostSaturationUnits:     1000,
		FitSaturation:           2,
		TierHysteresis:          0.05,
		TopKPerBudget:           2,
		MaxBurstStartsPerMinute: 60,
		SourceClassCaps:         map[string]int64{"cron": 4},
		MinEstimatedUnits:       1,
	}
	suboptimalSched, err := ilb.NewScheduler(suboptimal)
	if err != nil {
		t.Fatalf("NewScheduler(suboptimal): %v", err)
	}
	h.svc.ilbState.Store(&ilbSchedulerState{
		policyRevision: 1,
		active:         suboptimalSched,
		activeRevision: 1,
		activeDigest:   ilbPolicyDigest(suboptimalSched.Policy()),
	})
	h.svc.deps.ILBPolicyOptimizer = newTestILBOptAdapter()
	h.svc.SetILBReplayExporter(exporter)
	h.svc.cfg.ILBAutoresearch = ILBAutoresearchConfig{
		Enabled:               true,
		ReplayWindow:          time.Hour,
		MaxReplayEvents:       500,
		MaxReplayBytes:        1 << 20,
		MaxIterations:         8,
		TimeBudget:            5 * time.Second,
		ReplayWeight:          0.5,
		MinObservations:       10,
		MinObservationWindowS: 60,
		Seed:                  42,
	}
	return h, count
}

func TestTriggerILBAutoresearchDryRunAndPreconditions(t *testing.T) {
	h, count := setupAutoresearchTriggerHarness(t)
	ctx := context.Background()
	_, revBefore, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatalf("GetILBPolicyStatus(before): %v", err)
	}

	// 1. Dry-run evaluates candidates without modifying Valkey shadow state or AutoresearchStatus.
	dryResp, dryRev, err := h.svc.TriggerILBAutoresearch(ctx, MutateOptions{DryRun: true}, RunILBAutoresearchRequest{})
	if err != nil {
		t.Fatalf("TriggerILBAutoresearch(dry_run): %v", err)
	}
	if !dryResp.DryRun || dryResp.Outcome != "dry_run" || dryResp.Staged || dryResp.ExportedRecords != count || dryRev != revBefore {
		t.Fatalf("unexpected dry-run response: %+v rev=%d", dryResp, dryRev)
	}
	afterDry, _, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatalf("GetILBPolicyStatus(afterDry): %v", err)
	}
	if afterDry.HasShadow || afterDry.AutoresearchStatus != nil {
		t.Fatalf("dry-run mutated durable state: has_shadow=%v status=%+v", afterDry.HasShadow, afterDry.AutoresearchStatus)
	}

	// 2. Non-dry-run requires strong If-Match (428 missing, 412 stale).
	if _, _, err := h.svc.TriggerILBAutoresearch(ctx, MutateOptions{}, RunILBAutoresearchRequest{}); err == nil {
		t.Fatal("expected 428 when If-Match is omitted on live trigger")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 428 {
		t.Fatalf("expected 428 ControlError, got %v", err)
	}
	staleETag := `"rev-999"`
	if _, _, err := h.svc.TriggerILBAutoresearch(ctx, MutateOptions{Precondition: Precondition{IfMatch: &staleETag}}, RunILBAutoresearchRequest{}); err == nil {
		t.Fatal("expected 412 for stale If-Match")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 412 {
		t.Fatalf("expected 412 ControlError, got %v", err)
	}
}

func TestTriggerILBAutoresearchLeaseConflictAndDurableReload(t *testing.T) {
	h, count := setupAutoresearchTriggerHarness(t)
	ctx := context.Background()
	before, revBefore, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatalf("GetILBPolicyStatus(before): %v", err)
	}
	validETag := `"rev-1"`
	if revBefore != 1 {
		t.Fatalf("unexpected initial revision %d", revBefore)
	}

	// 1. Lease conflict on KeyControlILBAutoresearch returns 409 Conflict.
	fence, err := h.store.AcquireNext(ctx, workerlease.KeyControlILBAutoresearch, "other-holder", h.svc.nowUTC().Add(time.Minute))
	if err != nil {
		t.Fatalf("AcquireNext: %v", err)
	}
	if _, _, err := h.svc.TriggerILBAutoresearch(ctx, MutateOptions{Precondition: Precondition{IfMatch: &validETag}}, RunILBAutoresearchRequest{}); err == nil {
		t.Fatal("expected 409 Conflict when autoresearch lease is held")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 {
		t.Fatalf("expected 409 ControlError, got %v", err)
	}
	if err := h.store.Release(ctx, workerlease.KeyControlILBAutoresearch, "other-holder", fence); err != nil {
		t.Fatalf("Release: %v", err)
	}

	// 2. Live trigger stages shadow policy (or skips cleanly) and persists AutoresearchStatus across reload.
	liveResp, _, err := h.svc.TriggerILBAutoresearch(ctx, MutateOptions{Precondition: Precondition{IfMatch: &validETag}}, RunILBAutoresearchRequest{})
	if err != nil {
		t.Fatalf("TriggerILBAutoresearch(live): %v", err)
	}
	if liveResp.DryRun || liveResp.TriggerSource != "manual" || liveResp.ExportedRecords != count {
		t.Fatalf("unexpected live response: %+v", liveResp)
	}
	afterLive, _, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatalf("GetILBPolicyStatus(afterLive): %v", err)
	}
	if afterLive.ActiveDigest != before.ActiveDigest {
		t.Fatalf("active policy changed unexpectedly: %q != %q", afterLive.ActiveDigest, before.ActiveDigest)
	}
	if afterLive.AutoresearchStatus == nil || afterLive.AutoresearchStatus.TriggerSource != "manual" || afterLive.AutoresearchStatus.LastRunAt == nil {
		t.Fatalf("expected durable AutoresearchStatus, got %+v", afterLive.AutoresearchStatus)
	}

	// Simulate replica restart by forcing re-hydration from Valkey store.
	h.svc.ilbState.Store(&ilbSchedulerState{active: h.svc.activeScheduler(), activeDigest: before.ActiveDigest})
	if err := h.svc.ReconcileILBPolicy(ctx); err != nil {
		t.Fatalf("ReconcileILBPolicy: %v", err)
	}
	reloaded, _, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatalf("GetILBPolicyStatus(reloaded): %v", err)
	}
	if reloaded.AutoresearchStatus == nil || reloaded.AutoresearchStatus.Outcome != liveResp.Outcome {
		t.Fatalf("AutoresearchStatus lost across reload: got %+v", reloaded.AutoresearchStatus)
	}
}

func TestTriggerILBAutoresearchRecordsSanitizedFailureAndPreservesPolicies(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	h.svc.deps.ILBPolicyOptimizer = ILBPolicyOptimizerFunc(func(context.Context, ILBOptimizeRequest) (ILBOptimizeResult, error) {
		return ILBOptimizeResult{}, nil
	})
	h.svc.SetILBReplayExporter(ILBReplayExporterFunc(func(context.Context, io.Writer, ILBReplayExportParams) (int, error) {
		return 0, errors.New("remote telemetry returned HTTP 503 with Authorization: Bearer secret-token-123")
	}))
	ctx := context.Background()
	before, revBefore, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatalf("GetILBPolicyStatus(before): %v", err)
	}
	etag := `"rev-1"`
	if revBefore != 1 {
		t.Fatalf("unexpected initial rev %d", revBefore)
	}
	// Stage a shadow policy first to confirm failures preserve both active and shadow policies.
	_, revStaged, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{Precondition: Precondition{IfMatch: &etag}}, StageShadowILBPolicyRequest{
		Policy: ilb.PolicyConfig{
			EWMADecay: 0.25, PeakDecay: 0.9, UCB1Mu: 0.2, DiscountGamma: 0.9,
			Weights:             ilb.Weights{Fit: 1, Load: 1, Pressure: 1, Latency: 1, Health: 1, Cost: 1},
			PSILimits:           ilb.PSILimits{CPUAvg10: 80_000_000, MemoryAvg10: 80_000_000, IOAvg10: 80_000_000, MaxAgeMs: 60_000},
			LatencySaturationMs: 1000, CostSaturationUnits: 1000, FitSaturation: 1, TopKPerBudget: 4, MinEstimatedUnits: 1,
		},
	})
	if err != nil {
		t.Fatalf("StageShadowILBPolicy: %v", err)
	}
	// Run a scheduled pass with a fresh service that has no shadow (or fail during export via dry-run=false after clearing shadow).
	etag2 := `"rev-2"`
	if revStaged != 2 {
		t.Fatalf("unexpected rev after stage %d", revStaged)
	}
	_, _, err = h.svc.RollbackILBPolicy(ctx, MutateOptions{Precondition: Precondition{IfMatch: &etag2}})
	if err != nil {
		t.Fatalf("RollbackILBPolicy: %v", err)
	}
	etag3 := `"rev-3"`
	resp, _, err := h.svc.TriggerILBAutoresearch(ctx, MutateOptions{Precondition: Precondition{IfMatch: &etag3}}, RunILBAutoresearchRequest{})
	if err != nil {
		t.Fatalf("TriggerILBAutoresearch(exporter error): %v", err)
	}
	if resp.Outcome != "failed" || strings.Contains(resp.Error, "secret-token-123") || !strings.Contains(resp.Error, "[REDACTED]") {
		t.Fatalf("expected sanitized failure response, got %+v", resp)
	}
	after, _, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatalf("GetILBPolicyStatus(after): %v", err)
	}
	if after.ActiveDigest != before.ActiveDigest || after.HasShadow {
		t.Fatalf("policies modified on failed pass: after=%+v", after)
	}
	if after.AutoresearchStatus == nil || after.AutoresearchStatus.Outcome != "failed" || strings.Contains(after.AutoresearchStatus.Error, "secret-token-123") {
		t.Fatalf("expected sanitized failure in AutoresearchStatus, got %+v", after.AutoresearchStatus)
	}
}
