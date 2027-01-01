package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control/ilbpolicy"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbopt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

func newTestILBOptAdapter() ILBPolicyOptimizer {
	return ILBPolicyOptimizerFunc(func(ctx context.Context, req ILBOptimizeRequest) (ILBOptimizeResult, error) {
		bundle, err := ilbopt.LoadReplayBundle(bytes.NewReader(req.ReplayJSONL))
		if err != nil {
			return ILBOptimizeResult{}, err
		}
		optCfg := ilbopt.DefaultConfig()
		optCfg.Iterations = req.MaxIterations
		optCfg.ReplayBundle = bundle
		optCfg.ReplayWeight = req.ReplayWeight
		optCfg.Seed = req.Seed
		optRes, err := ilbopt.OptimizeContext(ctx, req.BasePolicy, optCfg)
		out := ILBOptimizeResult{
			IterationsRun: max(len(optRes.History)-1, 0),
			KeptCount:     optRes.KeptCount,
			BaselineScore: optRes.Baseline.ObjectiveScore,
			BestScore:     optRes.Best.ObjectiveScore,
			BestPolicy:    optRes.Best.Policy,
		}
		if ilbopt.HasSafetyViolations(optRes.Best) {
			out.SafetyViolations = append([]string(nil), optRes.Best.Violations...)
			if len(out.SafetyViolations) == 0 {
				out.SafetyViolations = []string{"safety violation"}
			}
		}
		return out, err
	})
}

func sampleAutoresearchReplayJSONL(t *testing.T) (string, int) {
	t.Helper()
	records := []map[string]any{
		{
			"schema_version": "1.0",
			"kind":           "snapshot",
			"sequence":       1,
			"timestamp_ms":   1000,
			"snapshot": map[string]any{
				"pools": []map[string]any{
					{"id": "pool_alpha", "tiers": []map[string]any{{"tier": 1, "placement": "spread"}}},
				},
				"systems": []map[string]any{
					{
						"id": "sys_a", "pool_id": "pool_alpha", "tier": 1, "status": "online",
						"resources":           map[string]any{"cpu_millis": 8000, "memory_bytes": 16 << 30, "disk_bytes": 100 << 30},
						"max_concurrency":     4,
						"supported_isolation": []string{"container"},
						"handoff_modes":       []string{ilb.HandoffJITEphemeral},
						"psi":                 map[string]any{"cpu_avg10": 20_000_000, "memory_avg10": 25_000_000, "io_avg10": 10_000_000, "as_of_ms": 1000},
					},
					{
						"id": "sys_b", "pool_id": "pool_alpha", "tier": 1, "status": "online",
						"resources":           map[string]any{"cpu_millis": 8000, "memory_bytes": 16 << 30, "disk_bytes": 100 << 30},
						"max_concurrency":     4,
						"supported_isolation": []string{"container"},
						"handoff_modes":       []string{ilb.HandoffJITEphemeral},
						"psi":                 map[string]any{"cpu_avg10": 25_000_000, "memory_avg10": 30_000_000, "io_avg10": 10_000_000, "as_of_ms": 1000},
					},
				},
			},
		},
		{
			"schema_version": "1.0",
			"kind":           "job_arrival",
			"sequence":       2,
			"timestamp_ms":   1100,
			"job_arrival": map[string]any{
				"job": map[string]any{
					"id": "job_1", "pool_id": "pool_alpha", "source_class": "webhook",
					"handoff_mode": ilb.HandoffJITEphemeral, "required_isolation": "container",
					"resources": map[string]any{"cpu_millis": 1000, "memory_bytes": 1 << 30}, "estimated_units": 100,
				},
				"rule": map[string]any{"allowed_isolation": []string{"container"}},
			},
		},
		{
			"schema_version": "1.0",
			"kind":           "outcome",
			"sequence":       3,
			"timestamp_ms":   1200,
			"outcome": map[string]any{
				"job_id": "job_1", "system_id": "sys_a", "latency_ms": 65, "cost": 650_000, "failed": false,
			},
		},
		{
			"schema_version": "1.0",
			"kind":           "psi",
			"sequence":       4,
			"timestamp_ms":   1300,
			"psi": map[string]any{
				"system_id": "sys_a", "cpu_avg10": 95_000_000, "memory_avg10": 40_000_000, "io_avg10": 10_000_000, "as_of_ms": 1300,
			},
		},
	}
	var b strings.Builder
	for _, rec := range records {
		raw, err := json.Marshal(rec)
		if err != nil {
			t.Fatal(err)
		}
		b.Write(raw)
		b.WriteByte('\n')
	}
	return b.String(), len(records)
}

func TestILBAutoresearchPassStagesShadowViaCASAndNeverAutoPromotes(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	// Start from a valid in-bounds policy so bounded in-process optimization runs end-to-end.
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
	suboptimalDigest := ilbPolicyDigest(suboptimalSched.Policy())
	h.svc.ilbState.Store(&ilbSchedulerState{
		policyRevision: 1,
		active:         suboptimalSched,
		activeRevision: 1,
		activeDigest:   suboptimalDigest,
	})

	h.svc.deps.ILBPolicyOptimizer = newTestILBOptAdapter()
	h.svc.cfg.ILBAutoresearch = ILBAutoresearchConfig{
		Enabled:               true,
		Interval:              time.Minute,
		ReplayWindow:          time.Hour,
		MaxReplayEvents:       500,
		MaxReplayBytes:        1 << 20,
		MaxIterations:         8,
		TimeBudget:            10 * time.Second,
		ReplayWeight:          0.5,
		MinObservations:       50,
		MinObservationWindowS: 120,
		Seed:                  42,
	}

	payload, count := sampleAutoresearchReplayJSONL(t)
	exporter := ILBReplayExporterFunc(func(_ context.Context, w io.Writer, params ILBReplayExportParams) (int, error) {
		if params.MaxEvents != 500 || params.UntilMs <= params.SinceMs {
			t.Fatalf("unexpected export params: %+v", params)
		}
		if _, err := io.WriteString(w, payload); err != nil {
			return 0, err
		}
		return count, nil
	})

	res, err := h.svc.RunILBAutoresearchPass(ctx, exporter)
	if err != nil {
		t.Fatalf("RunILBAutoresearchPass: %v", err)
	}
	if res.ExportedRecords != count || res.IterationsRun == 0 {
		t.Fatalf("unexpected pass result: %+v", res)
	}

	status, _, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatalf("GetILBPolicyStatus: %v", err)
	}
	// Active policy must NEVER be auto-promoted by autoresearch.
	if status.ActiveDigest != suboptimalDigest {
		t.Fatalf("autoresearch mutated active policy: got %q, want %q", status.ActiveDigest, suboptimalDigest)
	}
	if res.Staged {
		if !status.HasShadow || status.ShadowDigest != res.ShadowDigest {
			t.Fatalf("expected staged shadow %q, got status=%+v", res.ShadowDigest, status)
		}
		if status.ShadowStats == nil || status.ShadowStats.MinObservations != 50 || status.ShadowStats.MinObservationWindowS != 120 {
			t.Fatalf("shadow promotion gates mismatch: stats=%+v", status.ShadowStats)
		}
		// Running a second pass while shadow is staged must skip cleanly.
		res2, err := h.svc.RunILBAutoresearchPass(ctx, exporter)
		if err != nil {
			t.Fatalf("second RunILBAutoresearchPass: %v", err)
		}
		if res2.Staged || res2.SkippedReason != "shadow policy already staged" {
			t.Fatalf("expected skip when shadow already staged, got %+v", res2)
		}
	}
}

func TestILBAutoresearchEnforcesMemoryCapAndSafetyViolations(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	// Missing optimizer fails visibly before exporting telemetry.
	if res, err := h.svc.RunILBAutoresearchPass(ctx, ILBReplayExporterFunc(func(_ context.Context, _ io.Writer, _ ILBReplayExportParams) (int, error) {
		t.Fatal("exporter should not be called when optimizer is unconfigured")
		return 0, nil
	})); !errors.Is(err, ErrILBPolicyOptimizerNotConfigured) || res.Staged || res.SkippedReason != "policy optimizer not configured" {
		t.Fatalf("expected ErrILBPolicyOptimizerNotConfigured when optimizer unconfigured, got res=%+v err=%v", res, err)
	}

	// Enabled service without an optimizer fails visibly at construction time.
	enabledCfg := h.svc.cfg
	enabledCfg.ILBAutoresearch.Enabled = true
	unwiredDeps := h.svc.deps
	unwiredDeps.ILBPolicyOptimizer = nil
	if _, err := NewService(enabledCfg, unwiredDeps); !errors.Is(err, ErrILBPolicyOptimizerNotConfigured) {
		t.Fatalf("NewService(enabled without optimizer) err = %v; want ErrILBPolicyOptimizerNotConfigured", err)
	}

	// Enabled service without a replay exporter fails visibly on pass execution.
	h.svc.deps.ILBPolicyOptimizer = newTestILBOptAdapter()
	h.svc.cfg.ILBAutoresearch.Enabled = true
	if res, err := h.svc.RunILBAutoresearchPass(ctx, nil); !errors.Is(err, ErrILBReplayExporterNotConfigured) || res.Staged {
		t.Fatalf("expected ErrILBReplayExporterNotConfigured when enabled without exporter, got res=%+v err=%v", res, err)
	}

	h.svc.cfg.ILBAutoresearch = ILBAutoresearchConfig{
		Enabled:        true,
		MaxReplayBytes: 64,
		MaxIterations:  2,
		TimeBudget:     2 * time.Second,
	}

	oversized := ILBReplayExporterFunc(func(_ context.Context, w io.Writer, _ ILBReplayExportParams) (int, error) {
		_, err := io.WriteString(w, strings.Repeat("x", 128))
		return 1, err
	})
	if _, err := h.svc.RunILBAutoresearchPass(ctx, oversized); !errors.Is(err, errReplayBundleTooLarge) {
		t.Fatalf("expected errReplayBundleTooLarge, got %v", err)
	}

	// Empty replay window skips cleanly.
	empty := ILBReplayExporterFunc(func(_ context.Context, _ io.Writer, _ ILBReplayExportParams) (int, error) {
		return 0, nil
	})
	if res, err := h.svc.RunILBAutoresearchPass(ctx, empty); err != nil || res.Staged || res.SkippedReason == "" {
		t.Fatalf("expected clean skip on empty replay window, got res=%+v err=%v", res, err)
	}

	// Candidate with safety violations must be rejected and never staged.
	st := h.svc.ilbState.Load()
	unsafeCand := candidateILBPolicy(st.active.Policy())
	unsafeResult := ILBOptimizeResult{
		KeptCount:        1,
		BestPolicy:       unsafeCand,
		SafetyViolations: []string{"safety: offline_assigns > 0"},
	}
	res, err := ilbpolicy.StageCandidate(ctx, ilbpolicy.AutoresearchPassInput{
		ActiveDigest: st.activeDigest,
		BaseRev:      1,
	}, h.svc.cfg.ILBAutoresearch.Effective(), unsafeResult, ILBAutoresearchPassResult{})
	if err != nil {
		t.Fatalf("stageAutoresearchCandidate(unsafe): %v", err)
	}
	if res.Staged || !strings.Contains(res.SkippedReason, "safety") {
		t.Fatalf("expected safety rejection, got %+v", res)
	}
	if after, _, _ := h.svc.GetILBPolicyStatus(ctx); after.HasShadow {
		t.Fatalf("unsafe candidate was staged: %+v", after)
	}
}

func TestILBAutoresearchWorkerLeaseContention(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()

	coordA, err := workerlease.New(h.store, workerlease.Config{
		Key:         workerlease.KeyControlILBAutoresearch,
		HolderID:    "replica-a",
		LeaseWindow: 30 * time.Second,
		Clock:       h.clock,
	})
	if err != nil {
		t.Fatalf("workerlease.New(A): %v", err)
	}
	coordB, err := workerlease.New(h.store, workerlease.Config{
		Key:         workerlease.KeyControlILBAutoresearch,
		HolderID:    "replica-b",
		LeaseWindow: 30 * time.Second,
		Clock:       h.clock,
	})
	if err != nil {
		t.Fatalf("workerlease.New(B): %v", err)
	}

	if !coordA.EnsureLeadership(ctx) {
		t.Fatal("expected coordA to acquire KeyControlILBAutoresearch lease")
	}
	if coordB.EnsureLeadership(ctx) {
		t.Fatal("expected coordB to fail acquiring held KeyControlILBAutoresearch lease")
	}
	if coordA.FenceToken() < 1 || coordB.FenceToken() != 0 {
		t.Fatalf("unexpected fence tokens: A=%d B=%d", coordA.FenceToken(), coordB.FenceToken())
	}
}

func TestILBAutoresearchCASRejectsConcurrentPolicyChangeDuringPass(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	st0, baseRev, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatalf("GetILBPolicyStatus: %v", err)
	}
	// Simulate an operator staging another shadow policy while autoresearch is running.
	concurrentCand := candidateILBPolicy(st0.ActivePolicy)
	etag := `"rev-1"`
	stagedConcurrent, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: &etag},
	}, StageShadowILBPolicyRequest{Policy: concurrentCand})
	if err != nil {
		t.Fatalf("concurrent StageShadowILBPolicy: %v", err)
	}

	// Autoresearch attempting to stage against the pre-optimization baseRev must fail with precondition mismatch.
	autoresearchCand := candidateILBPolicy(concurrentCand)
	staleETag := fmt.Sprintf(`"rev-%d"`, baseRev)
	cfg := h.svc.cfg.ILBAutoresearch.Effective()
	_, _, err = h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: &staleETag},
	}, StageShadowILBPolicyRequest{
		Policy:                autoresearchCand,
		MinObservations:       cfg.MinObservations,
		MinObservationWindowS: cfg.MinObservationWindowS,
	})
	if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodePreconditionFailed {
		t.Fatalf("expected ErrCodePreconditionFailed on stale baseRev, got %v", err)
	}
	after, _, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatalf("GetILBPolicyStatus(after): %v", err)
	}
	if after.ShadowDigest != stagedConcurrent.ShadowDigest {
		t.Fatalf("concurrent shadow was overwritten: got %q, want %q", after.ShadowDigest, stagedConcurrent.ShadowDigest)
	}
}
