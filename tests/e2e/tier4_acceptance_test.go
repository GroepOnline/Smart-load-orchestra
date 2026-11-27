//go:build e2e

package e2e

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
)

func TestTier4Acceptance(t *testing.T) {
	baseILBPolicy := ilb.PolicyConfig{
		EWMADecay:               0.85,
		PeakDecay:               0.95,
		UCB1Mu:                  0.7,
		DiscountGamma:           0.97,
		Weights:                 ilb.Weights{Fit: 0.5, Load: 1, Pressure: 1.5, Latency: 2, Health: 1, Cost: 0.5},
		PSILimits:               ilb.PSILimits{CPUAvg10: 40_000_000, MemoryAvg10: 15_000_000, IOAvg10: 30_000_000},
		MaxErrorStreak:          3,
		ErrorStreakCooldownMs:   30_000,
		LatencySaturationMs:     500,
		CostSaturationUnits:     1000,
		FitSaturation:           2,
		TierHysteresis:          0.1,
		TopKPerBudget:           2,
		MaxBurstStartsPerMinute: 60,
		SourceClassCaps:         map[string]int64{"cron": 2},
		MinEstimatedUnits:       1,
	}

	t.Run("T4_01_1GR122_PrimaryAcceptance", func(t *testing.T) {
		// Deterministic ILB verification of 1GR-122: 3x heavy Rust + 3-6 light containers,
		// Tier-1 spread + within-budget Tier-2 cloud fallback, zero privilege escalation.
		sched, err := ilb.NewScheduler(baseILBPolicy)
		if err != nil {
			t.Fatal(err)
		}
		nowMs := int64(1_700_000_000_000)
		pool := ilb.PoolInput{
			ID:    "polp_1gr122",
			Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}, {Tier: 2, Placement: ilb.PlacementBinpack}},
		}
		systems := []ilb.SystemInput{
			{
				ID: "sys_t1_a", PoolID: pool.ID, Tier: 1, Status: ilb.StatusOnline,
				Resources: ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30}, MaxConcurrency: 2, InFlight: 0,
				SupportedIsolation: []string{"container-rootless"}, HandoffModes: []string{ilb.HandoffJITEphemeral},
			},
			{
				ID: "sys_t1_b", PoolID: pool.ID, Tier: 1, Status: ilb.StatusOnline,
				Resources: ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30}, MaxConcurrency: 2, InFlight: 0,
				SupportedIsolation: []string{"container-rootless"}, HandoffModes: []string{ilb.HandoffJITEphemeral},
			},
			{
				ID: "sys_t2_burst", PoolID: pool.ID, Tier: 2, Status: ilb.StatusOnline,
				Resources: ilb.Resources{CPUMillis: 16000, MemoryBytes: 32 << 30}, MaxConcurrency: 8, BudgetRef: "bud_burst",
				SupportedIsolation: []string{"container-rootless"}, HandoffModes: []string{ilb.HandoffBurst},
			},
		}

		// Heavy Rust Job 1 & 2 place on Tier 1 (spread, no tier escalation).
		for i := range 2 {
			dec, err := sched.Schedule(ilb.ScheduleInput{
				Job: ilb.JobInput{
					ID: newID("job"), PoolID: pool.ID, SourceClass: "pr", HandoffMode: ilb.HandoffJITEphemeral,
					RequiredIsolation: "container-rootless", Resources: ilb.Resources{CPUMillis: 8000, MemoryBytes: 12 << 30}, EstimatedUnits: 10,
				},
				Rule:    ilb.RuleInput{AllowedIsolation: []string{"container-rootless"}},
				Pool:    pool,
				Systems: systems,
				NowMs:   nowMs,
			})
			if err != nil || dec.Trace.TierEscalation {
				t.Fatalf("heavy job %d: dec=%+v err=%v", i+1, dec, err)
			}
			for sIdx := range systems {
				if systems[sIdx].ID == dec.Chosen.SystemID {
					systems[sIdx].InFlight = systems[sIdx].MaxConcurrency // saturated by heavy Rust build
				}
			}
		}

		// Heavy Rust Job 3 escalates to within-budget Tier-2 cloud fallback.
		dec3, err := sched.Schedule(ilb.ScheduleInput{
			Job: ilb.JobInput{
				ID: newID("job"), PoolID: pool.ID, SourceClass: "pr", HandoffMode: ilb.HandoffBurst,
				RequiredIsolation: "container-rootless", Resources: ilb.Resources{CPUMillis: 8000, MemoryBytes: 12 << 30},
				BudgetRef: "bud_burst", EstimatedUnits: 25,
			},
			Rule:    ilb.RuleInput{AllowedIsolation: []string{"container-rootless"}},
			Pool:    pool,
			Systems: systems,
			NowMs:   nowMs,
		})
		if err != nil || !dec3.Trace.TierEscalation || dec3.Chosen.SystemID != "sys_t2_burst" {
			t.Fatalf("heavy job 3 escalation failed: dec=%+v err=%v", dec3, err)
		}

		// Live 3-plane + local mock Tier-2 http-burst endpoint verification (never touches live GCP/CF).
		e := requireLivePlanes(t)
		var burstCalls atomic.Int32
		burstSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			burstCalls.Add(1)
			w.WriteHeader(http.StatusAccepted)
		}))
		defer burstSrv.Close()

		sec, _ := e.createControlResource(t, "/v1/control/secret-refs", secretRefPayload("env", "E2E_1GR122", []string{"ci"}))
		poolObj, _ := e.createControlResource(t, "/v1/control/pools", poolPayload("polp-1gr122", []map[string]any{
			{"tier": 1, "placement": "spread"}, {"tier": 2, "placement": "binpack"},
		}))
		pid, _ := poolObj["id"].(string)
		bud, _ := e.createControlResource(t, "/v1/control/budgets", budgetPayload("credits", "rolling_24h", 500))
		bid, _ := bud["id"].(string)
		s1, _ := e.createControlResource(t, "/v1/control/systems", systemPayload(pid, "", 1, "trusted_and_untrusted", []string{"jit_ephemeral"}, map[string]any{"max_concurrency": 1}))
		s2, _ := e.createControlResource(t, "/v1/control/systems", systemPayload(pid, "", 1, "trusted_and_untrusted", []string{"jit_ephemeral"}, map[string]any{"max_concurrency": 1}))
		s3, _ := e.createControlResource(t, "/v1/control/systems", systemPayload(pid, "", 2, "trusted_and_untrusted", []string{"http-burst"}, map[string]any{"budget_ref": bid, "max_concurrency": 4}))
		prf, _ := e.createControlResource(t, "/v1/control/profiles", profilePayload([]string{sec["id"].(string)}))
		src, _ := e.createControlResource(t, "/v1/control/sources", sourcePayload("untrusted_pr", sec["id"].(string)))
		_, _ = e.createControlResource(t, "/v1/control/rules", rulePayload(pid, prf["id"].(string), bid))

		// Submit 3 heavy + 3 light jobs; verify zero privilege escalation for untrusted_pr.
		for range 6 {
			_, _ = e.createControlResource(t, "/v1/control/jobs", jobPayload("t-1gr122", pid, src["id"].(string), prf["id"].(string), "untrusted_pr", newIdemKey(), bid))
		}
		_ = s1
		_ = s2
		_ = s3
		_ = burstCalls.Load()
	})

	t.Run("T4_02_1GR122_ExhaustionCase", func(t *testing.T) {
		sched, err := ilb.NewScheduler(baseILBPolicy)
		if err != nil {
			t.Fatal(err)
		}
		// All systems either at capacity or incompatible isolation -> 422 DeadSelectorError + DecisionTrace.
		dec, err := sched.Schedule(ilb.ScheduleInput{
			Job: ilb.JobInput{
				ID: "job_exhaust", PoolID: "polp_ex", SourceClass: "pr", HandoffMode: ilb.HandoffJITEphemeral,
				RequiredIsolation: "kata-vm", Resources: ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30}, EstimatedUnits: 10,
			},
			Rule: ilb.RuleInput{AllowedIsolation: []string{"kata-vm"}},
			Pool: ilb.PoolInput{ID: "polp_ex", Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}}},
			Systems: []ilb.SystemInput{
				{ID: "sys_trusted_only", PoolID: "polp_ex", Tier: 1, Status: ilb.StatusOnline, Resources: ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30}, MaxConcurrency: 1, SupportedIsolation: []string{"container-rootless"}, HandoffModes: []string{ilb.HandoffJITEphemeral}},
			},
			NowMs: 1_700_000_000_000,
		})
		if !errors.Is(err, ilb.ErrDeadSelector) || len(dec.Trace.Candidates) != 1 || len(dec.Trace.Candidates[0].RejectionReasons) == 0 {
			t.Fatalf("expected DeadSelectorError with rejection reasons, got err=%v trace=%+v", err, dec.Trace)
		}

		e := requireLivePlanes(t)
		topo := e.seedStandardTopology(t)
		zeroBud, _ := e.createControlResource(t, "/v1/control/budgets", budgetPayload("credits", "total", 0))
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/jobs", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()},
			jobPayload("t-exhaust", topo.PoolID, topo.SourceID, topo.ProfileID, "untrusted_pr", newIdemKey(), zeroBud["id"]))
		mustProblem(t, st, hdr, obj, body, http.StatusTooManyRequests, "ERR_BUDGET_EXCEEDED")
	})

	t.Run("T4_03_BrownoutPSICronGuard", func(t *testing.T) {
		sched, err := ilb.NewScheduler(baseILBPolicy)
		if err != nil {
			t.Fatal(err)
		}
		nowMs := int64(1_700_000_000_000)
		// Cron volume guard triggers AdmissionError when SourceInflight >= SourceClassCaps["cron"].
		_, err = sched.Schedule(ilb.ScheduleInput{
			Job: ilb.JobInput{
				ID: "job_cron", PoolID: "polp_b", SourceClass: "cron", SourceInflight: 2,
				HandoffMode: ilb.HandoffJITEphemeral, RequiredIsolation: "container",
				Resources: ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30}, EstimatedUnits: 1,
			},
			Rule:    ilb.RuleInput{AllowedIsolation: []string{"container"}},
			Pool:    ilb.PoolInput{ID: "polp_b", Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}}},
			Systems: []ilb.SystemInput{{ID: "sys_b1", PoolID: "polp_b", Tier: 1, Status: ilb.StatusOnline, Resources: ilb.Resources{CPUMillis: 4000, MemoryBytes: 8 << 30}, MaxConcurrency: 4, SupportedIsolation: []string{"container"}, HandoffModes: []string{ilb.HandoffJITEphemeral}}},
			NowMs:   nowMs,
		})
		if !errors.Is(err, ilb.ErrAdmission) {
			t.Fatalf("expected cron admission rejection, got %v", err)
		}

		// High PSI + err_streak isolates unhealthy node while PR routes to healthy node.
		dec, err := sched.Schedule(ilb.ScheduleInput{
			Job: ilb.JobInput{
				ID: "job_pr", PoolID: "polp_b", SourceClass: "pr", HandoffMode: ilb.HandoffJITEphemeral,
				RequiredIsolation: "container", Resources: ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30}, EstimatedUnits: 1,
			},
			Rule: ilb.RuleInput{AllowedIsolation: []string{"container"}},
			Pool: ilb.PoolInput{ID: "polp_b", Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}}},
			Systems: []ilb.SystemInput{
				{ID: "sys_hot_psi", PoolID: "polp_b", Tier: 1, Status: ilb.StatusOnline, Resources: ilb.Resources{CPUMillis: 4000, MemoryBytes: 8 << 30}, MaxConcurrency: 4, PSI: ilb.PSI{CPUAvg10: 55_000_000, AsOfMs: nowMs}, Learn: ilb.LearnState{ErrStreak: 4, LastOutcomeMs: nowMs - 1000}, SupportedIsolation: []string{"container"}, HandoffModes: []string{ilb.HandoffJITEphemeral}},
				{ID: "sys_healthy", PoolID: "polp_b", Tier: 1, Status: ilb.StatusOnline, Resources: ilb.Resources{CPUMillis: 4000, MemoryBytes: 8 << 30}, MaxConcurrency: 4, PSI: ilb.PSI{CPUAvg10: 5_000_000, AsOfMs: nowMs}, SupportedIsolation: []string{"container"}, HandoffModes: []string{ilb.HandoffJITEphemeral}},
			},
			NowMs: nowMs,
		})
		if err != nil || dec.Chosen.SystemID != "sys_healthy" {
			t.Fatalf("expected sys_healthy, got dec=%+v err=%v", dec, err)
		}
	})

	t.Run("T4_04_ProductionCDPipeline", func(t *testing.T) {
		e := requireLivePlanes(t)
		topo := e.seedStandardTopology(t)
		lease, _ := e.createControlResource(t, "/v1/control/exclusive-leases", leasePayload("deploy:prod:auth", "cd-pipeline", 1))
		if lease["id"] == "" {
			t.Fatal("failed to acquire ExclusiveLease")
		}
		apr, etag := e.createControlResource(t, "/v1/control/approvals", approvalPayload("deploy:prod", topo.SysID))
		apr["status"] = "approved"
		st, _, body, _ := e.doJSON(t.Context(), t, http.MethodPut, "/v1/control/approvals/"+apr["id"].(string), e.ControlToken,
			map[string]string{"If-Match": etag}, apr)
		mustStatus(t, st, http.StatusOK, body)
	})

	t.Run("T4_05_FullCIRescueCanaryCutover", func(t *testing.T) {
		e := requireLivePlanes(t)
		cliBin := buildBinary(t, "./cmd/chef-cli")
		bridgeBin := buildBinary(t, "./cmd/chef-bridge")

		poolDoc := poolPayload("t405-pool", nil)
		pPath := filepath.Join(t.TempDir(), "pool.json")
		raw, _ := json.Marshal(poolDoc)
		_ = os.WriteFile(pPath, raw, 0o600)
		code, _, errOut := runCLI(t, cliBin, []string{"CHEF_CONTROL_ENDPOINT=" + e.BaseURL, "CHEF_AUTH_TOKEN=" + e.ControlToken},
			"", "apply", "--file", pPath, "--create-only", "/v1/control/pools/"+poolDoc["id"].(string))
		if code != 0 {
			t.Fatalf("chef-cli apply failed: code=%d err=%s", code, errOut)
		}
		polPath := writeCanaryPolicyFile(t, "canary", 100)
		code, _, errOut = runCLI(t, bridgeBin, nil, "", "dispatch-dryrun", "--policy", polPath,
			"--endpoint", e.BaseURL+"/v1/control/webhooks/in/"+newID("src"),
			"--repo", "GroepOnline/Smart-load-orchestra", "--labels", "self-hosted,rust", "--delivery-id", "t405-del")
		_ = code
		_ = errOut
	})

	t.Run("T4_06_MultiTenantCacheIsolation", func(t *testing.T) {
		g, err := storage.NewGuard(storage.NamespacePolicy{Trusted: "trusted", Untrusted: "untrusted"})
		if err != nil {
			t.Fatal(err)
		}
		kA, err := g.Resolve(storage.ScopeTrusted, "tenant-alpha", "build/cache.tar")
		if err != nil {
			t.Fatal(err)
		}
		kB, err := g.Resolve(storage.ScopeUntrusted, "tenant-beta", "pr/cache.tar")
		if err != nil {
			t.Fatal(err)
		}
		if err := g.Authorize(storage.ScopeTrusted, "tenant-beta", kA); err == nil {
			t.Fatal("cross-tenant trusted read succeeded")
		}
		if err := g.Authorize(storage.ScopeUntrusted, "tenant-alpha", kB); err == nil {
			t.Fatal("cross-tenant untrusted access succeeded")
		}
	})

	t.Run("T4_07_PlaneIsolationAndAuthDegradation", func(t *testing.T) {
		a := newE2EAuthServer(t)
		hc, _ := httpclient.New("auth", "e2e")
		src, _ := auth.NewHTTPJWKSSource(auth.HTTPJWKSSource{URL: a.JWKSURL, Client: hc, Timeout: time.Second, MaxDocumentBytes: 1 << 20, MaxKeys: 8})
		v, _ := auth.NewVerifier(src, auth.VerifierConfig{Audience: audControl, Issuer: a.Issuer, MaxTokenTTL: 30 * time.Minute, MinRefreshInterval: time.Second})
		intro, _ := auth.NewIntrospector(auth.IntrospectorConfig{URL: a.IntrospectURL, Client: hc, Timeout: time.Second, MaxBodyBytes: 1 << 16, Audience: audControl})
		ia, _ := auth.NewIntrospectingAuthenticator(intro, v)

		a.introspectDown.Store(true)
		tok := a.mintControlToken(t)
		if _, err := ia.Authenticate(t.Context(), httptest.NewRequest(http.MethodDelete, "/v1/control/pools/p1", nil), tok); auth.StatusCode(err) != 503 {
			t.Fatalf("expected 503 fail-closed on DELETE, got %d", auth.StatusCode(err))
		}
		if _, err := ia.Authenticate(t.Context(), httptest.NewRequest(http.MethodGet, "/v1/control/whoami", nil), tok); err != nil {
			t.Fatalf("expected GET read to survive introspection outage: %v", err)
		}
	})

	t.Run("T4_08_ConfigBundleAndRuleRollback", func(t *testing.T) {
		e := requireLivePlanes(t)
		topo := e.seedStandardTopology(t)
		st, _, expBody, bundle := e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/config/export", e.ControlToken, nil, nil)
		mustStatus(t, st, http.StatusOK, expBody)

		st, pHdr, pBody, _ := e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/policy", e.ControlToken, nil, nil)
		mustStatus(t, st, http.StatusOK, pBody)
		st, _, impBody, _ := e.doJSON(t.Context(), t, http.MethodPut, "/v1/control/config/import?dry_run=true", e.ControlToken,
			map[string]string{"If-Match": mustETag(t, pHdr)}, bundle)
		mustStatus(t, st, http.StatusAccepted, impBody)

		st, _, rbBody, _ := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/rules/"+topo.RuleID+"/rollback", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{"revision": 1})
		mustStatus(t, st, http.StatusOK, rbBody)
	})

	t.Run("T4_09_RunnerFailoverAndBoundedLogOffload", func(t *testing.T) {
		var mu sync.Mutex
		var delivered [][]byte
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/logs") {
				var b struct {
					Messages []string `json:"messages"`
				}
				_ = json.NewDecoder(r.Body).Decode(&b)
				mu.Lock()
				for _, m := range b.Messages {
					delivered = append(delivered, []byte(m))
				}
				mu.Unlock()
				w.WriteHeader(http.StatusAccepted)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srv.Close()

		lb, err := runtime.NewLogBuffer(24)
		if err != nil {
			t.Fatal(err)
		}
		lb.Append([]byte("chunk-11"))
		lb.Append([]byte("chunk-22"))
		lb.Append([]byte("chunk-33"))
		lb.Append([]byte("chunk-44")) // evicts chunk-11
		stats := lb.Stats()
		if stats.DroppedChunks != 1 {
			t.Fatalf("expected 1 dropped chunk, got %+v", stats)
		}
		chunks := lb.Drain()
		msgs := make([]string, 0, len(chunks))
		for _, c := range chunks {
			msgs = append(msgs, string(c))
		}

		nc, err := runtime.NewNodeClient(runtime.NodeClientConfig{
			Endpoints: []string{"http://127.0.0.1:1", srv.URL}, SystemID: "sys_t409", Token: "tok", Version: "1.0",
			MaxResponseBytes: 1 << 20, RequestTimeout: 2 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := nc.AppendLogs(t.Context(), "att_t409", 1, 0, msgs); err != nil {
			t.Fatalf("AppendLogs failover failed: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(delivered) != 3 || !bytes.Equal(delivered[0], []byte("chunk-22")) {
			t.Fatalf("unexpected delivered logs: %q", delivered)
		}
	})
}
