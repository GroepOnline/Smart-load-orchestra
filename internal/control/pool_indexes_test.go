package control

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type poolIndexSpyStore struct {
	*memStore
	spyMu        sync.Mutex
	scanCounts   map[domain.EntityKind]int
	loadCounts   map[domain.EntityKind]int
	batchSysIDs  []string
	batchRuleIDs []string
}

func newPoolIndexSpyStore(base *memStore) *poolIndexSpyStore {
	return &poolIndexSpyStore{
		memStore:   base,
		scanCounts: make(map[domain.EntityKind]int),
		loadCounts: make(map[domain.EntityKind]int),
	}
}

func (s *poolIndexSpyStore) resetCounts() {
	s.spyMu.Lock()
	defer s.spyMu.Unlock()
	s.scanCounts = make(map[domain.EntityKind]int)
	s.loadCounts = make(map[domain.EntityKind]int)
	s.batchSysIDs = nil
	s.batchRuleIDs = nil
}

func (s *poolIndexSpyStore) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	s.spyMu.Lock()
	s.scanCounts[kind]++
	s.spyMu.Unlock()
	return s.memStore.Scan(ctx, kind, cursor, limit)
}

func (s *poolIndexSpyStore) Load(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	s.spyMu.Lock()
	s.loadCounts[kind]++
	s.spyMu.Unlock()
	return s.memStore.Load(ctx, kind, id)
}

func (s *poolIndexSpyStore) LoadSystemsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	s.spyMu.Lock()
	s.batchSysIDs = append(s.batchSysIDs, ids...)
	s.spyMu.Unlock()
	return s.memStore.LoadSystemsBatch(ctx, ids)
}

func (s *poolIndexSpyStore) LoadRulesBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	s.spyMu.Lock()
	s.batchRuleIDs = append(s.batchRuleIDs, ids...)
	s.spyMu.Unlock()
	return s.memStore.LoadRulesBatch(ctx, ids)
}

func TestBuildScheduleInputUsesPoolIndexesWithoutFullScanOrSerialRuleProbes(t *testing.T) {
	var spy *poolIndexSpyStore
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		spy = newPoolIndexSpyStore(d.Entities.(*memStore))
		d.Entities = spy
		d.Aux = spy
	})
	ctx := context.Background()

	seedPolicy(t, h, domain.DispatchLive, domain.DedupeDropIfQueued)
	poolA, sysA, prf, src, _ := seedBasicInfra(t, h)
	poolB, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "pool-b"}, domain.Pool{
		Name:  "pool-b",
		Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatal(err)
	}
	sysBCandidate := sysA
	sysBCandidate.Envelope = domain.Envelope{}
	sysBCandidate.PoolID = poolB.ID
	sysB, _, err := h.svc.CreateSystem(ctx, MutateOptions{IdempotencyKey: "sys-b"}, sysBCandidate)
	if err != nil {
		t.Fatal(err)
	}

	// Create rules in poolB and poolA, then put poolB's rule FIRST in RuleOrder.
	ruleB, _, err := h.svc.CreateRule(ctx, MutateOptions{IdempotencyKey: "rule-b"}, domain.Rule{
		When: map[string]any{}, Then: map[string]any{}, PoolID: poolB.ID, ApplyProfile: prf.ID,
		AllowedIsolation: []string{"moby-rootless"}, Weights: map[string]float64{"fit": 1}, PsiThresholds: map[string]float64{},
	})
	if err != nil {
		t.Fatal(err)
	}
	ruleA1, _, err := h.svc.CreateRule(ctx, MutateOptions{IdempotencyKey: "rule-a1"}, domain.Rule{
		When: map[string]any{}, Then: map[string]any{}, PoolID: poolA.ID, ApplyProfile: prf.ID,
		AllowedIsolation: []string{"moby-rootless"}, Weights: map[string]float64{"fit": 1}, PsiThresholds: map[string]float64{},
	})
	if err != nil {
		t.Fatal(err)
	}
	ruleA2, _, err := h.svc.CreateRule(ctx, MutateOptions{IdempotencyKey: "rule-a2"}, domain.Rule{
		When: map[string]any{}, Then: map[string]any{}, PoolID: poolA.ID, ApplyProfile: prf.ID,
		AllowedIsolation: []string{"moby-rootless"}, Weights: map[string]float64{"fit": 2}, PsiThresholds: map[string]float64{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.store.CreateRuleOrder(ctx, json.RawMessage(`{"rule_ids":[]}`)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.PutRuleOrder(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, RuleOrder{
		RuleIDs: []string{ruleB.ID, ruleA2.ID, ruleA1.ID},
	}); err != nil {
		t.Fatal(err)
	}

	// Regression check on EvaluateRule: zero full-fleet Scan(KindSystem/KindRule),
	// zero serial Load(KindRule), and zero reads of poolB's system or rule.
	spy.resetCounts()
	evalJob := domain.Job{
		TenantID: "t1", PoolID: poolA.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "eval-pool-a",
	}
	trace, err := h.svc.EvaluateRule(ctx, MutateOptions{IdempotencyKey: "ev-pool-a", DryRun: true}, evalJob)
	if err != nil || trace.ToSystemID == nil || *trace.ToSystemID != sysA.ID {
		t.Fatalf("EvaluateRule=(%+v, %v), want winner %s", trace, err, sysA.ID)
	}
	if spy.scanCounts[domain.KindSystem] != 0 || spy.scanCounts[domain.KindRule] != 0 {
		t.Fatalf("unexpected full-fleet scans: systems=%d rules=%d", spy.scanCounts[domain.KindSystem], spy.scanCounts[domain.KindRule])
	}
	if spy.loadCounts[domain.KindRule] != 0 {
		t.Fatalf("unexpected serial Load(KindRule) count=%d, want 0", spy.loadCounts[domain.KindRule])
	}
	if !slices.Equal(spy.batchSysIDs, []string{sysA.ID}) {
		t.Fatalf("batchSysIDs=%v, want [%s] (must not load %s)", spy.batchSysIDs, sysA.ID, sysB.ID)
	}
	if !slices.Equal(spy.batchRuleIDs, []string{ruleA2.ID, ruleA1.ID}) {
		t.Fatalf("batchRuleIDs=%v, want [%s %s] (must preserve RuleOrder and skip %s)", spy.batchRuleIDs, ruleA2.ID, ruleA1.ID, ruleB.ID)
	}

	// Same regression check on live job admission / dispatch hot path.
	spy.resetCounts()
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "job-pool-a"}, evalJob); err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	if spy.scanCounts[domain.KindSystem] != 0 || spy.scanCounts[domain.KindRule] != 0 || spy.loadCounts[domain.KindRule] != 0 {
		t.Fatalf("dispatch regressed to scans/serial loads: scanSys=%d scanRule=%d loadRule=%d",
			spy.scanCounts[domain.KindSystem], spy.scanCounts[domain.KindRule], spy.loadCounts[domain.KindRule])
	}
	if !slices.Equal(spy.batchSysIDs, []string{sysA.ID}) {
		t.Fatalf("dispatch batchSysIDs=%v, want [%s]", spy.batchSysIDs, sysA.ID)
	}
	if !slices.Equal(spy.batchRuleIDs, []string{ruleA2.ID, ruleA1.ID}) {
		t.Fatalf("dispatch batchRuleIDs=%v, want [%s %s]", spy.batchRuleIDs, ruleA2.ID, ruleA1.ID)
	}
	if slices.Contains(spy.batchSysIDs, sysB.ID) || slices.Contains(spy.batchRuleIDs, ruleB.ID) {
		t.Fatalf("dispatch read unrelated poolB entities: sys=%v rules=%v", spy.batchSysIDs, spy.batchRuleIDs)
	}
}

func TestPoolIndexMutationsRollbackImportDeleteAndLazyPruning(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()

	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeDropIfQueued)
	poolA, sysA, prf, src, _ := seedBasicInfra(t, h)
	poolB, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "pool-b"}, domain.Pool{
		Name:  "pool-b",
		Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. PutSystem reassigning PoolID moves system from poolA -> poolB immediately
	// once the system is paused (online systems cannot change pool_id).
	if _, err := h.svc.PauseSystem(ctx, MutateOptions{IdempotencyKey: "pause-sys-a"}, sysA.ID); err != nil {
		t.Fatalf("PauseSystem: %v", err)
	}
	movedSys := sysA
	movedSys.PoolID = poolB.ID
	sysRev3, rev, err := h.svc.PutSystem(ctx, sysA.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}, movedSys)
	if err != nil || rev != 3 {
		t.Fatalf("PutSystem move pool: rev=%d err=%v", rev, err)
	}
	poolASys, err := h.svc.collectPoolSystemsWithPrune(ctx, poolA.ID, true)
	if err != nil || len(poolASys) != 0 {
		t.Fatalf("poolA systems after move=%+v err=%v, want empty", poolASys, err)
	}
	poolBSys, err := h.svc.collectPoolSystemsWithPrune(ctx, poolB.ID, true)
	if err != nil || len(poolBSys) != 1 || poolBSys[0].ID != sysA.ID {
		t.Fatalf("poolB systems after move=%+v err=%v, want [%s]", poolBSys, err, sysA.ID)
	}

	// 2. CreateRule, PutRule pool reassignment, and RollbackRule pool restoration.
	r1, _, err := h.svc.CreateRule(ctx, MutateOptions{IdempotencyKey: "r1"}, domain.Rule{
		When: map[string]any{}, Then: map[string]any{}, PoolID: poolA.ID, ApplyProfile: prf.ID,
		AllowedIsolation: []string{"moby-rootless"}, Weights: map[string]float64{"fit": 1}, PsiThresholds: map[string]float64{},
	})
	if err != nil {
		t.Fatal(err)
	}
	r1Moved := r1
	r1Moved.PoolID = poolB.ID
	r1Moved.TierHysteresis = 0.25
	if _, _, err := h.svc.PutRule(ctx, r1.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, r1Moved); err != nil {
		t.Fatal(err)
	}
	if ids, _, _ := h.store.ListRulePoolIDs(ctx, poolA.ID, "", 10); len(ids) != 0 {
		t.Fatalf("poolA rules after PutRule move=%v, want empty", ids)
	}
	if ids, _, _ := h.store.ListRulePoolIDs(ctx, poolB.ID, "", 10); !slices.Equal(ids, []string{r1.ID}) {
		t.Fatalf("poolB rules after PutRule move=%v, want [%s]", ids, r1.ID)
	}
	// Rollback r1 to rev 1 (which was in poolA).
	if _, _, err := h.svc.RollbackRule(ctx, MutateOptions{IdempotencyKey: "rb-pool"}, r1.ID, 1); err != nil {
		t.Fatalf("RollbackRule: %v", err)
	}
	if ids, _, _ := h.store.ListRulePoolIDs(ctx, poolB.ID, "", 10); len(ids) != 0 {
		t.Fatalf("poolB rules after RollbackRule=%v, want empty", ids)
	}
	if ids, _, _ := h.store.ListRulePoolIDs(ctx, poolA.ID, "", 10); !slices.Equal(ids, []string{r1.ID}) {
		t.Fatalf("poolA rules after RollbackRule=%v, want [%s]", ids, r1.ID)
	}

	// 3. ImportConfig moving sysRev3 back to poolA and r1 to poolB updates indexes.
	sysImport := sysRev3
	sysImport.PoolID = poolA.ID
	ruleImport := r1
	ruleImport.PoolID = poolB.ID
	sysRaw, err := json.Marshal(sysImport)
	if err != nil {
		t.Fatal(err)
	}
	ruleRaw, err := json.Marshal(ruleImport)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.ImportConfig(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, ConfigBundle{
		Resources: []json.RawMessage{sysRaw, ruleRaw},
	}); err != nil {
		t.Fatalf("ImportConfig: %v", err)
	}
	if ids, _, _ := h.store.ListSystemPoolIDs(ctx, poolA.ID, "", 10); !slices.Equal(ids, []string{sysA.ID}) {
		t.Fatalf("poolA systems after ImportConfig=%v, want [%s]", ids, sysA.ID)
	}
	if ids, _, _ := h.store.ListSystemPoolIDs(ctx, poolB.ID, "", 10); len(ids) != 0 {
		t.Fatalf("poolB systems after ImportConfig=%v, want empty", ids)
	}
	if ids, _, _ := h.store.ListRulePoolIDs(ctx, poolB.ID, "", 10); !slices.Equal(ids, []string{r1.ID}) {
		t.Fatalf("poolB rules after ImportConfig=%v, want [%s]", ids, r1.ID)
	}
	if ids, _, _ := h.store.ListRulePoolIDs(ctx, poolA.ID, "", 10); len(ids) != 0 {
		t.Fatalf("poolA rules after ImportConfig=%v, want empty", ids)
	}

	// 4. RuleOrder precedence + lexicographic fallback + lazy pruning of stale entries.
	rLex1, _, err := h.svc.CreateRule(ctx, MutateOptions{IdempotencyKey: "r-lex1"}, domain.Rule{
		When: map[string]any{}, Then: map[string]any{}, PoolID: poolA.ID, ApplyProfile: prf.ID,
		AllowedIsolation: []string{"moby-rootless"}, TierHysteresis: 0.1,
		Weights: map[string]float64{"fit": 1}, PsiThresholds: map[string]float64{},
	})
	if err != nil {
		t.Fatal(err)
	}
	rLex2, _, err := h.svc.CreateRule(ctx, MutateOptions{IdempotencyKey: "r-lex2"}, domain.Rule{
		When: map[string]any{}, Then: map[string]any{}, PoolID: poolA.ID, ApplyProfile: prf.ID,
		AllowedIsolation: []string{"moby-rootless"}, TierHysteresis: 0.2,
		Weights: map[string]float64{"fit": 2}, PsiThresholds: map[string]float64{},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Inject stale ghost system & wrong-pool rule into poolA's indexes.
	ghostSysID := "sys_01J00000000000000000000888"
	ghostRuleID := "rul_01J00000000000000000000001" // lex-earlier than rLex1!
	if err := h.store.SyncSystemPoolIndex(ctx, ghostSysID, "", poolA.ID); err != nil {
		t.Fatal(err)
	}
	if err := h.store.SyncRulePoolIndex(ctx, ghostRuleID, "", poolA.ID); err != nil {
		t.Fatal(err)
	}
	if err := h.store.SyncRulePoolIndex(ctx, r1.ID, "", poolA.ID); err != nil {
		t.Fatal(err)
	}

	// DryRun EvaluateRule skips stale entries without mutating the index.
	beforeWrites := h.store.writes
	evalJob := domain.Job{
		TenantID: "t1", PoolID: poolA.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "ev-stale",
	}
	traceDry, err := h.svc.EvaluateRule(ctx, MutateOptions{IdempotencyKey: "ev-stale-dry", DryRun: true}, evalJob)
	if err != nil || traceDry.ToSystemID == nil || *traceDry.ToSystemID != sysA.ID || h.store.writes != beforeWrites {
		t.Fatalf("DryRun EvaluateRule with stale entries=(%+v, writes %d/%d, err=%v)", traceDry, beforeWrites, h.store.writes, err)
	}

	// Non-dry-run collectPoolSystems & matchRuleForPool match lexicographically first
	// valid rule (rLex1) and lazily prune stale entries.
	gotSystems, err := h.svc.collectPoolSystemsWithPrune(ctx, poolA.ID, true)
	if err != nil || len(gotSystems) != 1 || gotSystems[0].ID != sysA.ID {
		t.Fatalf("collectPoolSystems=(%+v, %v), want [%s]", gotSystems, err, sysA.ID)
	}
	gotRule, err := h.svc.matchRuleForPoolWithPrune(ctx, poolA.ID, true)
	if err != nil || gotRule.TierHysteresis == nil || *gotRule.TierHysteresis != 0.1 {
		t.Fatalf("matchRuleForPool=(%+v, %v), want rLex1 hysteresis=0.1", gotRule, err)
	}
	if ids, _, _ := h.store.ListSystemPoolIDs(ctx, poolA.ID, "", 10); !slices.Equal(ids, []string{sysA.ID}) {
		t.Fatalf("poolA systems after lazy prune=%v, want [%s]", ids, sysA.ID)
	}
	if ids, _, _ := h.store.ListRulePoolIDs(ctx, poolA.ID, "", 10); slices.Contains(ids, ghostRuleID) {
		t.Fatalf("ghost rule %s was not lazily pruned: %v", ghostRuleID, ids)
	}

	// RuleOrder putting rLex2 ahead of rLex1 selects rLex2.
	if err := h.store.CreateRuleOrder(ctx, json.RawMessage(`{"rule_ids":[]}`)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.PutRuleOrder(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, RuleOrder{
		RuleIDs: []string{rLex2.ID, rLex1.ID},
	}); err != nil {
		t.Fatal(err)
	}
	gotOrdered, err := h.svc.matchRuleForPoolWithPrune(ctx, poolA.ID, true)
	if err != nil || gotOrdered.TierHysteresis == nil || *gotOrdered.TierHysteresis != 0.2 {
		t.Fatalf("matchRuleForPool ordered=(%+v, %v), want rLex2 hysteresis=0.2", gotOrdered, err)
	}

	// 5. DeleteRule removes rLex2 from poolA's index; matchRuleForPool now selects rLex1.
	if err := h.svc.DeleteRule(ctx, rLex2.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}); err != nil {
		t.Fatalf("DeleteRule: %v", err)
	}
	if ids, _, _ := h.store.ListRulePoolIDs(ctx, poolA.ID, "", 10); slices.Contains(ids, rLex2.ID) {
		t.Fatalf("deleted rule %s still in poolA index: %v", rLex2.ID, ids)
	}
	gotAfterDelete, err := h.svc.matchRuleForPoolWithPrune(ctx, poolA.ID, true)
	if err != nil || gotAfterDelete.TierHysteresis == nil || *gotAfterDelete.TierHysteresis != 0.1 {
		t.Fatalf("matchRuleForPool after delete=(%+v, %v), want rLex1 hysteresis=0.1", gotAfterDelete, err)
	}

	// 6. DeleteSystem removes sysA from poolA's index.
	if err := h.svc.DeleteSystem(ctx, sysA.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-4"`)}}); err != nil {
		t.Fatalf("DeleteSystem: %v", err)
	}
	if ids, _, _ := h.store.ListSystemPoolIDs(ctx, poolA.ID, "", 10); len(ids) != 0 {
		t.Fatalf("poolA systems after DeleteSystem=%v, want empty", ids)
	}
}

func TestMutationJournalReplayRuleDeleteAndSupersededRulePut(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()

	poolA, _, prf, _, _ := seedBasicInfra(t, h)
	poolB, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "pool-b"}, domain.Pool{
		Name:  "pool-b",
		Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatal(err)
	}
	r1, _, err := h.svc.CreateRule(ctx, MutateOptions{IdempotencyKey: "r1"}, domain.Rule{
		When: map[string]any{}, Then: map[string]any{}, PoolID: poolA.ID, ApplyProfile: prf.ID,
		AllowedIsolation: []string{"moby-rootless"}, Weights: map[string]float64{"fit": 1}, PsiThresholds: map[string]float64{},
	})
	if err != nil {
		t.Fatal(err)
	}
	r2 := r1
	r2.PoolID = poolB.ID
	r2, _, err = h.svc.PutRule(ctx, r1.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, r2)
	if err != nil {
		t.Fatal(err)
	}

	// Replaying a superseded rulePutProjection (current=false) must NOT re-add r1 to poolA.
	r1Raw, err := json.Marshal(r1)
	if err != nil {
		t.Fatal(err)
	}
	if err := replayMutationProjection(ctx, h.svc, entityMutationJournal{
		Op:              "put",
		Kind:            string(domain.KindRule),
		EntityID:        r1.ID,
		ResponsePayload: r1Raw,
	}, false); err != nil {
		t.Fatalf("superseded rulePut replay: %v", err)
	}
	if ids, _, _ := h.store.ListRulePoolIDs(ctx, poolA.ID, "", 10); len(ids) != 0 {
		t.Fatalf("superseded rulePut replay polluted poolA index: %v", ids)
	}

	// Replaying ruleDeleteProjection removes r2 from poolB.
	r2Raw, err := json.Marshal(r2)
	if err != nil {
		t.Fatal(err)
	}
	if err := replayMutationProjection(ctx, h.svc, entityMutationJournal{
		Op:              "delete",
		Kind:            string(domain.KindRule),
		EntityID:        r2.ID,
		PreviousPayload: r2Raw,
	}, true); err != nil {
		t.Fatalf("ruleDelete replay: %v", err)
	}
	if ids, _, _ := h.store.ListRulePoolIDs(ctx, poolB.ID, "", 10); len(ids) != 0 {
		t.Fatalf("ruleDelete replay left %v in poolB index", ids)
	}
}

func TestMatchRuleForPoolPrunesTrailingStaleEntriesInChunk(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()

	poolA, _, prf, _, _ := seedBasicInfra(t, h)
	poolB, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "pool-b"}, domain.Pool{
		Name:  "pool-b",
		Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatal(err)
	}

	validRule, _, err := h.svc.CreateRule(ctx, MutateOptions{IdempotencyKey: "r-valid"}, domain.Rule{
		When: map[string]any{}, Then: map[string]any{}, PoolID: poolA.ID, ApplyProfile: prf.ID,
		AllowedIsolation: []string{"moby-rootless"}, TierHysteresis: 0.3,
		Weights: map[string]float64{"fit": 1}, PsiThresholds: map[string]float64{},
	})
	if err != nil {
		t.Fatal(err)
	}
	otherPoolRule, _, err := h.svc.CreateRule(ctx, MutateOptions{IdempotencyKey: "r-other"}, domain.Rule{
		When: map[string]any{}, Then: map[string]any{}, PoolID: poolB.ID, ApplyProfile: prf.ID,
		AllowedIsolation: []string{"moby-rootless"}, TierHysteresis: 0.9,
		Weights: map[string]float64{"fit": 1}, PsiThresholds: map[string]float64{},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Inject stale rule IDs that sort AFTER validRule in poolA's rule index.
	ghostRuleAfter := "rul_7ZZZZZZZZZZZZZZZZZZZZZZZZZ"
	if err := h.store.SyncRulePoolIndex(ctx, ghostRuleAfter, "", poolA.ID); err != nil {
		t.Fatal(err)
	}
	if err := h.store.SyncRulePoolIndex(ctx, otherPoolRule.ID, "", poolA.ID); err != nil {
		t.Fatal(err)
	}
	orderRaw, err := json.Marshal(RuleOrder{
		RuleIDs: []string{validRule.ID, otherPoolRule.ID, ghostRuleAfter},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.store.CreateRuleOrder(ctx, orderRaw); err != nil {
		t.Fatal(err)
	}

	got, err := h.svc.matchRuleForPoolWithPrune(ctx, poolA.ID, true)
	if err != nil || got.TierHysteresis == nil || *got.TierHysteresis != 0.3 {
		t.Fatalf("matchRuleForPool=(%+v, %v), want validRule hysteresis=0.3", got, err)
	}
	ids, _, err := h.store.ListRulePoolIDs(ctx, poolA.ID, "", 10)
	if err != nil || !slices.Equal(ids, []string{validRule.ID}) {
		t.Fatalf("poolA rule index after match=(%v, %v), want [%s] (trailing stale entries must be pruned)", ids, err, validRule.ID)
	}
}
