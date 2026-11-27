//go:build e2e

package e2e

import (
	"encoding/json"
	"net/http"
	"testing"
)

func TestTier1ControlF01_IdentityCapabilitiesSchemas(t *testing.T) {
	e := requireLivePlanes(t)

	t.Run("T1_F01_Whoami", func(t *testing.T) {
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/whoami", e.ControlToken, nil, nil)
		mustStatus(t, st, http.StatusOK, body)
		if obj["subject"] != "operator-e2e" {
			t.Fatalf("whoami subject = %v; want operator-e2e", obj["subject"])
		}
		if scopes, ok := obj["scopes"].([]any); !ok || len(scopes) == 0 {
			t.Fatalf("whoami scopes missing: %v", obj)
		}
	})

	t.Run("T1_F01_MetaCapabilities", func(t *testing.T) {
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/meta/capabilities", e.ControlToken, nil, nil)
		mustStatus(t, st, http.StatusOK, body)
		if count, _ := obj["schema_count"].(float64); int(count) != 20 {
			t.Fatalf("schema_count = %v; want 20", obj["schema_count"])
		}
		if planes, ok := obj["planes"].([]any); !ok || len(planes) == 0 {
			t.Fatalf("planes missing: %v", obj)
		}
	})

	t.Run("T1_F01_AdapterType", func(t *testing.T) {
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/adapter-types/moby-rootless", e.ControlToken, nil, nil)
		mustStatus(t, st, http.StatusOK, body)
		if obj["name"] != "moby-rootless" {
			t.Fatalf("adapter name = %v; want moby-rootless", obj["name"])
		}
	})

	customSchema := map[string]any{
		"$schema": "https://json-schema.org/draft/2020-12/schema",
		"type":    "object",
		"title":   "e2e-custom",
	}

	t.Run("T1_F01_PutSchemaCreate", func(t *testing.T) {
		st, hdr, body, _ := e.doJSON(t.Context(), t, http.MethodPut, "/v1/control/schemas/e2e-custom-create", e.ControlToken,
			map[string]string{"If-None-Match": "*"}, customSchema)
		mustStatus(t, st, http.StatusCreated, body)
		etag := mustETag(t, hdr)
		st, _, dBody, _ := e.doJSON(t.Context(), t, http.MethodDelete, "/v1/control/schemas/e2e-custom-create", e.ControlToken,
			map[string]string{"If-Match": etag}, nil)
		mustStatus(t, st, http.StatusNoContent, dBody)
	})

	t.Run("T1_F01_PutGetDeleteSchemaLifecycle", func(t *testing.T) {
		path := "/v1/control/schemas/e2e-custom-life"
		st, hdr, body, _ := e.doJSON(t.Context(), t, http.MethodPut, path, e.ControlToken,
			map[string]string{"If-None-Match": "*"}, customSchema)
		mustStatus(t, st, http.StatusCreated, body)
		rev1 := mustETag(t, hdr)

		updated := map[string]any{"type": "object", "title": "e2e-custom-v2"}
		st, hdr2, body2, _ := e.doJSON(t.Context(), t, http.MethodPut, path, e.ControlToken,
			map[string]string{"If-Match": rev1}, updated)
		mustStatus(t, st, http.StatusOK, body2)
		rev2 := mustETag(t, hdr2)
		if rev2 == rev1 {
			t.Fatalf("expected ETag advance, stayed %s", rev2)
		}

		st, gHdr, gBody, gObj := e.doJSON(t.Context(), t, http.MethodGet, path, e.ControlToken, nil, nil)
		mustStatus(t, st, http.StatusOK, gBody)
		if gObj["title"] != "e2e-custom-v2" || mustETag(t, gHdr) != rev2 {
			t.Fatalf("GET schema mismatch: obj=%v etag=%s", gObj, gHdr.Get("ETag"))
		}

		st, _, dBody, _ := e.doJSON(t.Context(), t, http.MethodDelete, path, e.ControlToken,
			map[string]string{"If-Match": rev2}, nil)
		mustStatus(t, st, http.StatusNoContent, dBody)
	})
}

func TestTier1ControlF02_PolicyConfigExportImport(t *testing.T) {
	e := requireLivePlanes(t)

	getPolicy := func(t *testing.T) (map[string]any, string) {
		t.Helper()
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/policy", e.ControlToken, nil, nil)
		mustStatus(t, st, http.StatusOK, body)
		return obj, mustETag(t, hdr)
	}

	t.Run("T1_F02_GetPolicy", func(t *testing.T) {
		pol, etag := getPolicy(t)
		if pol["schema_version"] != "1.0" || etag == "" {
			t.Fatalf("unexpected policy: %v etag=%q", pol, etag)
		}
	})

	t.Run("T1_F02_PutPolicyIfMatch", func(t *testing.T) {
		pol, etag := getPolicy(t)
		origMode := pol["dispatch_mode"]
		pol["dispatch_mode"] = "canary"
		st, hdr, body, updated := e.doJSON(t.Context(), t, http.MethodPut, "/v1/control/policy", e.ControlToken,
			map[string]string{"If-Match": etag}, pol)
		mustStatus(t, st, http.StatusOK, body)
		newETag := mustETag(t, hdr)
		if updated["dispatch_mode"] != "canary" || newETag == etag {
			t.Fatalf("policy update failed: mode=%v etag=%s", updated["dispatch_mode"], newETag)
		}
		updated["dispatch_mode"] = origMode
		st, _, rBody, _ := e.doJSON(t.Context(), t, http.MethodPut, "/v1/control/policy", e.ControlToken,
			map[string]string{"If-Match": newETag}, updated)
		mustStatus(t, st, http.StatusOK, rBody)
	})

	t.Run("T1_F02_PutPolicyDryRun", func(t *testing.T) {
		pol, etag := getPolicy(t)
		pol["dispatch_mode"] = "live"
		st, _, body, _ := e.doJSON(t.Context(), t, http.MethodPut, "/v1/control/policy?dry_run=true", e.ControlToken,
			map[string]string{"If-Match": etag}, pol)
		mustStatus(t, st, http.StatusOK, body)
		_, afterETag := getPolicy(t)
		if afterETag != etag {
			t.Fatalf("dry_run bumped ETag from %s to %s", etag, afterETag)
		}
	})

	var exported map[string]any
	t.Run("T1_F02_ConfigExport", func(t *testing.T) {
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/config/export", e.ControlToken, nil, nil)
		mustStatus(t, st, http.StatusOK, body)
		if _, ok := obj["resources"].([]any); !ok {
			t.Fatalf("config export missing resources[]: %v", obj)
		}
		exported = obj
	})

	t.Run("T1_F02_ConfigImport", func(t *testing.T) {
		if exported == nil {
			st, _, body, obj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/config/export", e.ControlToken, nil, nil)
			mustStatus(t, st, http.StatusOK, body)
			exported = obj
		}
		_, etag := getPolicy(t)
		st, _, body, _ := e.doJSON(t.Context(), t, http.MethodPut, "/v1/control/config/import", e.ControlToken,
			map[string]string{"If-Match": etag}, exported)
		mustStatus(t, st, http.StatusAccepted, body)
	})
}

func TestTier1ControlF03_FleetCRUDAndActions(t *testing.T) {
	e := requireLivePlanes(t)

	t.Run("T1_F03_PoolSystemCRUDPagination", func(t *testing.T) {
		p1 := poolPayload("pool-crud-1", nil)
		p2 := poolPayload("pool-crud-2", nil)
		verifyControlCRUD(t, e, "/v1/control/pools", p1, p2)

		pool, _ := e.createControlResource(t, "/v1/control/pools", poolPayload("pool-sys-host", nil))
		pid, _ := pool["id"].(string)
		s1 := systemPayload(pid, "", 1, "private", nil, nil)
		s2 := systemPayload(pid, "", 1, "private", nil, map[string]any{"max_concurrency": 4})
		verifyControlCRUD(t, e, "/v1/control/systems", s1, s2)
	})

	t.Run("T1_F03_ProfileCacheSecretCRUD", func(t *testing.T) {
		sec1 := secretRefPayload("env", "E2E_KEY_1", []string{"cache"})
		sec2 := secretRefPayload("env", "E2E_KEY_2", []string{"cache", "ci"})
		verifyControlCRUD(t, e, "/v1/control/secret-refs", sec1, sec2)

		sec, _ := e.createControlResource(t, "/v1/control/secret-refs", secretRefPayload("env", "E2E_CACHE_SEC", []string{"cache", "ci"}))
		secID, _ := sec["id"].(string)
		verifyControlCRUD(t, e, "/v1/control/profiles", profilePayload([]string{secID}), profilePayload([]string{}))
		verifyControlCRUD(t, e, "/v1/control/cache-stores", cacheStorePayload("https://c1.e2e.invalid", secID), cacheStorePayload("https://c2.e2e.invalid", secID))
	})

	t.Run("T1_F03_SourceWebhookCRUD", func(t *testing.T) {
		sec, _ := e.createControlResource(t, "/v1/control/secret-refs", secretRefPayload("env", "E2E_SRC_SEC", []string{"source", "webhook"}))
		secID, _ := sec["id"].(string)
		verifyControlCRUD(t, e, "/v1/control/sources", sourcePayload("trusted", secID), sourcePayload("untrusted_pr", secID))
		verifyControlCRUD(t, e, "/v1/control/webhooks/out",
			webhookDestPayload("https://status.e2e.invalid/hook", []string{secID}, []string{"job.queued"}),
			webhookDestPayload("https://status.e2e.invalid/hook-v2", []string{secID}, []string{"attempt.completed"}))
	})

	sysAction := func(t *testing.T, sysID, action, wantState string) {
		t.Helper()
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/systems/"+sysID+"/"+action, e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		mustStatus(t, st, http.StatusAccepted, body)
		if wantState != "" && obj["state"] != wantState {
			t.Fatalf("system %s state = %v; want %s", action, obj["state"], wantState)
		}
	}

	t.Run("T1_F03_SystemPauseResume", func(t *testing.T) {
		topo := e.seedStandardTopology(t)
		sysAction(t, topo.SysID, "pause", "paused")
		sysAction(t, topo.SysID, "resume", "online")
	})

	t.Run("T1_F03_SystemDrainTest", func(t *testing.T) {
		topo := e.seedStandardTopology(t)
		sysAction(t, topo.SysID, "test", "")
		sysAction(t, topo.SysID, "drain", "draining")
	})
}

func TestTier1ControlF04_RulesOrderEvaluateRollback(t *testing.T) {
	e := requireLivePlanes(t)
	topo := e.seedStandardTopology(t)

	var rule2ID, rule1ETag string
	t.Run("T1_F04_RuleCreate", func(t *testing.T) {
		r2, etag := e.createControlResource(t, "/v1/control/rules", rulePayload(topo.PoolID, topo.ProfileID, topo.BudgetID))
		rule2ID, _ = r2["id"].(string)
		rule1ETag = etag
		if rule2ID == "" || rule1ETag == "" {
			t.Fatalf("missing rule id or etag")
		}
	})

	t.Run("T1_F04_RuleOrder", func(t *testing.T) {
		if rule2ID == "" {
			r2, etag := e.createControlResource(t, "/v1/control/rules", rulePayload(topo.PoolID, topo.ProfileID, topo.BudgetID))
			rule2ID, _ = r2["id"].(string)
			rule1ETag = etag
		}
		st, _, body, _ := e.doJSON(t.Context(), t, http.MethodPut, "/v1/control/rules/order", e.ControlToken,
			map[string]string{"If-Match": rule1ETag}, map[string]any{"rule_ids": []string{rule2ID, topo.RuleID}})
		mustStatus(t, st, http.StatusOK, body)
	})

	t.Run("T1_F04_RuleEvaluateDecisionTrace", func(t *testing.T) {
		job := jobPayload("tenant-f04", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", newIdemKey(), topo.BudgetID)
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/rules/evaluate?dry_run=true", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, job)
		mustStatus(t, st, http.StatusOK, body)
		cands, ok := obj["candidates"].([]any)
		if !ok || len(cands) == 0 {
			t.Fatalf("DecisionTrace candidates empty: %v", obj)
		}
	})

	t.Run("T1_F04_RuleVersionsCursor", func(t *testing.T) {
		st, gHdr, gBody, curRule := e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/rules/"+topo.RuleID, e.ControlToken, nil, nil)
		mustStatus(t, st, http.StatusOK, gBody)
		curETag := mustETag(t, gHdr)
		curRule["tier_hysteresis"] = 0.25
		st, _, uBody, _ := e.doJSON(t.Context(), t, http.MethodPut, "/v1/control/rules/"+topo.RuleID, e.ControlToken,
			map[string]string{"If-Match": curETag}, curRule)
		mustStatus(t, st, http.StatusOK, uBody)

		st, _, vBody, vObj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/rules/"+topo.RuleID+"/versions", e.ControlToken, nil, nil)
		mustStatus(t, st, http.StatusOK, vBody)
		items, ok := vObj["items"].([]any)
		if !ok || len(items) < 2 {
			t.Fatalf("expected >= 2 rule versions, got %v", vObj)
		}
	})

	t.Run("T1_F04_RuleRollback", func(t *testing.T) {
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/rules/"+topo.RuleID+"/rollback", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{"revision": 1})
		mustStatus(t, st, http.StatusOK, body)
		if obj["id"] != topo.RuleID {
			t.Fatalf("rollback rule id = %v; want %s", obj["id"], topo.RuleID)
		}
	})
}

func TestTier1ControlF05_JobsBudgetsQuotasLeasesApprovals(t *testing.T) {
	e := requireLivePlanes(t)
	topo := e.seedStandardTopology(t)

	idem := newIdemKey()
	jobBody := jobPayload("tenant-f05", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", idem, topo.BudgetID)
	var firstID string

	t.Run("T1_F05_JobEnqueue", func(t *testing.T) {
		created, _ := e.createControlResource(t, "/v1/control/jobs", jobBody)
		firstID, _ = created["id"].(string)
		if firstID == "" {
			t.Fatal("empty job id")
		}
	})

	t.Run("T1_F05_JobIdempotentReplay", func(t *testing.T) {
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/jobs", e.ControlToken,
			map[string]string{"Idempotency-Key": idem}, jobBody)
		if st != http.StatusCreated && st != http.StatusOK {
			t.Fatalf("idempotent replay status = %d; body=%s", st, body)
		}
		if firstID != "" && obj["id"] != firstID {
			t.Fatalf("idempotent replay returned new id %v; want %s", obj["id"], firstID)
		}
	})

	t.Run("T1_F05_BudgetQuotaCRUD", func(t *testing.T) {
		verifyControlCRUD(t, e, "/v1/control/budgets",
			budgetPayload("usd_micro", "rolling_24h", 5000000),
			budgetPayload("usd_micro", "rolling_24h", 6000000))
		verifyControlCRUD(t, e, "/v1/control/quotas",
			quotaPayload("tenant-q1", 5, 20),
			quotaPayload("tenant-q1", 10, 40))
	})

	t.Run("T1_F05_ExclusiveLeaseCRUD", func(t *testing.T) {
		verifyControlCRUD(t, e, "/v1/control/exclusive-leases",
			leasePayload("deploy:prod:api", "holder-1", 1),
			leasePayload("deploy:prod:api", "holder-1", 2))
	})

	t.Run("T1_F05_ApprovalCRUDAnd202", func(t *testing.T) {
		apr, etag := e.createControlResource(t, "/v1/control/approvals", approvalPayload("deploy:prod", topo.SysID))
		aprID, _ := apr["id"].(string)
		apr["status"] = "approved"
		st, hdr, uBody, _ := e.doJSON(t.Context(), t, http.MethodPut, "/v1/control/approvals/"+aprID, e.ControlToken,
			map[string]string{"If-Match": etag}, apr)
		mustStatus(t, st, http.StatusOK, uBody)
		st, _, dBody, _ := e.doJSON(t.Context(), t, http.MethodDelete, "/v1/control/approvals/"+aprID, e.ControlToken,
			map[string]string{"If-Match": mustETag(t, hdr)}, nil)
		mustStatus(t, st, http.StatusNoContent, dBody)
	})
}

func TestTier1ControlF06_PricingSyncAndInboundWebhooks(t *testing.T) {
	e := requireLivePlanes(t)
	topo := e.seedStandardTopology(t)

	t.Run("T1_F06_SystemPricing", func(t *testing.T) {
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/systems/"+topo.SysID+"/pricing", e.ControlToken, nil, nil)
		if st != http.StatusOK && st != http.StatusNotFound {
			t.Fatalf("unexpected pricing status %d: %s", st, body)
		}
		if st == http.StatusOK && obj["unit"] == "" {
			t.Fatalf("RateCard missing unit: %v", obj)
		}
	})

	var propID string
	t.Run("T1_F06_PricingSyncProposal", func(t *testing.T) {
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/pricing/sync", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		mustStatus(t, st, http.StatusAccepted, body)
		propID, _ = obj["id"].(string)
		if propID == "" {
			t.Fatalf("SyncProposal missing id: %v", obj)
		}
	})

	t.Run("T1_F06_GetSyncProposal", func(t *testing.T) {
		if propID == "" {
			t.Skip("no sync proposal created")
		}
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/sync-proposals/"+propID, e.ControlToken, nil, nil)
		mustStatus(t, st, http.StatusOK, body)
		if obj["id"] != propID {
			t.Fatalf("proposal id = %v; want %s", obj["id"], propID)
		}
	})

	t.Run("T1_F06_ApproveSyncProposal", func(t *testing.T) {
		if propID == "" {
			t.Skip("no sync proposal created")
		}
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/sync-proposals/"+propID+"/approve", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		mustStatus(t, st, http.StatusOK, body)
		raw, _ := json.Marshal(obj)
		if len(raw) == 0 {
			t.Fatal("empty approve response")
		}
	})

	t.Run("T1_F06_RejectProposalAndInboundWebhook", func(t *testing.T) {
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/pricing/sync", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		mustStatus(t, st, http.StatusAccepted, body)
		pid, _ := obj["id"].(string)
		st, _, rBody, _ := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/sync-proposals/"+pid+"/reject", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		mustStatus(t, st, http.StatusOK, rBody)

		st, _, wBody, wObj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/webhooks/in/"+topo.SourceID, e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{"action": "queued", "workflow_job": map[string]any{"id": 1001}})
		mustStatus(t, st, http.StatusAccepted, wBody)
		if wObj["state"] == "" {
			t.Fatalf("inbound webhook missing state: %v", wObj)
		}
	})
}
