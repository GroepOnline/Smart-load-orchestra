//go:build e2e

package e2e

import (
	"net/http"
	"testing"
)

func TestTier2BVAControlF01(t *testing.T) {
	e := requireLivePlanes(t)
	schema := map[string]any{"type": "object", "title": "bva-schema"}
	path := "/v1/control/schemas/bva-kind"

	t.Run("T2_F01_MissingPrecondition428", func(t *testing.T) {
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPut, path, e.ControlToken, nil, schema)
		mustProblem(t, st, hdr, obj, body, http.StatusPreconditionRequired, "")
	})

	t.Run("T2_F01_BothPreconditions400", func(t *testing.T) {
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPut, path, e.ControlToken,
			map[string]string{"If-Match": `"rev-1"`, "If-None-Match": "*"}, schema)
		mustProblem(t, st, hdr, obj, body, http.StatusBadRequest, "")
	})

	t.Run("T2_F01_IfNoneMatchExisting412", func(t *testing.T) {
		st, crHdr, crBody, _ := e.doJSON(t.Context(), t, http.MethodPut, path, e.ControlToken,
			map[string]string{"If-None-Match": "*"}, schema)
		mustStatus(t, st, http.StatusCreated, crBody)
		etag := mustETag(t, crHdr)

		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPut, path, e.ControlToken,
			map[string]string{"If-None-Match": "*"}, schema)
		mustProblem(t, st, hdr, obj, body, http.StatusPreconditionFailed, "")

		_, _, _, _ = e.doJSON(t.Context(), t, http.MethodDelete, path, e.ControlToken, map[string]string{"If-Match": etag}, nil)
	})

	t.Run("T2_F01_StaleOrMalformedETag", func(t *testing.T) {
		st, crHdr, crBody, _ := e.doJSON(t.Context(), t, http.MethodPut, path+"-stale", e.ControlToken,
			map[string]string{"If-None-Match": "*"}, schema)
		mustStatus(t, st, http.StatusCreated, crBody)
		etag := mustETag(t, crHdr)

		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPut, path+"-stale", e.ControlToken,
			map[string]string{"If-Match": `"rev-999"`}, schema)
		mustProblem(t, st, hdr, obj, body, http.StatusPreconditionFailed, "")

		st, hdr, body, obj = e.doJSON(t.Context(), t, http.MethodPut, path+"-stale", e.ControlToken,
			map[string]string{"If-Match": "not-an-etag"}, schema)
		mustProblem(t, st, hdr, obj, body, http.StatusBadRequest, "")

		_, _, _, _ = e.doJSON(t.Context(), t, http.MethodDelete, path+"-stale", e.ControlToken, map[string]string{"If-Match": etag}, nil)
	})

	t.Run("T2_F01_UnknownAdapterOrSchema404", func(t *testing.T) {
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/adapter-types/does-not-exist", e.ControlToken, nil, nil)
		mustProblem(t, st, hdr, obj, body, http.StatusNotFound, "")
		st, hdr, body, obj = e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/schemas/does-not-exist", e.ControlToken, nil, nil)
		mustProblem(t, st, hdr, obj, body, http.StatusNotFound, "")
	})
}

func TestTier2BVAControlF02(t *testing.T) {
	e := requireLivePlanes(t)
	st, hdr, body, pol := e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/policy", e.ControlToken, nil, nil)
	mustStatus(t, st, http.StatusOK, body)
	etag := mustETag(t, hdr)

	t.Run("T2_F02_RunningLeaseBelowInvariant", func(t *testing.T) {
		bad := mergeFields(map[string]any{}, pol)
		bad["running_lease_ttl_ms"] = 29999
		st, pHdr, pBody, pObj := e.doJSON(t.Context(), t, http.MethodPut, "/v1/control/policy", e.ControlToken,
			map[string]string{"If-Match": etag}, bad)
		if st != http.StatusBadRequest && st != http.StatusUnprocessableEntity {
			t.Fatalf("expected 400/422, got %d: %s", st, pBody)
		}
		mustProblem(t, st, pHdr, pObj, pBody, st, "")
	})

	t.Run("T2_F02_AcceptTTLBelowInvariant", func(t *testing.T) {
		bad := mergeFields(map[string]any{}, pol)
		bad["accept_ttl_ms"] = 19999
		st, pHdr, pBody, pObj := e.doJSON(t.Context(), t, http.MethodPut, "/v1/control/policy", e.ControlToken,
			map[string]string{"If-Match": etag}, bad)
		if st != http.StatusBadRequest && st != http.StatusUnprocessableEntity {
			t.Fatalf("expected 400/422, got %d: %s", st, pBody)
		}
		mustProblem(t, st, pHdr, pObj, pBody, st, "")
	})

	t.Run("T2_F02_DryRunInvalidNoMutation", func(t *testing.T) {
		bad := mergeFields(map[string]any{}, pol)
		bad["dispatch_mode"] = "invalid-mode"
		st, _, _, _ := e.doJSON(t.Context(), t, http.MethodPut, "/v1/control/policy?dry_run=true", e.ControlToken,
			map[string]string{"If-Match": etag}, bad)
		if st < 400 || st >= 500 {
			t.Fatalf("expected 4xx on invalid dry_run policy, got %d", st)
		}
		_, curHdr, _, _ := e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/policy", e.ControlToken, nil, nil)
		if mustETag(t, curHdr) != etag {
			t.Fatalf("invalid dry_run mutated policy ETag")
		}
	})

	t.Run("T2_F02_ImportPreconditionChecks", func(t *testing.T) {
		bundle := map[string]any{"resources": []any{}}
		st, pHdr, pBody, pObj := e.doJSON(t.Context(), t, http.MethodPut, "/v1/control/config/import", e.ControlToken, nil, bundle)
		mustProblem(t, st, pHdr, pObj, pBody, http.StatusPreconditionRequired, "")

		st, pHdr, pBody, pObj = e.doJSON(t.Context(), t, http.MethodPut, "/v1/control/config/import", e.ControlToken,
			map[string]string{"If-Match": `"rev-9999"`}, bundle)
		mustProblem(t, st, pHdr, pObj, pBody, http.StatusPreconditionFailed, "")
	})

	t.Run("T2_F02_ImportAtomicRollback", func(t *testing.T) {
		validPool := poolPayload("rollback-pool", nil)
		badPool := poolPayload("bad-pool", []map[string]any{{"tier": 0, "placement": "invalid"}})
		bundle := map[string]any{"resources": []any{validPool, badPool}}
		st, _, _, _ := e.doJSON(t.Context(), t, http.MethodPut, "/v1/control/config/import", e.ControlToken,
			map[string]string{"If-Match": etag}, bundle)
		if st < 400 || st >= 500 {
			t.Fatalf("expected 4xx on invalid bundle, got %d", st)
		}
		vid, _ := validPool["id"].(string)
		gst, _, _, _ := e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/pools/"+vid, e.ControlToken, nil, nil)
		if gst != http.StatusNotFound {
			t.Fatalf("partial import persisted %s (status=%d)", vid, gst)
		}
	})
}

func TestTier2BVAControlF03(t *testing.T) {
	e := requireLivePlanes(t)
	topo := e.seedStandardTopology(t)

	t.Run("T2_F03_EmptyIdempotencyKey400", func(t *testing.T) {
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/pools", e.ControlToken,
			map[string]string{"Idempotency-Key": ""}, poolPayload("empty-idem", nil))
		mustProblem(t, st, hdr, obj, body, http.StatusBadRequest, "")
	})

	t.Run("T2_F03_AdditionalProperties422", func(t *testing.T) {
		p := poolPayload("smuggle-pool", nil)
		p["smuggled_extra"] = "bad"
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/pools", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, p)
		mustProblem(t, st, hdr, obj, body, http.StatusUnprocessableEntity, "")
	})

	t.Run("T2_F03_HistoricalSystemStatusActive422", func(t *testing.T) {
		sys := systemPayload(topo.PoolID, "", 1, "private", nil, map[string]any{"status": "active"})
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/systems", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, sys)
		mustProblem(t, st, hdr, obj, body, http.StatusUnprocessableEntity, "")
	})

	t.Run("T2_F03_IllegalSystemTransition409", func(t *testing.T) {
		sys := systemPayload(topo.PoolID, "", 1, "private", nil, map[string]any{"status": "decommissioned"})
		created, _ := e.createControlResource(t, "/v1/control/systems", sys)
		sid, _ := created["id"].(string)
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/systems/"+sid+"/resume", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		mustProblem(t, st, hdr, obj, body, http.StatusConflict, "")
	})

	t.Run("T2_F03_CorruptCursor400", func(t *testing.T) {
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/pools?cursor=!!!bad-cursor!!!", e.ControlToken, nil, nil)
		mustProblem(t, st, hdr, obj, body, http.StatusBadRequest, "")
	})
}

func TestTier2BVAControlF04(t *testing.T) {
	e := requireLivePlanes(t)
	topo := e.seedStandardTopology(t)

	t.Run("T2_F04_NegativeRuleWeight422", func(t *testing.T) {
		r := rulePayload(topo.PoolID, topo.ProfileID, topo.BudgetID)
		r["weights"] = map[string]float64{"fit": -0.5}
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/rules", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, r)
		mustProblem(t, st, hdr, obj, body, http.StatusUnprocessableEntity, "")
	})

	t.Run("T2_F04_OrderUnknownRuleID", func(t *testing.T) {
		st, _, _, _ := e.doJSON(t.Context(), t, http.MethodPut, "/v1/control/rules/order", e.ControlToken,
			map[string]string{"If-Match": `"rev-1"`}, map[string]any{"rule_ids": []string{newID("rul")}})
		if st != http.StatusNotFound && st != http.StatusUnprocessableEntity && st != http.StatusPreconditionFailed {
			t.Fatalf("unexpected status %d for unknown rule order", st)
		}
	})

	t.Run("T2_F04_EvaluateDeadSelector422", func(t *testing.T) {
		emptyPool, _ := e.createControlResource(t, "/v1/control/pools", poolPayload("dead-pool", nil))
		deadPID, _ := emptyPool["id"].(string)
		job := jobPayload("tenant-dead", deadPID, topo.SourceID, topo.ProfileID, "trusted", newIdemKey(), nil)
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/rules/evaluate", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, job)
		mustProblem(t, st, hdr, obj, body, http.StatusUnprocessableEntity, "")
	})

	t.Run("T2_F04_RollbackMissingRevision404", func(t *testing.T) {
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/rules/"+topo.RuleID+"/rollback", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{"revision": 99999})
		mustProblem(t, st, hdr, obj, body, http.StatusNotFound, "")
	})

	t.Run("T2_F04_RuleOrderPreconditions", func(t *testing.T) {
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPut, "/v1/control/rules/order", e.ControlToken,
			nil, map[string]any{"rule_ids": []string{topo.RuleID}})
		mustProblem(t, st, hdr, obj, body, http.StatusPreconditionRequired, "")
		st, hdr, body, obj = e.doJSON(t.Context(), t, http.MethodPut, "/v1/control/rules/order", e.ControlToken,
			map[string]string{"If-Match": `"rev-9999"`}, map[string]any{"rule_ids": []string{topo.RuleID}})
		mustProblem(t, st, hdr, obj, body, http.StatusPreconditionFailed, "")
	})
}

func TestTier2BVAControlF05(t *testing.T) {
	e := requireLivePlanes(t)
	topo := e.seedStandardTopology(t)

	t.Run("T2_F05_IdempotencyPayloadMismatch422", func(t *testing.T) {
		idem := newIdemKey()
		j1 := jobPayload("tenant-idem", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", idem, topo.BudgetID)
		_, _ = e.createControlResource(t, "/v1/control/jobs", j1)

		j2 := jobPayload("tenant-idem", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", idem, topo.BudgetID)
		j2["priority"] = 99
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/jobs", e.ControlToken,
			map[string]string{"Idempotency-Key": idem}, j2)
		if st != http.StatusUnprocessableEntity && st != http.StatusConflict {
			t.Fatalf("expected 422/409, got %d: %s", st, body)
		}
		mustProblem(t, st, hdr, obj, body, st, "")
	})

	t.Run("T2_F05_MissingTimestampZ422", func(t *testing.T) {
		j := jobPayload("tenant-tz", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", newIdemKey(), nil)
		j["created_at"] = "2026-11-27T12:00:00+02:00"
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/jobs", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, j)
		mustProblem(t, st, hdr, obj, body, http.StatusUnprocessableEntity, "")
	})

	t.Run("T2_F05_DedupePolicyModes", func(t *testing.T) {
		for _, mode := range []string{"drop_if_queued", "supersede_queued"} {
			st, gHdr, gBody, pol := e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/policy", e.ControlToken, nil, nil)
			mustStatus(t, st, http.StatusOK, gBody)
			pol["dedupe_policy"] = mode
			st, _, uBody, _ := e.doJSON(t.Context(), t, http.MethodPut, "/v1/control/policy", e.ControlToken,
				map[string]string{"If-Match": mustETag(t, gHdr)}, pol)
			mustStatus(t, st, http.StatusOK, uBody)

			j := jobPayload("tenant-dedupe-"+mode, topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", "fixed-"+mode, topo.BudgetID)
			_, _ = e.createControlResource(t, "/v1/control/jobs", j)
		}
	})

	t.Run("T2_F05_BudgetLimitExceeded429", func(t *testing.T) {
		zeroBud, _ := e.createControlResource(t, "/v1/control/budgets", budgetPayload("credits", "total", 0))
		zbid, _ := zeroBud["id"].(string)
		j := jobPayload("tenant-b0", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", newIdemKey(), zbid)
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/jobs", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, j)
		mustProblem(t, st, hdr, obj, body, http.StatusTooManyRequests, "ERR_BUDGET_EXCEEDED")
	})

	t.Run("T2_F05_TenantQuotaMaxQueued429", func(t *testing.T) {
		tenant := "tenant-quota-bva"
		_, _ = e.createControlResource(t, "/v1/control/quotas", quotaPayload(tenant, 1, 1))
		j1 := jobPayload(tenant, topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", newIdemKey(), nil)
		_, _ = e.createControlResource(t, "/v1/control/jobs", j1)
		j2 := jobPayload(tenant, topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", newIdemKey(), nil)
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/jobs", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, j2)
		mustProblem(t, st, hdr, obj, body, http.StatusTooManyRequests, "")
	})
}

func TestTier2BVAControlF06(t *testing.T) {
	e := requireLivePlanes(t)
	topo := e.seedStandardTopology(t)

	t.Run("T2_F06_ApproveAlreadyResolved409", func(t *testing.T) {
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/pricing/sync", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		mustStatus(t, st, http.StatusAccepted, body)
		pid, _ := obj["id"].(string)
		st, _, aBody, _ := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/sync-proposals/"+pid+"/approve", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		mustStatus(t, st, http.StatusOK, aBody)

		st, pHdr, pBody, pObj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/sync-proposals/"+pid+"/approve", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		mustProblem(t, st, pHdr, pObj, pBody, http.StatusConflict, "")
	})

	t.Run("T2_F06_RejectNonExistent404", func(t *testing.T) {
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/sync-proposals/"+newID("syn")+"/reject", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		mustProblem(t, st, hdr, obj, body, http.StatusNotFound, "")
	})

	t.Run("T2_F06_PricingUnknownSystem404", func(t *testing.T) {
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/systems/"+newID("sys")+"/pricing", e.ControlToken, nil, nil)
		mustProblem(t, st, hdr, obj, body, http.StatusNotFound, "")
	})

	t.Run("T2_F06_InboundWebhookMissingIdemOrSource", func(t *testing.T) {
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/webhooks/in/"+topo.SourceID, e.ControlToken,
			nil, map[string]any{"action": "queued"})
		mustProblem(t, st, hdr, obj, body, http.StatusBadRequest, "")

		st, hdr, body, obj = e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/webhooks/in/"+newID("src"), e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{"action": "queued"})
		mustProblem(t, st, hdr, obj, body, http.StatusNotFound, "")
	})

	t.Run("T2_F06_InboundWebhookInvalidBody400", func(t *testing.T) {
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/webhooks/in/"+topo.SourceID, e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, "{not-json")
		mustProblem(t, st, hdr, obj, body, http.StatusBadRequest, "")
	})
}
