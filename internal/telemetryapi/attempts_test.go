package telemetryapi

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
)

func putAttempt(t *testing.T, entities *memEntities, id, jobID, systemID string, state domain.AttemptState) {
	t.Helper()
	now := time.UnixMilli(1700000000000).UTC()
	entities.put(t, domain.KindAttempt, domain.Attempt{
		Envelope: domain.Envelope{
			ID:            id,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		JobID:            jobID,
		SystemID:         systemID,
		FenceToken:       1,
		LeaseExpiresAtMs: now.Add(time.Minute).UnixMilli(),
		HandoffMode:      domain.HandoffJITEphemeral,
		IsolationClass:   "container",
		EstimatedUnits:   1,
		State:            state,
	})
}

func TestListAttemptsFiltersActiveStatesAndPaginates(t *testing.T) {
	svc, entities := env(t)
	svc.cfg.PageLimit = 2

	putAttempt(t, entities, "att_01", "job_01", "sys_01", domain.AttemptSucceeded)
	putAttempt(t, entities, "att_02", "job_02", "sys_02", domain.AttemptFailed)
	putAttempt(t, entities, "att_03", "job_03", "sys_03", domain.AttemptOffered)
	putAttempt(t, entities, "att_04", "job_04", "sys_04", domain.AttemptCancelled)
	putAttempt(t, entities, "att_05", "job_05", "sys_05", domain.AttemptClaimed)
	putAttempt(t, entities, "att_06", "job_06", "sys_06", domain.AttemptRunning)
	putAttempt(t, entities, "att_07", "job_07", "sys_07", domain.AttemptReconciling)
	putAttempt(t, entities, "att_08", "job_08", "sys_08", domain.AttemptSucceeded)

	ctx := context.Background()
	p1, err := svc.ListAttempts(ctx, nil)
	if err != nil {
		t.Fatalf("page 1: %v", err)
	}
	if len(p1.Items) != 2 {
		t.Fatalf("page 1 len = %d; want 2 (%+v)", len(p1.Items), p1.Items)
	}
	if p1.Items[0] != (telemetryhttp.ActiveAttempt{
		AttemptId: "att_03", JobId: "job_03", SystemId: "sys_03", State: telemetryhttp.ActiveAttemptStateOffered,
	}) {
		t.Fatalf("page 1[0] = %+v", p1.Items[0])
	}
	if p1.Items[1] != (telemetryhttp.ActiveAttempt{
		AttemptId: "att_05", JobId: "job_05", SystemId: "sys_05", State: telemetryhttp.ActiveAttemptStateClaimed,
	}) {
		t.Fatalf("page 1[1] = %+v", p1.Items[1])
	}
	if p1.Next == nil || *p1.Next != "att_05" {
		t.Fatalf("page 1 next = %v; want att_05", p1.Next)
	}

	p2, err := svc.ListAttempts(ctx, p1.Next)
	if err != nil {
		t.Fatalf("page 2: %v", err)
	}
	if len(p2.Items) != 2 {
		t.Fatalf("page 2 len = %d; want 2 (%+v)", len(p2.Items), p2.Items)
	}
	if p2.Items[0] != (telemetryhttp.ActiveAttempt{
		AttemptId: "att_06", JobId: "job_06", SystemId: "sys_06", State: telemetryhttp.ActiveAttemptStateRunning,
	}) {
		t.Fatalf("page 2[0] = %+v", p2.Items[0])
	}
	if p2.Items[1] != (telemetryhttp.ActiveAttempt{
		AttemptId: "att_07", JobId: "job_07", SystemId: "sys_07", State: telemetryhttp.ActiveAttemptStateReconciling,
	}) {
		t.Fatalf("page 2[1] = %+v", p2.Items[1])
	}
	if p2.Next == nil || *p2.Next != "att_07" {
		t.Fatalf("page 2 next = %v; want att_07", p2.Next)
	}

	p3, err := svc.ListAttempts(ctx, p2.Next)
	if err != nil {
		t.Fatalf("page 3: %v", err)
	}
	if len(p3.Items) != 0 || p3.Next != nil {
		t.Fatalf("page 3 = %+v; want empty with nil next", p3)
	}
}

func TestHTTPListAttemptsReturnsActivePlacements(t *testing.T) {
	svc, entities := env(t)
	svc.cfg.PageLimit = 10
	putAttempt(t, entities, "att_active_1", "job_1", "sys_busy_1", domain.AttemptRunning)
	putAttempt(t, entities, "att_active_2", "job_2", "sys_busy_2", domain.AttemptReconciling)
	putAttempt(t, entities, "att_done_1", "job_3", "sys_idle_1", domain.AttemptSucceeded)

	h := authedHandler(t, svc)
	rec := get(t, h, "/v1/telemetry/attempts")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/telemetry/attempts status=%d body=%s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Items      []telemetryhttp.ActiveAttempt `json:"items"`
		NextCursor *string                       `json:"next_cursor"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(resp.Items) != 2 {
		t.Fatalf("items len = %d; want 2 (%+v)", len(resp.Items), resp.Items)
	}
	if resp.Items[0].SystemId != "sys_busy_1" || resp.Items[0].State != telemetryhttp.ActiveAttemptStateRunning {
		t.Fatalf("item[0] = %+v", resp.Items[0])
	}
	if resp.Items[1].SystemId != "sys_busy_2" || resp.Items[1].State != telemetryhttp.ActiveAttemptStateReconciling {
		t.Fatalf("item[1] = %+v", resp.Items[1])
	}
	if resp.NextCursor != nil {
		t.Fatalf("next_cursor = %v; want nil", *resp.NextCursor)
	}
}
