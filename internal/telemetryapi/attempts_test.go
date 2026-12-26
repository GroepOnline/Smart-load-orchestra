package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
)

func seedAttempt(t *testing.T, entities *memEntities, id, jobID, systemID string, state domain.AttemptState) {
	t.Helper()
	now := time.Unix(1_700_000_000, 0).UTC()
	entities.put(t, domain.KindAttempt, domain.Attempt{
		Envelope: domain.Envelope{
			ID:            id,
			SchemaVersion: "1.0",
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		JobID:          jobID,
		SystemID:       systemID,
		FenceToken:     1,
		HandoffMode:    domain.HandoffJITEphemeral,
		IsolationClass: "container",
		EstimatedUnits: 10,
		State:          state,
	})
}

func TestListAttemptsFiltersActiveStates(t *testing.T) {
	svc, entities := env(t)
	svc.cfg.PageLimit = 10
	seedAttempt(t, entities, "att_01", "job_01", "sys_01", domain.AttemptOffered)
	seedAttempt(t, entities, "att_02", "job_02", "sys_02", domain.AttemptClaimed)
	seedAttempt(t, entities, "att_03", "job_03", "sys_03", domain.AttemptRunning)
	seedAttempt(t, entities, "att_04", "job_04", "sys_04", domain.AttemptReconciling)
	seedAttempt(t, entities, "att_05", "job_05", "sys_05", domain.AttemptSucceeded)
	seedAttempt(t, entities, "att_06", "job_06", "sys_06", domain.AttemptFailed)
	seedAttempt(t, entities, "att_07", "job_07", "sys_07", domain.AttemptCancelled)

	got, err := svc.ListAttempts(context.Background(), nil)
	if err != nil {
		t.Fatalf("ListAttempts: %v", err)
	}
	if got.Next != nil {
		t.Fatalf("expected nil next cursor, got %q", *got.Next)
	}
	want := []telemetryhttp.ActiveAttempt{
		{AttemptId: "att_01", JobId: "job_01", SystemId: "sys_01", State: telemetryhttp.ActiveAttemptStateOffered},
		{AttemptId: "att_02", JobId: "job_02", SystemId: "sys_02", State: telemetryhttp.ActiveAttemptStateClaimed},
		{AttemptId: "att_03", JobId: "job_03", SystemId: "sys_03", State: telemetryhttp.ActiveAttemptStateRunning},
		{AttemptId: "att_04", JobId: "job_04", SystemId: "sys_04", State: telemetryhttp.ActiveAttemptStateReconciling},
	}
	if len(got.Items) != len(want) {
		t.Fatalf("got %d active attempts, want %d: %+v", len(got.Items), len(want), got.Items)
	}
	for i := range want {
		if got.Items[i] != want[i] {
			t.Errorf("item[%d] = %+v, want %+v", i, got.Items[i], want[i])
		}
	}
}

func TestListAttemptsPaginationWithInterleavedTerminalStates(t *testing.T) {
	svc, entities := env(t)
	svc.cfg.PageLimit = 2

	seedAttempt(t, entities, "att_01", "job_01", "sys_01", domain.AttemptSucceeded)
	seedAttempt(t, entities, "att_02", "job_02", "sys_02", domain.AttemptRunning)
	seedAttempt(t, entities, "att_03", "job_03", "sys_03", domain.AttemptFailed)
	seedAttempt(t, entities, "att_04", "job_04", "sys_04", domain.AttemptClaimed)
	seedAttempt(t, entities, "att_05", "job_05", "sys_05", domain.AttemptCancelled)
	seedAttempt(t, entities, "att_06", "job_06", "sys_06", domain.AttemptOffered)
	seedAttempt(t, entities, "att_07", "job_07", "sys_07", domain.AttemptSucceeded)

	p1, err := svc.ListAttempts(context.Background(), nil)
	if err != nil {
		t.Fatalf("page 1: %v", err)
	}
	if len(p1.Items) != 2 || p1.Items[0].AttemptId != "att_02" || p1.Items[1].AttemptId != "att_04" {
		t.Fatalf("unexpected page 1 items: %+v", p1.Items)
	}
	if p1.Next == nil || *p1.Next != "att_04" {
		t.Fatalf("page 1 next cursor = %v, want att_04", p1.Next)
	}

	p2, err := svc.ListAttempts(context.Background(), p1.Next)
	if err != nil {
		t.Fatalf("page 2: %v", err)
	}
	if len(p2.Items) != 1 || p2.Items[0].AttemptId != "att_06" {
		t.Fatalf("unexpected page 2 items: %+v", p2.Items)
	}
	if p2.Next != nil {
		t.Fatalf("expected nil next cursor on final page, got %q", *p2.Next)
	}
}

type failingAttemptScanEntities struct {
	*memEntities
	err error
}

func (f failingAttemptScanEntities) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	if kind == domain.KindAttempt {
		return nil, "", f.err
	}
	return f.memEntities.Scan(ctx, kind, cursor, limit)
}

func TestListAttemptsEmptyAndErrors(t *testing.T) {
	svc, entities := env(t)

	empty, err := svc.ListAttempts(context.Background(), nil)
	if err != nil {
		t.Fatalf("empty ListAttempts: %v", err)
	}
	if empty.Items == nil || len(empty.Items) != 0 || empty.Next != nil {
		t.Fatalf("expected non-nil empty slice and nil cursor, got %+v", empty)
	}

	entities.items[domain.KindAttempt] = map[string]json.RawMessage{
		"att_bad": json.RawMessage(`{invalid`),
	}
	if _, err := svc.ListAttempts(context.Background(), nil); err == nil {
		t.Fatal("expected decode error for corrupt attempt json")
	}

	errScanFailed := errors.New("scan failed")
	svc.deps.Entities = failingAttemptScanEntities{memEntities: entities, err: errScanFailed}
	if _, err := svc.ListAttempts(context.Background(), nil); !errors.Is(err, errScanFailed) {
		t.Fatalf("expected %v, got %v", errScanFailed, err)
	}
}

func TestHTTPListAttemptsEndpoint(t *testing.T) {
	svc, entities := env(t)
	seedAttempt(t, entities, "att_01", "job_01", "sys_01", domain.AttemptRunning)
	seedAttempt(t, entities, "att_02", "job_02", "sys_02", domain.AttemptSucceeded)
	h := authedHandler(t, svc)

	rec := get(t, h, "/v1/telemetry/attempts")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/telemetry/attempts status=%d body=%s", rec.Code, rec.Body.String())
	}
	var resp telemetryhttp.ListAttempts200JSONResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(resp.Items) != 1 || resp.Items[0].AttemptId != "att_01" || resp.Items[0].SystemId != "sys_01" || resp.Items[0].JobId != "job_01" || resp.Items[0].State != telemetryhttp.ActiveAttemptStateRunning {
		t.Fatalf("unexpected response payload: %+v", resp)
	}
	if resp.NextCursor != nil {
		t.Fatalf("expected nil next_cursor, got %q", *resp.NextCursor)
	}

	// Unauthenticated request is rejected with 401.
	unauthReq := httptest.NewRequest(http.MethodGet, "/v1/telemetry/attempts", nil)
	unauthRec := httptest.NewRecorder()
	h.ServeHTTP(unauthRec, unauthReq)
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status=%d, want 401", unauthRec.Code)
	}

	// Missing control:read scope is rejected with 403.
	noReadAuth := auth.AuthenticatorFunc(func(ctx context.Context, r *http.Request, token string) (*auth.Principal, error) {
		return &auth.Principal{Subject: "writer", Scopes: []string{"control:write"}, Method: auth.MethodIntrospection}, nil
	})
	restrictedHandler, err := NewHandler(svc, noReadAuth, telemetry.Config{}, controlhttp.ScopePolicy{
		Read: []string{"control:read"}, Write: []string{"control:write"}, Approve: []string{"control:approve"},
	})
	if err != nil {
		t.Fatal(err)
	}
	forbidRec := get(t, restrictedHandler, "/v1/telemetry/attempts")
	if forbidRec.Code != http.StatusForbidden {
		t.Fatalf("missing read scope status=%d, want 403", forbidRec.Code)
	}

	// Invalid cursor (redisstore.ErrBadInput) maps to 400 ERR_BAD_REQUEST.
	svc.deps.Entities = failingAttemptScanEntities{memEntities: entities, err: redisstore.ErrBadInput}
	badRec := get(t, h, "/v1/telemetry/attempts?cursor=%7Bbad%7D")
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("invalid cursor status=%d, want 400, body=%s", badRec.Code, badRec.Body.String())
	}
	var badProb problem.Problem
	if err := json.Unmarshal(badRec.Body.Bytes(), &badProb); err != nil {
		t.Fatalf("decode bad-request problem: %v", err)
	}
	if badProb.Code != "ERR_BAD_REQUEST" || badProb.Status != http.StatusBadRequest {
		t.Fatalf("unexpected bad-request problem: %+v", badProb)
	}

	// Store failure maps to 500 Problem Details.
	svc.deps.Entities = failingAttemptScanEntities{memEntities: entities, err: errors.New("backend down")}
	errRec := get(t, h, "/v1/telemetry/attempts")
	if errRec.Code != http.StatusInternalServerError {
		t.Fatalf("store error status=%d, want 500", errRec.Code)
	}
}
