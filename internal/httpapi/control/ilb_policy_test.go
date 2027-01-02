package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/authz"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
	sdkcontrol "github.com/GroepOnline/Smart-load-orchestra/pkg/sdk/control"
)

type stubILBPolicyService struct {
	lastOpts         controlsvc.MutateOptions
	lastStageReq     controlsvc.StageShadowILBPolicyRequest
	lastCanaryReq    controlsvc.ConfigureILBCanaryRequest
	lastGuardReq     controlsvc.UpdateILBSLOGuardrailsRequest
	lastPromote      controlsvc.PromoteShadowILBPolicyRequest
	lastAutoresearch controlsvc.RunILBAutoresearchRequest
	autoresearchResp controlsvc.RunILBAutoresearchResponse
	status           controlsvc.ILBPolicyStatus
	rev              int64
	err              error
}

func (s *stubILBPolicyService) GetILBPolicyStatus(context.Context) (controlsvc.ILBPolicyStatus, int64, error) {
	return s.status, s.rev, s.err
}

func (s *stubILBPolicyService) StageShadowILBPolicy(_ context.Context, opts controlsvc.MutateOptions, req controlsvc.StageShadowILBPolicyRequest) (controlsvc.ILBPolicyStatus, int64, error) {
	s.lastOpts = opts
	s.lastStageReq = req
	return s.status, s.rev, s.err
}

func (s *stubILBPolicyService) ConfigureILBCanary(_ context.Context, opts controlsvc.MutateOptions, req controlsvc.ConfigureILBCanaryRequest) (controlsvc.ILBPolicyStatus, int64, error) {
	s.lastOpts = opts
	s.lastCanaryReq = req
	return s.status, s.rev, s.err
}

func (s *stubILBPolicyService) UpdateILBSLOGuardrails(_ context.Context, opts controlsvc.MutateOptions, req controlsvc.UpdateILBSLOGuardrailsRequest) (controlsvc.ILBPolicyStatus, int64, error) {
	s.lastOpts = opts
	s.lastGuardReq = req
	return s.status, s.rev, s.err
}

func (s *stubILBPolicyService) PromoteShadowILBPolicy(_ context.Context, opts controlsvc.MutateOptions, req controlsvc.PromoteShadowILBPolicyRequest) (controlsvc.ILBPolicyStatus, int64, error) {
	s.lastOpts = opts
	s.lastPromote = req
	return s.status, s.rev, s.err
}

func (s *stubILBPolicyService) RollbackILBPolicy(_ context.Context, opts controlsvc.MutateOptions) (controlsvc.ILBPolicyStatus, int64, error) {
	s.lastOpts = opts
	return s.status, s.rev, s.err
}

func (s *stubILBPolicyService) TriggerILBAutoresearch(_ context.Context, opts controlsvc.MutateOptions, req controlsvc.RunILBAutoresearchRequest) (controlsvc.RunILBAutoresearchResponse, int64, error) {
	s.lastOpts = opts
	s.lastAutoresearch = req
	return s.autoresearchResp, s.rev, s.err
}

func newTestStrictILBHandler(stub *stubILBPolicyService) http.Handler {
	return NewStrictHTTPHandler(&Transport{
		ILBPolicyTransport: NewILBPolicyTransport(stub),
	})
}

func TestILBPolicyStrictRouterAndScopes(t *testing.T) {
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	syncedAt := now
	stub := &stubILBPolicyService{
		rev: 7,
		status: controlsvc.ILBPolicyStatus{
			PolicyRevision: 7,
			ActiveRevision: 7,
			ActiveDigest:   "abc123",
			ActivePolicy:   ilbsim.DefaultPolicy(),
			SyncStatus: controlsvc.ILBSyncStatus{
				StateRevision:   7,
				LastSyncedAt:    &syncedAt,
				SyncSource:      "pubsub",
				PubSubConnected: true,
			},
		},
	}
	handler := newTestStrictILBHandler(stub)

	// Verify scope policy permits write/read on GET /v1/control/policy/ilb and requires write on mutations.
	policy := authz.ScopePolicy{
		Read:        []string{"control:read"},
		Write:       []string{"control:write"},
		Approve:     []string{"control:approve"},
		LeaseWrite:  []string{"control:lease"},
		WorkerLease: []string{"control:worker"},
	}
	getScopes := authz.RequiredScopes(policy, httptest.NewRequest(http.MethodGet, "/v1/control/policy/ilb", nil))
	if !authz.HasAnyScope([]string{"control:write"}, getScopes) || !authz.HasAnyScope([]string{"control:read"}, getScopes) {
		t.Fatalf("expected GET /v1/control/policy/ilb to allow read and write scopes, got %v", getScopes)
	}
	for _, tc := range []struct{ method, path string }{
		{http.MethodPut, "/v1/control/policy/ilb/shadow"},
		{http.MethodPut, "/v1/control/policy/ilb/canary"},
		{http.MethodPut, "/v1/control/policy/ilb/guardrails"},
		{http.MethodPost, "/v1/control/policy/ilb/promote"},
		{http.MethodPost, "/v1/control/policy/ilb/rollback"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		if !authz.HasAnyScope([]string{"control:write"}, authz.RequiredScopes(policy, req)) {
			t.Fatalf("expected %s %s to require write scope", tc.method, tc.path)
		}
	}

	// Verify GET /v1/control/policy/ilb returns ETag and status JSON.
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/control/policy/ilb", nil))
	if rec.Code != http.StatusOK || rec.Header().Get("ETag") != `"rev-7"` {
		t.Fatalf("GET status=%d etag=%q body=%s", rec.Code, rec.Header().Get("ETag"), rec.Body.String())
	}
	var decoded controlsvc.ILBPolicyStatus
	if err := json.Unmarshal(rec.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if decoded.PolicyRevision != 7 || !decoded.SyncStatus.PubSubConnected || decoded.SyncStatus.LastSyncedAt == nil || !decoded.SyncStatus.LastSyncedAt.Equal(now) {
		t.Fatalf("unexpected decoded status: %+v", decoded)
	}

	// Missing If-Match returns 428 Precondition Required via RFC 9457.
	rec428 := httptest.NewRecorder()
	handler.ServeHTTP(rec428, httptest.NewRequest(http.MethodPost, "/v1/control/policy/ilb/rollback", nil))
	if rec428.Code != http.StatusPreconditionRequired {
		t.Fatalf("expected 428 without If-Match, got %d body=%s", rec428.Code, rec428.Body.String())
	}

	// Empty body on POST /v1/control/policy/ilb/promote succeeds.
	promoteReq := httptest.NewRequest(http.MethodPost, "/v1/control/policy/ilb/promote?dry_run=true", nil)
	promoteReq.Header.Set("If-Match", `"rev-7"`)
	recPromote := httptest.NewRecorder()
	handler.ServeHTTP(recPromote, promoteReq)
	if recPromote.Code != http.StatusOK || !stub.lastOpts.DryRun || stub.lastOpts.Precondition.IfMatch == nil || *stub.lastOpts.Precondition.IfMatch != `"rev-7"` {
		t.Fatalf("promote failed: code=%d opts=%+v body=%s", recPromote.Code, stub.lastOpts, recPromote.Body.String())
	}

	// Verify auth middleware + strict handler rejects unauthenticated requests.
	authed := auth.RequireAuthentication(auth.AuthenticatorFunc(func(context.Context, *http.Request, string) (*auth.Principal, error) {
		return nil, domain.ErrValidation
	}), handler)
	unauthRec := httptest.NewRecorder()
	authed.ServeHTTP(unauthRec, httptest.NewRequest(http.MethodGet, "/v1/control/policy/ilb", nil))
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated request, got %d", unauthRec.Code)
	}
}

func TestILBPolicyGoSDKContract(t *testing.T) {
	stub := &stubILBPolicyService{
		rev: 4,
		status: controlsvc.ILBPolicyStatus{
			PolicyRevision:  4,
			ActiveRevision:  4,
			ActiveDigest:    "digest-4",
			ActivePolicy:    ilbsim.DefaultPolicy(),
			CanaryWeightPct: 25,
			SLOGuardrails:   controlsvc.ILBSLOGuardrails{Enabled: true, MaxErrorRatePct: 5},
			SyncStatus:      controlsvc.ILBSyncStatus{StateRevision: 4, PubSubConnected: true},
		},
	}
	srv := httptest.NewServer(newTestStrictILBHandler(stub))
	defer srv.Close()

	client, err := sdkcontrol.NewClientWithResponses(srv.URL)
	if err != nil {
		t.Fatalf("new sdk client: %v", err)
	}
	ctx := context.Background()
	dryRun := true
	ifMatch := `"rev-4"`

	getResp, err := client.GetILBPolicyStatusWithResponse(ctx)
	if err != nil || getResp.JSON200 == nil || getResp.HTTPResponse.Header.Get("ETag") != ifMatch {
		t.Fatalf("GetILBPolicyStatusWithResponse err=%v status=%v", err, getResp)
	}

	minObs := int64(20)
	stageResp, err := client.StageShadowILBPolicyWithResponse(ctx, &sdkcontrol.StageShadowILBPolicyParams{
		IfMatch: ifMatch,
		DryRun:  &dryRun,
	}, sdkcontrol.StageShadowILBPolicyJSONRequestBody{
		Policy:          sdkcontrol.PolicyConfig{},
		MinObservations: &minObs,
	})
	if err != nil || stageResp.JSON200 == nil || !stub.lastOpts.DryRun || stub.lastStageReq.MinObservations != 20 {
		t.Fatalf("StageShadowILBPolicyWithResponse err=%v opts=%+v req=%+v", err, stub.lastOpts, stub.lastStageReq)
	}

	canaryResp, err := client.ConfigureILBCanaryWithResponse(ctx, &sdkcontrol.ConfigureILBCanaryParams{
		IfMatch: ifMatch,
	}, sdkcontrol.ConfigureILBCanaryJSONRequestBody{CanaryWeightPct: 25})
	if err != nil || canaryResp.JSON200 == nil || stub.lastCanaryReq.CanaryWeightPct != 25 {
		t.Fatalf("ConfigureILBCanaryWithResponse err=%v req=%+v", err, stub.lastCanaryReq)
	}

	maxErrRate := 5.0
	guardResp, err := client.UpdateILBSLOGuardrailsWithResponse(ctx, &sdkcontrol.UpdateILBSLOGuardrailsParams{
		IfMatch: ifMatch,
	}, sdkcontrol.UpdateILBSLOGuardrailsJSONRequestBody{
		SloGuardrails: sdkcontrol.ILBSLOGuardrails{Enabled: true, MaxErrorRatePct: &maxErrRate},
	})
	if err != nil || guardResp.JSON200 == nil || !stub.lastGuardReq.SLOGuardrails.Enabled {
		t.Fatalf("UpdateILBSLOGuardrailsWithResponse err=%v req=%+v", err, stub.lastGuardReq)
	}

	promoteResp, err := client.PromoteShadowILBPolicyWithResponse(ctx, &sdkcontrol.PromoteShadowILBPolicyParams{
		IfMatch: ifMatch,
	}, sdkcontrol.PromoteShadowILBPolicyJSONRequestBody{MinObservations: &minObs})
	if err != nil || promoteResp.JSON200 == nil || stub.lastPromote.MinObservations != 20 {
		t.Fatalf("PromoteShadowILBPolicyWithResponse err=%v req=%+v", err, stub.lastPromote)
	}

	rollbackResp, err := client.RollbackILBPolicyWithResponse(ctx, &sdkcontrol.RollbackILBPolicyParams{
		IfMatch: ifMatch,
	})
	if err != nil || rollbackResp.JSON200 == nil {
		t.Fatalf("RollbackILBPolicyWithResponse err=%v", err)
	}

	// Verify service error propagation through RFC 9457.
	stub.err = &controlsvc.ControlError{
		Code:       controlsvc.ErrCodePreconditionFailed,
		StatusHint: http.StatusPreconditionFailed,
		Title:      "Precondition Failed",
		Detail:     "policy revision 5 != 4",
		Err:        errors.New("stale"),
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPut, "/v1/control/policy/ilb/canary", bytes.NewBufferString(`{"canary_weight_pct":10}`))
	req.Header.Set("If-Match", ifMatch)
	newTestStrictILBHandler(stub).ServeHTTP(rec, req)
	if rec.Code != http.StatusPreconditionFailed {
		t.Fatalf("expected 412, got %d body=%s", rec.Code, rec.Body.String())
	}
}

func TestILBPolicyMutationsRejectTrailingJSON(t *testing.T) {
	stub := &stubILBPolicyService{status: controlsvc.ILBPolicyStatus{PolicyRevision: 4}, rev: 4}
	handler := newTestStrictILBHandler(stub)
	for _, tc := range []struct {
		name   string
		method string
		path   string
		body   string
	}{
		{name: "shadow", method: http.MethodPut, path: "/v1/control/policy/ilb/shadow", body: `{"policy":{}}{"extra":1}`},
		{name: "canary", method: http.MethodPut, path: "/v1/control/policy/ilb/canary", body: `{"canary_weight_pct":10}{"extra":1}`},
		{name: "guardrails", method: http.MethodPut, path: "/v1/control/policy/ilb/guardrails", body: `{"slo_guardrails":{"enabled":true}}{"extra":1}`},
		{name: "promote", method: http.MethodPost, path: "/v1/control/policy/ilb/promote", body: `{"min_observations":10}{"extra":1}`},
		{name: "rollback", method: http.MethodPost, path: "/v1/control/policy/ilb/rollback", body: `{}{"extra":1}`},
		{name: "autoresearch", method: http.MethodPost, path: "/v1/control/policy/ilb/autoresearch", body: `{"dry_run":true}{"extra":1}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(tc.method, tc.path, bytes.NewBufferString(tc.body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("If-Match", `"rev-4"`)
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("%s: expected 400 for trailing JSON, got %d body=%s", tc.name, rec.Code, rec.Body.String())
			}
		})
	}
}

func TestRunILBAutoresearchEndpointAndScopes(t *testing.T) {
	completedAt := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	stub := &stubILBPolicyService{
		rev: 9,
		autoresearchResp: controlsvc.RunILBAutoresearchResponse{
			DryRun:          true,
			TriggerSource:   "manual",
			Outcome:         "dry_run",
			ExportedRecords: 14,
			IterationsRun:   8,
			KeptCount:       2,
			BaselineScore:   3.2,
			BestScore:       2.4,
			ScoreDelta:      -0.8,
			Staged:          false,
			CandidateDigest: "deadbeef1234",
			CompletedAt:     completedAt,
			PolicyRevision:  9,
		},
	}
	scoped := authz.RequireScopeAuthorization(authz.ScopePolicy{
		Read:  []string{"control:read"},
		Write: []string{"control:write"},
	}, newTestStrictILBHandler(stub))

	// Read-only scope must be forbidden (403).
	roRec := httptest.NewRecorder()
	roReq := httptest.NewRequest(http.MethodPost, "/v1/control/policy/ilb/autoresearch?dry_run=true", nil)
	roReq = roReq.WithContext(auth.WithPrincipal(roReq.Context(), &auth.Principal{Subject: "reader", Scopes: []string{"control:read"}}))
	scoped.ServeHTTP(roRec, roReq)
	if roRec.Code != http.StatusForbidden {
		t.Fatalf("read-only POST autoresearch status = %d, want 403", roRec.Code)
	}

	// Write scope with body dry_run=true succeeds without If-Match.
	dryRec := httptest.NewRecorder()
	dryReq := httptest.NewRequest(http.MethodPost, "/v1/control/policy/ilb/autoresearch", bytes.NewBufferString(`{"dry_run":true}`))
	dryReq.Header.Set("Content-Type", "application/json")
	dryReq = dryReq.WithContext(auth.WithPrincipal(dryReq.Context(), &auth.Principal{Subject: "writer", Scopes: []string{"control:write"}}))
	scoped.ServeHTTP(dryRec, dryReq)
	if dryRec.Code != http.StatusOK {
		t.Fatalf("dry-run POST autoresearch status = %d body=%s", dryRec.Code, dryRec.Body.String())
	}
	if !stub.lastAutoresearch.DryRun || dryRec.Header().Get("ETag") != `"rev-9"` {
		t.Fatalf("unexpected dry-run result: req=%+v etag=%q", stub.lastAutoresearch, dryRec.Header().Get("ETag"))
	}

	// Write scope live request forwards If-Match header.
	liveRec := httptest.NewRecorder()
	liveReq := httptest.NewRequest(http.MethodPost, "/v1/control/policy/ilb/autoresearch", nil)
	liveReq.Header.Set("If-Match", `"rev-9"`)
	liveReq = liveReq.WithContext(auth.WithPrincipal(liveReq.Context(), &auth.Principal{Subject: "writer", Scopes: []string{"control:write"}}))
	scoped.ServeHTTP(liveRec, liveReq)
	if liveRec.Code != http.StatusOK {
		t.Fatalf("live POST autoresearch status = %d body=%s", liveRec.Code, liveRec.Body.String())
	}
	if stub.lastOpts.Precondition.IfMatch == nil || *stub.lastOpts.Precondition.IfMatch != `"rev-9"` {
		t.Fatalf("expected If-Match forwarded, got %+v", stub.lastOpts.Precondition)
	}
}
