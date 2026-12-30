package control

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/authz"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

func TestILBPolicyHTTPStagePromoteRollback(t *testing.T) {
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	req := httptest.NewRequest(http.MethodPut, "/v1/control/policy/ilb/shadow?dry_run=true", bytes.NewBufferString(`{}`))
	req.Header.Set("If-Match", `"rev-1"`)
	opts := ilbPolicyMutateOptions(req)
	if !opts.DryRun || opts.Precondition.IfMatch == nil || *opts.Precondition.IfMatch != `"rev-1"` {
		t.Fatalf("unexpected opts: %+v", opts)
	}

	// Verify scope policy permits write/read on GET /v1/control/policy/ilb.
	policy := authz.ScopePolicy{
		Read:        []string{"control:read"},
		Write:       []string{"control:write"},
		Approve:     []string{"control:approve"},
		LeaseWrite:  []string{"control:lease"},
		WorkerLease: []string{"control:worker"},
	}
	getReq := httptest.NewRequest(http.MethodGet, "/v1/control/policy/ilb", nil)
	scopes := authz.RequiredScopes(policy, getReq)
	if !authz.HasAnyScope([]string{"control:write"}, scopes) || !authz.HasAnyScope([]string{"control:read"}, scopes) {
		t.Fatalf("expected GET /v1/control/policy/ilb to allow read and write scopes, got %v", scopes)
	}
	putReq := httptest.NewRequest(http.MethodPut, "/v1/control/policy/ilb/shadow", nil)
	if !authz.HasAnyScope([]string{"control:write"}, authz.RequiredScopes(policy, putReq)) {
		t.Fatalf("expected PUT /v1/control/policy/ilb/shadow to require write scope")
	}
	canaryReq := httptest.NewRequest(http.MethodPut, "/v1/control/policy/ilb/canary", nil)
	if !authz.HasAnyScope([]string{"control:write"}, authz.RequiredScopes(policy, canaryReq)) {
		t.Fatalf("expected PUT /v1/control/policy/ilb/canary to require write scope")
	}
	guardrailsReq := httptest.NewRequest(http.MethodPut, "/v1/control/policy/ilb/guardrails", nil)
	if !authz.HasAnyScope([]string{"control:write"}, authz.RequiredScopes(policy, guardrailsReq)) {
		t.Fatalf("expected PUT /v1/control/policy/ilb/guardrails to require write scope")
	}

	// Verify decodeSingleJSONBody parses canary and guardrails requests.
	var canaryBody controlsvc.ConfigureILBCanaryRequest
	if err := decodeSingleJSONBody(httptest.NewRequest(http.MethodPut, "/v1/control/policy/ilb/canary", bytes.NewBufferString(`{"canary_weight_pct":25}`)), &canaryBody, false); err != nil || canaryBody.CanaryWeightPct != 25 {
		t.Fatalf("decode canary request failed: body=%+v err=%v", canaryBody, err)
	}
	var guardrailsBody controlsvc.UpdateILBSLOGuardrailsRequest
	if err := decodeSingleJSONBody(httptest.NewRequest(http.MethodPut, "/v1/control/policy/ilb/guardrails", bytes.NewBufferString(`{"slo_guardrails":{"enabled":true,"max_error_rate_pct":5}}`)), &guardrailsBody, false); err != nil || !guardrailsBody.SLOGuardrails.Enabled {
		t.Fatalf("decode guardrails request failed: body=%+v err=%v", guardrailsBody, err)
	}

	// Verify decodeSingleJSONBody handles empty body when allowed and rejects when disallowed.
	var emptyPromote controlsvc.PromoteShadowILBPolicyRequest
	if err := decodeSingleJSONBody(httptest.NewRequest(http.MethodPost, "/v1/control/policy/ilb/promote", nil), &emptyPromote, true); err != nil {
		t.Fatalf("allowEmpty=true failed: %v", err)
	}
	if err := decodeSingleJSONBody(httptest.NewRequest(http.MethodPut, "/v1/control/policy/ilb/shadow", nil), &emptyPromote, false); err == nil {
		t.Fatal("expected error for empty body when allowEmpty=false")
	}

	// Verify writeILBPolicyJSON sets ETag and JSON payload including cluster sync metadata.
	rec := httptest.NewRecorder()
	syncedAt := now
	writeILBPolicyJSON(rec, 7, controlsvc.ILBPolicyStatus{
		PolicyRevision: 7,
		SyncStatus: controlsvc.ILBSyncStatus{
			StateRevision: 7,
			LastSyncedAt:  &syncedAt,
			SyncSource:    "pubsub",
		},
		ActivePolicy: ilbsim.DefaultPolicy(),
	})
	if rec.Code != http.StatusOK || rec.Header().Get("ETag") != `"rev-7"` {
		t.Fatalf("unexpected response code=%d etag=%q", rec.Code, rec.Header().Get("ETag"))
	}
	var decoded controlsvc.ILBPolicyStatus
	if err := json.Unmarshal(rec.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if decoded.PolicyRevision != 7 || decoded.SyncStatus.StateRevision != 7 || decoded.SyncStatus.LastSyncedAt == nil || !decoded.SyncStatus.LastSyncedAt.Equal(now) {
		t.Fatalf("decoded status=%+v, want PolicyRevision=7 SyncStatus.StateRevision=7 SyncStatus.LastSyncedAt=%s", decoded, now)
	}

	// Verify auth middleware + mountILBPolicyRoutes rejects unauthenticated requests.
	authed := auth.RequireAuthentication(auth.AuthenticatorFunc(func(context.Context, *http.Request, string) (*auth.Principal, error) {
		return nil, domain.ErrValidation
	}), mountILBPolicyRoutes(nil, http.NotFoundHandler()))
	unauthRec := httptest.NewRecorder()
	authed.ServeHTTP(unauthRec, httptest.NewRequest(http.MethodGet, "/v1/control/policy/ilb", nil))
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated request, got %d (now=%s)", unauthRec.Code, now)
	}
}
