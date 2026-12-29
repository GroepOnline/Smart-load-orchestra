package control

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

type stubILBPolicySvc struct {
	rev       int64
	lastDry   bool
	lastMatch string
	lastCand  ilb.PolicyConfig
	lastGate  controlsvc.ILBPromotionGate
}

func (s *stubILBPolicySvc) GetILBPolicyStatus(_ context.Context) (controlsvc.ILBPolicyStatus, int64, error) {
	return controlsvc.ILBPolicyStatus{PolicyID: "pol_01", PolicyRevision: s.rev, ActiveRevision: 1}, s.rev, nil
}

func (s *stubILBPolicySvc) StageShadowILBPolicy(_ context.Context, opts controlsvc.MutateOptions, cand ilb.PolicyConfig) (controlsvc.ILBPolicyStatus, int64, error) {
	s.lastDry = opts.DryRun
	if opts.Precondition.IfMatch != nil {
		s.lastMatch = *opts.Precondition.IfMatch
	}
	s.lastCand = cand
	if !opts.DryRun {
		s.rev++
	}
	return controlsvc.ILBPolicyStatus{PolicyID: "pol_01", PolicyRevision: s.rev, Shadow: &cand}, s.rev, nil
}

func (s *stubILBPolicySvc) PromoteShadowILBPolicy(_ context.Context, opts controlsvc.MutateOptions, gate controlsvc.ILBPromotionGate) (controlsvc.ILBPolicyStatus, int64, error) {
	s.lastDry = opts.DryRun
	s.lastGate = gate
	if !opts.DryRun {
		s.rev++
	}
	return controlsvc.ILBPolicyStatus{PolicyID: "pol_01", PolicyRevision: s.rev, ActiveRevision: 2}, s.rev, nil
}

func (s *stubILBPolicySvc) RollbackILBPolicy(_ context.Context, opts controlsvc.MutateOptions) (controlsvc.ILBPolicyStatus, int64, error) {
	s.lastDry = opts.DryRun
	if !opts.DryRun {
		s.rev++
	}
	return controlsvc.ILBPolicyStatus{PolicyID: "pol_01", PolicyRevision: s.rev, ActiveRevision: 3}, s.rev, nil
}

func TestILBPolicyHTTPRoutes(t *testing.T) {
	t.Parallel()
	stub := &stubILBPolicySvc{rev: 1}
	mux := http.NewServeMux()
	mountILBPolicyRoutes(mux, stub)
	scoped := RequireScopeAuthorization(ScopePolicy{
		Read: []string{"control:read"}, Write: []string{"control:write"}, Approve: []string{"control:approve"},
	}, mux)
	handler := auth.RequireAuthentication(auth.AuthenticatorFunc(func(context.Context, *http.Request, string) (*auth.Principal, error) {
		return &auth.Principal{Subject: "op", Scopes: []string{"control:write"}}, nil
	}), scoped)

	// GET /v1/control/policy/ilb returns ETag and 200 (also accessible with write scope).
	req := httptest.NewRequest(http.MethodGet, "/v1/control/policy/ilb", nil)
	req.Header.Set("Authorization", "Bearer tok")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("ETag") != `"rev-1"` {
		t.Fatalf("GET status=%d etag=%q body=%s", rec.Code, rec.Header().Get("ETag"), rec.Body.String())
	}

	// PUT without If-Match must return 428.
	body := `{"ewma_decay":0.85,"peak_decay":0.95,"ucb1_mu":0.7,"discount_gamma":0.97,"weights":{"fit":0.5,"load":1,"pressure":1.5,"latency":2,"health":1,"cost":0.5},"psi_limits":{"cpu_avg10":80000000,"memory_avg10":85000000,"io_avg10":90000000,"max_age_ms":5000},"max_error_streak":3,"error_streak_cooldown_ms":3000,"latency_saturation_ms":500,"cost_saturation_units":1000,"fit_saturation":2,"tier_hysteresis":0.05,"top_k_per_budget":2,"max_burst_starts_per_minute":60,"min_estimated_units":1}`
	req = httptest.NewRequest(http.MethodPut, "/v1/control/policy/ilb/shadow", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer tok")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusPreconditionRequired {
		t.Fatalf("PUT missing If-Match status=%d, want 428", rec.Code)
	}

	// PUT with If-Match and ?dry_run=true returns 200 without advancing rev.
	req = httptest.NewRequest(http.MethodPut, "/v1/control/policy/ilb/shadow?dry_run=true", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("If-Match", `"rev-1"`)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !stub.lastDry || stub.rev != 1 {
		t.Fatalf("PUT dry_run status=%d dry=%t rev=%d", rec.Code, stub.lastDry, stub.rev)
	}

	// PUT live stage advances rev to 2.
	req = httptest.NewRequest(http.MethodPut, "/v1/control/policy/ilb/shadow", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("If-Match", `"rev-1"`)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("ETag") != `"rev-2"` {
		t.Fatalf("PUT stage status=%d etag=%q", rec.Code, rec.Header().Get("ETag"))
	}

	// POST promote with gate body.
	req = httptest.NewRequest(http.MethodPost, "/v1/control/policy/ilb/promote", strings.NewReader(`{"min_evaluations":5,"min_observation_sec":60}`))
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("If-Match", `"rev-2"`)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || stub.lastGate.MinEvaluations != 5 || rec.Header().Get("ETag") != `"rev-3"` {
		t.Fatalf("POST promote status=%d gate=%+v etag=%q", rec.Code, stub.lastGate, rec.Header().Get("ETag"))
	}

	// POST rollback.
	req = httptest.NewRequest(http.MethodPost, "/v1/control/policy/ilb/rollback", nil)
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("If-Match", `"rev-3"`)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("ETag") != `"rev-4"` {
		t.Fatalf("POST rollback status=%d etag=%q", rec.Code, rec.Header().Get("ETag"))
	}
	var out controlsvc.ILBPolicyStatus
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || out.ActiveRevision != 3 {
		t.Fatalf("decode rollback body=%s err=%v", rec.Body.String(), err)
	}
}
