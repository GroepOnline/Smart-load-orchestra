package control

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/authz"
)

func testWAFConfig(now func() time.Time) WAFConfig {
	return WAFConfig{MaxBodyBytes: 4096, RateLimitRequests: 100, RateLimitWindow: time.Minute, MaxEntries: 1024, Now: now}
}

func testControlChain(t *testing.T, cfg WAFConfig) (http.Handler, *customStubService) {
	t.Helper()
	stub := &customStubService{}
	strictTransport := &Transport{CustomTransport: NewCustomTransport(stub, 20)}
	core := NewStrictHTTPHandler(strictTransport)
	scoped := authz.RequireScopeAuthorization(authz.ScopePolicy{
		Read: []string{"control:read"}, Write: []string{"control:write"}, Approve: []string{"control:approve"},
	}, core)
	authed := auth.RequireAuthentication(auth.AuthenticatorFunc(func(context.Context, *http.Request, string) (*auth.Principal, error) {
		return &auth.Principal{Subject: "subject", Scopes: []string{"control:read", "control:write", "control:approve"}}, nil
	}), scoped)
	handler, err := NewWAFMiddleware(cfg, authed)
	if err != nil {
		t.Fatal(err)
	}
	return handler, stub
}

func TestControlHTTPRoundTripThroughWAFAuthAndStrictServer(t *testing.T) {
	now := time.Date(2026, 11, 28, 2, 0, 0, 0, time.UTC)
	handler, _ := testControlChain(t, testWAFConfig(func() time.Time { return now }))
	req := httptest.NewRequest(http.MethodGet, "/v1/control/meta/capabilities", nil)
	req.Header.Set("Authorization", "Bearer token")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var body Capabilities
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.SchemaCount != 20 || len(body.Planes) != 1 || body.Planes[0] != "control" {
		t.Fatalf("body=%+v", body)
	}
}

func TestControlHTTPAuthenticationIsRequired(t *testing.T) {
	now := time.Now
	handler, _ := testControlChain(t, testWAFConfig(now))
	req := httptest.NewRequest(http.MethodGet, "/v1/control/meta/capabilities", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
		t.Fatalf("content-type=%q", got)
	}
}

func TestControlHTTPBindErrorUsesProblemDetails(t *testing.T) {
	now := time.Now
	handler, _ := testControlChain(t, testWAFConfig(now))
	req := httptest.NewRequest(http.MethodPost, "/v1/control/rules/evaluate", strings.NewReader(`{`))
	req.Header.Set("Authorization", "Bearer token")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "eval-test")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var body Problem
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Code == nil || *body.Code != ProblemCodeERRBADREQUEST {
		t.Fatalf("problem=%+v", body)
	}
}

func TestWAFMiddlewareRateLimitAndBodyLimit(t *testing.T) {
	now := time.Date(2026, 11, 28, 2, 0, 0, 0, time.UTC)
	cfg := testWAFConfig(func() time.Time { return now })
	cfg.RateLimitRequests = 1
	handler, _ := testControlChain(t, cfg)
	newReq := func() (*httptest.ResponseRecorder, *http.Request) {
		req := httptest.NewRequest(http.MethodGet, "/v1/control/meta/capabilities", nil)
		req.Header.Set("Authorization", "Bearer token")
		return httptest.NewRecorder(), req
	}
	rec, req := newReq()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("first status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec, req = newReq()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("second status=%d body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Retry-After"); got != "60" {
		t.Fatalf("retry-after=%q", got)
	}
	var problem Problem
	if err := json.Unmarshal(rec.Body.Bytes(), &problem); err != nil {
		t.Fatal(err)
	}
	if problem.Code == nil || *problem.Code != ProblemCodeERRRATELIMITED {
		t.Fatalf("problem=%+v", problem)
	}
	now = now.Add(time.Minute)
	rec, req = newReq()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("after window status=%d body=%s", rec.Code, rec.Body.String())
	}

	cfg.MaxBodyBytes = 2
	cfg.RateLimitRequests = 100
	handler, _ = testControlChain(t, cfg)
	oversized := httptest.NewRequest(http.MethodPost, "/v1/control/rules/evaluate", strings.NewReader(`{}x`))
	oversized.Header.Set("Authorization", "Bearer token")
	oversized.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, oversized)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized status=%d body=%s", rec.Code, rec.Body.String())
	}

	chunked := httptest.NewRequest(http.MethodPost, "/v1/control/rules/evaluate", strings.NewReader(`{"a":1}`))
	chunked.ContentLength = -1
	chunked.Header.Set("Authorization", "Bearer token")
	chunked.Header.Set("Idempotency-Key", "eval-test")
	chunked.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, chunked)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("chunked oversized status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestControlPolicyReadAllowsAdmissionWriterPreflightOnly(t *testing.T) {
	policy := authz.ScopePolicy{Read: []string{"control:read"}, Write: []string{"control:write"}, Approve: []string{"control:approve"}}
	policyReq := httptest.NewRequest(http.MethodGet, "/v1/control/policy", nil)
	if !authz.HasAnyScope([]string{"control:write"}, authz.RequiredScopes(policy, policyReq)) {
		t.Fatal("admission writer cannot read platform policy for dispatch-mode preflight")
	}
	jobReq := httptest.NewRequest(http.MethodGet, "/v1/control/jobs/job_1", nil)
	if authz.HasAnyScope([]string{"control:write"}, authz.RequiredScopes(policy, jobReq)) {
		t.Fatal("admission writer unexpectedly gained a general control-plane read")
	}
}

func TestSystemAdmissionUsesApprovalScopeOnly(t *testing.T) {
	policy := authz.ScopePolicy{Read: []string{"control:read"}, Write: []string{"control:write"}, Approve: []string{"control:approve"}}
	for _, path := range []string{"/v1/control/systems/sys_1/approve", "/v1/control/systems/sys_1/reject"} {
		req := httptest.NewRequest(http.MethodPost, path, nil)
		if !authz.HasAnyScope([]string{"control:approve"}, authz.RequiredScopes(policy, req)) {
			t.Fatalf("approval scope cannot call %s", path)
		}
		if authz.HasAnyScope([]string{"control:write"}, authz.RequiredScopes(policy, req)) {
			t.Fatalf("write scope unexpectedly retains system admission on %s", path)
		}
	}
}

func TestRegistrationAdmissionUsesApprovalScopeOnly(t *testing.T) {
	policy := authz.ScopePolicy{Read: []string{"control:read"}, Write: []string{"control:write"}, Approve: []string{"control:approve"}}
	for _, path := range []string{"/v1/control/registrations/reg_01JPHPZ5H3W2F8Y4Z5P0YJ7W8E/approve", "/v1/control/registrations/reg_01JPHPZ5H3W2F8Y4Z5P0YJ7W8E/reject"} {
		req := httptest.NewRequest(http.MethodPost, path, nil)
		if !authz.HasAnyScope([]string{"control:approve"}, authz.RequiredScopes(policy, req)) {
			t.Fatalf("approval scope cannot call %s", path)
		}
		if authz.HasAnyScope([]string{"control:write"}, authz.RequiredScopes(policy, req)) {
			t.Fatalf("write scope unexpectedly retains registration admission on %s", path)
		}
	}
}

func TestExclusiveLeaseMutationUsesDedicatedLeaseScopeOnly(t *testing.T) {
	policy := authz.ScopePolicy{
		Read: []string{"control:read"}, Write: []string{"control:write"}, Approve: []string{"control:approve"},
		LeaseWrite: []string{"control:lease:deploy"}, WorkerLease: []string{"control:lease:worker"},
	}
	for _, tc := range []struct {
		name   string
		method string
		path   string
	}{
		{"create", http.MethodPost, "/v1/control/exclusive-leases"},
		{"deploy renew", http.MethodPut, "/v1/control/exclusive-leases/exl_1"},
		{"delete", http.MethodDelete, "/v1/control/exclusive-leases/exl_1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			if !authz.HasAnyScope([]string{"control:lease:deploy"}, authz.RequiredScopes(policy, req)) {
				t.Fatal("deploy lease credential cannot mutate exclusive lease")
			}
			for _, denied := range []string{"control:write", "control:lease:worker"} {
				if authz.HasAnyScope([]string{denied}, authz.RequiredScopes(policy, req)) {
					t.Fatalf("%s unexpectedly retains exclusive-lease mutation", denied)
				}
			}
		})
	}
	for _, tc := range []struct {
		name   string
		method string
		path   string
	}{
		{"worker acquire", http.MethodPost, "/v1/control/exclusive-leases/acquire"},
		{"worker renew", http.MethodPost, "/v1/control/exclusive-leases/exl_1/renew"},
		{"worker release", http.MethodPost, "/v1/control/exclusive-leases/exl_1/release"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			if !authz.HasAnyScope([]string{"control:lease:worker"}, authz.RequiredScopes(policy, req)) {
				t.Fatal("worker lease credential cannot mutate worker lease")
			}
			for _, denied := range []string{"control:write", "control:lease:deploy"} {
				if authz.HasAnyScope([]string{denied}, authz.RequiredScopes(policy, req)) {
					t.Fatalf("%s unexpectedly retains worker-lease mutation", denied)
				}
			}
		})
	}
	jobReq := httptest.NewRequest(http.MethodPost, "/v1/control/jobs", nil)
	for _, denied := range []string{"control:lease:deploy", "control:lease:worker"} {
		if authz.HasAnyScope([]string{denied}, authz.RequiredScopes(policy, jobReq)) {
			t.Fatalf("%s unexpectedly gained job mutation", denied)
		}
	}
	leaseReadReq := httptest.NewRequest(http.MethodGet, "/v1/control/exclusive-leases/exl_1", nil)
	for _, denied := range []string{"control:lease:deploy", "control:lease:worker"} {
		if authz.HasAnyScope([]string{denied}, authz.RequiredScopes(policy, leaseReadReq)) {
			t.Fatalf("%s unexpectedly gained lease read without control read", denied)
		}
	}
}

func TestControlHTTPScopeAuthorization(t *testing.T) {
	now := time.Now
	handler, _ := testControlChain(t, testWAFConfig(now))
	for _, tc := range []struct {
		name   string
		method string
		path   string
		scopes []string
		want   int
	}{
		{"read", http.MethodGet, "/v1/control/meta/capabilities", []string{"control:read"}, http.StatusOK},
		{"write missing", http.MethodGet, "/v1/control/meta/capabilities", []string{"control:write"}, http.StatusForbidden},
		{"approval write rejected", http.MethodPut, "/v1/control/approvals/apr_1", []string{"control:write"}, http.StatusForbidden},
		{"approval approve write rejected", http.MethodPost, "/v1/control/approvals/apr_1/approve", []string{"control:write"}, http.StatusForbidden},
		{"approval reject write rejected", http.MethodPost, "/v1/control/approvals/apr_1/reject", []string{"control:write"}, http.StatusForbidden},
		{"sync proposal approve write rejected", http.MethodPost, "/v1/control/sync-proposals/sp_1/approve", []string{"control:write"}, http.StatusForbidden},
		{"sync proposal reject write rejected", http.MethodPost, "/v1/control/sync-proposals/sp_1/reject", []string{"control:write"}, http.StatusForbidden},
		{"system approve write rejected", http.MethodPost, "/v1/control/systems/sys_1/approve", []string{"control:write"}, http.StatusForbidden},
		{"system reject write rejected", http.MethodPost, "/v1/control/systems/sys_1/reject", []string{"control:write"}, http.StatusForbidden},
		{"system pause remains write", http.MethodPost, "/v1/control/systems/sys_1/pause", []string{"control:write"}, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &customStubService{}
			core := NewStrictHTTPHandler(&Transport{CustomTransport: NewCustomTransport(stub, 20)})
			scoped := authz.RequireScopeAuthorization(authz.ScopePolicy{
				Read: []string{"control:read"}, Write: []string{"control:write"}, Approve: []string{"control:approve"},
			}, core)
			authed := auth.RequireAuthentication(auth.AuthenticatorFunc(func(context.Context, *http.Request, string) (*auth.Principal, error) {
				return &auth.Principal{Subject: "subject", Scopes: tc.scopes}, nil
			}), scoped)
			h, err := NewWAFMiddleware(testWAFConfig(now), authed)
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(`{}`))
			req.Header.Set("Authorization", "Bearer token")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("status=%d want=%d body=%s", rec.Code, tc.want, rec.Body.String())
			}
		})
	}
	_ = handler
}

func TestControlHandlerConfigValidation(t *testing.T) {
	validWAF := testWAFConfig(nil)
	for name, cfg := range map[string]HandlerConfig{
		"missing service":       {Authenticator: auth.AuthenticatorFunc(nil), DefaultPageLimit: 20, WAF: validWAF},
		"missing authenticator": {DefaultPageLimit: 20, WAF: validWAF},
		"invalid page limit":    {Authenticator: auth.AuthenticatorFunc(nil), WAF: validWAF},
		"invalid waf":           {Authenticator: auth.AuthenticatorFunc(nil), DefaultPageLimit: 20},
	} {
		if _, err := NewHandler(cfg); err == nil {
			t.Fatalf("%s unexpectedly valid", name)
		}
	}
}

func TestWAFValidationAndClientKey(t *testing.T) {
	if _, err := NewWAFMiddleware(WAFConfig{}, http.NotFoundHandler()); err == nil {
		t.Fatal("empty WAF config unexpectedly valid")
	}
	if got := clientKey("192.0.2.10:1234"); got != "192.0.2.10" {
		t.Fatalf("clientKey=%q", got)
	}
	if got := clientKey("192.0.2.10"); got != "192.0.2.10" {
		t.Fatalf("clientKey=%q", got)
	}
}
