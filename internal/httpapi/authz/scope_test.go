package authz

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

func testPolicy() ScopePolicy {
	return ScopePolicy{
		Read:        []string{"control:read"},
		Write:       []string{"control:write"},
		Approve:     []string{"control:approve"},
		LeaseWrite:  []string{"control:lease:write"},
		WorkerLease: []string{"control:worker:lease"},
	}
}

func TestScopePolicyValidate(t *testing.T) {
	if err := testPolicy().Validate(); err != nil {
		t.Fatalf("valid policy rejected: %v", err)
	}
	cases := []struct {
		name   string
		mutate func(*ScopePolicy)
	}{
		{name: "missing read", mutate: func(p *ScopePolicy) { p.Read = nil }},
		{name: "empty write", mutate: func(p *ScopePolicy) { p.Write = []string{""} }},
		{name: "missing approve", mutate: func(p *ScopePolicy) { p.Approve = nil }},
		{name: "missing lease_write", mutate: func(p *ScopePolicy) { p.LeaseWrite = nil }},
		{name: "missing worker_lease", mutate: func(p *ScopePolicy) { p.WorkerLease = nil }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := testPolicy()
			tc.mutate(&p)
			if err := p.Validate(); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestRequireScopeAuthorization(t *testing.T) {
	policy := testPolicy()
	okHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	handler := RequireScopeAuthorization(policy, okHandler)

	cases := []struct {
		name       string
		method     string
		path       string
		scopes     []string
		noAuth     bool
		wantStatus int
	}{
		{name: "missing principal", method: http.MethodGet, path: "/v1/control/jobs", noAuth: true, wantStatus: http.StatusForbidden},
		{name: "read allowed", method: http.MethodGet, path: "/v1/control/jobs", scopes: []string{"control:read"}, wantStatus: http.StatusNoContent},
		{name: "read denied with write", method: http.MethodGet, path: "/v1/control/jobs", scopes: []string{"control:write"}, wantStatus: http.StatusForbidden},
		{name: "policy read allowed with write", method: http.MethodGet, path: "/v1/control/policy", scopes: []string{"control:write"}, wantStatus: http.StatusNoContent},
		{name: "ilb policy read allowed with write", method: http.MethodHead, path: "/v1/control/policy/ilb", scopes: []string{"control:write"}, wantStatus: http.StatusNoContent},
		{name: "write allowed", method: http.MethodPost, path: "/v1/control/jobs", scopes: []string{"control:write"}, wantStatus: http.StatusNoContent},
		{name: "approval PUT requires approve", method: http.MethodPut, path: "/v1/control/approvals/apr_1", scopes: []string{"control:write"}, wantStatus: http.StatusForbidden},
		{name: "approval PUT allowed", method: http.MethodPut, path: "/v1/control/approvals/apr_1", scopes: []string{"control:approve"}, wantStatus: http.StatusNoContent},
		{name: "approval POST approve allowed", method: http.MethodPost, path: "/v1/control/sync-proposals/sp_1/approve", scopes: []string{"control:approve"}, wantStatus: http.StatusNoContent},
		{name: "worker lease acquire requires worker_lease", method: http.MethodPost, path: "/v1/control/exclusive-leases/acquire", scopes: []string{"control:worker:lease"}, wantStatus: http.StatusNoContent},
		{name: "worker lease renew requires worker_lease", method: http.MethodPost, path: "/v1/control/exclusive-leases/el_1/renew", scopes: []string{"control:worker:lease"}, wantStatus: http.StatusNoContent},
		{name: "worker lease release requires worker_lease", method: http.MethodPost, path: "/v1/control/exclusive-leases/el_1/release", scopes: []string{"control:worker:lease"}, wantStatus: http.StatusNoContent},
		{name: "exclusive lease create requires lease_write", method: http.MethodPost, path: "/v1/control/exclusive-leases", scopes: []string{"control:lease:write"}, wantStatus: http.StatusNoContent},
		{name: "exclusive lease delete requires lease_write", method: http.MethodDelete, path: "/v1/control/exclusive-leases/el_1", scopes: []string{"control:lease:write"}, wantStatus: http.StatusNoContent},
		{name: "exclusive lease delete denied with write", method: http.MethodDelete, path: "/v1/control/exclusive-leases/el_1", scopes: []string{"control:write"}, wantStatus: http.StatusForbidden},
		{name: "event trigger evaluate allowed with read", method: http.MethodPost, path: "/v1/control/event-triggers/evaluate", scopes: []string{"control:read"}, wantStatus: http.StatusNoContent},
		{name: "event trigger evaluate denied with write only", method: http.MethodPost, path: "/v1/control/event-triggers/evaluate", scopes: []string{"control:write"}, wantStatus: http.StatusForbidden},
		{name: "webhook preview allowed with read", method: http.MethodPost, path: "/v1/control/webhooks/out/sub_1/preview", scopes: []string{"control:read"}, wantStatus: http.StatusNoContent},
		{name: "webhook preview denied with write only", method: http.MethodPost, path: "/v1/control/webhooks/out/sub_1/preview", scopes: []string{"control:write"}, wantStatus: http.StatusForbidden},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, http.NoBody)
			if !tc.noAuth {
				req = req.WithContext(auth.WithPrincipal(req.Context(), &auth.Principal{
					Subject: "usr_test",
					Scopes:  tc.scopes,
				}))
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body: %s)", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if tc.wantStatus == http.StatusForbidden {
				var body map[string]any
				if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
					t.Fatalf("unmarshal problem: %v", err)
				}
				if body["code"] != errCodeForbidden {
					t.Fatalf("problem code = %v, want %s", body["code"], errCodeForbidden)
				}
			}
		})
	}
}
