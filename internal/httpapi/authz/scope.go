// Package authz provides shared HTTP scope-authorization policy and middleware
// across Control Plane, Telemetry Plane, and MCP transport boundaries.
package authz

import (
	"errors"
	"net/http"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
)

const errCodeForbidden = "ERR_FORBIDDEN"

// ScopePolicy carries the Class-C authorization scopes for transport boundaries.
// Every list must be non-empty when validated: omitting a scope family fails
// closed instead of silently allowing every authenticated principal.
type ScopePolicy struct {
	Read        []string `json:"read"`
	Write       []string `json:"write"`
	Approve     []string `json:"approve"`
	LeaseWrite  []string `json:"lease_write"`
	WorkerLease []string `json:"worker_lease"`
}

// Validate checks that every required control-plane scope family is configured
// and contains no empty scope names.
func (p ScopePolicy) Validate() error {
	for _, family := range []struct {
		name   string
		scopes []string
	}{
		{name: "read", scopes: p.Read},
		{name: "write", scopes: p.Write},
		{name: "approve", scopes: p.Approve},
		{name: "lease_write", scopes: p.LeaseWrite},
		{name: "worker_lease", scopes: p.WorkerLease},
	} {
		if len(family.scopes) == 0 {
			return errors.New("httpapi authz: scope policy " + family.name + " scopes are required")
		}
		if slices.Contains(family.scopes, "") {
			return errors.New("httpapi authz: scope policy " + family.name + " contains an empty scope")
		}
	}
	return nil
}

// RequireScopeAuthorization enforces the authenticated principal's scopes at
// the transport boundary. Approval decisions require the privileged approval
// scope family; ordinary reads and mutations use their own scope families.
func RequireScopeAuthorization(policy ScopePolicy, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal, ok := auth.PrincipalFromContext(r.Context())
		if !ok || principal == nil {
			writeForbidden(w, r, "missing authenticated principal")
			return
		}
		if !HasAnyScope(principal.Scopes, RequiredScopes(policy, r)) {
			writeForbidden(w, r, "principal lacks the required control scope")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeForbidden(w http.ResponseWriter, r *http.Request, detail string) {
	problem.WriteForRequest(w, r, problem.Problem{
		Type:   problem.TypeBlank,
		Title:  "Forbidden",
		Status: http.StatusForbidden,
		Detail: detail,
		Code:   errCodeForbidden,
	})
}

// HasAnyScope reports whether granted contains at least one scope in required.
func HasAnyScope(granted, required []string) bool {
	for _, want := range required {
		if slices.Contains(granted, want) {
			return true
		}
	}
	return false
}

func isReadOnlyControlPost(method, path string) bool {
	if method != http.MethodPost {
		return false
	}
	if path == "/v1/control/event-triggers/evaluate" {
		return true
	}
	if rest, ok := strings.CutPrefix(path, "/v1/control/webhooks/out/"); ok {
		id, ok := strings.CutSuffix(rest, "/preview")
		return ok && id != "" && !strings.Contains(id, "/")
	}
	if rest, ok := strings.CutPrefix(path, "/v1/control/sources/"); ok {
		id, ok := strings.CutSuffix(rest, "/preview")
		return ok && id != "" && !strings.Contains(id, "/")
	}
	return false
}

// RequiredScopes returns the scope family required for r under policy.
func RequiredScopes(policy ScopePolicy, r *http.Request) []string {
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		if r.URL.Path == "/v1/control/policy" || r.URL.Path == "/v1/control/policy/ilb" {
			// Admission writers must verify rollout consistency before POSTing a
			// job. Permit their write scope on this one policy read without
			// turning it into a general control-plane read permission.
			scopes := append([]string{}, policy.Read...)
			return append(scopes, policy.Write...)
		}
		return policy.Read
	}
	if isReadOnlyControlPost(r.Method, r.URL.Path) {
		return policy.Read
	}
	if isApprovalDecision(r.Method, r.URL.Path) {
		return policy.Approve
	}
	if isWorkerLeaseMutation(r.Method, r.URL.Path) {
		return policy.WorkerLease
	}
	if isExclusiveLeaseMutation(r.Method, r.URL.Path) && len(policy.LeaseWrite) != 0 {
		return policy.LeaseWrite
	}
	return policy.Write
}

func isWorkerLeaseMutation(method, path string) bool {
	if method != http.MethodPost {
		return false
	}
	if path == "/v1/control/exclusive-leases/acquire" {
		return true
	}
	rest, ok := strings.CutPrefix(path, "/v1/control/exclusive-leases/")
	if !ok {
		return false
	}
	for _, suffix := range []string{"/renew", "/release"} {
		if before, ok0 := strings.CutSuffix(rest, suffix); ok0 {
			return before != "" && !strings.Contains(before, "/")
		}
	}
	return false
}

func isExclusiveLeaseMutation(method, path string) bool {
	if method == http.MethodPost && path == "/v1/control/exclusive-leases" {
		return true
	}
	if method != http.MethodPut && method != http.MethodDelete {
		return false
	}
	return strings.HasPrefix(path, "/v1/control/exclusive-leases/") && len(strings.TrimPrefix(path, "/v1/control/exclusive-leases/")) != 0
}

// isApprovalDecision reports whether the request is an approval decision that
// applies a privileged outcome: deciding an approval, approving/rejecting a
// sync proposal (which mutates PlatformPolicy), or admitting/rejecting a System or Registration.
func isApprovalDecision(method, path string) bool {
	if method == http.MethodPut && strings.HasPrefix(path, "/v1/control/approvals/") {
		return true
	}
	if method != http.MethodPost {
		return false
	}
	if !strings.HasSuffix(path, "/approve") && !strings.HasSuffix(path, "/reject") {
		return false
	}
	return strings.HasPrefix(path, "/v1/control/approvals/") ||
		strings.HasPrefix(path, "/v1/control/sync-proposals/") ||
		strings.HasPrefix(path, "/v1/control/systems/") ||
		strings.HasPrefix(path, "/v1/control/registrations/")
}
