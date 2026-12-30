package control

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
)

// ScopePolicy carries the Class-C authorization scopes for the Control Plane
// boundary. Every list must be non-empty: omitting a scope family fails closed
// instead of silently allowing every authenticated principal.
type ScopePolicy struct {
	Read        []string `json:"read"`
	Write       []string `json:"write"`
	Approve     []string `json:"approve"`
	LeaseWrite  []string `json:"lease_write"`
	WorkerLease []string `json:"worker_lease"`
}

func (p ScopePolicy) validate() error {
	for name, scopes := range map[string][]string{"read": p.Read, "write": p.Write, "approve": p.Approve, "lease_write": p.LeaseWrite, "worker_lease": p.WorkerLease} {
		if len(scopes) == 0 {
			return errors.New("httpapi control: scope policy " + name + " scopes are required")
		}
		if slices.Contains(scopes, "") {
			return errors.New("httpapi control: scope policy " + name + " contains an empty scope")
		}
	}
	return nil
}

// HandlerConfig carries the externally configured Control Plane HTTP boundary.
type HandlerConfig struct {
	Service          *controlsvc.Service
	Authenticator    auth.Authenticator
	DefaultPageLimit int
	Scopes           ScopePolicy
	WAF              WAFConfig
}

// NewStrictHTTPHandler wires the strict interface to the generated HTTP router
// and maps both bind failures and application errors through RFC 9457.
func NewStrictHTTPHandler(ssi StrictServerInterface) http.Handler {
	strict := NewStrictHandlerWithOptions(ssi, nil, StrictHTTPServerOptions{
		RequestErrorHandlerFunc:  requestProblemErrorHandler,
		ResponseErrorHandlerFunc: ProblemErrorHandler,
	})
	return requireSingleJobAdmissionJSONBody(HandlerWithOptions(strict, StdHTTPServerOptions{ErrorHandlerFunc: requestProblemErrorHandler}))
}

func isJobRetryPath(path string) bool {
	rest, ok := strings.CutPrefix(path, "/v1/control/jobs/")
	if !ok {
		return false
	}
	var id string
	switch {
	case strings.HasSuffix(rest, "/retry"):
		id = strings.TrimSuffix(rest, "/retry")
	case strings.HasSuffix(rest, "/retry-subgraph"):
		id = strings.TrimSuffix(rest, "/retry-subgraph")
	default:
		return false
	}
	return id != "" && !strings.Contains(id, "/")
}

// requireSingleJobAdmissionJSONBody closes the streaming-decoder gap for job
// admission and optional retry overrides: the generated binder passes only the
// first JSON value to UnmarshalJSON, while clients must not smuggle a second
// value after a valid JSON object. Production body-size enforcement stays in
// the WAF.
func requireSingleJobAdmissionJSONBody(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		isCreate := r.Method == http.MethodPost && (r.URL.Path == "/v1/control/jobs" || r.URL.Path == "/v1/control/jobs/batch")
		isRetry := r.Method == http.MethodPost && isJobRetryPath(r.URL.Path)
		if (!isCreate && !isRetry) || r.Body == nil {
			next.ServeHTTP(w, r)
			return
		}
		raw, err := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if err != nil {
			requestProblemErrorHandler(w, r, err)
			return
		}
		if isRetry && len(bytes.TrimSpace(raw)) == 0 {
			r.Body = io.NopCloser(bytes.NewReader(nil))
			next.ServeHTTP(w, r)
			return
		}
		if !json.Valid(raw) {
			requestProblemErrorHandler(w, r, errors.New("request body must be exactly one JSON value"))
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(raw))
		next.ServeHTTP(w, r)
	})
}

func requestProblemErrorHandler(w http.ResponseWriter, r *http.Request, err error) {
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		ProblemErrorHandler(w, r, &controlsvc.ControlError{
			Code:       controlsvc.ErrCodeBadRequest,
			StatusHint: http.StatusRequestEntityTooLarge,
			Title:      http.StatusText(http.StatusRequestEntityTooLarge),
			Detail:     "request body exceeds configured limit",
			Err:        err,
		})
		return
	}
	var missingHeader *RequiredHeaderError
	if errors.As(err, &missingHeader) && strings.EqualFold(missingHeader.ParamName, "If-Match") {
		ProblemErrorHandler(w, r, &controlsvc.ControlError{
			Code:       controlsvc.ErrCodePreconditionRequired,
			StatusHint: http.StatusPreconditionRequired,
			Title:      http.StatusText(http.StatusPreconditionRequired),
			Detail:     "If-Match precondition header is required",
			Err:        err,
		})
		return
	}
	ProblemErrorHandler(w, r, &controlsvc.ControlError{
		Code:       controlsvc.ErrCodeBadRequest,
		StatusHint: http.StatusBadRequest,
		Title:      "Bad Request",
		Detail:     "request does not match the OpenAPI contract",
		Err:        err,
	})
}

// NewScopedHandler constructs the post-authentication Plane 1 handler with
// scope authorization and strict OpenAPI routing. In-process adapters such as
// POST /mcp verify OAuth 2.1 + DPoP once at their own HTTP boundary and attach
// the verified auth.Principal to the request context before dispatching here.
func NewScopedHandler(cfg HandlerConfig) (http.Handler, error) {
	if cfg.Service == nil {
		return nil, errors.New("httpapi control: service is required")
	}
	if cfg.DefaultPageLimit < 1 {
		return nil, errors.New("httpapi control: default page limit must be positive")
	}
	if err := cfg.Scopes.validate(); err != nil {
		return nil, err
	}
	core := mountILBPolicyRoutes(cfg.Service, NewStrictHTTPHandler(NewTransport(cfg.Service, cfg.DefaultPageLimit)))
	return RequireScopeAuthorization(cfg.Scopes, core), nil
}

// NewHandler composes the production Plane 1 chain: WAF outside, bearer
// authentication inside, then the generated strict-server router.
func NewHandler(cfg HandlerConfig) (http.Handler, error) {
	if cfg.Authenticator == nil {
		return nil, errors.New("httpapi control: authenticator is required")
	}
	if err := cfg.WAF.validate(); err != nil {
		return nil, err
	}
	scoped, err := NewScopedHandler(cfg)
	if err != nil {
		return nil, err
	}
	authed := auth.RequireAuthentication(cfg.Authenticator, scoped)
	return NewWAFMiddleware(cfg.WAF, authed)
}

func hasAnyScope(granted, required []string) bool {
	for _, want := range required {
		if slices.Contains(granted, want) {
			return true
		}
	}
	return false
}

func requiredScopes(policy ScopePolicy, r *http.Request) []string {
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
			id := before
			return id != "" && !strings.Contains(id, "/")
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
	return strings.HasPrefix(path, "/v1/control/approvals/") || strings.HasPrefix(path, "/v1/control/sync-proposals/") || strings.HasPrefix(path, "/v1/control/systems/") || strings.HasPrefix(path, "/v1/control/registrations/")
}

// RequireScopeAuthorization enforces the authenticated principal's scopes at
// the transport boundary. Approval decisions require the privileged approval
// scope family; ordinary reads and mutations use their own scope families.
func RequireScopeAuthorization(policy ScopePolicy, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal, ok := auth.PrincipalFromContext(r.Context())
		if !ok || principal == nil {
			ProblemErrorHandler(w, r, &controlsvc.ControlError{Code: controlsvc.ErrCodeForbidden, StatusHint: http.StatusForbidden, Title: "Forbidden", Detail: "missing authenticated principal"})
			return
		}
		if !hasAnyScope(principal.Scopes, requiredScopes(policy, r)) {
			ProblemErrorHandler(w, r, &controlsvc.ControlError{Code: controlsvc.ErrCodeForbidden, StatusHint: http.StatusForbidden, Title: "Forbidden", Detail: "principal lacks the required control scope"})
			return
		}
		next.ServeHTTP(w, r)
	})
}
