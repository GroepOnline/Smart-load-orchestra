package control

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/authz"
)

// HandlerConfig carries the externally configured Control Plane HTTP boundary.
type HandlerConfig struct {
	Service          *controlsvc.Service
	Authenticator    auth.Authenticator
	DefaultPageLimit int
	Scopes           authz.ScopePolicy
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

func isILBMutationPath(method, path string) (matched, optionalBody bool) {
	switch method {
	case http.MethodPut:
		switch path {
		case "/v1/control/policy/ilb/shadow", "/v1/control/policy/ilb/canary", "/v1/control/policy/ilb/guardrails":
			return true, false
		}
	case http.MethodPost:
		switch path {
		case "/v1/control/policy/ilb/promote", "/v1/control/policy/ilb/rollback":
			return true, true
		}
	}
	return false, false
}

func isSystemActionPath(path string) bool {
	rest, ok := strings.CutPrefix(path, "/v1/control/systems/")
	if !ok {
		return false
	}
	var id string
	switch {
	case strings.HasSuffix(rest, "/drain"):
		id = strings.TrimSuffix(rest, "/drain")
	case strings.HasSuffix(rest, "/pause"):
		id = strings.TrimSuffix(rest, "/pause")
	default:
		return false
	}
	return id != "" && !strings.Contains(id, "/")
}

func isWebhookPreviewPath(path string) bool {
	for _, prefix := range []string{"/v1/control/webhooks/out/", "/v1/control/sources/"} {
		if rest, ok := strings.CutPrefix(path, prefix); ok {
			id, ok := strings.CutSuffix(rest, "/preview")
			return ok && id != "" && !strings.Contains(id, "/")
		}
	}
	return false
}

func matchSingleJSONBodyRoute(method, path string) (matched, optionalBody bool) {
	if method == http.MethodPost {
		if path == "/v1/control/jobs" || path == "/v1/control/jobs/batch" || path == "/v1/control/event-triggers/evaluate" || path == "/v1/control/onboarding/ci-repository" {
			return true, false
		}
		if isJobRetryPath(path) || isSystemActionPath(path) || isWebhookPreviewPath(path) {
			return true, true
		}
	}
	return isILBMutationPath(method, path)
}

// requireSingleJobAdmissionJSONBody closes the streaming-decoder gap for job
// admission, optional retry overrides, system actions, and ILB rollout
// mutations: the generated binder passes only the first JSON value to
// UnmarshalJSON, while clients must not smuggle a second value after a valid
// JSON object. Production body-size enforcement stays in the WAF.
func requireSingleJobAdmissionJSONBody(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		matched, optionalBody := matchSingleJSONBodyRoute(r.Method, r.URL.Path)
		if !matched || r.Body == nil {
			next.ServeHTTP(w, r)
			return
		}
		raw, err := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if err != nil {
			requestProblemErrorHandler(w, r, err)
			return
		}
		if optionalBody && len(bytes.TrimSpace(raw)) == 0 {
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
	if err := cfg.Scopes.Validate(); err != nil {
		return nil, err
	}
	core := NewStrictHTTPHandler(NewTransport(cfg.Service, cfg.DefaultPageLimit))
	return authz.RequireScopeAuthorization(cfg.Scopes, core), nil
}

// NewHandler composes the production Plane 1 chain: WAF outside, signed
// inbound webhook ingress routed directly to ReceiveSignedWebhook, bearer
// authentication + scope authorization for all other routes.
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
	root := http.NewServeMux()
	root.Handle("POST /v1/control/webhooks/in/{sourceId}", newInboundWebhookHandler(cfg.Service))
	root.Handle("/", authed)
	return NewWAFMiddleware(cfg.WAF, root)
}

func newInboundWebhookHandler(svc *controlsvc.Service) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body == nil {
			requestProblemErrorHandler(w, r, &controlsvc.ControlError{
				Code:       controlsvc.ErrCodeBadRequest,
				StatusHint: http.StatusBadRequest,
				Title:      "Bad Request",
				Detail:     "webhook body is required",
			})
			return
		}
		rawBody, err := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if err != nil {
			requestProblemErrorHandler(w, r, err)
			return
		}
		result, err := svc.ReceiveSignedWebhook(r.Context(), controlsvc.InboundWebhookRequest{
			SourceID:       r.PathValue("sourceId"),
			RawBody:        rawBody,
			Headers:        r.Header,
			IdempotencyKey: r.Header.Get("Idempotency-Key"),
		})
		if err != nil {
			ProblemErrorHandler(w, r, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(acceptedBody(result))
	})
}
