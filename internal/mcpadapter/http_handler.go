package mcpadapter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/authz"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
)

const (
	// DefaultMaxRequestBytes caps POST /mcp JSON-RPC request bodies.
	DefaultMaxRequestBytes int64 = 1 << 20
	// DefaultMaxResponseBytes caps in-process and MCP HTTP response bodies.
	DefaultMaxResponseBytes int64 = 8 << 20
)

// HTTPConfig configures the stateless Streamable HTTP POST /mcp endpoint.
type HTTPConfig struct {
	Server              *Server
	Authenticator       auth.Authenticator
	ControlHandler      http.Handler
	TelemetryHandler    http.Handler
	TelemetryRequestFn  RequestFunc
	Scopes              authz.ScopePolicy
	ResourceMetadataURL string
	CORS                CORSConfig
	MaxRequestBytes     int64
	MaxResponseBytes    int64
}

// HTTPHandler serves stateless Streamable HTTP POST /mcp with outer OAuth 2.1
// + DPoP authentication and in-process dispatch to post-auth scoped handlers.
type HTTPHandler struct {
	server             *Server
	authenticator      auth.Authenticator
	controlHandler     http.Handler
	telemetryHandler   http.Handler
	telemetryRequestFn RequestFunc
	allControlScopes   []string
	resourceMetaURL    string
	cors               corsPolicy
	maxRequestBytes    int64
	maxResponseBytes   int64
}

// NewHTTPHandler validates cfg and returns a stateless POST /mcp http.Handler.
func NewHTTPHandler(cfg HTTPConfig) (*HTTPHandler, error) {
	if cfg.Server == nil {
		return nil, errors.New("mcpadapter: server is required")
	}
	if cfg.Authenticator == nil {
		return nil, errors.New("mcpadapter: authenticator is required")
	}
	if cfg.ControlHandler == nil {
		return nil, errors.New("mcpadapter: control handler is required")
	}
	cors, err := newCORSPolicy(cfg.CORS)
	if err != nil {
		return nil, err
	}
	maxReq := cfg.MaxRequestBytes
	if maxReq <= 0 {
		maxReq = DefaultMaxRequestBytes
	}
	maxResp := cfg.MaxResponseBytes
	if maxResp <= 0 {
		maxResp = DefaultMaxResponseBytes
	}
	return &HTTPHandler{
		server:             cfg.Server,
		authenticator:      cfg.Authenticator,
		controlHandler:     cfg.ControlHandler,
		telemetryHandler:   cfg.TelemetryHandler,
		telemetryRequestFn: cfg.TelemetryRequestFn,
		allControlScopes:   collectAllScopes(cfg.Scopes),
		resourceMetaURL:    strings.TrimSpace(cfg.ResourceMetadataURL),
		cors:               cors,
		maxRequestBytes:    maxReq,
		maxResponseBytes:   maxResp,
	}, nil
}

// ServeHTTP handles POST and CORS preflight OPTIONS /mcp requests.
func (h *HTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	headers := w.Header()
	headers.Set("Cache-Control", "no-store")
	headers.Set("X-Content-Type-Options", "nosniff")
	headers.Set("Referrer-Policy", "no-referrer")

	if r.Method == http.MethodOptions {
		h.cors.handlePreflight(w, r)
		return
	}
	h.cors.applyResponseHeaders(w, r)

	if r.Method != http.MethodPost {
		headers.Set("Allow", corsAllowMethods)
		problem.WriteForRequest(w, r, problem.Problem{
			Status: http.StatusMethodNotAllowed,
			Title:  http.StatusText(http.StatusMethodNotAllowed),
			Detail: "POST is required for /mcp",
			Code:   "method_not_allowed",
		})
		return
	}
	if len(r.Header.Values("Cookie")) > 0 {
		problem.WriteForRequest(w, r, problem.Problem{
			Status: http.StatusForbidden,
			Title:  http.StatusText(http.StatusForbidden),
			Detail: "browser cookies are not accepted on /mcp",
			Code:   "browser_cookies_rejected",
		})
		return
	}

	principal, ok := h.authenticateRequest(w, r)
	if !ok {
		return
	}
	if len(h.allControlScopes) > 0 && !hasAnyScope(principal.Scopes, h.allControlScopes) {
		h.writeInsufficientScope(w, r)
		return
	}

	body, ok := h.readRequestBody(w, r)
	if !ok {
		return
	}

	ctx := auth.WithPrincipal(r.Context(), principal)
	auth.TagUserContext(ctx, principal.Subject, string(principal.Method))

	callAuth := &CallAuth{
		Subject:       principal.Subject,
		Scopes:        principal.Scopes,
		EnforceScopes: true,
		RequestFn:     h.inProcessDispatch(principal),
	}
	respBytes, status := h.server.HandleHTTPMessage(ctx, body, callAuth)
	if status == http.StatusAccepted {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	if int64(len(respBytes)) > h.maxResponseBytes {
		problem.WriteForRequest(w, r, problem.Problem{
			Status: http.StatusBadGateway,
			Title:  http.StatusText(http.StatusBadGateway),
			Detail: "MCP response exceeds configured size limit",
			Code:   "response_too_large",
		})
		return
	}
	respBytes = append(respBytes, '\n')
	headers.Set("Content-Type", "application/json; charset=utf-8")
	headers.Set("Content-Length", strconv.Itoa(len(respBytes)))
	w.WriteHeader(status)
	_, _ = w.Write(respBytes)
}

func (h *HTTPHandler) authenticateRequest(w http.ResponseWriter, r *http.Request) (*auth.Principal, bool) {
	scheme, token, err := parseAuthHeader(r)
	if err != nil {
		h.writeAuthProblem(w, r, err)
		return nil, false
	}
	principal, err := h.authenticator.Authenticate(r.Context(), r, token)
	if err != nil {
		h.writeAuthProblem(w, r, err)
		return nil, false
	}
	if err := checkSchemeParity(scheme, principal); err != nil {
		h.writeAuthProblem(w, r, err)
		return nil, false
	}
	return principal, true
}

func parseAuthHeader(r *http.Request) (string, string, error) {
	authValues := r.Header.Values("Authorization")
	if len(authValues) == 0 || (len(authValues) == 1 && authValues[0] == "") {
		return "", "", auth.ErrMissingToken
	}
	if len(authValues) > 1 {
		return "", "", auth.ErrMalformedToken
	}
	scheme, token, found := strings.Cut(authValues[0], " ")
	if !found || token == "" || strings.ContainsAny(token, " \t") {
		return "", "", auth.ErrMalformedToken
	}
	dpopValues := r.Header.Values("DPoP")
	if len(dpopValues) > 1 {
		return "", "", auth.ErrDuplicateDPoPProof
	}
	switch {
	case strings.EqualFold(scheme, "Bearer"):
		return "Bearer", token, nil
	case strings.EqualFold(scheme, "DPoP"):
		if len(dpopValues) == 0 || strings.TrimSpace(dpopValues[0]) == "" {
			return "", "", auth.ErrMissingDPoPProof
		}
		if strings.ContainsAny(strings.TrimSpace(dpopValues[0]), " \t\r\n,") {
			return "", "", auth.ErrInvalidDPoPProof
		}
		return "DPoP", token, nil
	default:
		return "", "", auth.ErrMalformedToken
	}
}

func checkSchemeParity(scheme string, principal *auth.Principal) error {
	bound := principal != nil && principal.ConfirmationJKT != ""
	if scheme == "Bearer" && bound {
		return auth.ErrDPoPRequired
	}
	if scheme == "DPoP" && !bound {
		return auth.ErrDPoPUnboundToken
	}
	return nil
}

func (h *HTTPHandler) writeAuthProblem(w http.ResponseWriter, r *http.Request, err error) {
	status := auth.StatusCode(err)
	code := auth.ProblemCode(err)
	if errors.Is(err, auth.ErrDPoPReplayUnavailable) || errors.Is(err, auth.ErrDPoPReplayCapacityExceeded) {
		w.Header().Set("Retry-After", "1")
	}
	if status == http.StatusUnauthorized {
		for _, challenge := range h.buildWWWAuthenticate(err) {
			w.Header().Add("WWW-Authenticate", challenge)
		}
	}
	problem.WriteForRequest(w, r, problem.Problem{
		Status: status,
		Title:  http.StatusText(status),
		Detail: authProblemDetail(status),
		Code:   code,
	})
}

func authProblemDetail(status int) string {
	switch status {
	case http.StatusForbidden:
		return "authentication forbidden for requested resource"
	case http.StatusTooManyRequests:
		return "authentication replay capacity exceeded"
	case http.StatusServiceUnavailable:
		return "authentication service temporarily unavailable"
	default:
		return "authentication failed"
	}
}

func (h *HTTPHandler) writeInsufficientScope(w http.ResponseWriter, r *http.Request) {
	if h.resourceMetaURL != "" {
		w.Header().Add("WWW-Authenticate", fmt.Sprintf(`Bearer resource_metadata="%s", error="insufficient_scope"`, escapeAuthParam(h.resourceMetaURL)))
	} else {
		w.Header().Add("WWW-Authenticate", `Bearer error="insufficient_scope"`)
	}
	problem.WriteForRequest(w, r, problem.Problem{
		Status: http.StatusForbidden,
		Title:  http.StatusText(http.StatusForbidden),
		Detail: "principal lacks required control scope for /mcp",
		Code:   "insufficient_scope",
	})
}

func (h *HTTPHandler) buildWWWAuthenticate(err error) []string {
	challenges := auth.WWWAuthenticateChallenges(err)
	if h.resourceMetaURL == "" {
		return challenges
	}
	metaParam := fmt.Sprintf(`resource_metadata="%s"`, escapeAuthParam(h.resourceMetaURL))
	out := make([]string, 0, len(challenges))
	for _, ch := range challenges {
		if ch == "Bearer" {
			out = append(out, "Bearer "+metaParam)
		} else {
			out = append(out, ch+", "+metaParam)
		}
	}
	return out
}

func escapeAuthParam(s string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(s)
}

func (h *HTTPHandler) readRequestBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	if r.Body == nil {
		problem.WriteForRequest(w, r, problem.Problem{
			Status: http.StatusBadRequest,
			Title:  http.StatusText(http.StatusBadRequest),
			Detail: "request body is required",
			Code:   "bad_request",
		})
		return nil, false
	}
	limited := http.MaxBytesReader(w, r.Body, h.maxRequestBytes)
	body, err := io.ReadAll(limited)
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			problem.WriteForRequest(w, r, problem.Problem{
				Status: http.StatusRequestEntityTooLarge,
				Title:  http.StatusText(http.StatusRequestEntityTooLarge),
				Detail: "MCP request body exceeds configured limit",
				Code:   "request_too_large",
			})
			return nil, false
		}
		problem.WriteForRequest(w, r, problem.Problem{
			Status: http.StatusBadRequest,
			Title:  http.StatusText(http.StatusBadRequest),
			Detail: "failed to read request body",
			Code:   "bad_request",
		})
		return nil, false
	}
	return body, true
}

// inProcessDispatch dispatches MCP tool calls directly against the post-auth
// scoped Control/Telemetry handlers using only auth.WithPrincipal(ctx, principal).
// No Authorization or DPoP headers are forwarded so inner handlers never
// double-verify or replay DPoP proofs.
func (h *HTTPHandler) inProcessDispatch(principal *auth.Principal) RequestFunc {
	return func(ctx context.Context, req APIRequest) (APIResponse, error) {
		targetHandler := h.controlHandler
		if req.Plane == PlaneTelemetry {
			if h.telemetryHandler == nil {
				if h.telemetryRequestFn != nil {
					return h.telemetryRequestFn(ctx, req)
				}
				return APIResponse{}, &toolFailureError{
					Code:      errCodeTelemetryUnavailable,
					Detail:    "telemetry plane is not mounted on this server",
					Retryable: false,
					Hint:      hintForErrorCode(errCodeTelemetryUnavailable),
					Cause:     ErrTelemetryUnavailable,
				}
			}
			targetHandler = h.telemetryHandler
		}
		var bodyReader io.Reader
		if len(req.Body) > 0 {
			bodyReader = bytes.NewReader(req.Body)
		}
		httpReq, err := http.NewRequestWithContext(auth.WithPrincipal(ctx, principal), req.Method, "http://in-process.local"+req.Path, bodyReader)
		if err != nil {
			return APIResponse{}, err
		}
		httpReq.Header.Set("Accept", "application/json")
		if len(req.Body) > 0 {
			httpReq.Header.Set("Content-Type", "application/json")
		}
		for k, vals := range req.Headers {
			for _, v := range vals {
				httpReq.Header.Add(k, v)
			}
		}
		rec := newBoundedResponseWriter(h.maxResponseBytes)
		targetHandler.ServeHTTP(rec, httpReq)
		if rec.overflowed {
			return APIResponse{}, fmt.Errorf("%w (%d bytes)", ErrResponseTooLarge, h.maxResponseBytes)
		}
		return APIResponse{
			StatusCode: rec.status,
			Headers:    rec.header.Clone(),
			Body:       bytes.Clone(rec.body.Bytes()),
		}, nil
	}
}

func collectAllScopes(policy authz.ScopePolicy) []string {
	groups := [][]string{
		policy.Read,
		policy.Write,
		policy.Approve,
		policy.LeaseWrite,
		policy.WorkerLease,
	}
	seen := make(map[string]struct{}, 8)
	out := make([]string, 0, 8)
	for _, group := range groups {
		for _, raw := range group {
			scope := strings.TrimSpace(raw)
			if scope == "" {
				continue
			}
			if _, ok := seen[scope]; ok {
				continue
			}
			seen[scope] = struct{}{}
			out = append(out, scope)
		}
	}
	return out
}

type boundedResponseWriter struct {
	header      http.Header
	status      int
	wroteHeader bool
	limit       int64
	written     int64
	overflowed  bool
	body        bytes.Buffer
}

func newBoundedResponseWriter(limit int64) *boundedResponseWriter {
	return &boundedResponseWriter{
		header: make(http.Header),
		status: http.StatusOK,
		limit:  limit,
	}
}

func (w *boundedResponseWriter) Header() http.Header { return w.header }

func (w *boundedResponseWriter) WriteHeader(code int) {
	if w.wroteHeader {
		return
	}
	w.status = code
	w.wroteHeader = true
}

func (w *boundedResponseWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	if w.limit > 0 && w.written+int64(len(p)) > w.limit {
		w.overflowed = true
		return len(p), nil
	}
	n, err := w.body.Write(p)
	w.written += int64(n)
	return n, err
}
