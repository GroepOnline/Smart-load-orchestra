package mcpadapter

import (
	"context"
	"errors"
	"net"
	"net/url"
	"regexp"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

const (
	errCodeAuth                 = "auth_error"
	errCodeTimeout              = "timeout"
	errCodeNetwork              = "network_error"
	errCodeResponseTooLarge     = "response_too_large"
	errCodeTelemetryUnavailable = "telemetry_unavailable"
	errCodeReadOnlyMode         = "read_only_mode"
	errCodeToolError            = "tool_error"

	maxErrorDetailBytes = 240
)

var (
	// ErrResponseTooLarge indicates a backend response exceeded the configured byte limit.
	ErrResponseTooLarge = errors.New("backend response exceeds configured byte limit")
	// ErrTelemetryUnavailable indicates the telemetry plane is not configured or mounted.
	ErrTelemetryUnavailable = errors.New("telemetry plane is not configured")

	bearerTokenRe = regexp.MustCompile(`(?i)\b(bearer|dpop)\s+[A-Za-z0-9._~+/=-]+`)
	jwtTokenRe    = regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b`)
)

type classifiedError struct {
	code      string
	detail    string
	retryable bool
	hint      string
	cause     error
}

func (e *classifiedError) Error() string {
	if e.cause != nil {
		return e.cause.Error()
	}
	return e.detail
}

func (e *classifiedError) Unwrap() error {
	return e.cause
}

func newClassifiedError(code, detail string, retryable bool, hint string, cause error) *classifiedError {
	return &classifiedError{
		code:      code,
		detail:    detail,
		retryable: retryable,
		hint:      hint,
		cause:     cause,
	}
}

func classifyToolError(err error) map[string]any {
	if err == nil {
		return buildToolErrorPayload(errCodeToolError, "tool execution failed", false, defaultToolErrorHint())
	}
	if ce, ok := errors.AsType[*classifiedError](err); ok {
		detail := sanitizeErrorDetail(ce.detail)
		if detail == "" {
			detail = defaultDetailForCode(ce.code)
		}
		hint := strings.TrimSpace(ce.hint)
		if hint == "" {
			hint = defaultHintForCode(ce.code)
		}
		return buildToolErrorPayload(ce.code, detail, ce.retryable, hint)
	}
	if errors.Is(err, ErrTelemetryUnavailable) {
		return buildToolErrorPayload(errCodeTelemetryUnavailable, defaultDetailForCode(errCodeTelemetryUnavailable), false, defaultHintForCode(errCodeTelemetryUnavailable))
	}
	if errors.Is(err, ErrResponseTooLarge) || strings.Contains(strings.ToLower(err.Error()), "response body exceeds") {
		return buildToolErrorPayload(errCodeResponseTooLarge, defaultDetailForCode(errCodeResponseTooLarge), false, defaultHintForCode(errCodeResponseTooLarge))
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return buildToolErrorPayload(errCodeTimeout, defaultDetailForCode(errCodeTimeout), true, defaultHintForCode(errCodeTimeout))
	}
	if isAuthSentinelError(err) {
		return buildToolErrorPayload(errCodeAuth, sanitizeErrorDetail(err.Error()), false, defaultHintForCode(errCodeAuth))
	}
	if netErr, ok := errors.AsType[net.Error](err); ok {
		if netErr.Timeout() {
			return buildToolErrorPayload(errCodeTimeout, defaultDetailForCode(errCodeTimeout), true, defaultHintForCode(errCodeTimeout))
		}
		return buildToolErrorPayload(errCodeNetwork, sanitizeErrorDetail(err.Error()), true, defaultHintForCode(errCodeNetwork))
	}
	if _, ok := errors.AsType[*url.Error](err); ok {
		return buildToolErrorPayload(errCodeNetwork, sanitizeErrorDetail(err.Error()), true, defaultHintForCode(errCodeNetwork))
	}
	return buildToolErrorPayload(errCodeToolError, "tool execution failed", false, defaultToolErrorHint())
}

func isAuthSentinelError(err error) bool {
	return errors.Is(err, auth.ErrMissingToken) ||
		errors.Is(err, auth.ErrMalformedToken) ||
		errors.Is(err, auth.ErrToken) ||
		errors.Is(err, auth.ErrTokenExpired) ||
		errors.Is(err, auth.ErrTokenInactive) ||
		errors.Is(err, auth.ErrTokenRevoked) ||
		errors.Is(err, auth.ErrDPoPRequired) ||
		errors.Is(err, auth.ErrMissingDPoPProof) ||
		errors.Is(err, auth.ErrInvalidDPoPProof) ||
		errors.Is(err, auth.ErrDuplicateDPoPProof) ||
		errors.Is(err, auth.ErrDPoPUnboundToken) ||
		errors.Is(err, auth.ErrDPoPProofReplayed) ||
		errors.Is(err, auth.ErrIntrospectionUnavailable)
}

func buildToolErrorPayload(code, detail string, retryable bool, hint string) map[string]any {
	return map[string]any{
		"code":      code,
		"detail":    detail,
		"retryable": retryable,
		"hint":      hint,
	}
}

func sanitizeErrorDetail(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if idx := strings.IndexAny(trimmed, "\r\n"); idx >= 0 {
		trimmed = strings.TrimSpace(trimmed[:idx])
	}
	trimmed = bearerTokenRe.ReplaceAllString(trimmed, "$1 [redacted]")
	trimmed = jwtTokenRe.ReplaceAllString(trimmed, "[redacted]")
	if len(trimmed) > maxErrorDetailBytes {
		trimmed = strings.TrimSpace(trimmed[:maxErrorDetailBytes]) + "..."
	}
	return trimmed
}

func defaultDetailForCode(code string) string {
	switch code {
	case errCodeAuth:
		return "authentication failed while acquiring or presenting credentials"
	case errCodeTimeout:
		return "backend request timed out"
	case errCodeNetwork:
		return "failed to reach backend endpoint"
	case errCodeResponseTooLarge:
		return "backend response exceeded the configured byte limit"
	case errCodeTelemetryUnavailable:
		return "telemetry plane is not configured or unavailable"
	default:
		return "tool execution failed"
	}
}

func defaultHintForCode(code string) string {
	switch code {
	case errCodeAuth:
		return "Run 'chef-cli login' or verify CHEF_AUTH_TOKEN / OAuth client credentials and run 'chef-cli mcp --doctor'."
	case errCodeTimeout:
		return "Retry the tool call or verify control/telemetry plane latency and CHEF_CONTROL_ENDPOINT."
	case errCodeNetwork:
		return "Check network connectivity and verify CHEF_CONTROL_ENDPOINT / CHEF_TELEMETRY_ENDPOINT with 'chef-cli mcp --doctor'."
	case errCodeResponseTooLarge:
		return "Narrow the query with a smaller 'limit' or pagination cursor."
	case errCodeTelemetryUnavailable:
		return "Configure CHEF_TELEMETRY_ENDPOINT or enable the telemetry plane on chef-server (--planes=control,telemetry)."
	default:
		return defaultToolErrorHint()
	}
}

func defaultToolErrorHint() string {
	return "Verify endpoint and credential setup with 'chef-cli mcp --doctor' or inspect server logs."
}
