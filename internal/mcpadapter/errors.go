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
	errCodeAuthError            = "auth_error"
	errCodeCanceled             = "canceled"
	errCodeTimeout              = "timeout"
	errCodeNetworkError         = "network_error"
	errCodeResponseTooLarge     = "response_too_large"
	errCodeTelemetryUnavailable = "telemetry_unavailable"
	errCodeToolError            = "tool_error"
	errCodeReadOnlyMode         = "read_only_mode"

	maxErrorDetailBytes = 256
)

var (
	// ErrResponseTooLarge indicates a backend response exceeded the configured byte limit.
	ErrResponseTooLarge = errors.New("backend response exceeds configured byte limit")
	// ErrTelemetryUnavailable indicates the telemetry plane is not configured or mounted.
	ErrTelemetryUnavailable = errors.New("telemetry plane is not configured or mounted")
	// ErrAuthFailure indicates credential acquisition, refresh, or verification failed.
	ErrAuthFailure = errors.New("authentication failed")
)

var (
	reAuthSchemeToken = regexp.MustCompile(`(?i)\b(Bearer|DPoP)\s+[^\s"]+`)
	reAuthHeader      = regexp.MustCompile(`(?i)(authorization|dpop)\s*:\s*[^\r\n]+`)
	reQuerySecret     = regexp.MustCompile(`(?i)([?&](?:access_token|token|signature|x-amz-signature|x-amz-security-token|x-amz-credential)=)[^&\s]+`)
)

type toolFailureError struct {
	Code      string
	Detail    string
	Retryable bool
	Hint      string
	Cause     error
}

func (e *toolFailureError) Error() string {
	if e.Detail != "" {
		return e.Detail
	}
	if e.Cause != nil {
		return e.Cause.Error()
	}
	return e.Code
}

func (e *toolFailureError) Unwrap() error { return e.Cause }

func (e *toolFailureError) toPayload() map[string]any {
	detail := sanitizeErrorDetail(e.Detail)
	if detail == "" {
		detail = defaultErrorDetail(e.Code)
	}
	return map[string]any{
		"code":      e.Code,
		"detail":    detail,
		"retryable": e.Retryable,
		"hint":      e.Hint,
	}
}

func classifyToolError(err error) map[string]any {
	if err == nil {
		return (&toolFailureError{
			Code:      errCodeToolError,
			Detail:    "tool execution failed",
			Retryable: false,
			Hint:      hintForErrorCode(errCodeToolError),
		}).toPayload()
	}
	if typed, ok := errors.AsType[*toolFailureError](err); ok {
		return typed.toPayload()
	}
	code, retryable := detectErrorClass(err)
	return (&toolFailureError{
		Code:      code,
		Detail:    sanitizeErrorDetail(err.Error()),
		Retryable: retryable,
		Hint:      hintForErrorCode(code),
		Cause:     err,
	}).toPayload()
}

func detectErrorClass(err error) (string, bool) {
	switch {
	case errors.Is(err, ErrTelemetryUnavailable):
		return errCodeTelemetryUnavailable, false
	case errors.Is(err, ErrResponseTooLarge):
		return errCodeResponseTooLarge, false
	case errors.Is(err, context.Canceled):
		return errCodeCanceled, false
	case isTimeoutError(err):
		return errCodeTimeout, true
	case isAuthError(err):
		return errCodeAuthError, false
	case isNetworkError(err):
		return errCodeNetworkError, true
	default:
		return errCodeToolError, false
	}
}

func isTimeoutError(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	netErr, ok := errors.AsType[net.Error](err)
	return ok && netErr.Timeout()
}

func isAuthError(err error) bool {
	return errors.Is(err, ErrAuthFailure) ||
		errors.Is(err, auth.ErrToken) ||
		errors.Is(err, auth.ErrMissingToken) ||
		errors.Is(err, auth.ErrMalformedToken) ||
		errors.Is(err, auth.ErrDPoPRequired) ||
		errors.Is(err, auth.ErrInvalidDPoPProof) ||
		errors.Is(err, auth.ErrMissingDPoPProof) ||
		errors.Is(err, auth.ErrDPoPUnboundToken) ||
		errors.Is(err, auth.ErrDuplicateDPoPProof)
}

func isNetworkError(err error) bool {
	if _, ok := errors.AsType[*url.Error](err); ok {
		return true
	}
	if _, ok := errors.AsType[*net.OpError](err); ok {
		return true
	}
	if _, ok := errors.AsType[net.Error](err); ok {
		return true
	}
	return false
}

func defaultErrorDetail(code string) string {
	switch code {
	case errCodeAuthError:
		return "authentication failed"
	case errCodeCanceled:
		return "request was canceled"
	case errCodeTimeout:
		return "backend request timed out"
	case errCodeNetworkError:
		return "backend network request failed"
	case errCodeResponseTooLarge:
		return "backend response exceeds configured byte limit"
	case errCodeTelemetryUnavailable:
		return "telemetry plane is not configured or mounted"
	case errCodeReadOnlyMode:
		return "server is in read-only mode"
	default:
		return "tool execution failed"
	}
}

func hintForErrorCode(code string) string {
	switch code {
	case errCodeAuthError:
		return "Re-authenticate with 'chef-cli login' or verify CHEF_AUTH_TOKEN / OAuth client credentials."
	case errCodeCanceled:
		return "The request was canceled before completion; re-issue the tool call if still needed."
	case errCodeTimeout:
		return "Retry the tool call or narrow the request using filters or a smaller pagination limit."
	case errCodeNetworkError:
		return "Verify CHEF_CONTROL_ENDPOINT / CHEF_TELEMETRY_ENDPOINT and connectivity, or run 'chef-cli mcp --doctor'."
	case errCodeResponseTooLarge:
		return "Narrow the request with pagination (limit/cursor) or filters to keep the response within the size limit."
	case errCodeTelemetryUnavailable:
		return "Configure CHEF_TELEMETRY_ENDPOINT (--telemetry-endpoint) or enable the telemetry plane on chef-server."
	case errCodeReadOnlyMode:
		return "Restart the MCP server without --read-only to allow mutating or approval tools."
	default:
		return "Inspect the error detail and server logs, then retry with valid inputs."
	}
}

func sanitizeErrorDetail(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if idx := strings.IndexAny(s, "\r\n"); idx >= 0 {
		s = strings.TrimSpace(s[:idx])
	}
	s = reAuthHeader.ReplaceAllString(s, "$1: [redacted]")
	s = reAuthSchemeToken.ReplaceAllString(s, "$1 [redacted]")
	s = reQuerySecret.ReplaceAllString(s, "$1[redacted]")
	if len(s) > maxErrorDetailBytes {
		s = strings.TrimSpace(s[:maxErrorDetailBytes]) + "..."
	}
	return s
}
