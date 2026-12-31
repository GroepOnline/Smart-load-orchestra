package mcpadapter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	internalauth "github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

// RemoteRequestConfig configures a RequestFunc that forwards MCP tool calls to
// remote Control and Telemetry plane HTTP endpoints using an auth.TokenSource.
type RemoteRequestConfig struct {
	Client            auth.Doer
	TokenSource       auth.TokenSource
	ControlEndpoint   string
	TelemetryEndpoint string
	ReadBody          func(*http.Response) ([]byte, error)
	WrapTransportErr  func(method, usedToken string, err error) error
}

// NewRemoteRequestFunc returns a RequestFunc that dispatches APIRequest calls
// over HTTP with auth.DoWithAuthRetry and forwards tool-supplied headers.
func NewRemoteRequestFunc(cfg RemoteRequestConfig) RequestFunc {
	readBody := cfg.ReadBody
	if readBody == nil {
		readBody = defaultReadRemoteBody
	}
	wrapErr := cfg.WrapTransportErr
	if wrapErr == nil {
		wrapErr = func(method, usedToken string, err error) error {
			msg := auth.RedactTokenSource(cfg.TokenSource, err.Error(), usedToken)
			return fmt.Errorf("%s request failed: %s", method, msg)
		}
	}
	var tokenSource auth.TokenSource
	if cfg.TokenSource != nil {
		tokenSource = &classifyingTokenSource{inner: cfg.TokenSource}
	}
	return func(ctx context.Context, req APIRequest) (APIResponse, error) {
		baseURL := strings.TrimSpace(cfg.ControlEndpoint)
		if req.Plane == PlaneTelemetry {
			baseURL = strings.TrimSpace(cfg.TelemetryEndpoint)
			if baseURL == "" {
				return APIResponse{}, &toolFailureError{
					Code:      errCodeTelemetryUnavailable,
					Detail:    "telemetry endpoint is not configured",
					Retryable: false,
					Hint:      hintForErrorCode(errCodeTelemetryUnavailable),
					Cause:     ErrTelemetryUnavailable,
				}
			}
		}
		targetURL := baseURL + req.Path
		res, usedToken, err := auth.DoWithAuthRetry(ctx, tokenSource, func(tok string) (*http.Request, error) {
			var rdr io.Reader
			if len(req.Body) > 0 {
				rdr = bytes.NewReader(req.Body)
			}
			httpReq, reqErr := http.NewRequestWithContext(ctx, req.Method, targetURL, rdr)
			if reqErr != nil {
				return nil, fmt.Errorf("build %s %s request: %w", req.Method, req.Path, reqErr)
			}
			httpReq.Header.Set("Accept", "application/json")
			if len(req.Body) > 0 {
				httpReq.Header.Set("Content-Type", "application/json")
			}
			if tok != "" {
				httpReq.Header.Set("Authorization", "Bearer "+tok)
			}
			for name, values := range req.Headers {
				for _, value := range values {
					httpReq.Header.Set(name, value)
				}
			}
			return httpReq, nil
		}, cfg.Client.Do)
		if err != nil {
			wrapped := wrapErr(req.Method, usedToken, err)
			return APIResponse{}, classifyRemoteError(cfg.TokenSource, usedToken, err, wrapped)
		}
		defer func() { _ = res.Body.Close() }()
		body, err := readBody(res)
		if err != nil {
			return APIResponse{}, classifyRemoteReadError(cfg.TokenSource, usedToken, err)
		}
		return APIResponse{
			StatusCode: res.StatusCode,
			Headers:    res.Header.Clone(),
			Body:       body,
		}, nil
	}
}

func classifyRemoteError(ts auth.TokenSource, usedToken string, rawErr, wrappedErr error) error {
	code, retryable := detectErrorClass(rawErr)
	if code == errCodeToolError {
		code = errCodeNetworkError
		retryable = true
	}
	detail := auth.RedactTokenSource(ts, wrappedErr.Error(), usedToken)
	return &toolFailureError{
		Code:      code,
		Detail:    sanitizeErrorDetail(detail),
		Retryable: retryable,
		Hint:      hintForErrorCode(code),
		Cause:     wrappedErr,
	}
}

func classifyRemoteReadError(ts auth.TokenSource, usedToken string, err error) error {
	if _, ok := errors.AsType[*toolFailureError](err); ok {
		return err
	}
	code, retryable := detectErrorClass(err)
	if code == errCodeToolError && strings.Contains(strings.ToLower(err.Error()), "exceeds") && strings.Contains(strings.ToLower(err.Error()), "bytes") {
		code = errCodeResponseTooLarge
		retryable = false
	}
	detail := auth.RedactTokenSource(ts, err.Error(), usedToken)
	return &toolFailureError{
		Code:      code,
		Detail:    sanitizeErrorDetail(detail),
		Retryable: retryable,
		Hint:      hintForErrorCode(code),
		Cause:     err,
	}
}

type classifyingTokenSource struct {
	inner auth.TokenSource
}

func (c *classifyingTokenSource) Token(ctx context.Context) (string, error) {
	tok, err := c.inner.Token(ctx)
	if err != nil {
		if isTimeoutError(err) || errors.Is(err, context.Canceled) {
			return "", err
		}
		return "", fmt.Errorf("%w: %s", ErrAuthFailure, sanitizeErrorDetail(auth.RedactTokenSource(c.inner, err.Error(), "")))
	}
	return tok, nil
}

func (c *classifyingTokenSource) Invalidate(token string) bool {
	return c.inner.Invalidate(token)
}

func (c *classifyingTokenSource) TokenType() string {
	type typedTokenSource interface {
		TokenType() string
	}
	if ts, ok := c.inner.(typedTokenSource); ok {
		return ts.TokenType()
	}
	return ""
}

func (c *classifyingTokenSource) DPoPProof(method, rawURL, accessToken, nonce string) (string, error) {
	type dpopProofSource interface {
		DPoPProof(method, rawURL, accessToken, nonce string) (string, error)
	}
	if ts, ok := c.inner.(dpopProofSource); ok {
		return ts.DPoPProof(method, rawURL, accessToken, nonce)
	}
	return "", internalauth.ErrMissingDPoPProof
}

func (c *classifyingTokenSource) ResourceDPoPNonce(rawURL string) string {
	if store, ok := c.inner.(auth.DPoPResourceNonceStore); ok {
		return store.ResourceDPoPNonce(rawURL)
	}
	return ""
}

func (c *classifyingTokenSource) RecordResourceDPoPNonce(rawURL, nonce string) {
	if store, ok := c.inner.(auth.DPoPResourceNonceStore); ok {
		store.RecordResourceDPoPNonce(rawURL, nonce)
	}
}

func (c *classifyingTokenSource) Redact(text string) string {
	if redactor, ok := c.inner.(auth.SecretRedactor); ok {
		return redactor.Redact(text)
	}
	return text
}

func defaultReadRemoteBody(res *http.Response) ([]byte, error) {
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(res.Body, DefaultMaxResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read response body: %w", err)
	}
	if int64(len(body)) > DefaultMaxResponseBytes {
		return nil, fmt.Errorf("%w (%d bytes)", ErrResponseTooLarge, DefaultMaxResponseBytes)
	}
	return body, nil
}
