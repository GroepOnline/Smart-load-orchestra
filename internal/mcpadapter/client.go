package mcpadapter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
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
		wrapErr = func(method, _ string, err error) error {
			return fmt.Errorf("%s request failed: %w", method, err)
		}
	}
	return func(ctx context.Context, req APIRequest) (APIResponse, error) {
		baseURL := strings.TrimSpace(cfg.ControlEndpoint)
		if req.Plane == PlaneTelemetry {
			baseURL = strings.TrimSpace(cfg.TelemetryEndpoint)
			if baseURL == "" {
				return APIResponse{}, newClassifiedError(
					errCodeTelemetryUnavailable,
					defaultDetailForCode(errCodeTelemetryUnavailable),
					false,
					defaultHintForCode(errCodeTelemetryUnavailable),
					ErrTelemetryUnavailable,
				)
			}
		}
		targetURL := baseURL + req.Path
		var lastDoErr error
		var didCallDo bool
		res, usedToken, err := auth.DoWithAuthRetry(ctx, cfg.TokenSource, func(tok string) (*http.Request, error) {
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
		}, func(httpReq *http.Request) (*http.Response, error) {
			didCallDo = true
			resp, doErr := cfg.Client.Do(httpReq)
			lastDoErr = doErr
			return resp, doErr
		})
		if err != nil {
			wrapped := wrapErr(req.Method, usedToken, err)
			return APIResponse{}, classifyRemoteDispatchError(err, wrapped, didCallDo, lastDoErr)
		}
		defer func() { _ = res.Body.Close() }()
		body, err := readBody(res)
		if err != nil {
			return APIResponse{}, classifyRemoteReadError(err)
		}
		return APIResponse{
			StatusCode: res.StatusCode,
			Headers:    res.Header.Clone(),
			Body:       body,
		}, nil
	}
}

func classifyRemoteDispatchError(rawErr, wrapped error, didCallDo bool, lastDoErr error) error {
	if errors.Is(rawErr, context.DeadlineExceeded) {
		return newClassifiedError(errCodeTimeout, defaultDetailForCode(errCodeTimeout), true, defaultHintForCode(errCodeTimeout), wrapped)
	}
	if netErr, ok := errors.AsType[net.Error](rawErr); ok && netErr.Timeout() {
		return newClassifiedError(errCodeTimeout, defaultDetailForCode(errCodeTimeout), true, defaultHintForCode(errCodeTimeout), wrapped)
	}
	if !didCallDo || lastDoErr == nil {
		return newClassifiedError(errCodeAuth, sanitizeErrorDetail(wrapped.Error()), false, defaultHintForCode(errCodeAuth), wrapped)
	}
	return newClassifiedError(errCodeNetwork, sanitizeErrorDetail(wrapped.Error()), true, defaultHintForCode(errCodeNetwork), wrapped)
}

func classifyRemoteReadError(err error) error {
	if errors.Is(err, ErrResponseTooLarge) || strings.Contains(strings.ToLower(err.Error()), "response body exceeds") {
		return newClassifiedError(errCodeResponseTooLarge, defaultDetailForCode(errCodeResponseTooLarge), false, defaultHintForCode(errCodeResponseTooLarge), err)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return newClassifiedError(errCodeTimeout, defaultDetailForCode(errCodeTimeout), true, defaultHintForCode(errCodeTimeout), err)
	}
	return newClassifiedError(errCodeNetwork, sanitizeErrorDetail(err.Error()), true, defaultHintForCode(errCodeNetwork), err)
}

func defaultReadRemoteBody(res *http.Response) ([]byte, error) {
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(res.Body, DefaultMaxResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read response body: %w", err)
	}
	if int64(len(body)) > DefaultMaxResponseBytes {
		return nil, fmt.Errorf("%w: exceeds %d bytes", ErrResponseTooLarge, DefaultMaxResponseBytes)
	}
	return body, nil
}
