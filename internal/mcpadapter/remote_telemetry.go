package mcpadapter

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

// RemoteTelemetryConfig configures authenticated service-to-service HTTP
// forwarding of PlaneTelemetry MCP tool calls when the telemetry plane is not
// mounted in-process on the control plane.
type RemoteTelemetryConfig struct {
	Endpoint         string
	Client           auth.Doer
	TokenSource      auth.TokenSource
	MaxResponseBytes int64
}

// NewRemoteTelemetryRequestFunc validates cfg fail-closed and returns a
// RequestFunc that forwards PlaneTelemetry calls over authenticated HTTP
// without replaying incoming client Authorization or DPoP proof headers.
func NewRemoteTelemetryRequestFunc(cfg RemoteTelemetryConfig) (RequestFunc, error) {
	endpoint, err := normalizeRemoteTelemetryEndpoint(cfg.Endpoint)
	if err != nil {
		return nil, err
	}
	if cfg.Client == nil {
		return nil, errors.New("mcpadapter: remote telemetry HTTP client is required")
	}
	if cfg.TokenSource == nil {
		return nil, errors.New("mcpadapter: remote telemetry service token source is required")
	}
	maxResp := cfg.MaxResponseBytes
	if maxResp <= 0 {
		maxResp = DefaultMaxResponseBytes
	}
	remoteFn := NewRemoteRequestFunc(RemoteRequestConfig{
		Client:            cfg.Client,
		TokenSource:       cfg.TokenSource,
		TelemetryEndpoint: endpoint,
		ReadBody: func(res *http.Response) ([]byte, error) {
			return readBoundedRemoteBody(res, maxResp)
		},
	})
	return func(ctx context.Context, req APIRequest) (APIResponse, error) {
		if req.Plane != PlaneTelemetry {
			return APIResponse{}, &toolFailureError{
				Code:      errCodeTelemetryUnavailable,
				Detail:    "remote telemetry forwarder only handles telemetry plane requests",
				Retryable: false,
				Hint:      hintForErrorCode(errCodeTelemetryUnavailable),
				Cause:     ErrTelemetryUnavailable,
			}
		}
		sanitized := req
		if len(req.Headers) > 0 {
			cloned := req.Headers.Clone()
			cloned.Del("Authorization")
			cloned.Del("DPoP")
			sanitized.Headers = cloned
		}
		return remoteFn(ctx, sanitized)
	}, nil
}

func normalizeRemoteTelemetryEndpoint(raw string) (string, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return "", errors.New("mcpadapter: remote telemetry endpoint is required")
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return "", fmt.Errorf("mcpadapter: invalid remote telemetry endpoint %q", raw)
	}
	if parsed.User != nil {
		return "", errors.New("mcpadapter: remote telemetry endpoint must not embed credentials")
	}
	return trimmed, nil
}

func readBoundedRemoteBody(res *http.Response, limit int64) ([]byte, error) {
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if err != nil {
		return nil, fmt.Errorf("read response body: %w", err)
	}
	if int64(len(body)) > limit {
		return nil, fmt.Errorf("%w (%d bytes)", ErrResponseTooLarge, limit)
	}
	return body, nil
}
