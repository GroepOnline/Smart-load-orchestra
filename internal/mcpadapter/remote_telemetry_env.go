package mcpadapter

import (
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

const (
	defaultRemoteTelemetryTimeout = 10 * time.Second
	maxRemoteTelemetryTimeoutMS   = math.MaxInt64 / int64(time.Millisecond)
)

// RemoteTelemetryEnvConfig supplies optional file-config fallbacks and client
// identity for building a remote MCP telemetry forwarder from environment.
type RemoteTelemetryEnvConfig struct {
	EndpointURL string
	TimeoutMS   int64
	Component   string
	Version     string
}

// NewRemoteTelemetryRequestFuncFromEnv resolves CHEF_TELEMETRY_PLANE_URL (or
// cfg.EndpointURL) and returns nil when no remote telemetry endpoint is
// configured. When an endpoint is configured, it fails closed unless a valid
// timeout and service token source are available.
func NewRemoteTelemetryRequestFuncFromEnv(cfg RemoteTelemetryEnvConfig) (RequestFunc, error) {
	endpoint := strings.TrimSpace(os.Getenv("CHEF_TELEMETRY_PLANE_URL"))
	if endpoint == "" {
		endpoint = strings.TrimSpace(cfg.EndpointURL)
	}
	if endpoint == "" {
		return nil, nil
	}
	timeout, err := resolveRemoteTelemetryTimeout(cfg.TimeoutMS)
	if err != nil {
		return nil, err
	}
	client, err := httpclient.New(cfg.Component, cfg.Version)
	if err != nil {
		return nil, fmt.Errorf("remote telemetry HTTP client: %w", err)
	}
	client.Timeout = timeout
	tokenSource, err := pkgauth.NewTokenSourceFromEnv(pkgauth.TokenSourceEnvOptions{
		TokenURL:         os.Getenv("CHEF_TELEMETRY_PLANE_TOKEN_URL"),
		ClientID:         os.Getenv("CHEF_TELEMETRY_PLANE_CLIENT_ID"),
		ClientSecret:     os.Getenv("CHEF_TELEMETRY_PLANE_CLIENT_SECRET"),
		ClientSecretFile: os.Getenv("CHEF_TELEMETRY_PLANE_CLIENT_SECRET_FILE"),
		PrivateKeyFile:   os.Getenv("CHEF_TELEMETRY_PLANE_PRIVATE_KEY_FILE"),
		PrivateKeyID:     os.Getenv("CHEF_TELEMETRY_PLANE_PRIVATE_KEY_ID"),
		DPoPKeyFile:      os.Getenv("CHEF_TELEMETRY_PLANE_DPOP_KEY_FILE"),
		AuthMethod:       os.Getenv("CHEF_TELEMETRY_PLANE_AUTH_METHOD"),
		Resource:         os.Getenv("CHEF_TELEMETRY_PLANE_AUTH_RESOURCE"),
		Scope:            os.Getenv("CHEF_TELEMETRY_PLANE_AUTH_SCOPE"),
		StaticToken:      os.Getenv("CHEF_TELEMETRY_PLANE_TOKEN"),
		StaticTokenFile:  os.Getenv("CHEF_TELEMETRY_PLANE_TOKEN_FILE"),
		RequireToken:     true,
		Component:        cfg.Component,
		Version:          cfg.Version,
		Timeout:          timeout,
		Client:           client,
	})
	if err != nil {
		return nil, fmt.Errorf("remote telemetry service token source: %w", err)
	}
	return NewRemoteTelemetryRequestFunc(RemoteTelemetryConfig{
		Endpoint:         endpoint,
		Client:           client,
		TokenSource:      tokenSource,
		MaxResponseBytes: DefaultMaxResponseBytes,
	})
}

func resolveRemoteTelemetryTimeout(configTimeoutMS int64) (time.Duration, error) {
	if raw := strings.TrimSpace(os.Getenv("CHEF_TELEMETRY_PLANE_TIMEOUT_MS")); raw != "" {
		ms, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || ms < 1 || ms > maxRemoteTelemetryTimeoutMS {
			return 0, fmt.Errorf("invalid CHEF_TELEMETRY_PLANE_TIMEOUT_MS %q: expected positive integer milliseconds within duration bounds", raw)
		}
		return time.Duration(ms) * time.Millisecond, nil
	}
	if configTimeoutMS > maxRemoteTelemetryTimeoutMS {
		return 0, fmt.Errorf("control plane config telemetry_plane_timeout_ms exceeds maximum duration")
	}
	if configTimeoutMS > 0 {
		return time.Duration(configTimeoutMS) * time.Millisecond, nil
	}
	if configTimeoutMS < 0 {
		return 0, fmt.Errorf("control plane config telemetry_plane_timeout_ms must be positive")
	}
	return defaultRemoteTelemetryTimeout, nil
}
