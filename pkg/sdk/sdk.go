// Package sdk provides public Go constructors for Smart-load-orchestra's
// control, node, and telemetry API clients backed by pkg/httpclient.
package sdk

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/sdk/control"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/sdk/node"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/sdk/telemetry"
)

// DefaultTimeout is the default request timeout applied by SDK constructors.
const DefaultTimeout = 10 * time.Second

// TokenProvider returns a bearer token for outbound Orchestra API requests.
type TokenProvider func(ctx context.Context) (string, error)

// Config configures public Smart-load-orchestra Go SDK clients.
type Config struct {
	ServerURL     string
	Component     string
	Version       string
	Timeout       time.Duration
	TokenProvider TokenProvider
	HTTPClient    *http.Client
	ClientOptions []httpclient.Option
}

func (c Config) buildHTTPClient() (*http.Client, error) {
	if strings.TrimSpace(c.ServerURL) == "" {
		return nil, errors.New("sdk: ServerURL is required")
	}
	if c.HTTPClient != nil {
		return c.HTTPClient, nil
	}
	component := c.Component
	if component == "" {
		component = "sdk"
	}
	version := c.Version
	if version == "" {
		version = "0.1.0"
	}
	hc, err := httpclient.New(component, version, c.ClientOptions...)
	if err != nil {
		return nil, fmt.Errorf("sdk: construct httpclient: %w", err)
	}
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	hc.Timeout = timeout
	return hc, nil
}

func bearerEditor(provider TokenProvider) func(ctx context.Context, req *http.Request) error {
	return func(ctx context.Context, req *http.Request) error {
		if provider == nil {
			return nil
		}
		tok, err := provider(ctx)
		if err != nil {
			return fmt.Errorf("sdk: resolve access token: %w", err)
		}
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		return nil
	}
}

// NewControlClient constructs a typed Control plane client using pkg/httpclient.
func NewControlClient(cfg Config) (*control.ClientWithResponses, error) {
	hc, err := cfg.buildHTTPClient()
	if err != nil {
		return nil, err
	}
	return control.NewClientWithResponses(
		cfg.ServerURL,
		control.WithHTTPClient(hc),
		control.WithRequestEditorFn(bearerEditor(cfg.TokenProvider)),
	)
}

// NewNodeClient constructs a typed Node plane client using pkg/httpclient.
func NewNodeClient(cfg Config) (*node.ClientWithResponses, error) {
	hc, err := cfg.buildHTTPClient()
	if err != nil {
		return nil, err
	}
	return node.NewClientWithResponses(
		cfg.ServerURL,
		node.WithHTTPClient(hc),
		node.WithRequestEditorFn(bearerEditor(cfg.TokenProvider)),
	)
}

// NewTelemetryClient constructs a typed Telemetry plane client using pkg/httpclient.
func NewTelemetryClient(cfg Config) (*telemetry.ClientWithResponses, error) {
	hc, err := cfg.buildHTTPClient()
	if err != nil {
		return nil, err
	}
	return telemetry.NewClientWithResponses(
		cfg.ServerURL,
		telemetry.WithHTTPClient(hc),
		telemetry.WithRequestEditorFn(bearerEditor(cfg.TokenProvider)),
	)
}
