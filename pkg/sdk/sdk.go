// Package sdk provides public Go constructors for Smart-load-orchestra's
// control, node, and telemetry API clients backed by pkg/httpclient.
package sdk

import (
	"context"
	"crypto"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/sdk/control"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/sdk/node"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/sdk/telemetry"
)

// DefaultTimeout is the default request timeout applied by SDK constructors.
const DefaultTimeout = 10 * time.Second

// TokenProvider returns a bearer token for outbound Orchestra API requests.
type TokenProvider func(ctx context.Context) (string, error)

// DPoPAuthConfig configures OAuth 2.1 token acquisition with optional RFC 9449
// DPoP sender-constrained proofs and DPoP-Nonce retry handling.
type DPoPAuthConfig struct {
	TokenURL               string
	ClientID               string
	AuthMethod             string
	ClientSecret           string
	ClientSecretFile       string
	ClientSecretAuthMethod string
	PrivateKey             crypto.Signer
	PrivateKeyPEM          []byte
	PrivateKeyFile         string
	DPoPKey                crypto.Signer
	DPoPKeyPEM             []byte
	DPoPKeyFile            string
	KeyID                  string
	Audience               string
	AssertionTTL           time.Duration
	Resource               string
	Scope                  string
	RefreshSkew            time.Duration
	Timeout                time.Duration
	HTTPClient             *http.Client
}

// Config configures public Smart-load-orchestra Go SDK clients.
type Config struct {
	ServerURL     string
	Component     string
	Version       string
	Timeout       time.Duration
	TokenSource   auth.TokenSource
	TokenProvider TokenProvider
	OAuth         *DPoPAuthConfig
	HTTPClient    *http.Client
	ClientOptions []httpclient.Option
}

type authDoer struct {
	client *http.Client
	ts     auth.TokenSource
}

func (d *authDoer) Do(req *http.Request) (*http.Response, error) {
	if req == nil {
		return nil, errors.New("sdk: request is nil")
	}
	var attempt int
	res, usedToken, err := auth.DoWithAuthRetry(req.Context(), d.ts, func(tok string) (*http.Request, error) {
		cloned := req.Clone(req.Context())
		if attempt > 0 && req.Body != nil {
			if req.GetBody == nil {
				return nil, errors.New("sdk: cannot replay request body on auth retry")
			}
			body, bodyErr := req.GetBody()
			if bodyErr != nil {
				return nil, fmt.Errorf("sdk: replay request body: %w", bodyErr)
			}
			cloned.Body = body
		}
		attempt++
		if tok != "" {
			cloned.Header.Set("Authorization", "Bearer "+tok)
		}
		return cloned, nil
	}, d.client.Do)
	if err != nil {
		return nil, auth.RedactError(d.ts, err, usedToken)
	}
	return res, nil
}

func (c Config) validateAuthConfig() error {
	configured := 0
	if c.TokenSource != nil {
		configured++
	}
	if c.TokenProvider != nil {
		configured++
	}
	if c.OAuth != nil {
		configured++
	}
	if configured > 1 {
		return errors.New("sdk: TokenSource, TokenProvider, and OAuth are mutually exclusive")
	}
	return nil
}

func (c Config) resolvedIdentity() (component, version string) {
	component = strings.TrimSpace(c.Component)
	if component == "" {
		component = "sdk"
	}
	version = strings.TrimSpace(c.Version)
	if version == "" {
		version = "0.1.0"
	}
	return component, version
}

func (c Config) buildHTTPClient() (*http.Client, error) {
	if strings.TrimSpace(c.ServerURL) == "" {
		return nil, errors.New("sdk: ServerURL is required")
	}
	if err := c.validateAuthConfig(); err != nil {
		return nil, err
	}
	var hc *http.Client
	if c.HTTPClient != nil {
		cloned := *c.HTTPClient
		hc = &cloned
	} else {
		component, version := c.resolvedIdentity()
		var err error
		hc, err = httpclient.New(component, version, c.ClientOptions...)
		if err != nil {
			return nil, fmt.Errorf("sdk: construct httpclient: %w", err)
		}
		timeout := c.Timeout
		if timeout <= 0 {
			timeout = DefaultTimeout
		}
		hc.Timeout = timeout
	}
	if c.OAuth != nil {
		rt, err := c.newOAuthRoundTripper(hc.Transport)
		if err != nil {
			return nil, err
		}
		hc.Transport = rt
	}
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
	if cfg.TokenSource != nil {
		return control.NewClientWithResponses(
			cfg.ServerURL,
			control.WithHTTPClient(&authDoer{client: hc, ts: cfg.TokenSource}),
		)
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
	if cfg.TokenSource != nil {
		return node.NewClientWithResponses(
			cfg.ServerURL,
			node.WithHTTPClient(&authDoer{client: hc, ts: cfg.TokenSource}),
		)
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
	if cfg.TokenSource != nil {
		return telemetry.NewClientWithResponses(
			cfg.ServerURL,
			telemetry.WithHTTPClient(&authDoer{client: hc, ts: cfg.TokenSource}),
		)
	}
	return telemetry.NewClientWithResponses(
		cfg.ServerURL,
		telemetry.WithHTTPClient(hc),
		telemetry.WithRequestEditorFn(bearerEditor(cfg.TokenProvider)),
	)
}
