package httpclient

import (
	"context"
	"fmt"
	"net/http"
	"regexp"

	"github.com/coder/websocket"
)

var token = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+-]*$`)

type agentTransport struct {
	base    http.RoundTripper
	agent   string
	breaker *Breaker
}

func (t agentTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("User-Agent", t.agent)
	if t.breaker == nil {
		return t.base.RoundTrip(req)
	}
	return t.breaker.RoundTrip(t.base, req)
}

// RoundTrip applies breaker b to base. An open circuit returns a
// *CircuitOpenError without touching the network.
func (b *Breaker) RoundTrip(base http.RoundTripper, req *http.Request) (*http.Response, error) {
	if b == nil {
		return base.RoundTrip(req)
	}
	p, err := b.admit(destinationKey(req))
	if err != nil {
		return nil, err
	}
	res, err := base.RoundTrip(req)
	b.complete(p, classify(req.Context(), res, err))
	return res, err
}

// NewBreakerTransport wraps base so every request is guarded by b. A nil
// breaker returns base unchanged.
func NewBreakerTransport(b *Breaker, base http.RoundTripper) http.RoundTripper {
	if b == nil {
		return base
	}
	return breakerTransport{breaker: b, base: base}
}

type breakerTransport struct {
	breaker *Breaker
	base    http.RoundTripper
}

func (t breakerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return t.breaker.RoundTrip(t.base, req)
}

// Option customizes a client built by New.
type Option func(*clientConfig) error

type clientConfig struct {
	breaker *Breaker
}

// WithCircuitBreaker overrides the default resilience settings for outbound
// calls. The config is validated; an invalid config makes New fail.
func WithCircuitBreaker(cfg BreakerConfig) Option {
	return func(c *clientConfig) error {
		breaker, err := NewBreaker(cfg)
		if err != nil {
			return err
		}
		c.breaker = breaker
		return nil
	}
}

// WithoutCircuitBreaker disables the circuit breaker, for callers that manage
// resilience themselves.
func WithoutCircuitBreaker() Option {
	return func(c *clientConfig) error {
		c.breaker = nil
		return nil
	}
}

func New(component, version string, opts ...Option) (*http.Client, error) {
	if !token.MatchString(component) || !token.MatchString(version) {
		return nil, fmt.Errorf("invalid User-Agent component or version")
	}
	base := http.DefaultTransport
	if std, ok := base.(*http.Transport); ok {
		base = std.Clone()
	}
	breaker, err := NewBreaker(DefaultBreakerConfig())
	if err != nil {
		return nil, fmt.Errorf("httpclient: default circuit breaker: %w", err)
	}
	cfg := clientConfig{breaker: breaker}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&cfg); err != nil {
			return nil, err
		}
	}
	return &http.Client{
		Transport: agentTransport{
			base:    base,
			agent:   "chefgroep-exec-" + component + "/" + version,
			breaker: cfg.breaker,
		},
	}, nil
}

func Dial(ctx context.Context, endpoint, component, version string) (*websocket.Conn, *http.Response, error) {
	client, err := New(component, version)
	if err != nil {
		return nil, nil, err
	}
	return websocket.Dial(ctx, endpoint, &websocket.DialOptions{HTTPClient: client})
}
