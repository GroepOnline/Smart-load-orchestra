package httpclient

import (
	"context"
	"fmt"
	"net/http"
	"regexp"
	"sync"

	"github.com/coder/websocket"
)

// ContextHeaderInjector injects outbound propagation headers (such as W3C
// traceparent, tracestate, and X-Request-Id) derived from ctx into h.
type ContextHeaderInjector func(ctx context.Context, h http.Header)

var (
	defaultInjectorMu sync.RWMutex
	defaultInjector   ContextHeaderInjector
)

// RegisterContextHeaderInjector installs the process-wide default header
// injector invoked by agentTransport.RoundTrip when no per-client injector is
// configured.
func RegisterContextHeaderInjector(fn ContextHeaderInjector) {
	defaultInjectorMu.Lock()
	defaultInjector = fn
	defaultInjectorMu.Unlock()
}

func currentDefaultInjector() ContextHeaderInjector {
	defaultInjectorMu.RLock()
	fn := defaultInjector
	defaultInjectorMu.RUnlock()
	return fn
}

var token = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+-]*$`)

type agentTransport struct {
	base     http.RoundTripper
	agent    string
	breaker  *Breaker
	injector ContextHeaderInjector
}

func (t agentTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("User-Agent", t.agent)
	injector := t.injector
	if injector == nil {
		injector = currentDefaultInjector()
	}
	if injector != nil {
		injector(req.Context(), req.Header)
	}
	if t.breaker == nil {
		return t.base.RoundTrip(req)
	}
	return t.breaker.RoundTrip(t.base, req)
}

func (t agentTransport) CloseIdleConnections() {
	if ci, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		ci.CloseIdleConnections()
	}
}

// RoundTrip applies breaker b to base. An open circuit returns a
// *CircuitOpenError without touching the network.
func (b *Breaker) RoundTrip(base http.RoundTripper, req *http.Request) (*http.Response, error) {
	return b.roundTrip(base, req, nil)
}

// roundTrip is the shared admit/exchange/complete path. inconclusive, when set,
// reports errors that describe a local decision instead of a dependency
// failure; such an error releases the permit without moving the state machine.
func (b *Breaker) roundTrip(base http.RoundTripper, req *http.Request, inconclusive func(error) bool) (*http.Response, error) {
	if b == nil {
		return base.RoundTrip(req)
	}
	p, err := b.admit(destinationKey(req))
	if err != nil {
		return nil, err
	}
	res, err := base.RoundTrip(req)
	result := classify(req.Context(), res, err)
	if result == outcomeFailure && err != nil && inconclusive != nil && inconclusive(err) {
		result = outcomeInconclusive
	}
	b.complete(p, result)
	return res, err
}

// BreakerTransportOption customizes a breaker transport built by
// NewBreakerTransport.
type BreakerTransportOption func(*breakerTransport)

// WithInconclusiveErrors marks errors matched by match as inconclusive: they
// describe a local decision (an endpoint refused by policy, an invalid target)
// rather than a dependency failure, so they never count toward opening the
// circuit. Without this a permanent local rejection would eventually fail every
// subsequent request fast, hiding the real error from callers that classify on
// it.
func WithInconclusiveErrors(match func(error) bool) BreakerTransportOption {
	return func(t *breakerTransport) {
		t.inconclusive = match
	}
}

// NewBreakerTransport wraps base so every request is guarded by b. A nil
// breaker returns base unchanged.
func NewBreakerTransport(b *Breaker, base http.RoundTripper, opts ...BreakerTransportOption) http.RoundTripper {
	if b == nil {
		return base
	}
	t := breakerTransport{breaker: b, base: base}
	for _, opt := range opts {
		if opt != nil {
			opt(&t)
		}
	}
	return t
}

type breakerTransport struct {
	breaker      *Breaker
	base         http.RoundTripper
	inconclusive func(error) bool
}

func (t breakerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return t.breaker.roundTrip(t.base, req, t.inconclusive)
}

func (t breakerTransport) CloseIdleConnections() {
	if ci, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		ci.CloseIdleConnections()
	}
}

// Client is the standard-library outbound HTTP client with the mandatory
// ChefGroep User-Agent transport installed by New. Exposing the alias keeps
// callers typed without constructing or wrapping net/http clients themselves.
type Client = http.Client

// Option customizes a client built by New.
type Option func(*clientConfig) error

type clientConfig struct {
	breaker  *Breaker
	injector ContextHeaderInjector
}

// WithHeaderInjector overrides the outbound context header injector for this
// client.
func WithHeaderInjector(fn ContextHeaderInjector) Option {
	return func(c *clientConfig) error {
		c.injector = fn
		return nil
	}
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
			base:     base,
			agent:    "chefgroep-exec-" + component + "/" + version,
			breaker:  cfg.breaker,
			injector: cfg.injector,
		},
	}, nil
}

func Dial(ctx context.Context, endpoint, component, version string, subprotocols ...string) (*websocket.Conn, *http.Response, error) {
	client, err := New(component, version)
	if err != nil {
		return nil, nil, err
	}
	return websocket.Dial(ctx, endpoint, &websocket.DialOptions{HTTPClient: client, Subprotocols: subprotocols})
}
