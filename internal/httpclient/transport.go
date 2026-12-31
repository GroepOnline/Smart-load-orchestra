// Package httpclient re-exports the public outbound HTTP client and circuit
// breaker transport from pkg/httpclient for internal callers.
package httpclient

import (
	"context"
	"net/http"

	"github.com/coder/websocket"

	pub "github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

// ErrCircuitOpen is an alias for pkg/httpclient.ErrCircuitOpen.
var ErrCircuitOpen = pub.ErrCircuitOpen

// Type aliases forwarding to pkg/httpclient.
type (
	BreakerState           = pub.BreakerState
	BreakerConfig          = pub.BreakerConfig
	Breaker                = pub.Breaker
	CircuitOpenError       = pub.CircuitOpenError
	BreakerTransportOption = pub.BreakerTransportOption
	Client                 = pub.Client
	Option                 = pub.Option
	ContextHeaderInjector  = pub.ContextHeaderInjector
)

// Breaker state constants forwarding to pkg/httpclient.
const (
	StateClosed   = pub.StateClosed
	StateOpen     = pub.StateOpen
	StateHalfOpen = pub.StateHalfOpen
)

// DefaultBreakerConfig forwards to pkg/httpclient.DefaultBreakerConfig.
func DefaultBreakerConfig() BreakerConfig { return pub.DefaultBreakerConfig() }

// NewBreaker forwards to pkg/httpclient.NewBreaker.
func NewBreaker(cfg BreakerConfig) (*Breaker, error) { return pub.NewBreaker(cfg) }

// WithInconclusiveErrors forwards to pkg/httpclient.WithInconclusiveErrors.
func WithInconclusiveErrors(match func(error) bool) BreakerTransportOption {
	return pub.WithInconclusiveErrors(match)
}

// NewBreakerTransport forwards to pkg/httpclient.NewBreakerTransport.
func NewBreakerTransport(b *Breaker, base http.RoundTripper, opts ...BreakerTransportOption) http.RoundTripper {
	return pub.NewBreakerTransport(b, base, opts...)
}

// WithCircuitBreaker forwards to pkg/httpclient.WithCircuitBreaker.
func WithCircuitBreaker(cfg BreakerConfig) Option { return pub.WithCircuitBreaker(cfg) }

// WithoutCircuitBreaker forwards to pkg/httpclient.WithoutCircuitBreaker.
func WithoutCircuitBreaker() Option { return pub.WithoutCircuitBreaker() }

// WithHeaderInjector forwards to pkg/httpclient.WithHeaderInjector.
func WithHeaderInjector(fn ContextHeaderInjector) Option { return pub.WithHeaderInjector(fn) }

// RegisterContextHeaderInjector forwards to pkg/httpclient.RegisterContextHeaderInjector.
func RegisterContextHeaderInjector(fn ContextHeaderInjector) { pub.RegisterContextHeaderInjector(fn) }

// New forwards to pkg/httpclient.New.
func New(component, version string, opts ...Option) (*http.Client, error) {
	return pub.New(component, version, opts...)
}

// Dial forwards to pkg/httpclient.Dial.
func Dial(ctx context.Context, endpoint, component, version string, subprotocols ...string) (*websocket.Conn, *http.Response, error) {
	return pub.Dial(ctx, endpoint, component, version, subprotocols...)
}
