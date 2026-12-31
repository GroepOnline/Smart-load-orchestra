package webhook

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

// SecretResolver resolves SecretRef identifiers to current signing-secret
// material. It is a port: production wires it to the secret store, tests stub
// it. Resolved secrets are used for signing only and are never persisted.
type SecretResolver func(ctx context.Context, refs []string) ([]string, error)

// httpDoer is the subset of the HTTP client the dispatcher needs. The concrete
// value always comes from httpclient.New so the User-Agent contract holds.
type httpDoer interface {
	Do(*http.Request) (*http.Response, error)
}

// Delivery is one outbound webhook delivery attempt specification.
type Delivery struct {
	ID            string
	Revision      int64
	Endpoint      string
	EventType     string
	Payload       []byte
	SecretRefs    []string
	Auth          *domain.WebhookAuth
	Headers       map[string]string
	SecretHeaders map[string]string
	Connector     *domain.WebhookConnectorRoute
}

// Result reports the outcome of a delivery or replay. OK means the endpoint
// accepted the payload (2xx). Retryable means the failure class may succeed on
// replay; DeadLettered confirms the failure record was durably persisted.
// Permanent failures return Retryable=false and are never queued. StatusCode
// is 0 when no HTTP response was received.
type Result struct {
	DeliveryID      string
	StatusCode      int
	OK              bool
	Retryable       bool
	DeadLettered    bool
	ResponseSnippet string
	Err             error
}

// replayCall is one in-flight Replay gate: concurrent callers wait on done
// until the leader finishes, then either observe the entry removed (success)
// or retry the delivery themselves (failure kept the entry).
type replayCall struct {
	done chan struct{}
}

// newDeliveryClient builds the SSRF-safe, circuit-breaking HTTP client used for
// outbound webhook delivery. version is reported in the mandated User-Agent
// header and timeout bounds the full exchange (must be positive).
func newDeliveryClient(version string, timeout time.Duration) (DeliveryClient, error) {
	if timeout <= 0 {
		return nil, fmt.Errorf("webhook: timeout must be positive")
	}
	client, err := httpclient.New("webhook", version)
	if err != nil {
		return nil, fmt.Errorf("webhook: http client: %w", err)
	}
	client.Timeout = timeout
	// Webhook endpoints must never be followed across redirects: a 3xx would
	// re-send the signed body to an arbitrary host. 3xx is returned as-is and
	// classified as a permanent delivery failure.
	client.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	// Deliveries to a failing receiver must fail fast instead of spending the
	// whole timeout on every dead endpoint: the breaker opens per receiver
	// host and probes recovery after a cooldown. Endpoint rejections are local
	// policy, not receiver health, so they must never open the circuit: an
	// open circuit would replace ErrBlockedAddress/ErrInvalidEndpoint with a
	// retryable breaker error and dead-letter deliveries that can never work.
	breaker, err := httpclient.NewBreaker(httpclient.DefaultBreakerConfig())
	if err != nil {
		return nil, fmt.Errorf("webhook: circuit breaker: %w", err)
	}
	client.Transport = httpclient.NewBreakerTransport(breaker, newSSRFTransport(ssrfConfig{
		Timeout:   timeout,
		UserAgent: "chefgroep-exec-webhook/" + version,
	}), httpclient.WithInconclusiveErrors(func(err error) bool {
		return errors.Is(err, ErrBlockedAddress) || errors.Is(err, ErrInvalidEndpoint)
	}))
	return client, nil
}

// newTokenExchangeClient builds an SSRF-safe, redirect-blocking HTTP client
// for outbound OAuth 2.1 POST /oauth/token exchanges.
func newTokenExchangeClient(version string, timeout time.Duration) (DeliveryClient, error) {
	if timeout <= 0 {
		return nil, fmt.Errorf("webhook: timeout must be positive")
	}
	client, err := httpclient.New("webhook", version)
	if err != nil {
		return nil, fmt.Errorf("webhook: token http client: %w", err)
	}
	client.Timeout = timeout
	client.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	client.Transport = newSSRFTransport(ssrfConfig{
		Timeout:   timeout,
		UserAgent: "chefgroep-exec-webhook/" + version,
	})
	return client, nil
}

// validDeliveryEndpoint requires an https URL with a host and no userinfo.
func validDeliveryEndpoint(endpoint string) bool {
	u, err := url.Parse(endpoint)
	return err == nil && u.Scheme == "https" && u.Host != "" && u.User == nil
}

// errSecretResolve marks a secret resolution failure; binding denials are permanent.
var errSecretResolve = errors.New("webhook: resolve secrets")

// signedRequest resolves the delivery secrets and builds the signed request,
// attaching any validated custom headers, resolved secret headers, and bearer token.
func signedRequest(
	ctx context.Context,
	resolve SecretResolver,
	now func() time.Time,
	del Delivery,
	secretHeaders map[string]string,
	bearerToken string,
) (*http.Request, error) {
	secrets, err := resolve(ctx, del.SecretRefs)
	if err != nil {
		return nil, fmt.Errorf("%w for %q: %w", errSecretResolve, del.ID, err)
	}
	signer, err := NewSigner(secrets)
	if err != nil {
		return nil, fmt.Errorf("webhook: signer for %q: %w", del.ID, err)
	}
	payload, err := RenderConnectorPayload(del.Connector, del.EventType, del.Payload)
	if err != nil {
		return nil, fmt.Errorf("webhook: render connector payload %q: %w", del.ID, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, del.Endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("webhook: build request %q: %w", del.ID, err)
	}
	for k, v := range del.Headers {
		req.Header.Set(k, v)
	}
	for k, v := range secretHeaders {
		req.Header.Set(k, v)
	}
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}
	req.Header.Set("Content-Type", eventJSONContentType)
	if err := signer.ApplyHeaders(req.Header, del.ID, now(), payload); err != nil {
		return nil, fmt.Errorf("webhook: sign %q: %w", del.ID, err)
	}
	return req, nil
}

// isRetryableSetupError reports whether request setup failed for a transient
// reason. SecretRef binding denials, invalid endpoints, and SSRF blocks are
// permanent policy rejections and fail closed without queueing to the DLQ.
func isRetryableSetupError(err error) bool {
	if errors.Is(err, auth.ErrSecretBindingDenied) || errors.Is(err, ErrNoSecretRefs) ||
		errors.Is(err, ErrInvalidEndpoint) || errors.Is(err, ErrBlockedAddress) {
		return false
	}
	return errors.Is(err, errSecretResolve) || errors.Is(err, errTokenExchange)
}

// deadLetterSnippetBytes bounds how much of a failed response body is retained
// for dead-letter diagnostics.
//
// Class A protocol constant.
// source: https://github.com/GroepOnline/Smart-load-orchestra/blob/main/SPEC.md (bounded diagnostics)
// checked: 2026-11-24
const deadLetterSnippetBytes int64 = 4096

// PingEventType is the canonical synthetic event type used for synchronous
// outbound webhook verification probes.
//
// Class A protocol constant.
// source: https://github.com/GroepOnline/Smart-load-orchestra/blob/main/SPEC.md (outbound webhook test ping)
// checked: 2026-12-25
const PingEventType = "webhook.ping"

// probeSnippetMaxBytes caps the upstream response body snippet returned in
// synchronous probe diagnostics.
//
// Class A protocol constant.
// source: https://github.com/GroepOnline/Smart-load-orchestra/blob/main/SPEC.md (bounded probe diagnostics)
// checked: 2026-12-25
const probeSnippetMaxBytes = 512
