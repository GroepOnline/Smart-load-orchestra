package webhook

import (
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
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

// DeliveryID returns the subscription-scoped delivery and DLQ identifier for
// one subscription/event pair so fan-out across multiple destinations never
// overwrites another subscription's dead-letter entry.
func DeliveryID(subID, eventID string) string {
	if subID == "" {
		return eventID
	}
	return subID + ":" + eventID
}

// Delivery is one outbound webhook delivery attempt specification.
type Delivery struct {
	ID         string
	Endpoint   string
	EventType  string
	Payload    []byte
	SecretRefs []string
}

// Result reports the outcome of a delivery or replay. OK means the endpoint
// accepted the payload (2xx). Retryable means the failure was eligible for
// dead-lettering and may succeed on replay; DeadLettered confirms the failure
// record was durably persisted to the dead-letter queue. Permanent failures
// return Retryable=false and are never queued. StatusCode is 0 when no HTTP
// response was received.
type Result struct {
	DeliveryID   string
	StatusCode   int
	OK           bool
	Retryable    bool
	DeadLettered bool
	Err          error
}

// Dispatcher signs and delivers webhook events over the SSRF-safe transport and
// records retryable failures for authorized replay.
//
// Delivery semantics: outbound webhook delivery is at-least-once, never
// exactly-once. A transport-level or retryable failure is dead-lettered and
// may be delivered again by Replay; receivers must deduplicate on the
// webhook-id header, which Replay preserves while refreshing the signature
// timestamp. Permanent failures (other 4xx, redirects, invalid or blocked
// endpoints) are reported through Result and never queued.
type Dispatcher struct {
	client  httpDoer
	resolve SecretResolver
	dlq     DeadLetterQueue
	now     func() time.Time

	// gateMu guards replays, the per-ID in-flight gates that serialize
	// concurrent Replay calls so a burst of replay requests can never
	// multiply deliveries to the receiver.
	gateMu  sync.Mutex
	replays map[string]*replayCall
}

// replayCall is one in-flight Replay gate: concurrent callers wait on done
// until the leader finishes, then either observe the entry removed (success)
// or retry the delivery themselves (failure kept the entry).
type replayCall struct {
	done chan struct{}
}

// SSRFOptions carries optional transport overrides for integration tests
// verifying TLS and Standard Webhooks v1 delivery against local test receivers.
// Production callers use NewDispatcher, which leaves all fields nil.
type SSRFOptions struct {
	Resolver    func(ctx context.Context, host string) ([]net.IP, error)
	DialContext func(ctx context.Context, network, addr string) (net.Conn, error)
	RootCAs     *x509.CertPool
}

// NewDispatcher builds a Dispatcher. version is the component version reported
// in the mandated User-Agent header. timeout bounds the whole exchange
// (connect, TLS, write, response headers) and must be positive. resolve and dlq
// are required ports; nil values are rejected so failures can never be silently
// dropped.
func NewDispatcher(version string, resolve SecretResolver, dlq DeadLetterQueue, timeout time.Duration) (*Dispatcher, error) {
	return NewDispatcherWithSSRF(version, resolve, dlq, timeout, SSRFOptions{})
}

// NewDispatcherWithSSRF builds a Dispatcher with explicit SSRF transport
// overrides while preserving all SSRF, redirect, User-Agent, and circuit-breaker
// invariants.
func NewDispatcherWithSSRF(version string, resolve SecretResolver, dlq DeadLetterQueue, timeout time.Duration, opts SSRFOptions) (*Dispatcher, error) {
	if timeout <= 0 {
		return nil, fmt.Errorf("webhook: timeout must be positive")
	}
	if resolve == nil {
		return nil, fmt.Errorf("webhook: secret resolver is required")
	}
	if dlq == nil {
		return nil, fmt.Errorf("webhook: dead-letter queue is required")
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
		Timeout:     timeout,
		UserAgent:   "chefgroep-exec-webhook/" + version,
		Resolver:    opts.Resolver,
		DialContext: opts.DialContext,
		RootCAs:     opts.RootCAs,
	}), httpclient.WithInconclusiveErrors(func(err error) bool {
		return errors.Is(err, ErrBlockedAddress) || errors.Is(err, ErrInvalidEndpoint)
	}))
	return &Dispatcher{
		client:  client,
		resolve: resolve,
		dlq:     dlq,
		now:     time.Now,
		replays: make(map[string]*replayCall),
	}, nil
}

// Deliver signs and POSTs one delivery. The outcome is always reported through
// Result; transport-level and 5xx/429/408 failures are enqueued to the DLQ.
func (d *Dispatcher) Deliver(ctx context.Context, del Delivery) Result {
	return d.attempt(ctx, del, nil)
}

// Replay re-delivers a dead-lettered delivery by ID. It re-resolves secrets and
// re-signs with a fresh timestamp, keeping the same webhook-id so receivers can
// deduplicate: replay is idempotent by construction. On success the entry is
// removed; on retryable failure the entry's attempt counters are updated.
//
// Concurrent Replay calls for the same ID are serialized behind an in-flight
// gate: at most one outbound attempt per dead-lettered ID is in flight at any
// time. Callers that wait out a successful leader observe the entry removed
// (ErrNotFound); callers that wait out a failed leader retry the delivery.
func (d *Dispatcher) Replay(ctx context.Context, id string) Result {
	d.gateMu.Lock()
	if d.replays == nil {
		d.replays = make(map[string]*replayCall)
	}
	for {
		call, busy := d.replays[id]
		if !busy {
			break
		}
		d.gateMu.Unlock()
		select {
		case <-call.done:
		case <-ctx.Done():
			return Result{DeliveryID: id, Err: fmt.Errorf("webhook: replay %q: %w", id, ctx.Err())}
		}
		d.gateMu.Lock()
	}
	call := &replayCall{done: make(chan struct{})}
	d.replays[id] = call
	d.gateMu.Unlock()
	defer func() {
		d.gateMu.Lock()
		delete(d.replays, id)
		d.gateMu.Unlock()
		close(call.done)
	}()
	// Re-fetch under the gate: a concurrent replay may have succeeded and
	// removed the entry while this caller waited.
	dl, err := d.dlq.Get(ctx, id)
	if err != nil {
		return Result{DeliveryID: id, Err: fmt.Errorf("webhook: replay %q: %w", id, err)}
	}
	del := Delivery{
		ID:         dl.ID,
		Endpoint:   dl.Endpoint,
		EventType:  dl.EventType,
		Payload:    dl.Payload,
		SecretRefs: dl.SecretRefs,
	}
	res := d.attempt(ctx, del, &dl)
	if res.OK {
		if err := d.dlq.Delete(ctx, id); err != nil {
			res.Err = errors.Join(res.Err, fmt.Errorf("webhook: delete dead letter %q: %w", id, err))
		}
	}
	return res
}

func (d *Dispatcher) attempt(ctx context.Context, del Delivery, prior *DeadLetter) Result {
	res := Result{DeliveryID: del.ID}
	fail := func(err error, retryable bool) Result {
		res.Err = err
		res.Retryable = retryable
		if retryable {
			if dlErr := d.recordDeadLetter(ctx, del, prior, res); dlErr != nil {
				res.Err = errors.Join(res.Err, dlErr)
			} else {
				res.DeadLettered = true
			}
		}
		return res
	}

	if !validDeliveryEndpoint(del.Endpoint) {
		return fail(fmt.Errorf("%w: %q", ErrInvalidEndpoint, del.Endpoint), false)
	}
	req, err := d.signedRequest(ctx, del)
	if err != nil {
		return fail(err, isRetryableSetupError(err))
	}

	resp, err := d.client.Do(req)
	if err != nil {
		if errors.Is(err, ErrBlockedAddress) || errors.Is(err, ErrInvalidEndpoint) {
			return fail(fmt.Errorf("webhook: deliver %q: %w", del.ID, err), false)
		}
		return fail(fmt.Errorf("webhook: deliver %q: %w", del.ID, err), true)
	}
	defer func() { _ = resp.Body.Close() }()

	res.StatusCode = resp.StatusCode
	snippet, _ := io.ReadAll(io.LimitReader(resp.Body, deadLetterSnippetBytes))
	resBody := string(snippet)
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		res.OK = true
		return res
	case resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		return fail(fmt.Errorf("webhook: endpoint %q returned %d: %.200s", del.Endpoint, resp.StatusCode, resBody), true)
	default:
		return fail(fmt.Errorf("webhook: endpoint %q returned %d: %.200s", del.Endpoint, resp.StatusCode, resBody), false)
	}
}

// recordDeadLetter upserts the failure record. Replay attempts preserve the
// original FirstFailedAt and increment Attempts.

// validDeliveryEndpoint requires an https URL with a host and no userinfo.
func validDeliveryEndpoint(endpoint string) bool {
	u, err := url.Parse(endpoint)
	return err == nil && u.Scheme == "https" && u.Host != "" && u.User == nil
}

// errSecretResolve marks a secret resolution failure, which is retryable.
var errSecretResolve = errors.New("webhook: resolve secrets")

// signedRequest resolves the delivery secrets and builds the signed request.
func (d *Dispatcher) signedRequest(ctx context.Context, del Delivery) (*http.Request, error) {
	secrets, err := d.resolve(ctx, del.SecretRefs)
	if err != nil {
		return nil, fmt.Errorf("%w for %q: %w", errSecretResolve, del.ID, err)
	}
	signer, err := NewSigner(secrets)
	if err != nil {
		return nil, fmt.Errorf("webhook: signer for %q: %w", del.ID, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, del.Endpoint, bytes.NewReader(del.Payload))
	if err != nil {
		return nil, fmt.Errorf("webhook: build request %q: %w", del.ID, err)
	}
	req.Header.Set("Content-Type", eventJSONContentType)
	if err := signer.ApplyHeaders(req.Header, del.ID, d.now(), del.Payload); err != nil {
		return nil, fmt.Errorf("webhook: sign %q: %w", del.ID, err)
	}
	return req, nil
}

// isRetryableSetupError reports whether request setup failed for a transient
// reason. SecretRef binding denials are permanent policy rejections and fail
// closed without queueing to the DLQ.
func isRetryableSetupError(err error) bool {
	return errors.Is(err, errSecretResolve) && !errors.Is(err, auth.ErrSecretBindingDenied)
}

func (d *Dispatcher) recordDeadLetter(ctx context.Context, del Delivery, prior *DeadLetter, res Result) error {
	now := d.now()
	entry := DeadLetter{
		ID:            del.ID,
		Endpoint:      del.Endpoint,
		EventType:     del.EventType,
		Payload:       del.Payload,
		SecretRefs:    del.SecretRefs,
		StatusCode:    res.StatusCode,
		LastError:     res.Err.Error(),
		Attempts:      1,
		FirstFailedAt: now,
		LastFailedAt:  now,
	}
	if prior != nil {
		entry.Attempts = prior.Attempts + 1
		entry.FirstFailedAt = prior.FirstFailedAt
	}
	if err := d.dlq.Put(ctx, entry); err != nil {
		return fmt.Errorf("webhook: store dead letter %q: %w", del.ID, err)
	}
	return nil
}

// deadLetterSnippetBytes bounds how much of a failed response body is retained
// for dead-letter diagnostics.
//
// Class A protocol constant.
// source: https://github.com/GroepOnline/Smart-load-orchestra/blob/main/SPEC.md (bounded diagnostics)
// checked: 2026-11-24
const deadLetterSnippetBytes int64 = 4096
