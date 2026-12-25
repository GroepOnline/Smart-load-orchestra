package webhook

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// DeliveryClient is the outbound HTTP port used by SubscriptionDispatcher.
type DeliveryClient interface {
	Do(*http.Request) (*http.Response, error)
}

// SubscriptionDispatcher delivers and replays webhooks across multiple
// subscriptions while preserving all A5.2 SSRF, TLS, redirect, circuit
// breaker, and Standard Webhooks v1 dual-signing invariants. Each subscription
// isolates its dead-letter state in its own "{dlq:<subId>}" Valkey hash.
type SubscriptionDispatcher struct {
	client      httpDoer
	resolve     SecretResolver
	slots       redisstore.SlotClientProvider
	writePin    redisstore.Pin
	now         func() time.Time
	retryPolicy RetryPolicy
	randInt64N  func(int64) int64
	sleep       func(context.Context, time.Duration) error

	gateMu  sync.Mutex
	replays map[string]*replayCall
}

// NewSubscriptionDispatcher constructs a production SubscriptionDispatcher
// backed by the SSRF-safe, circuit-breaking httpclient transport and
// per-subscription Valkey DLQ hashes.
func NewSubscriptionDispatcher(version string, resolve SecretResolver, slots redisstore.SlotClientProvider, writePin redisstore.Pin, timeout time.Duration, opts ...SubscriptionDispatcherOption) (*SubscriptionDispatcher, error) {
	if resolve == nil {
		return nil, fmt.Errorf("webhook: secret resolver is required")
	}
	if slots == nil {
		return nil, fmt.Errorf("webhook: slot client provider is required")
	}
	if err := writePin.Validate(); err != nil {
		return nil, fmt.Errorf("webhook: invalid dead-letter durability pin: %w", err)
	}
	if !writePin.Required() {
		return nil, fmt.Errorf("webhook: durable dead-letter writes require a non-zero WAITAOF pin")
	}
	client, err := newDeliveryClient(version, timeout)
	if err != nil {
		return nil, err
	}
	d := &SubscriptionDispatcher{
		client:     client,
		resolve:    resolve,
		slots:      slots,
		writePin:   writePin,
		now:        time.Now,
		randInt64N: defaultRandInt64N,
		sleep:      waitWithContext,
		replays:    make(map[string]*replayCall),
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(d); err != nil {
			return nil, err
		}
	}
	return d, nil
}

// NewSubscriptionDispatcherWithClient constructs a SubscriptionDispatcher with
// an injected DeliveryClient for tests while keeping signing, validation, and
// per-subscription DLQ behavior identical to production.
func NewSubscriptionDispatcherWithClient(client DeliveryClient, resolve SecretResolver, slots redisstore.SlotClientProvider, writePin redisstore.Pin, now func() time.Time, opts ...SubscriptionDispatcherOption) (*SubscriptionDispatcher, error) {
	if client == nil {
		return nil, fmt.Errorf("webhook: delivery client is required")
	}
	if resolve == nil {
		return nil, fmt.Errorf("webhook: secret resolver is required")
	}
	if slots == nil {
		return nil, fmt.Errorf("webhook: slot client provider is required")
	}
	if err := writePin.Validate(); err != nil {
		return nil, fmt.Errorf("webhook: invalid dead-letter durability pin: %w", err)
	}
	if !writePin.Required() {
		return nil, fmt.Errorf("webhook: durable dead-letter writes require a non-zero WAITAOF pin")
	}
	if now == nil {
		now = time.Now
	}
	d := &SubscriptionDispatcher{
		client:     client,
		resolve:    resolve,
		slots:      slots,
		writePin:   writePin,
		now:        now,
		randInt64N: defaultRandInt64N,
		sleep:      waitWithContext,
		replays:    make(map[string]*replayCall),
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(d); err != nil {
			return nil, err
		}
	}
	return d, nil
}

// DeliverWithRetries attempts delivery up to maxAttempts times (must be >= 1).
// If all attempts fail with a retryable error, the exhausted delivery is
// persisted into "{dlq:<subId>}". Permanent failures are never dead-lettered.
// The returned dlqErr is non-nil only if writing to the DLQ itself failed.
func (d *SubscriptionDispatcher) DeliverWithRetries(ctx context.Context, subID string, del Delivery, maxAttempts int) (Result, error) {
	if maxAttempts < 1 {
		return Result{DeliveryID: del.ID, Err: fmt.Errorf("webhook: maxAttempts must be positive")}, nil
	}
	dlq, err := NewRedisDeadLetterQueue(d.slots, subID, d.writePin)
	if err != nil {
		return Result{DeliveryID: del.ID, Err: err}, err
	}
	firstFailed := time.Time{}
	var lastRes Result
	attempts := 0
	budgetEnabled := d.retryPolicy.enabled()
	remainingBudget := d.retryPolicy.worstCaseRemaining(1, maxAttempts)
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		attempts++
		outcome := d.executeAttempt(ctx, del)
		lastRes = outcome.result
		if lastRes.OK || !lastRes.Retryable {
			return lastRes, nil
		}
		if firstFailed.IsZero() {
			firstFailed = d.now()
		}
		if attempt == maxAttempts {
			break
		}
		var ok bool
		ok, remainingBudget = d.waitBeforeRetry(ctx, attempt, outcome, budgetEnabled, remainingBudget)
		if !ok {
			break
		}
	}
	now := d.now()
	entry := DeadLetter{
		ID:            del.ID,
		Endpoint:      del.Endpoint,
		EventType:     del.EventType,
		Payload:       del.Payload,
		SecretRefs:    del.SecretRefs,
		StatusCode:    lastRes.StatusCode,
		LastError:     lastRes.Err.Error(),
		Attempts:      attempts,
		FirstFailedAt: firstFailed,
		LastFailedAt:  now,
	}
	if err := dlq.Put(ctx, entry); err != nil {
		errDLQ := fmt.Errorf("webhook: store dead letter %q for %q: %w", del.ID, subID, err)
		lastRes.Err = errors.Join(lastRes.Err, errDLQ)
		return lastRes, errDLQ
	}
	lastRes.DeadLettered = true
	return lastRes, nil
}

// Probe executes a single signed delivery attempt without retries and without
// writing to the Valkey dead-letter queue. It enforces every A5.2 invariant
// (HTTPS-only URLs, SSRF blocking, no redirect following, circuit breaker, and
// Standard Webhooks v1 dual-signing) by reusing executeOnce directly.
func (d *SubscriptionDispatcher) Probe(ctx context.Context, del Delivery) Result {
	if del.EventType == "" {
		del.EventType = EventTypePing
	}
	return d.executeOnce(ctx, del)
}

func (d *SubscriptionDispatcher) waitBeforeRetry(ctx context.Context, attempt int, outcome attemptOutcome, budgetEnabled bool, remainingBudget time.Duration) (bool, time.Duration) {
	if ctx.Err() != nil {
		return false, remainingBudget
	}
	if budgetEnabled && remainingBudget <= 0 {
		return false, remainingBudget
	}
	minWait, abort := d.retryPolicy.circuitOpenDecision(ctx, outcome.result.Err, remainingBudget, d.now)
	if abort {
		return false, remainingBudget
	}
	delay := d.retryPolicy.nextDelay(attempt-1, outcome.retryAfter, d.randInt64N)
	delay = max(delay, minWait)
	if budgetEnabled && delay > remainingBudget {
		delay = remainingBudget
	}
	if delay <= 0 {
		return ctx.Err() == nil, remainingBudget
	}
	if d.sleep(ctx, delay) != nil {
		return false, remainingBudget
	}
	if budgetEnabled {
		remainingBudget -= delay
	}
	return true, remainingBudget
}

// ListSubscription returns all dead-lettered deliveries stored under
// "{dlq:<subId>}", sorted oldest-first by FirstFailedAt then ID.
func (d *SubscriptionDispatcher) ListSubscription(ctx context.Context, subID string) ([]DeadLetter, error) {
	dlq, err := newRedisDeadLetterQueue(d.slots, subID, d.writePin)
	if err != nil {
		return nil, err
	}
	return dlq.List(ctx)
}

// ListSubscriptionPage returns one bounded oldest-first page of dead-lettered
// deliveries stored under "{dlq:<subId>}" using the same-slot ZSET index when
// present and falling back to List for pre-upgrade hashes.
func (d *SubscriptionDispatcher) ListSubscriptionPage(ctx context.Context, subID string, cursor *DeadLetterCursor, limit int) (DeadLetterPage, error) {
	dlq, err := newRedisDeadLetterQueue(d.slots, subID, d.writePin)
	if err != nil {
		return DeadLetterPage{}, err
	}
	return dlq.ListPage(ctx, cursor, limit)
}

// ReplaySubscription re-delivers a dead-lettered event from "{dlq:<subId>}",
// re-resolving current signing secrets and re-signing with a fresh timestamp.
// On 2xx the entry is deleted from "{dlq:<subId>}".
func (d *SubscriptionDispatcher) ReplaySubscription(ctx context.Context, subID, id string) Result {
	gateKey := subID + "\x00" + id
	release, err := d.acquireReplayGate(ctx, gateKey)
	if err != nil {
		return Result{DeliveryID: id, Err: fmt.Errorf("webhook: replay %q: %w", id, err)}
	}
	defer release()

	dlq, err := NewRedisDeadLetterQueue(d.slots, subID, d.writePin)
	if err != nil {
		return Result{DeliveryID: id, Err: fmt.Errorf("webhook: replay %q: %w", id, err)}
	}
	dl, err := dlq.Get(ctx, id)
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
	res := d.executeOnce(ctx, del)
	if res.OK {
		if err := dlq.Delete(ctx, id); err != nil {
			res.Err = errors.Join(res.Err, fmt.Errorf("webhook: delete dead letter %q: %w", id, err))
		}
		return res
	}
	if res.Retryable {
		if err := dlq.RecordRetry(ctx, id, res.StatusCode, res.Err.Error(), d.now()); err != nil {
			res.Err = errors.Join(res.Err, fmt.Errorf("webhook: update dead letter %q: %w", id, err))
		} else {
			res.DeadLettered = true
		}
	}
	return res
}

func (d *SubscriptionDispatcher) acquireReplayGate(ctx context.Context, key string) (func(), error) {
	d.gateMu.Lock()
	if d.replays == nil {
		d.replays = make(map[string]*replayCall)
	}
	for {
		call, busy := d.replays[key]
		if !busy {
			break
		}
		d.gateMu.Unlock()
		select {
		case <-call.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		d.gateMu.Lock()
	}
	call := &replayCall{done: make(chan struct{})}
	d.replays[key] = call
	d.gateMu.Unlock()
	return func() {
		d.gateMu.Lock()
		delete(d.replays, key)
		d.gateMu.Unlock()
		close(call.done)
	}, nil
}

type attemptOutcome struct {
	result     Result
	retryAfter time.Duration
}

func (d *SubscriptionDispatcher) executeOnce(ctx context.Context, del Delivery) Result {
	return d.executeAttempt(ctx, del).result
}

func (d *SubscriptionDispatcher) executeAttempt(ctx context.Context, del Delivery) attemptOutcome {
	res := Result{DeliveryID: del.ID}
	if !validDeliveryEndpoint(del.Endpoint) {
		res.Err = fmt.Errorf("%w: %q", ErrInvalidEndpoint, del.Endpoint)
		return attemptOutcome{result: res}
	}
	req, err := signedRequest(ctx, d.resolve, d.now, del)
	if err != nil {
		res.Err = err
		res.Retryable = isRetryableSetupError(err)
		return attemptOutcome{result: res}
	}
	resp, err := d.client.Do(req)
	if err != nil {
		if errors.Is(err, ErrBlockedAddress) || errors.Is(err, ErrInvalidEndpoint) {
			res.Err = fmt.Errorf("webhook: deliver %q: %w", del.ID, err)
			return attemptOutcome{result: res}
		}
		res.Err = fmt.Errorf("webhook: deliver %q: %w", del.ID, err)
		res.Retryable = true
		return attemptOutcome{result: res}
	}
	defer func() { _ = resp.Body.Close() }()

	res.StatusCode = resp.StatusCode
	snippet, _ := io.ReadAll(io.LimitReader(resp.Body, deadLetterSnippetBytes))
	resBody := string(snippet)
	res.ResponseSnippet = boundedUTF8Snippet(snippet, probeResponseSnippetBytes)
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		res.OK = true
		return attemptOutcome{result: res}
	case resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		res.Err = fmt.Errorf("webhook: endpoint %q returned %d: %.200s", del.Endpoint, resp.StatusCode, resBody)
		res.Retryable = true
		retryAfter, _ := parseRetryAfter(resp.Header.Get(retryAfterHeader), d.now())
		return attemptOutcome{result: res, retryAfter: retryAfter}
	default:
		res.Err = fmt.Errorf("webhook: endpoint %q returned %d: %.200s", del.Endpoint, resp.StatusCode, resBody)
		return attemptOutcome{result: res}
	}
}

func boundedUTF8Snippet(raw []byte, maxBytes int) string {
	if len(raw) == 0 || maxBytes <= 0 {
		return ""
	}
	s := strings.ToValidUTF8(string(raw), "")
	if len(s) <= maxBytes {
		return s
	}
	// Trim on a UTF-8 rune boundary so JSON serialization stays valid.
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}
