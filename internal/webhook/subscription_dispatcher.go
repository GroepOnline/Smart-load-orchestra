package webhook

import (
	"context"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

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
	client              httpDoer
	tokenClient         httpDoer
	resolve             SecretResolver
	lookupDestination   DestinationLookup
	slots               redisstore.SlotClientProvider
	writePin            redisstore.Pin
	attemptTimeout      time.Duration
	now                 func() time.Time
	retryPolicy         RetryPolicy
	maxDeliveryAttempts int
	randInt64N          func(int64) int64
	sleep               func(context.Context, time.Duration) error
	dlqRetention        DLQRetentionConfig
	dlqLogger           *slog.Logger
	dlqOnEvict          func(subID string, evicted int64)

	tokenMu        sync.Mutex
	tokenSources   map[string]cachedTokenSource
	tokenCacheMax  int
	tokenAccessSeq uint64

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
	tokenClient, err := newTokenExchangeClient(version, timeout)
	if err != nil {
		return nil, err
	}
	d := &SubscriptionDispatcher{
		client:         client,
		tokenClient:    tokenClient,
		resolve:        resolve,
		slots:          slots,
		writePin:       writePin,
		attemptTimeout: timeout,
		now:            clock.Now,
		randInt64N:     defaultRandInt64N,
		sleep:          waitWithContext,
		tokenSources:   make(map[string]cachedTokenSource),
		tokenCacheMax:  defaultTokenSourceCacheCapacity,
		replays:        make(map[string]*replayCall),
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
		now = clock.Now
	}
	d := &SubscriptionDispatcher{
		client:        client,
		resolve:       resolve,
		slots:         slots,
		writePin:      writePin,
		now:           now,
		randInt64N:    defaultRandInt64N,
		sleep:         waitWithContext,
		tokenSources:  make(map[string]cachedTokenSource),
		tokenCacheMax: defaultTokenSourceCacheCapacity,
		replays:       make(map[string]*replayCall),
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
	dlq, err := NewRedisDeadLetterQueue(
		d.slots,
		subID,
		d.writePin,
		WithDLQQueueRetention(d.dlqRetention),
		WithDLQQueueClock(d.now),
		WithDLQQueueLogger(d.dlqLogger),
		WithDLQQueueEvictionObserver(d.dlqOnEvict),
	)
	if err != nil {
		return Result{DeliveryID: del.ID, Err: err}, err
	}
	lastRes, attempts, firstFailed := d.executeWithRetries(ctx, subID, del, maxAttempts)
	if lastRes.OK || !lastRes.Retryable {
		return lastRes, nil
	}
	now := d.now()
	entry := DeadLetter{
		ID:            del.ID,
		Revision:      del.Revision,
		Endpoint:      del.Endpoint,
		EventType:     del.EventType,
		Payload:       del.Payload,
		SecretRefs:    del.SecretRefs,
		Auth:          cloneWebhookAuth(del.Auth),
		Headers:       cloneStringMap(del.Headers),
		SecretHeaders: cloneStringMap(del.SecretHeaders),
		Connector:     cloneWebhookConnector(del.Connector),
		StatusCode:    lastRes.StatusCode,
		LastError:     lastRes.Err.Error(),
		Attempts:      attempts,
		FirstFailedAt: firstFailed,
		LastFailedAt:  now,
	}
	dlqCtx, cancelDLQ := detachedDLQWriteContext(ctx, dlqWriteTimeout(d.writePin))
	defer cancelDLQ()
	if err := dlq.Put(dlqCtx, entry); err != nil {
		errDLQ := fmt.Errorf("webhook: store dead letter %q for %q: %w", del.ID, subID, err)
		lastRes.Err = errors.Join(lastRes.Err, errDLQ)
		return lastRes, errDLQ
	}
	lastRes.DeadLettered = true
	return lastRes, nil
}

func (d *SubscriptionDispatcher) executeWithRetries(ctx context.Context, subID string, del Delivery, maxAttempts int) (Result, int, time.Time) {
	firstFailed := time.Time{}
	var lastRes Result
	attempts := 0
	budgetEnabled := d.retryPolicy.enabled()
	remainingBudget := d.retryPolicy.worstCaseRemaining(1, maxAttempts)
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		attempts++
		outcome := d.executeAttempt(ctx, subID, del)
		lastRes = outcome.result
		if lastRes.OK || !lastRes.Retryable {
			return lastRes, attempts, firstFailed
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
	return lastRes, attempts, firstFailed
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
		ID:            dl.ID,
		Revision:      dl.Revision,
		Endpoint:      dl.Endpoint,
		EventType:     dl.EventType,
		Payload:       dl.Payload,
		SecretRefs:    dl.SecretRefs,
		Auth:          cloneWebhookAuth(dl.Auth),
		Headers:       cloneStringMap(dl.Headers),
		SecretHeaders: cloneStringMap(dl.SecretHeaders),
		Connector:     cloneWebhookConnector(dl.Connector),
	}
	if d.lookupDestination != nil {
		dest, found, err := d.lookupDestination(ctx, subID)
		if err != nil {
			return Result{DeliveryID: id, Retryable: true, Err: fmt.Errorf("webhook: replay %q: load destination %q: %w", id, subID, err)}
		}
		if found && dest != nil {
			del.Revision = dest.Revision
			del.Endpoint = dest.Endpoint
			del.SecretRefs = append([]string(nil), dest.SecretRefs...)
			del.Auth = cloneWebhookAuth(dest.Auth)
			del.Headers = cloneStringMap(dest.Headers)
			del.SecretHeaders = cloneStringMap(dest.SecretHeaders)
			del.Connector = cloneWebhookConnector(dest.Connector)
		}
	}
	maxAttempts := max(d.maxDeliveryAttempts, 1)
	res, _, _ := d.executeWithRetries(ctx, subID, del, maxAttempts)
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

// Probe performs a single synchronous, signed, SSRF-checked delivery attempt
// without retries and without writing anything to the Valkey dead-letter queue.
func (d *SubscriptionDispatcher) Probe(ctx context.Context, del Delivery) Result {
	return d.executeOnce(ctx, "", del)
}

func (d *SubscriptionDispatcher) executeOnce(ctx context.Context, subID string, del Delivery) Result {
	return d.executeAttempt(ctx, subID, del).result
}

func boundedResponseSnippet(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if len(trimmed) <= probeSnippetMaxBytes {
		return trimmed
	}
	return truncateUTF8Bytes(trimmed, probeSnippetMaxBytes) + "..."
}

func (d *SubscriptionDispatcher) executeAttempt(ctx context.Context, subID string, del Delivery) attemptOutcome {
	res := Result{DeliveryID: del.ID}
	if !validDeliveryEndpoint(del.Endpoint) {
		res.Err = fmt.Errorf("%w: %q", ErrInvalidEndpoint, del.Endpoint)
		return attemptOutcome{result: res}
	}
	if d.attemptTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, d.attemptTimeout)
		defer cancel()
	}
	prep, err := d.prepareDeliveryAuth(ctx, subID, del)
	if err != nil {
		res.Err = prep.redactError(err)
		res.Retryable = isRetryableSetupError(err)
		return attemptOutcome{result: res}
	}
	bearerToken, err := fetchBearerToken(ctx, prep)
	if err != nil {
		res.Err = prep.redactError(err)
		res.Retryable = isRetryableSetupError(err)
		return attemptOutcome{result: res}
	}
	outcome, status401 := d.sendSignedOnce(ctx, del, prep, bearerToken)
	if status401 && prep.tokenSource != nil && prep.tokenSource.Invalidate(bearerToken) {
		freshToken, terr := fetchBearerToken(ctx, prep)
		if terr != nil {
			res.StatusCode = http.StatusUnauthorized
			res.Err = prep.redactError(terr)
			res.Retryable = isRetryableSetupError(terr)
			return attemptOutcome{result: res}
		}
		outcome, _ = d.sendSignedOnce(ctx, del, prep, freshToken)
	}
	return outcome
}

func fetchBearerToken(ctx context.Context, prep *preparedDeliveryAuth) (string, error) {
	if prep.tokenSource == nil {
		return "", nil
	}
	tok, err := prep.tokenSource.Token(ctx)
	if err != nil {
		if errors.Is(err, ErrBlockedAddress) || strings.Contains(err.Error(), ErrBlockedAddress.Error()) {
			return "", fmt.Errorf("%w: %w", ErrBlockedAddress, err)
		}
		if errors.Is(err, ErrInvalidEndpoint) || strings.Contains(err.Error(), ErrInvalidEndpoint.Error()) {
			return "", fmt.Errorf("%w: %w", ErrInvalidEndpoint, err)
		}
		return "", fmt.Errorf("%w: %w", errTokenExchange, err)
	}
	if tok != "" {
		prep.secretValues = append(prep.secretValues, tok)
	}
	return tok, nil
}

func (d *SubscriptionDispatcher) sendSignedOnce(
	ctx context.Context,
	del Delivery,
	prep *preparedDeliveryAuth,
	bearerToken string,
) (attemptOutcome, bool) {
	res := Result{DeliveryID: del.ID}
	req, err := signedRequest(ctx, d.resolve, d.now, del, prep.secretHeaders, bearerToken)
	if err != nil {
		res.Err = prep.redactError(err)
		res.Retryable = isRetryableSetupError(err)
		return attemptOutcome{result: res}, false
	}
	resp, err := d.client.Do(req)
	if err != nil {
		res.Err = prep.redactError(fmt.Errorf("webhook: deliver %q: %w", del.ID, err))
		if errors.Is(err, ErrBlockedAddress) || errors.Is(err, ErrInvalidEndpoint) {
			return attemptOutcome{result: res}, false
		}
		res.Retryable = true
		return attemptOutcome{result: res}, false
	}
	defer func() { _ = resp.Body.Close() }()

	res.StatusCode = resp.StatusCode
	resBody := readRedactedResponseSnippet(resp.Body, prep)
	res.ResponseSnippet = boundedResponseSnippet(resBody)
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		res.OK = true
		return attemptOutcome{result: res}, false
	}
	switch {
	case resp.StatusCode == http.StatusUnauthorized:
		res.Err = prep.redactError(fmt.Errorf("webhook: endpoint %q returned %d: %.200s", del.Endpoint, resp.StatusCode, resBody))
		return attemptOutcome{result: res}, true
	case resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		res.Err = prep.redactError(fmt.Errorf("webhook: endpoint %q returned %d: %.200s", del.Endpoint, resp.StatusCode, resBody))
		res.Retryable = true
		retryAfter, _ := parseRetryAfter(resp.Header.Get(retryAfterHeader), d.now())
		return attemptOutcome{result: res, retryAfter: retryAfter}, false
	default:
		res.Err = prep.redactError(fmt.Errorf("webhook: endpoint %q returned %d: %.200s", del.Endpoint, resp.StatusCode, resBody))
		return attemptOutcome{result: res}, false
	}
}
