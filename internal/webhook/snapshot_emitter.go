package webhook

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"net"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

var (
	// ErrNilSnapshot is returned when a caller attempts to push a nil snapshot.
	// Emitters never synthesize empty or healthy snapshots on missing observations.
	ErrNilSnapshot = errors.New("webhook: snapshot payload must not be nil")
	// ErrSnapshotPushRejected is returned when ChefStatus rejects a snapshot push
	// with a non-2xx HTTP status code.
	ErrSnapshotPushRejected = errors.New("webhook: snapshot push rejected")
)

// SnapshotEnvelope is the wire payload accepted by ChefStatus
// POST /v1/projects/:projectId/provider-snapshots.
type SnapshotEnvelope struct {
	Provider         string `json:"provider"`
	ScopeKey         string `json:"scope_key"`
	ObservedAt       string `json:"observed_at"`
	SequenceID       int64  `json:"sequence_id"`
	FreshnessSeconds *int   `json:"freshness_seconds,omitempty"`
	Snapshot         any    `json:"snapshot"`
}

// SequenceAllocator allocates strictly monotonic snapshot sequence IDs for a
// (provider, scopeKey) pair given the observation timestamp.
type SequenceAllocator interface {
	NextSequence(ctx context.Context, provider, scopeKey string, now time.Time) (int64, error)
}

// SnapshotEmitterConfig configures the optional, disabled-by-default signed
// provider snapshot push emitter targeting ChefStatus.
type SnapshotEmitterConfig struct {
	Enabled               bool
	Endpoint              string
	Provider              string
	ScopeKey              string
	SecretFiles           []string
	Secrets               []string
	SecretResolver        func(ctx context.Context) ([]string, error)
	Headers               map[string]string
	HeaderFiles           map[string]string
	TokenSource           pkgauth.TokenSource
	FreshnessSeconds      int
	Timeout               time.Duration
	MaxAttempts           int
	RetryPolicy           RetryPolicy
	Version               string
	AllowInsecureLoopback bool
	Client                httpDoer
	Now                   func() time.Time
	SequenceAllocator     SequenceAllocator
	// FenceValidator, when set, validates that the caller's lease fence in ctx
	// is still authoritative before allocating a sequence ID or sending a push.
	FenceValidator func(ctx context.Context) error
}

// SnapshotPushResult summarizes one signed snapshot push operation.
type SnapshotPushResult struct {
	// MessageID identifies the signed logical delivery across transport attempts.
	MessageID  string
	OK         bool
	Skipped    bool
	StatusCode int
	SequenceID int64
	Attempts   int
	Err        error
}

// SnapshotEmitter signs and delivers provider fleet snapshots to ChefStatus
// using Standard Webhooks v1 headers and strictly monotonic sequence IDs.
type SnapshotEmitter struct {
	enabled          bool
	endpoint         string
	provider         string
	scopeKey         string
	secretFiles      []string
	secrets          []string
	secretResolver   func(ctx context.Context) ([]string, error)
	headers          map[string]string
	headerFiles      map[string]string
	tokenSource      pkgauth.TokenSource
	freshnessSeconds int
	maxAttempts      int
	retryPolicy      RetryPolicy
	client           httpDoer
	now              func() time.Time
	seqAllocator     SequenceAllocator
	fenceMu          sync.RWMutex
	fenceValidator   func(ctx context.Context) error
	pushGate         chan struct{}
	lastSeq          atomic.Int64
}

type validatedSnapshotConfig struct {
	endpoint    string
	provider    string
	scopeKey    string
	maxAttempts int
}

// NewSnapshotEmitter builds a SnapshotEmitter. When cfg.Enabled is false, the
// returned emitter is a safe no-op so upstream services remain opt-in.
func NewSnapshotEmitter(cfg SnapshotEmitterConfig) (*SnapshotEmitter, error) {
	if !cfg.Enabled {
		return &SnapshotEmitter{enabled: false}, nil
	}
	validated, err := validateSnapshotEmitterConfig(cfg)
	if err != nil {
		return nil, err
	}
	client, err := resolveSnapshotHTTPClient(cfg)
	if err != nil {
		return nil, err
	}

	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return clock.NowUTC() }
	}

	return &SnapshotEmitter{
		enabled:          true,
		endpoint:         validated.endpoint,
		provider:         validated.provider,
		scopeKey:         validated.scopeKey,
		secretFiles:      append([]string(nil), cfg.SecretFiles...),
		secrets:          append([]string(nil), cfg.Secrets...),
		secretResolver:   cfg.SecretResolver,
		headers:          cloneStringMap(cfg.Headers),
		headerFiles:      cloneStringMap(cfg.HeaderFiles),
		tokenSource:      cfg.TokenSource,
		freshnessSeconds: cfg.FreshnessSeconds,
		maxAttempts:      validated.maxAttempts,
		retryPolicy:      cfg.RetryPolicy,
		client:           client,
		now:              nowFn,
		seqAllocator:     cfg.SequenceAllocator,
		fenceValidator:   cfg.FenceValidator,
		pushGate:         make(chan struct{}, 1),
	}, nil
}

func validateSnapshotEmitterConfig(cfg SnapshotEmitterConfig) (validatedSnapshotConfig, error) {
	endpoint := strings.TrimSpace(cfg.Endpoint)
	if !validSnapshotEndpoint(endpoint, cfg.AllowInsecureLoopback) {
		return validatedSnapshotConfig{}, fmt.Errorf("webhook: invalid snapshot push endpoint")
	}
	provider := strings.TrimSpace(cfg.Provider)
	if provider == "" {
		return validatedSnapshotConfig{}, fmt.Errorf("webhook: snapshot provider slug is required")
	}
	scopeKey := strings.TrimSpace(cfg.ScopeKey)
	if scopeKey == "" {
		return validatedSnapshotConfig{}, fmt.Errorf("webhook: snapshot scope_key is required")
	}
	if len(cfg.SecretFiles) == 0 && len(cfg.Secrets) == 0 && cfg.SecretResolver == nil {
		return validatedSnapshotConfig{}, fmt.Errorf("webhook: at least one signing secret source is required")
	}
	if err := validateSnapshotCustomHeaders(cfg.Headers, cfg.HeaderFiles); err != nil {
		return validatedSnapshotConfig{}, err
	}
	if cfg.Timeout <= 0 {
		return validatedSnapshotConfig{}, fmt.Errorf("webhook: snapshot push timeout must be positive")
	}
	if cfg.FreshnessSeconds < 0 {
		return validatedSnapshotConfig{}, fmt.Errorf("webhook: freshness_seconds must be non-negative")
	}
	maxAttempts := cfg.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 1
	}
	if maxAttempts > 1 && cfg.RetryPolicy.enabled() {
		if err := cfg.RetryPolicy.Validate(); err != nil {
			return validatedSnapshotConfig{}, err
		}
	}
	return validatedSnapshotConfig{
		endpoint:    endpoint,
		provider:    provider,
		scopeKey:    scopeKey,
		maxAttempts: maxAttempts,
	}, nil
}

func resolveSnapshotHTTPClient(cfg SnapshotEmitterConfig) (httpDoer, error) {
	if cfg.Client != nil {
		return cfg.Client, nil
	}
	ver := strings.TrimSpace(cfg.Version)
	if ver == "" {
		ver = "dev"
	}
	httpClient, err := httpclient.New("status-push", ver)
	if err != nil {
		return nil, fmt.Errorf("webhook: snapshot push http client: %w", err)
	}
	httpClient.Timeout = cfg.Timeout
	httpClient.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return httpClient, nil
}

// Enabled reports whether snapshot pushing is active.
func (e *SnapshotEmitter) Enabled() bool {
	return e != nil && e.enabled
}

// PushFromCollector invokes collect only when the emitter is enabled and pushes
// the resulting snapshot. If collection fails or returns nil, no request is
// sent so missing observations are never coerced into empty or healthy states.
func (e *SnapshotEmitter) PushFromCollector(
	ctx context.Context,
	collect func(context.Context) (any, error),
) (SnapshotPushResult, error) {
	if !e.Enabled() {
		return SnapshotPushResult{Skipped: true}, nil
	}
	if collect == nil {
		return SnapshotPushResult{Err: ErrNilSnapshot}, ErrNilSnapshot
	}
	snapshot, err := collect(ctx)
	if err != nil {
		return SnapshotPushResult{Err: err}, err
	}
	if isNilSnapshot(snapshot) {
		return SnapshotPushResult{Err: ErrNilSnapshot}, ErrNilSnapshot
	}
	return e.Push(ctx, snapshot)
}

// Push signs and delivers snapshot to the configured ChefStatus endpoint.
func (e *SnapshotEmitter) Push(ctx context.Context, snapshot any) (SnapshotPushResult, error) {
	if !e.Enabled() {
		return SnapshotPushResult{Skipped: true}, nil
	}
	if isNilSnapshot(snapshot) {
		return SnapshotPushResult{Err: ErrNilSnapshot}, ErrNilSnapshot
	}
	if ctx == nil {
		ctx = context.Background()
	}

	signer, prep, err := e.preparePushSignerAndAuth(ctx)
	if err != nil {
		return SnapshotPushResult{Err: err}, err
	}

	if err := e.acquirePushSlot(ctx); err != nil {
		return SnapshotPushResult{Err: err}, err
	}
	defer e.releasePushSlot()

	if err := e.validateFence(ctx); err != nil {
		return SnapshotPushResult{Err: err}, err
	}

	observedAt := e.now().UTC()
	seqID, err := e.allocateSequenceID(ctx, observedAt)
	if err != nil {
		return SnapshotPushResult{Err: err}, err
	}
	env := SnapshotEnvelope{
		Provider:   e.provider,
		ScopeKey:   e.scopeKey,
		ObservedAt: observedAt.Format(time.RFC3339Nano),
		SequenceID: seqID,
		Snapshot:   snapshot,
	}
	if e.freshnessSeconds > 0 {
		f := e.freshnessSeconds
		env.FreshnessSeconds = &f
	}
	body, err := json.Marshal(env)
	if err != nil {
		return SnapshotPushResult{SequenceID: seqID, Err: err}, fmt.Errorf("webhook: marshal snapshot envelope: %w", err)
	}

	msgID := newSnapshotMessageID(observedAt)
	lastResult := e.deliverWithRetries(ctx, signer, prep, msgID, body, seqID)
	return lastResult, lastResult.Err
}

func (e *SnapshotEmitter) deliverWithRetries(
	ctx context.Context,
	signer *Signer,
	prep *preparedSnapshotAuth,
	msgID string,
	body []byte,
	seqID int64,
) SnapshotPushResult {
	var lastResult SnapshotPushResult
	for attempt := 0; attempt < e.maxAttempts; attempt++ {
		if err := e.validateFence(ctx); err != nil {
			return SnapshotPushResult{MessageID: msgID, SequenceID: seqID, Attempts: attempt, Err: err}
		}
		attemptTime := e.now().UTC()
		res, retryable, retryAfter := e.deliverAttempt(ctx, signer, prep, msgID, attemptTime, body, seqID)
		res.Attempts = attempt + 1
		lastResult = res
		if res.OK || !retryable || attempt == e.maxAttempts-1 {
			break
		}
		delay := e.retryPolicy.nextDelay(attempt, retryAfter, defaultRandInt64N)
		if err := waitWithContext(ctx, delay); err != nil {
			lastResult.Err = err
			break
		}
	}
	return lastResult
}

func (e *SnapshotEmitter) acquirePushSlot(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	select {
	case e.pushGate <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *SnapshotEmitter) releasePushSlot() {
	<-e.pushGate
}

func (e *SnapshotEmitter) deliverAttempt(
	ctx context.Context,
	signer *Signer,
	prep *preparedSnapshotAuth,
	msgID string,
	ts time.Time,
	body []byte,
	seqID int64,
) (SnapshotPushResult, bool, time.Duration) {
	for refreshed := false; ; refreshed = true {
		bearerToken, err := prep.fetchBearerToken(ctx)
		if err != nil {
			retryable := ctx.Err() == nil && !errors.Is(err, ErrInvalidEndpoint) && !errors.Is(err, ErrBlockedAddress)
			return SnapshotPushResult{MessageID: msgID, SequenceID: seqID, Err: err}, retryable, 0
		}
		res, retryable, retryAfter, shouldRefresh := e.sendSignedSnapshot(ctx, signer, prep, bearerToken, msgID, ts, body, seqID, !refreshed)
		if shouldRefresh {
			continue
		}
		return res, retryable, retryAfter
	}
}

func (e *SnapshotEmitter) allocateSequenceID(ctx context.Context, now time.Time) (int64, error) {
	if e.seqAllocator != nil {
		return e.seqAllocator.NextSequence(ctx, e.provider, e.scopeKey, now)
	}
	return e.nextSequenceID(now), nil
}

// SetFenceValidator updates the fence guard invoked before sequence allocation
// and each delivery attempt.
func (e *SnapshotEmitter) SetFenceValidator(fn func(ctx context.Context) error) {
	if e == nil {
		return
	}
	e.fenceMu.Lock()
	e.fenceValidator = fn
	e.fenceMu.Unlock()
}

func (e *SnapshotEmitter) validateFence(ctx context.Context) error {
	e.fenceMu.RLock()
	fn := e.fenceValidator
	e.fenceMu.RUnlock()
	if fn == nil {
		return nil
	}
	return fn(ctx)
}

func (e *SnapshotEmitter) nextSequenceID(now time.Time) int64 {
	candidate := max(now.UnixMilli(), 1)
	for {
		prev := e.lastSeq.Load()
		next := candidate
		if next <= prev {
			next = prev + 1
		}
		if e.lastSeq.CompareAndSwap(prev, next) {
			return next
		}
	}
}

func (e *SnapshotEmitter) resolveSecrets(ctx context.Context) ([]string, error) {
	var resolved []string
	if e.secretResolver != nil {
		dynamic, err := e.secretResolver(ctx)
		if err != nil {
			return nil, fmt.Errorf("webhook: resolve snapshot push secrets: %w", err)
		}
		for _, s := range dynamic {
			if trimmed := strings.TrimSpace(s); trimmed != "" {
				resolved = append(resolved, trimmed)
			}
		}
	}
	for _, path := range e.secretFiles {
		raw, err := os.ReadFile(path) //nolint:gosec // reads validated or operator-configured file path
		if err != nil {
			return nil, fmt.Errorf("webhook: read snapshot push secret file: %w", err)
		}
		trimmed := strings.TrimSpace(string(raw))
		if trimmed == "" || strings.ContainsAny(trimmed, "\r\n") {
			return nil, fmt.Errorf("webhook: invalid snapshot push secret file")
		}
		resolved = append(resolved, trimmed)
	}
	for _, s := range e.secrets {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			resolved = append(resolved, trimmed)
		}
	}
	if len(resolved) == 0 {
		return nil, ErrNoSecretRefs
	}
	return resolved, nil
}

func validSnapshotEndpoint(endpoint string, allowLoopback bool) bool {
	u, err := url.Parse(strings.TrimSpace(endpoint))
	if err != nil || u.Host == "" || u.User != nil {
		return false
	}
	if u.Scheme == "https" {
		return true
	}
	if allowLoopback && u.Scheme == "http" {
		host := u.Hostname()
		if host == "localhost" {
			return true
		}
		if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
			return true
		}
	}
	return false
}

func isNilSnapshot(snapshot any) bool {
	if snapshot == nil {
		return true
	}
	v := reflect.ValueOf(snapshot)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

func isRetryableSnapshotStatus(code int) bool {
	return code == http.StatusRequestTimeout || code == http.StatusTooManyRequests || code >= http.StatusInternalServerError
}

func newSnapshotMessageID(now time.Time) string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "msg_" + strconv.FormatInt(now.UnixNano(), 16)
	}
	return "msg_" + hex.EncodeToString(b[:])
}
