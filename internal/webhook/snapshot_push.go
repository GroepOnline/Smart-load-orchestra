package webhook

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

var (
	errSnapshotPushNilPayload   = errors.New("webhook: nil snapshot payload; refusing to synthesize empty snapshot")
	errSnapshotPushNoSecrets    = errors.New("webhook: snapshot push requires at least one signing secret file")
	errSnapshotPushBadEndpoint  = errors.New("webhook: snapshot push endpoint must use https:// (or loopback http:// when AllowLoopback is enabled)")
	errSnapshotPushBadFreshness = errors.New("webhook: snapshot push freshness_seconds must be within 1..86400")
)

// ProviderSnapshotEnvelope is the signed JSON payload accepted by
// chefgroep-status POST /v1/projects/:projectId/provider-snapshots.
type ProviderSnapshotEnvelope struct {
	Provider         string         `json:"provider"`
	ScopeKey         string         `json:"scope_key"`
	ObservedAt       string         `json:"observed_at"`
	SequenceID       int64          `json:"sequence_id"`
	FreshnessSeconds int            `json:"freshness_seconds,omitempty"`
	Snapshot         map[string]any `json:"snapshot"`
}

// SnapshotPushConfig configures the optional, disabled-by-default signed
// snapshot push emitter from Smart-load-orchestra to chefgroep-status.
type SnapshotPushConfig struct {
	Enabled          bool
	Endpoint         string
	Provider         string
	ScopeKey         string
	SecretFiles      []string
	FreshnessSeconds int
	Timeout          time.Duration
	MaxAttempts      int
	BaseDelay        time.Duration
	MaxDelay         time.Duration
	AllowLoopback    bool
	Version          string
}

// SnapshotPushOptions customizes SnapshotPushEmitter for tests or custom wiring.
type SnapshotPushOptions struct {
	Client DeliveryClient
	Now    func() time.Time
	Sleep  func(context.Context, time.Duration) error
}

// SnapshotPushResult reports the outcome of a snapshot push delivery.
type SnapshotPushResult struct {
	OK         bool
	StatusCode int
	Attempts   int
	SequenceID int64
	MessageID  string
	Retryable  bool
	Err        error
}

// SnapshotPushEmitter signs and delivers fleet snapshots to chefgroep-status
// using Standard Webhooks v1 headers and strictly monotonic sequence IDs.
// When disabled (the default), PushSnapshot is a safe no-op.
type SnapshotPushEmitter struct {
	enabled          bool
	endpoint         string
	provider         string
	scopeKey         string
	secretFiles      []string
	freshnessSeconds int
	timeout          time.Duration
	maxAttempts      int
	baseDelay        time.Duration
	maxDelay         time.Duration
	client           httpDoer
	now              func() time.Time
	sleep            func(context.Context, time.Duration) error
	lastSeq          atomic.Int64
}

// NewSnapshotPushEmitter constructs a SnapshotPushEmitter from cfg.
// When cfg is nil or !cfg.Enabled, a disabled no-op emitter is returned.
func NewSnapshotPushEmitter(cfg *SnapshotPushConfig, opts SnapshotPushOptions) (*SnapshotPushEmitter, error) {
	if cfg == nil || !cfg.Enabled {
		return &SnapshotPushEmitter{enabled: false}, nil
	}
	endpoint := strings.TrimSpace(cfg.Endpoint)
	if err := validateSnapshotPushEndpoint(endpoint, cfg.AllowLoopback); err != nil {
		return nil, err
	}
	secretFiles, err := normalizeSnapshotSecretFiles(cfg.SecretFiles)
	if err != nil {
		return nil, err
	}
	if cfg.FreshnessSeconds < 0 || cfg.FreshnessSeconds > 86400 {
		return nil, errSnapshotPushBadFreshness
	}

	provider := strings.TrimSpace(cfg.Provider)
	if provider == "" {
		provider = "orchestra"
	}
	scopeKey := strings.TrimSpace(cfg.ScopeKey)
	if scopeKey == "" {
		scopeKey = "default"
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	maxAttempts := cfg.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 3
	}
	baseDelay := cfg.BaseDelay
	if baseDelay <= 0 {
		baseDelay = 200 * time.Millisecond
	}
	maxDelay := cfg.MaxDelay
	if maxDelay <= 0 {
		maxDelay = 5 * time.Second
	}
	version := strings.TrimSpace(cfg.Version)
	if version == "" {
		version = "dev"
	}

	httpClient, err := resolveSnapshotHTTPClient(opts.Client, version, timeout, cfg.AllowLoopback)
	if err != nil {
		return nil, err
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	sleepFn := opts.Sleep
	if sleepFn == nil {
		sleepFn = sleepContext
	}

	return &SnapshotPushEmitter{
		enabled:          true,
		endpoint:         endpoint,
		provider:         provider,
		scopeKey:         scopeKey,
		secretFiles:      secretFiles,
		freshnessSeconds: cfg.FreshnessSeconds,
		timeout:          timeout,
		maxAttempts:      maxAttempts,
		baseDelay:        baseDelay,
		maxDelay:         maxDelay,
		client:           httpClient,
		now:              nowFn,
		sleep:            sleepFn,
	}, nil
}

// Enabled reports whether snapshot pushing is active.
func (e *SnapshotPushEmitter) Enabled() bool {
	return e != nil && e.enabled
}

// PushSnapshot signs and delivers snapshot to chefgroep-status with bounded
// retries on transient failures. A nil snapshot is rejected without sending
// any HTTP request so missing observations are never coerced into empty data.
func (e *SnapshotPushEmitter) PushSnapshot(ctx context.Context, snapshot map[string]any) (SnapshotPushResult, error) {
	if !e.Enabled() {
		return SnapshotPushResult{}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if snapshot == nil {
		return SnapshotPushResult{}, errSnapshotPushNilPayload
	}
	secrets, err := readSnapshotSecretFiles(e.secretFiles)
	if err != nil {
		return SnapshotPushResult{}, err
	}
	signer, err := NewSigner(secrets)
	if err != nil {
		return SnapshotPushResult{}, err
	}

	observedAt := e.now().UTC()
	seqID := e.nextSequenceID(observedAt)
	msgID := newSnapshotMessageID()
	envelope := ProviderSnapshotEnvelope{
		Provider:         e.provider,
		ScopeKey:         e.scopeKey,
		ObservedAt:       observedAt.Format(time.RFC3339Nano),
		SequenceID:       seqID,
		FreshnessSeconds: e.freshnessSeconds,
		Snapshot:         snapshot,
	}
	payload, err := json.Marshal(envelope)
	if err != nil {
		return SnapshotPushResult{SequenceID: seqID, MessageID: msgID, Err: err}, fmt.Errorf("webhook: marshal snapshot envelope: %w", err)
	}

	var last SnapshotPushResult
	for attempt := range e.maxAttempts {
		last = e.attemptOnce(ctx, signer, msgID, seqID, payload)
		last.Attempts = attempt + 1
		if last.OK || !last.Retryable || attempt == e.maxAttempts-1 {
			break
		}
		delay := snapshotBackoff(attempt, e.baseDelay, e.maxDelay)
		if err := e.sleep(ctx, delay); err != nil {
			last.Err = err
			last.Retryable = false
			break
		}
	}
	if !last.OK {
		return last, last.Err
	}
	return last, nil
}

func (e *SnapshotPushEmitter) attemptOnce(
	ctx context.Context,
	signer *Signer,
	msgID string,
	seqID int64,
	payload []byte,
) SnapshotPushResult {
	attemptCtx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(attemptCtx, http.MethodPost, e.endpoint, bytes.NewReader(payload))
	if err != nil {
		return SnapshotPushResult{SequenceID: seqID, MessageID: msgID, Err: err}
	}
	req.Header.Set("Content-Type", eventJSONContentType)
	if err := signer.ApplyHeaders(req.Header, msgID, e.now().UTC(), payload); err != nil {
		return SnapshotPushResult{SequenceID: seqID, MessageID: msgID, Err: err}
	}

	resp, err := e.client.Do(req)
	if err != nil {
		retryable := ctx.Err() == nil && !errors.Is(err, ErrBlockedAddress) && !errors.Is(err, ErrInvalidEndpoint)
		return SnapshotPushResult{
			SequenceID: seqID,
			MessageID:  msgID,
			Retryable:  retryable,
			Err:        err,
		}
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, deadLetterSnippetBytes))
	_ = resp.Body.Close()

	res := SnapshotPushResult{
		StatusCode: resp.StatusCode,
		SequenceID: seqID,
		MessageID:  msgID,
	}
	if resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices {
		res.OK = true
		return res
	}
	res.Retryable = isRetryableSnapshotStatus(resp.StatusCode)
	res.Err = fmt.Errorf("webhook: snapshot push returned HTTP %d", resp.StatusCode)
	return res
}

func (e *SnapshotPushEmitter) nextSequenceID(ts time.Time) int64 {
	candidate := max(ts.UnixMilli(), 1)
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

func resolveSnapshotHTTPClient(override DeliveryClient, version string, timeout time.Duration, allowLoopback bool) (httpDoer, error) {
	if override != nil {
		return override, nil
	}
	if !allowLoopback {
		return newDeliveryClient(version, timeout)
	}
	client, err := httpclient.New("snapshot-push", version)
	if err != nil {
		return nil, fmt.Errorf("webhook: snapshot push http client: %w", err)
	}
	client.Timeout = timeout
	client.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return client, nil
}

func validateSnapshotPushEndpoint(raw string, allowLoopback bool) error {
	if raw == "" {
		return errSnapshotPushBadEndpoint
	}
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil {
		return errSnapshotPushBadEndpoint
	}
	switch strings.ToLower(u.Scheme) {
	case "https":
		return nil
	case "http":
		if allowLoopback && isLoopbackHostname(u.Hostname()) {
			return nil
		}
	}
	return errSnapshotPushBadEndpoint
}

func isLoopbackHostname(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func normalizeSnapshotSecretFiles(files []string) ([]string, error) {
	if len(files) == 0 {
		return nil, errSnapshotPushNoSecrets
	}
	out := make([]string, 0, len(files))
	for i, raw := range files {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			return nil, fmt.Errorf("webhook: snapshot push secret_files[%d] must not be empty", i)
		}
		out = append(out, trimmed)
	}
	return out, nil
}

func readSnapshotSecretFiles(files []string) ([]string, error) {
	secrets := make([]string, 0, len(files))
	for i, path := range files {
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("webhook: read snapshot push secret_files[%d]: %w", i, err)
		}
		trimmed := strings.TrimSpace(string(raw))
		if trimmed == "" {
			return nil, fmt.Errorf("webhook: snapshot push secret_files[%d] is empty", i)
		}
		secrets = append(secrets, trimmed)
	}
	return secrets, nil
}

func isRetryableSnapshotStatus(code int) bool {
	return code == http.StatusRequestTimeout || code == http.StatusTooManyRequests || code >= http.StatusInternalServerError
}

func snapshotBackoff(attempt int, base, capDelay time.Duration) time.Duration {
	delay := base << min(attempt, 10)
	if delay > capDelay {
		return capDelay
	}
	return delay
}

func sleepContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func newSnapshotMessageID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "msg_" + strconv.FormatInt(time.Now().UnixNano(), 16)
	}
	return "msg_" + hex.EncodeToString(b[:])
}
