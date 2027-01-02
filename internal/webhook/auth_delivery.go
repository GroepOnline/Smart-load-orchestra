package webhook

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

// defaultTokenSourceCacheCapacity bounds the in-memory OAuth token-source cache
// so deleted subscriptions cannot retain credentials or tokens unboundedly.
//
// Class A protocol constant.
// source: https://github.com/GroepOnline/Smart-load-orchestra/blob/main/SPEC.md (bounded memory)
// checked: 2026-12-26
const defaultTokenSourceCacheCapacity = 1024

// errTokenExchange marks a retryable OAuth token fetch failure.
var errTokenExchange = errors.New("webhook: oauth token exchange")

type cachedTokenSource struct {
	revision    int64
	fingerprint string
	credHash    [sha256.Size]byte
	source      pkgauth.TokenSource
	lastUsed    uint64
}

// DestinationLookup loads the current WebhookDestination for a subscription ID.
// Returning (nil, false, nil) indicates the destination no longer exists and
// replay should fall back to the dead-letter snapshot.
type DestinationLookup func(ctx context.Context, subID string) (*domain.WebhookDestination, bool, error)

// NewEntityDestinationLookup adapts domain.EntityStore into a DestinationLookup
// for live destination resolution during DLQ replay.
func NewEntityDestinationLookup(entities domain.EntityStore) (DestinationLookup, error) {
	if entities == nil {
		return nil, fmt.Errorf("webhook: entity store is required for destination lookup")
	}
	return func(ctx context.Context, subID string) (*domain.WebhookDestination, bool, error) {
		raw, _, err := entities.Load(ctx, domain.KindWebhookDestination, subID)
		if err != nil {
			if errors.Is(err, redisstore.ErrNotFound) || errors.Is(err, ErrNotFound) {
				return nil, false, nil
			}
			return nil, false, err
		}
		var dest domain.WebhookDestination
		if err := json.Unmarshal(raw, &dest); err != nil {
			return nil, false, fmt.Errorf("webhook: decode destination %q: %w", subID, err)
		}
		return &dest, true, nil
	}, nil
}

// WithDestinationLookup configures a live destination loader used by
// ReplaySubscription to pick up destination updates (such as rotated
// SecretRefs, token_url, or headers) with automatic fallback to the DLQ
// snapshot if the destination has been deleted.
func WithDestinationLookup(lookup DestinationLookup) SubscriptionDispatcherOption {
	return func(d *SubscriptionDispatcher) error {
		if lookup == nil {
			return fmt.Errorf("webhook: destination lookup must not be nil")
		}
		d.lookupDestination = lookup
		return nil
	}
}

// WithAttemptTimeout bounds the total duration of a single delivery attempt
// (including OAuth token exchange, delivery, 401 refresh, and retry) with one
// shared context deadline.
func WithAttemptTimeout(timeout time.Duration) SubscriptionDispatcherOption {
	return func(d *SubscriptionDispatcher) error {
		if timeout <= 0 {
			return fmt.Errorf("webhook: attempt timeout must be positive")
		}
		d.attemptTimeout = timeout
		return nil
	}
}

// WithTokenSourceCacheSize overrides the maximum number of cached per-subscription
// OAuth token sources before least-recently-used eviction occurs.
func WithTokenSourceCacheSize(maxEntries int) SubscriptionDispatcherOption {
	return func(d *SubscriptionDispatcher) error {
		if maxEntries < 1 {
			return fmt.Errorf("webhook: token source cache size must be positive")
		}
		d.tokenCacheMax = maxEntries
		return nil
	}
}

// WithTokenClient overrides the HTTP client used for outbound OAuth 2.1 token
// exchanges in tests. Production dispatchers default to the SSRF-safe,
// redirect-blocking client built by newTokenExchangeClient.
func WithTokenClient(client DeliveryClient) SubscriptionDispatcherOption {
	return func(d *SubscriptionDispatcher) error {
		if client == nil {
			return fmt.Errorf("webhook: token client must not be nil")
		}
		d.tokenClient = client
		return nil
	}
}

type preparedDeliveryAuth struct {
	tokenSource   pkgauth.TokenSource
	secretHeaders map[string]string
	secretValues  []string
}

func (p *preparedDeliveryAuth) redactError(err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	redacted := p.redactString(msg)
	if redacted == msg {
		return err
	}
	return &redactedError{
		msg:      redacted,
		sentinel: safeErrorSentinel(err),
	}
}

func (p *preparedDeliveryAuth) redactString(text string) string {
	if p == nil || (p.tokenSource == nil && len(p.secretValues) == 0) {
		return text
	}
	out := text
	if redactor, ok := p.tokenSource.(pkgauth.SecretRedactor); ok {
		out = redactor.Redact(out)
	}
	for _, secret := range p.secretValues {
		if secret != "" {
			out = strings.ReplaceAll(out, secret, "[redacted]")
		}
	}
	return out
}

func (p *preparedDeliveryAuth) maxSecretLen() int {
	if p == nil {
		return 0
	}
	maxLen := 0
	for _, secret := range p.secretValues {
		if len(secret) > maxLen {
			maxLen = len(secret)
		}
	}
	return maxLen
}

// readRedactedResponseSnippet reads enough of the response body to ensure any
// secret straddling deadLetterSnippetBytes is fully captured and redacted
// before truncating the diagnostic snippet to deadLetterSnippetBytes on a
// valid UTF-8 rune boundary.
func readRedactedResponseSnippet(body io.Reader, prep *preparedDeliveryAuth) string {
	if body == nil {
		return ""
	}
	readLimit := max(deadLetterSnippetBytes*2, deadLetterSnippetBytes+int64(prep.maxSecretLen())*2)
	raw, _ := io.ReadAll(io.LimitReader(body, readLimit))
	redacted := prep.redactString(string(raw))
	return truncateUTF8Bytes(redacted, int(deadLetterSnippetBytes))
}

func truncateUTF8Bytes(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}

type redactedError struct {
	msg      string
	sentinel error
}

func (e *redactedError) Error() string { return e.msg }
func (e *redactedError) Unwrap() error { return e.sentinel }

var safeRedactedSentinels = []error{
	auth.ErrSecretBindingDenied,
	ErrNoSecretRefs,
	ErrBlockedAddress,
	ErrInvalidEndpoint,
	httpclient.ErrCircuitOpen,
	errSecretResolve,
	errTokenExchange,
	context.Canceled,
	context.DeadlineExceeded,
}

func safeErrorSentinel(err error) error {
	for _, sentinel := range safeRedactedSentinels {
		if errors.Is(err, sentinel) {
			return sentinel
		}
	}
	return nil
}

func (d *SubscriptionDispatcher) prepareDeliveryAuth(ctx context.Context, subID string, del Delivery) (*preparedDeliveryAuth, error) {
	prep := &preparedDeliveryAuth{}
	if len(del.SecretHeaders) > 0 {
		if err := d.resolveSecretHeaders(ctx, del, prep); err != nil {
			return prep, err
		}
	}
	if len(del.Headers) > 0 || len(prep.secretHeaders) > 0 {
		if err := domain.ValidateResolvedWebhookHeadersSize(del.Headers, prep.secretHeaders); err != nil {
			return prep, fmt.Errorf("webhook: %w", err)
		}
	}
	if del.Auth == nil {
		return prep, nil
	}
	ts, cred, err := d.resolveTokenSource(ctx, subID, del.Revision, del.Auth)
	if cred != "" {
		prep.secretValues = append(prep.secretValues, cred)
	}
	if err != nil {
		return prep, err
	}
	prep.tokenSource = ts
	return prep, nil
}

func (d *SubscriptionDispatcher) resolveSecretHeaders(ctx context.Context, del Delivery, prep *preparedDeliveryAuth) error {
	names := make([]string, 0, len(del.SecretHeaders))
	for k := range del.SecretHeaders {
		names = append(names, k)
	}
	slices.Sort(names)
	refs := make([]string, len(names))
	for i, k := range names {
		refs[i] = del.SecretHeaders[k]
	}
	vals, err := d.resolve(ctx, refs)
	if err != nil {
		return fmt.Errorf("%w for %q secret_headers: %w", errSecretResolve, del.ID, err)
	}
	if len(vals) != len(names) {
		return fmt.Errorf("%w for %q secret_headers: resolved %d values for %d refs", errSecretResolve, del.ID, len(vals), len(names))
	}
	prep.secretHeaders = make(map[string]string, len(names))
	prep.secretValues = make([]string, 0, len(vals))
	for i, k := range names {
		if strings.ContainsAny(vals[i], "\r\n\x00") {
			return fmt.Errorf("webhook: secret header %q resolved to value with CR/LF or NUL", k)
		}
		prep.secretHeaders[k] = vals[i]
		prep.secretValues = append(prep.secretValues, vals[i])
	}
	return nil
}

func (d *SubscriptionDispatcher) resolveTokenSource(ctx context.Context, subID string, revision int64, cfg *domain.WebhookAuth) (pkgauth.TokenSource, string, error) {
	if cfg.Mode == domain.WebhookAuthModeStaticBearer {
		vals, err := d.resolve(ctx, []string{cfg.TokenRef})
		if err != nil {
			return nil, "", fmt.Errorf("%w for auth.token_ref: %w", errSecretResolve, err)
		}
		if len(vals) != 1 || strings.TrimSpace(vals[0]) == "" {
			return nil, "", fmt.Errorf("%w for auth.token_ref: empty token", errSecretResolve)
		}
		if strings.ContainsAny(vals[0], "\r\n\x00") {
			return nil, vals[0], fmt.Errorf("webhook: auth.token_ref resolved to value with CR/LF or NUL")
		}
		return pkgauth.NewStaticTokenSource(vals[0]), vals[0], nil
	}
	if !validDeliveryEndpoint(cfg.TokenURL) {
		return nil, "", fmt.Errorf("%w: token_url %q", ErrInvalidEndpoint, cfg.TokenURL)
	}
	cred, err := d.resolveOAuthCredential(ctx, cfg)
	if err != nil {
		return nil, "", err
	}
	credHash := sha256.Sum256([]byte(cred))
	fp := authFingerprint(cfg)
	if subID != "" {
		if cached := d.lookupCachedTokenSource(subID, revision, fp, credHash); cached != nil {
			return cached, cred, nil
		}
	}
	ts, err := d.buildOAuthTokenSource(cfg, cred)
	if err != nil {
		return nil, cred, err
	}
	if subID != "" {
		ts = d.insertOrReuseTokenSource(subID, revision, fp, credHash, ts)
	}
	return ts, cred, nil
}

func (d *SubscriptionDispatcher) lookupCachedTokenSource(subID string, revision int64, fp string, credHash [sha256.Size]byte) pkgauth.TokenSource {
	d.tokenMu.Lock()
	defer d.tokenMu.Unlock()
	cached, ok := d.tokenSources[subID]
	if !ok || cached.revision != revision || cached.fingerprint != fp || cached.credHash != credHash {
		return nil
	}
	d.tokenAccessSeq++
	cached.lastUsed = d.tokenAccessSeq
	d.tokenSources[subID] = cached
	return cached.source
}

func (d *SubscriptionDispatcher) insertOrReuseTokenSource(subID string, revision int64, fp string, credHash [sha256.Size]byte, candidate pkgauth.TokenSource) pkgauth.TokenSource {
	d.tokenMu.Lock()
	defer d.tokenMu.Unlock()
	if d.tokenSources == nil {
		d.tokenSources = make(map[string]cachedTokenSource)
	}
	if cached, ok := d.tokenSources[subID]; ok && cached.revision == revision && cached.fingerprint == fp && cached.credHash == credHash {
		d.tokenAccessSeq++
		cached.lastUsed = d.tokenAccessSeq
		d.tokenSources[subID] = cached
		return cached.source
	}
	maxEntries := d.tokenCacheMax
	if maxEntries <= 0 {
		maxEntries = defaultTokenSourceCacheCapacity
	}
	if _, exists := d.tokenSources[subID]; !exists && len(d.tokenSources) >= maxEntries {
		d.evictLRUTokenSourceLocked()
	}
	d.tokenAccessSeq++
	d.tokenSources[subID] = cachedTokenSource{
		revision:    revision,
		fingerprint: fp,
		credHash:    credHash,
		source:      candidate,
		lastUsed:    d.tokenAccessSeq,
	}
	return candidate
}

func (d *SubscriptionDispatcher) evictLRUTokenSourceLocked() {
	var (
		victimKey string
		minSeq    uint64
		hasVictim bool
	)
	for k, v := range d.tokenSources {
		if !hasVictim || v.lastUsed < minSeq {
			victimKey = k
			minSeq = v.lastUsed
			hasVictim = true
		}
	}
	if hasVictim {
		delete(d.tokenSources, victimKey)
	}
}

func (d *SubscriptionDispatcher) resolveOAuthCredential(ctx context.Context, cfg *domain.WebhookAuth) (string, error) {
	switch cfg.Mode {
	case domain.WebhookAuthModeClientCredentials:
		vals, err := d.resolve(ctx, []string{cfg.ClientSecretRef})
		if err != nil {
			return "", fmt.Errorf("%w for auth.client_secret_ref: %w", errSecretResolve, err)
		}
		if len(vals) != 1 || strings.TrimSpace(vals[0]) == "" {
			return "", fmt.Errorf("%w for auth.client_secret_ref: empty secret", errSecretResolve)
		}
		return vals[0], nil
	case domain.WebhookAuthModePrivateKeyJWT:
		vals, err := d.resolve(ctx, []string{cfg.PrivateKeyRef})
		if err != nil {
			return "", fmt.Errorf("%w for auth.private_key_ref: %w", errSecretResolve, err)
		}
		if len(vals) != 1 || strings.TrimSpace(vals[0]) == "" {
			return "", fmt.Errorf("%w for auth.private_key_ref: empty private key", errSecretResolve)
		}
		return vals[0], nil
	default:
		return "", fmt.Errorf("webhook: unsupported auth mode %q", cfg.Mode)
	}
}

func (d *SubscriptionDispatcher) buildOAuthTokenSource(cfg *domain.WebhookAuth, cred string) (pkgauth.TokenSource, error) {
	oauthCfg := pkgauth.OAuthTokenSourceConfig{
		TokenURL: cfg.TokenURL,
		ClientID: cfg.ClientID,
		Resource: cfg.Resource,
		Scope:    cfg.Scope,
		Client:   d.effectiveTokenClient(),
		Clock:    d.now,
	}
	switch cfg.Mode {
	case domain.WebhookAuthModeClientCredentials:
		oauthCfg.AuthMethod = pkgauth.TokenAuthMethodClientCredentials
		oauthCfg.ClientSecret = cred
		oauthCfg.ClientSecretAuthMethod = cfg.ClientSecretAuthMethod
	case domain.WebhookAuthModePrivateKeyJWT:
		oauthCfg.AuthMethod = pkgauth.TokenAuthMethodPrivateKeyJWT
		oauthCfg.PrivateKeyPEM = []byte(cred)
		oauthCfg.KeyID = cfg.KeyID
		oauthCfg.Audience = cfg.Audience
	default:
		return nil, fmt.Errorf("webhook: unsupported auth mode %q", cfg.Mode)
	}
	ts, err := pkgauth.NewOAuthTokenSource(oauthCfg)
	if err != nil {
		return nil, fmt.Errorf("webhook: build oauth token source: %w", err)
	}
	return ts, nil
}

func (d *SubscriptionDispatcher) effectiveTokenClient() httpDoer {
	if d.tokenClient != nil {
		return d.tokenClient
	}
	return d.client
}

func authFingerprint(cfg *domain.WebhookAuth) string {
	if cfg == nil {
		return "null"
	}
	fields := [11]string{
		string(cfg.Mode), cfg.TokenURL, cfg.ClientID, cfg.ClientSecretRef,
		cfg.ClientSecretAuthMethod, cfg.PrivateKeyRef, cfg.KeyID,
		cfg.Audience, cfg.Resource, cfg.Scope, cfg.TokenRef,
	}
	var b strings.Builder
	b.Grow(256)
	var numBuf [20]byte
	for _, f := range fields {
		b.Write(strconv.AppendInt(numBuf[:0], int64(len(f)), 10))
		b.WriteByte(':')
		b.WriteString(f)
		b.WriteByte(';')
	}
	return b.String()
}

func cloneWebhookAuth(a *domain.WebhookAuth) *domain.WebhookAuth {
	if a == nil {
		return nil
	}
	cp := *a
	return &cp
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	maps.Copy(out, in)
	return out
}
