package storage

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/aws/aws-sdk-go-v2/aws"
)

// Class A: minimum AWS STS AssumeRole session duration in seconds (15 minutes).
// source: https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html
// checked: 2026-12-14
const MinSTSSessionDurationSec = 900

// Class A: maximum AWS STS AssumeRole inline session policy size in bytes.
// source: https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_iam-quotas.html
// checked: 2026-12-14
const MaxSTSSessionPolicyBytes = 2048

// ErrInvalidPresignInput indicates a caller-supplied artifact path, method,
// tenant, or trust tier failed storage isolation validation.
var ErrInvalidPresignInput = errors.New("storage: invalid presign input")

// STSAssumeRoleInput carries the parameters for one prefix-scoped STS
// AssumeRole call.
type STSAssumeRoleInput struct {
	RoleARN         string
	RoleSessionName string
	Policy          string
	DurationSeconds int32
}

// STSAssumer assumes an IAM role with an inline session policy and returns
// temporary AWS credentials. HTTPSTSAssumer implements it against an
// S3/STS-compatible endpoint using SigV4 over internal/httpclient.
type STSAssumer interface {
	AssumeRole(ctx context.Context, input STSAssumeRoleInput) (aws.Credentials, error)
}

// PresignerConfig configures the STS-scoped artifact presigner. Every
// operational timeout and TTL is Class-C configuration injected by the caller.
type PresignerConfig struct {
	Endpoint         string
	Bucket           string
	Region           string
	STSEndpoint      string
	STSRoleARN       string
	BaseCredentials  aws.CredentialsProvider
	Namespaces       NamespacePolicy
	PresignTTL       time.Duration
	STSTimeout       time.Duration
	MaxResponseBytes int64
	UsePathStyle     bool
	Version          string
	Assumer          STSAssumer
	Clock            func() time.Time
}

func (c PresignerConfig) validate() error {
	if err := validateHTTPURL("storage endpoint", c.Endpoint); err != nil {
		return err
	}
	if c.Bucket == "" || c.Region == "" {
		return errors.New("storage: bucket and region are required")
	}
	if strings.TrimSpace(c.STSRoleARN) == "" {
		return errors.New("storage: STS role ARN is required")
	}
	if c.PresignTTL <= 0 {
		return errors.New("storage: presign TTL must be positive")
	}
	if c.STSTimeout <= 0 {
		return errors.New("storage: STS timeout must be positive")
	}
	if c.MaxResponseBytes <= 0 {
		return errors.New("storage: STS max response bytes must be positive")
	}
	if c.Version == "" {
		return errors.New("storage: version is required")
	}
	if c.Assumer == nil {
		if err := validateHTTPURL("STS endpoint", c.STSEndpoint); err != nil {
			return err
		}
		if c.BaseCredentials == nil {
			return errors.New("storage: base AWS credentials are required for STS")
		}
	}
	return nil
}

func validateHTTPURL(label, raw string) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return fmt.Errorf("storage: %s %q is not a valid http(s) URL", label, raw)
	}
	return nil
}

// PresignedURL is a time-bounded presigned object storage URL bound to one
// Guard-resolved object key and prefix-scoped STS session.
type PresignedURL struct {
	URL       string
	Key       string
	ExpiresAt time.Time
}

type httpDoer interface {
	Do(*http.Request) (*http.Response, error)
}

type stsCacheKey struct {
	scope  Scope
	tenant string
	action string
}

type cachedSTSSession struct {
	creds       aws.Credentials
	signingDate string
	signingKey  [32]byte
}

type stsInFlight struct {
	done    chan struct{}
	waiters atomic.Int64
	session cachedSTSSession
	err     error
}

// s3PresignConfig holds pre-parsed endpoint and TTL metadata used by the
// direct S3 SigV4 query presigner on every presign call.
type s3PresignConfig struct {
	scheme        string
	host          string
	canonicalHost string
	pathPrefix    string
	region        string
	expiresSecStr string
}

// sanitizeSigV4Host strips default HTTP/HTTPS ports for the canonical host header.
func sanitizeSigV4Host(scheme, host, port string) string {
	if (scheme == "http" && port == "80") || (scheme == "https" && port == "443") {
		return strings.TrimSuffix(host, ":"+port)
	}
	return host
}

// s3OperationXID maps an HTTP method to the AWS SDK v2 S3 x-id query
// parameter value for SigV4 compatibility.
func s3OperationXID(method string) (string, error) {
	switch method {
	case http.MethodGet:
		return "GetObject", nil
	case http.MethodPut:
		return "PutObject", nil
	default:
		return "", fmt.Errorf("%w: unsupported method %q", ErrInvalidPresignInput, method)
	}
}

// Presigner combines storage.Guard namespace isolation with per-tenant,
// per-tier IAM session policies assumed via STS before signing GET/PUT URLs.
type Presigner struct {
	guard      *Guard
	assumer    STSAssumer
	presignCfg s3PresignConfig
	bucket     string
	roleARN    string
	presignTTL time.Duration
	stsTimeout time.Duration
	now        func() time.Time

	cacheMu  sync.RWMutex
	sessions map[stsCacheKey]cachedSTSSession
	inFlight map[stsCacheKey]*stsInFlight
}

// NewPresigner validates cfg, builds the namespace Guard, and constructs an
// STS-scoped S3 presigner.
func NewPresigner(cfg PresignerConfig) (*Presigner, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	presignCfg, err := newS3PresignConfig(cfg.Endpoint, cfg.Bucket, cfg.Region, cfg.PresignTTL, cfg.UsePathStyle)
	if err != nil {
		return nil, err
	}
	guard, err := NewGuard(cfg.Namespaces)
	if err != nil {
		return nil, err
	}
	assumer := cfg.Assumer
	if assumer == nil {
		client, err := httpclient.New("storage", cfg.Version)
		if err != nil {
			return nil, fmt.Errorf("storage: http client: %w", err)
		}
		client.Timeout = cfg.STSTimeout
		assumer = &HTTPSTSAssumer{
			Endpoint:    strings.TrimRight(strings.TrimSpace(cfg.STSEndpoint), "/"),
			Region:      cfg.Region,
			Credentials: cfg.BaseCredentials,
			Client:      client,
			Timeout:     cfg.STSTimeout,
			MaxBytes:    cfg.MaxResponseBytes,
			Clock:       cfg.Clock,
		}
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	return &Presigner{
		guard:      guard,
		assumer:    assumer,
		presignCfg: presignCfg,
		bucket:     cfg.Bucket,
		roleARN:    strings.TrimSpace(cfg.STSRoleARN),
		presignTTL: cfg.PresignTTL,
		stsTimeout: cfg.STSTimeout,
		now:        clock,
		sessions:   make(map[stsCacheKey]cachedSTSSession),
		inFlight:   make(map[stsCacheKey]*stsInFlight),
	}, nil
}

// ScopeForTrustTier maps a canonical Job trust_tier to its storage.Scope.
// Unknown trust tiers fail closed.
func ScopeForTrustTier(trustTier string) (Scope, error) {
	switch Scope(strings.TrimSpace(trustTier)) {
	case ScopeTrusted:
		return ScopeTrusted, nil
	case ScopeUntrusted:
		return ScopeUntrusted, nil
	default:
		return "", fmt.Errorf("%w: unsupported trust tier %q", ErrInvalidPresignInput, trustTier)
	}
}

// Presign resolves (scope, tenant, artifactPath) through storage.Guard,
// assumes an STS session restricted to that tenant/tier prefix, and signs a
// GET or PUT S3 URL with the temporary session credentials.
// The attemptID parameter is retained for caller compatibility; cached STS
// sessions use a tenant/scope-level role session name to avoid misattributing
// reused sessions to the first attempt in audit logs.
func (p *Presigner) Presign(ctx context.Context, scope Scope, tenant, _ /* attemptID */, artifactPath, method string) (PresignedURL, error) {
	action, err := iamActionForMethod(method)
	if err != nil {
		return PresignedURL{}, err
	}
	resolvedKey, err := p.guard.Resolve(scope, tenant, artifactPath)
	if err != nil {
		return PresignedURL{}, fmt.Errorf("%w: %v", ErrInvalidPresignInput, err)
	}
	key := stsCacheKey{scope: scope, tenant: tenant, action: action}
	session, err := p.getOrAssumeSession(ctx, key)
	if err != nil {
		return PresignedURL{}, err
	}
	return p.signWithCredentials(session, resolvedKey, method)
}

func (p *Presigner) refreshSafetyMargin() time.Duration {
	margin := p.presignTTL / 10
	if margin > 30*time.Second {
		margin = 30 * time.Second
	}
	if margin <= 0 {
		margin = time.Nanosecond
	}
	return margin
}

func (p *Presigner) isSessionReusable(creds aws.Credentials, now time.Time) bool {
	if creds.Expires.IsZero() {
		return false
	}
	minValidUntil := now.UTC().Add(p.presignTTL + p.refreshSafetyMargin())
	return creds.Expires.UTC().After(minValidUntil)
}

func (p *Presigner) pruneExpiredSessionsLocked(now time.Time) {
	for k, s := range p.sessions {
		if !p.isSessionReusable(s.creds, now) {
			delete(p.sessions, k)
		}
	}
}

func (p *Presigner) getOrAssumeSession(ctx context.Context, key stsCacheKey) (cachedSTSSession, error) {
	now := p.now().UTC()
	p.cacheMu.RLock()
	if session, ok := p.sessions[key]; ok && p.isSessionReusable(session.creds, now) {
		p.cacheMu.RUnlock()
		return session, nil
	}
	p.cacheMu.RUnlock()

	p.cacheMu.Lock()
	now = p.now().UTC()
	if session, ok := p.sessions[key]; ok && p.isSessionReusable(session.creds, now) {
		p.cacheMu.Unlock()
		return session, nil
	}
	if call, ok := p.inFlight[key]; ok {
		call.waiters.Add(1)
		p.cacheMu.Unlock()
		return waitForInFlight(ctx, call)
	}
	if err := ctx.Err(); err != nil {
		p.cacheMu.Unlock()
		return cachedSTSSession{}, fmt.Errorf("storage: assume scoped STS session: %w", err)
	}
	prefix, err := p.guard.Prefix(key.scope, key.tenant)
	if err != nil {
		p.cacheMu.Unlock()
		return cachedSTSSession{}, fmt.Errorf("%w: %v", ErrInvalidPresignInput, err)
	}
	policy, err := BuildPrefixSessionPolicy(p.bucket, prefix, key.action)
	if err != nil {
		p.cacheMu.Unlock()
		return cachedSTSSession{}, err
	}
	call := &stsInFlight{done: make(chan struct{})}
	p.inFlight[key] = call
	p.cacheMu.Unlock()

	go p.assumeAndStoreSession(context.WithoutCancel(ctx), key, policy, call)
	return waitForInFlight(ctx, call)
}

func waitForInFlight(ctx context.Context, call *stsInFlight) (cachedSTSSession, error) {
	select {
	case <-call.done:
		return call.session, call.err
	case <-ctx.Done():
		return cachedSTSSession{}, fmt.Errorf("storage: assume scoped STS session: %w", ctx.Err())
	}
}

func (p *Presigner) assumeAndStoreSession(
	baseCtx context.Context,
	key stsCacheKey,
	policy string,
	call *stsInFlight,
) {
	var (
		session   cachedSTSSession
		err       error
		completed bool
	)
	defer func() {
		p.finishInFlight(key, call, session, err, completed)
	}()

	assumeCtx, cancel := context.WithTimeout(baseCtx, p.stsTimeout)
	defer cancel()

	creds, assumeErr := p.assumer.AssumeRole(assumeCtx, STSAssumeRoleInput{
		RoleARN:         p.roleARN,
		RoleSessionName: sanitizeSessionName(key),
		Policy:          policy,
		DurationSeconds: stsDurationSeconds(p.presignTTL, p.refreshSafetyMargin()),
	})
	if assumeErr != nil {
		err = fmt.Errorf("storage: assume scoped STS session: %w", assumeErr)
		completed = true
		return
	}
	signDate := p.now().UTC().Format(sigV4DateFormat)
	session = cachedSTSSession{
		creds:       creds,
		signingDate: signDate,
		signingKey:  deriveS3SigningKey(creds.SecretAccessKey, signDate, p.presignCfg.region),
	}
	completed = true
}

func (p *Presigner) finishInFlight(
	key stsCacheKey,
	call *stsInFlight,
	session cachedSTSSession,
	err error,
	completed bool,
) {
	p.cacheMu.Lock()
	defer p.cacheMu.Unlock()

	if !completed {
		call.err = errors.New("storage: assume scoped STS session aborted")
	} else {
		call.session = session
		call.err = err
		if err == nil && !session.creds.Expires.IsZero() {
			storeNow := p.now().UTC()
			p.pruneExpiredSessionsLocked(storeNow)
			if p.isSessionReusable(session.creds, storeNow) {
				p.sessions[key] = session
			} else {
				delete(p.sessions, key)
			}
		}
	}
	delete(p.inFlight, key)
	close(call.done)
}

func (p *Presigner) signWithCredentials(session cachedSTSSession, resolvedKey, method string) (PresignedURL, error) {
	now := p.now().UTC()
	expiresAt := now.Add(p.presignTTL)
	if !session.creds.Expires.IsZero() && session.creds.Expires.UTC().Before(expiresAt) {
		expiresAt = session.creds.Expires.UTC()
	}
	signedURL, err := presignS3URL(p.presignCfg, session.creds, session.signingDate, session.signingKey, resolvedKey, method, now)
	if err != nil {
		return PresignedURL{}, fmt.Errorf("storage: presign %s: %w", method, err)
	}
	return PresignedURL{URL: signedURL, Key: resolvedKey, ExpiresAt: expiresAt}, nil
}
