package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/service/s3"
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
	scope     Scope
	tenant    string
	attemptID string
	action    string
}

type cachedSTSSession struct {
	creds         aws.Credentials
	s3Client      *s3.Client
	presignClient *s3.PresignClient
}

type stsInFlight struct {
	done    chan struct{}
	waiters atomic.Int64
	session cachedSTSSession
	err     error
}

// Presigner combines storage.Guard namespace isolation with per-tenant,
// per-tier IAM session policies assumed via STS before signing GET/PUT URLs.
type Presigner struct {
	guard        *Guard
	assumer      STSAssumer
	endpoint     string
	bucket       string
	region       string
	roleARN      string
	presignTTL   time.Duration
	stsTimeout   time.Duration
	usePathStyle bool
	httpClient   httpDoer
	now          func() time.Time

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
	guard, err := NewGuard(cfg.Namespaces)
	if err != nil {
		return nil, err
	}
	client, err := httpclient.New("storage", cfg.Version)
	if err != nil {
		return nil, fmt.Errorf("storage: http client: %w", err)
	}
	client.Timeout = cfg.STSTimeout
	assumer := cfg.Assumer
	if assumer == nil {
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
		guard:        guard,
		assumer:      assumer,
		endpoint:     cfg.Endpoint,
		bucket:       cfg.Bucket,
		region:       cfg.Region,
		roleARN:      strings.TrimSpace(cfg.STSRoleARN),
		presignTTL:   cfg.PresignTTL,
		stsTimeout:   cfg.STSTimeout,
		usePathStyle: cfg.UsePathStyle,
		httpClient:   client,
		now:          clock,
		sessions:     make(map[stsCacheKey]cachedSTSSession),
		inFlight:     make(map[stsCacheKey]*stsInFlight),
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

func iamActionForMethod(method string) (string, error) {
	switch method {
	case http.MethodGet:
		return "s3:GetObject", nil
	case http.MethodPut:
		return "s3:PutObject", nil
	default:
		return "", fmt.Errorf("%w: unsupported presign method %q", ErrInvalidPresignInput, method)
	}
}

// BuildPrefixSessionPolicy renders a least-privilege IAM session policy
// restricted to one action and one Guard-resolved prefix. For s3:ListBucket,
// the resource is the bucket ARN conditioned with StringLike on s3:prefix.
func BuildPrefixSessionPolicy(bucket, prefix, action string) (string, error) {
	type statement struct {
		Effect    string                    `json:"Effect"`
		Action    []string                  `json:"Action"`
		Resource  string                    `json:"Resource"`
		Condition map[string]map[string]any `json:"Condition,omitempty"`
	}
	stmt := statement{
		Effect:   "Allow",
		Action:   []string{action},
		Resource: "arn:aws:s3:::" + bucket + "/" + prefix + "*",
	}
	if action == "s3:ListBucket" {
		stmt.Resource = "arn:aws:s3:::" + bucket
		stmt.Condition = map[string]map[string]any{
			"StringLike": {
				"s3:prefix": []string{prefix + "*"},
			},
		}
	}
	doc := struct {
		Version   string      `json:"Version"`
		Statement []statement `json:"Statement"`
	}{
		Version:   "2012-10-17",
		Statement: []statement{stmt},
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return "", fmt.Errorf("storage: marshal session policy: %w", err)
	}
	if len(raw) > MaxSTSSessionPolicyBytes {
		return "", fmt.Errorf("storage: session policy exceeds %d bytes", MaxSTSSessionPolicyBytes)
	}
	return string(raw), nil
}

func isSafeSessionRune(r rune) bool {
	return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || strings.ContainsRune("_-.,=@", r)
}

func sanitizeSessionName(key stsCacheKey) string {
	actionLabel := strings.ToLower(strings.TrimPrefix(key.action, "s3:"))
	switch key.action {
	case "s3:GetObject":
		actionLabel = "get"
	case "s3:PutObject":
		actionLabel = "put"
	case "s3:ListBucket":
		actionLabel = "list"
	}
	raw := "chef-" + string(key.scope) + "-" + actionLabel + "-" + key.tenant
	if key.attemptID != "" {
		raw += "-" + key.attemptID
	}
	var b strings.Builder
	for _, r := range raw {
		if isSafeSessionRune(r) {
			b.WriteRune(r)
		}
		if b.Len() >= 64 {
			break
		}
	}
	if b.Len() < 2 {
		return "chef-storage"
	}
	return b.String()
}

func stsDurationSeconds(presignTTL, safetyMargin time.Duration) int32 {
	desired := 2*presignTTL + safetyMargin
	if desired < 0 {
		return 3600
	}
	sec := int64((desired + time.Second - 1) / time.Second)
	if sec < MinSTSSessionDurationSec {
		return MinSTSSessionDurationSec
	}
	if sec > 3600 {
		return 3600
	}
	return int32(sec)
}

// Presign resolves (scope, tenant, attemptID, artifactPath) through
// storage.Guard into <prefix>/<tenant>/attempts/<attemptID>/<artifactPath>,
// assumes an STS session restricted to that tenant/tier prefix, and signs a
// GET or PUT S3 URL with the temporary session credentials.
func (p *Presigner) Presign(ctx context.Context, scope Scope, tenant, attemptID, artifactPath, method string) (PresignedURL, error) {
	action, err := iamActionForMethod(method)
	if err != nil {
		return PresignedURL{}, err
	}
	resolvedKey, err := p.guard.ResolveAttempt(scope, tenant, attemptID, artifactPath)
	if err != nil {
		return PresignedURL{}, fmt.Errorf("%w: %v", ErrInvalidPresignInput, err)
	}
	prefix, err := p.guard.Prefix(scope, tenant)
	if err != nil {
		return PresignedURL{}, fmt.Errorf("%w: %v", ErrInvalidPresignInput, err)
	}
	policy, err := BuildPrefixSessionPolicy(p.bucket, prefix, action)
	if err != nil {
		return PresignedURL{}, err
	}
	key := stsCacheKey{scope: scope, tenant: tenant, action: action}
	session, err := p.getOrAssumeSession(ctx, key, policy)
	if err != nil {
		return PresignedURL{}, err
	}
	return p.signWithCredentials(ctx, session, resolvedKey, method)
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

func (p *Presigner) newS3Clients(creds aws.Credentials) (*s3.Client, *s3.PresignClient) {
	awsCfg := aws.Config{
		Region:                     p.region,
		Credentials:                staticCredentialsProvider{creds: creds},
		HTTPClient:                 p.httpClient,
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	}
	s3Client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(p.endpoint)
		o.UsePathStyle = p.usePathStyle
	})
	return s3Client, s3.NewPresignClient(s3Client)
}

func (p *Presigner) getOrAssumeSession(ctx context.Context, key stsCacheKey, policy string) (cachedSTSSession, error) {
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
	s3Client, presignClient := p.newS3Clients(creds)
	session = cachedSTSSession{
		creds:         creds,
		s3Client:      s3Client,
		presignClient: presignClient,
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

func (p *Presigner) signWithCredentials(ctx context.Context, session cachedSTSSession, resolvedKey, method string) (PresignedURL, error) {
	presignClient := session.presignClient
	expiresAt := p.now().UTC().Add(p.presignTTL)
	if !session.creds.Expires.IsZero() && session.creds.Expires.UTC().Before(expiresAt) {
		expiresAt = session.creds.Expires.UTC()
	}
	var signedURL string
	switch method {
	case http.MethodGet:
		res, err := presignClient.PresignGetObject(ctx, &s3.GetObjectInput{
			Bucket: aws.String(p.bucket),
			Key:    aws.String(resolvedKey),
		}, s3.WithPresignExpires(p.presignTTL))
		if err != nil {
			return PresignedURL{}, fmt.Errorf("storage: presign GET: %w", err)
		}
		signedURL = res.URL
	case http.MethodPut:
		res, err := presignClient.PresignPutObject(ctx, &s3.PutObjectInput{
			Bucket: aws.String(p.bucket),
			Key:    aws.String(resolvedKey),
		}, s3.WithPresignExpires(p.presignTTL))
		if err != nil {
			return PresignedURL{}, fmt.Errorf("storage: presign PUT: %w", err)
		}
		signedURL = res.URL
	default:
		return PresignedURL{}, fmt.Errorf("%w: unsupported method %q", ErrInvalidPresignInput, method)
	}
	return PresignedURL{URL: signedURL, Key: resolvedKey, ExpiresAt: expiresAt}, nil
}

type staticCredentialsProvider struct {
	creds aws.Credentials
}

func (s staticCredentialsProvider) Retrieve(_ context.Context) (aws.Credentials, error) {
	return s.creds, nil
}

// HTTPSTSAssumer calls AWS STS AssumeRole over HTTP using SigV4 signing and
// internal/httpclient.
type HTTPSTSAssumer struct {
	Endpoint    string
	Region      string
	Credentials aws.CredentialsProvider
	Client      httpDoer
	Timeout     time.Duration
	MaxBytes    int64
	Clock       func() time.Time
}

type stsAssumeRoleResponseXML struct {
	Result struct {
		Credentials struct {
			AccessKeyID     string `xml:"AccessKeyId"`
			SecretAccessKey string `xml:"SecretAccessKey"`
			SessionToken    string `xml:"SessionToken"`
			Expiration      string `xml:"Expiration"`
		} `xml:"Credentials"`
	} `xml:"AssumeRoleResult"`
}

func (a *HTTPSTSAssumer) AssumeRole(ctx context.Context, input STSAssumeRoleInput) (aws.Credentials, error) {
	baseCreds, err := a.Credentials.Retrieve(ctx)
	if err != nil {
		return aws.Credentials{}, fmt.Errorf("storage: retrieve base STS credentials: %w", err)
	}
	form := url.Values{}
	form.Set("Action", "AssumeRole")
	form.Set("Version", "2011-06-15")
	form.Set("RoleArn", input.RoleARN)
	form.Set("RoleSessionName", input.RoleSessionName)
	form.Set("Policy", input.Policy)
	form.Set("DurationSeconds", strconv.FormatInt(int64(input.DurationSeconds), 10))
	payload := []byte(form.Encode())
	sum := sha256.Sum256(payload)
	payloadHash := hex.EncodeToString(sum[:])

	reqCtx, cancel := context.WithTimeout(ctx, a.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, a.Endpoint, bytes.NewReader(payload))
	if err != nil {
		return aws.Credentials{}, fmt.Errorf("storage: build STS request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded; charset=utf-8")
	clock := a.Clock
	if clock == nil {
		clock = time.Now
	}
	signer := v4.NewSigner()
	if err := signer.SignHTTP(reqCtx, baseCreds, req, payloadHash, "sts", a.Region, clock().UTC()); err != nil {
		return aws.Credentials{}, fmt.Errorf("storage: sign STS request: %w", err)
	}
	res, err := a.Client.Do(req)
	if err != nil {
		return aws.Credentials{}, fmt.Errorf("storage: STS request failed: %w", err)
	}
	defer func() { _ = res.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(res.Body, a.MaxBytes+1))
	if err != nil {
		return aws.Credentials{}, fmt.Errorf("storage: read STS response: %w", err)
	}
	if int64(len(raw)) > a.MaxBytes {
		return aws.Credentials{}, errors.New("storage: STS response exceeds configured byte limit")
	}
	if res.StatusCode != http.StatusOK {
		return aws.Credentials{}, fmt.Errorf("storage: STS returned HTTP %d", res.StatusCode)
	}
	return parseSTSResponse(raw)
}

func parseSTSResponse(raw []byte) (aws.Credentials, error) {
	var parsed stsAssumeRoleResponseXML
	if err := xml.Unmarshal(raw, &parsed); err != nil {
		return aws.Credentials{}, fmt.Errorf("storage: decode STS XML response: %w", err)
	}
	c := parsed.Result.Credentials
	if c.AccessKeyID == "" || c.SecretAccessKey == "" || c.SessionToken == "" {
		return aws.Credentials{}, errors.New("storage: STS response missing temporary credentials")
	}
	var exp time.Time
	if c.Expiration != "" {
		var err error
		exp, err = time.Parse(time.RFC3339, c.Expiration)
		if err != nil {
			return aws.Credentials{}, fmt.Errorf("storage: parse STS expiration: %w", err)
		}
	}
	return aws.Credentials{
		AccessKeyID:     c.AccessKeyID,
		SecretAccessKey: c.SecretAccessKey,
		SessionToken:    c.SessionToken,
		Source:          "sts-session-policy",
		CanExpire:       !exp.IsZero(),
		Expires:         exp.UTC(),
	}, nil
}
