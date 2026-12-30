package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	sysclock "github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

// Class A: SHA-256 hex digest of an empty HTTP payload used by AWS SigV4
// signed HEAD requests.
// source: https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-header-based-auth.html
// checked: 2026-12-29
const emptyPayloadSHA256Hex = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

// Presign resolves (scope, tenant, artifactPath) through storage.Guard,
// assumes an STS session restricted to that tenant/tier prefix, and signs a
// GET or PUT S3 URL with the temporary session credentials.
// The attemptID parameter is retained for caller compatibility; cached STS
// sessions use a tenant/scope-level role session name to avoid misattributing
// reused sessions to the first attempt in audit logs.
func (p *Presigner) Presign(ctx context.Context, scope Scope, tenant, attemptID, artifactPath, method string) (PresignedURL, error) {
	return p.PresignWithConditions(ctx, scope, tenant, attemptID, artifactPath, method, PutConditions{})
}

// PresignWithConditions resolves (scope, tenant, artifactPath) through
// storage.Guard, assumes an STS session restricted to that tenant/tier prefix,
// and signs a GET or PUT S3 URL with optional bound PUT upload conditions
// (Content-Length and x-amz-checksum-sha256).
func (p *Presigner) PresignWithConditions(ctx context.Context, scope Scope, tenant, _ /* attemptID */, artifactPath, method string, cond PutConditions) (PresignedURL, error) {
	action, err := iamActionForMethod(method)
	if err != nil {
		return PresignedURL{}, err
	}
	resolvedKey, err := p.guard.Resolve(scope, tenant, artifactPath)
	if err != nil {
		return PresignedURL{}, fmt.Errorf("%w: %w", ErrInvalidPresignInput, err)
	}
	key := stsCacheKey{scope: scope, tenant: tenant, action: action}
	session, err := p.getOrAssumeSession(ctx, key)
	if err != nil {
		return PresignedURL{}, err
	}
	return p.signWithCredentials(session, resolvedKey, method, cond)
}

// HeadObject performs a SigV4-signed HEAD request against object storage using
// the tenant/scope s3:GetObject STS session and returns the server-observed
// Content-Length and optional x-amz-checksum-sha256 digest.
func (p *Presigner) HeadObject(ctx context.Context, scope Scope, tenant, artifactPath string) (ObjectMetadata, error) {
	resolvedKey, err := p.guard.Resolve(scope, tenant, artifactPath)
	if err != nil {
		return ObjectMetadata{}, fmt.Errorf("%w: %w", ErrInvalidPresignInput, err)
	}
	session, err := p.getOrAssumeSession(ctx, stsCacheKey{
		scope:  scope,
		tenant: tenant,
		action: "s3:GetObject",
	})
	if err != nil {
		return ObjectMetadata{}, err
	}
	objURL := buildS3ObjectURL(p.presignCfg, resolvedKey)
	reqCtx, cancel := context.WithTimeout(ctx, p.stsTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodHead, objURL, nil)
	if err != nil {
		return ObjectMetadata{}, fmt.Errorf("storage: build head object request: %w", err)
	}
	req.Header.Set("x-amz-checksum-mode", "ENABLED")
	signer := v4.NewSigner()
	if err := signer.SignHTTP(reqCtx, session.creds, req, emptyPayloadSHA256Hex, sigV4ServiceS3, p.presignCfg.region, p.now().UTC()); err != nil {
		return ObjectMetadata{}, fmt.Errorf("storage: sign head object request: %w", err)
	}
	resp, err := p.httpClient.Do(req)
	if err != nil {
		return ObjectMetadata{}, fmt.Errorf("storage: head object: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, p.maxResponseBytes))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode == http.StatusNotFound {
		return ObjectMetadata{}, ErrObjectNotFound
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return ObjectMetadata{}, fmt.Errorf("storage: head object returned HTTP %d", resp.StatusCode)
	}
	return parseHeadObjectMetadata(resp)
}

func parseHeadObjectMetadata(resp *http.Response) (ObjectMetadata, error) {
	var meta ObjectMetadata
	if rawLen := strings.TrimSpace(resp.Header.Get("Content-Length")); rawLen != "" {
		n, parseErr := strconv.ParseInt(rawLen, 10, 64)
		if parseErr != nil || n < 0 {
			return ObjectMetadata{}, fmt.Errorf("storage: head object invalid Content-Length %q", rawLen)
		}
		meta.ContentLength = n
		meta.HasContentLength = true
	} else if resp.ContentLength >= 0 {
		meta.ContentLength = resp.ContentLength
		meta.HasContentLength = true
	}
	if rawSum := strings.TrimSpace(resp.Header.Get("x-amz-checksum-sha256")); rawSum != "" {
		decoded, decErr := base64.StdEncoding.DecodeString(rawSum)
		if decErr != nil || len(decoded) != sha256.Size {
			return ObjectMetadata{}, fmt.Errorf("storage: head object invalid x-amz-checksum-sha256")
		}
		meta.SHA256Hex = hex.EncodeToString(decoded)
	}
	return meta, nil
}

func (p *Presigner) refreshSafetyMargin() time.Duration {
	margin := min(p.presignTTL/10, 30*time.Second)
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
		return cachedSTSSession{}, fmt.Errorf("%w: %w", ErrInvalidPresignInput, err)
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

func (p *Presigner) signWithCredentials(session cachedSTSSession, resolvedKey, method string, cond PutConditions) (PresignedURL, error) {
	now := p.now().UTC()
	expiresAt := now.Add(p.presignTTL)
	if !session.creds.Expires.IsZero() && session.creds.Expires.UTC().Before(expiresAt) {
		expiresAt = session.creds.Expires.UTC()
	}
	signedURL, headers, err := presignS3URLWithConditions(p.presignCfg, session.creds, session.signingDate, session.signingKey, resolvedKey, method, now, cond)
	if err != nil {
		return PresignedURL{}, fmt.Errorf("storage: presign %s: %w", method, err)
	}
	return PresignedURL{URL: signedURL, Key: resolvedKey, ExpiresAt: expiresAt, Headers: headers}, nil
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
		clock = sysclock.Now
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
