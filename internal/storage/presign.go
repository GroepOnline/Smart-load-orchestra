package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	sysclock "github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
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

// ErrObjectNotFound indicates a HeadObject verification did not find the
// expected object in storage.
var ErrObjectNotFound = errors.New("storage: object not found")

// PutConditions binds exact object upload invariants into a SigV4 presigned
// PUT URL so object storage rejects mismatched payload sizes or SHA-256
// checksums.
type PutConditions struct {
	SHA256Hex        string
	ContentLength    int64
	HasContentLength bool
}

// ObjectMetadata is the server-observed object metadata returned by HeadObject.
type ObjectMetadata struct {
	ContentLength    int64
	HasContentLength bool
	SHA256Hex        string
}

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
	Headers   map[string]string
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
	creds               aws.Credentials
	signingDate         string
	signingKey          [32]byte
	escapedAccessKeyID  string
	escapedSessionToken string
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
	scheme          string
	host            string
	urlPrefix       string
	canonicalHost   string
	pathPrefix      string
	region          string
	expiresSecStr   string
	credScopeSuffix string
	stsScopeSuffix  string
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
	guard            *Guard
	assumer          STSAssumer
	httpClient       httpDoer
	v4Signer         *v4.Signer
	maxResponseBytes int64
	presignCfg       s3PresignConfig
	bucket           string
	roleARN          string
	presignTTL       time.Duration
	refreshMargin    time.Duration
	minValidWindow   time.Duration
	stsTimeout       time.Duration
	now              func() time.Time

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
		clock = sysclock.Now
	}
	refreshMargin := min(cfg.PresignTTL/10, 30*time.Second)
	if refreshMargin <= 0 {
		refreshMargin = time.Nanosecond
	}
	return &Presigner{
		guard:            guard,
		assumer:          assumer,
		httpClient:       client,
		v4Signer:         v4.NewSigner(),
		maxResponseBytes: cfg.MaxResponseBytes,
		presignCfg:       presignCfg,
		bucket:           cfg.Bucket,
		roleARN:          strings.TrimSpace(cfg.STSRoleARN),
		presignTTL:       cfg.PresignTTL,
		refreshMargin:    refreshMargin,
		minValidWindow:   cfg.PresignTTL + refreshMargin,
		stsTimeout:       cfg.STSTimeout,
		now:              clock,
		sessions:         make(map[stsCacheKey]cachedSTSSession),
		inFlight:         make(map[stsCacheKey]*stsInFlight),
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

func isPlainJSONASCII(s string) bool {
	for i := range len(s) {
		c := s[i]
		if c < 0x20 || c >= 0x7f || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&' {
			return false
		}
	}
	return true
}

// BuildPrefixSessionPolicy renders a least-privilege IAM session policy
// restricted to one action and one Guard-resolved tenant/tier prefix.
func BuildPrefixSessionPolicy(bucket, prefix, action string) (string, error) {
	if isPlainJSONASCII(bucket) && isPlainJSONASCII(prefix) && isPlainJSONASCII(action) {
		constPrefix := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["`
		constMid := `"],"Resource":"arn:aws:s3:::`
		constSuffix := `*"}]}`
		total := len(constPrefix) + len(action) + len(constMid) + len(bucket) + 1 + len(prefix) + len(constSuffix)
		if total > MaxSTSSessionPolicyBytes {
			return "", fmt.Errorf("storage: session policy exceeds %d bytes", MaxSTSSessionPolicyBytes)
		}
		var b strings.Builder
		b.Grow(total)
		b.WriteString(constPrefix)
		b.WriteString(action)
		b.WriteString(constMid)
		b.WriteString(bucket)
		b.WriteByte('/')
		b.WriteString(prefix)
		b.WriteString(constSuffix)
		return b.String(), nil
	}
	doc := struct {
		Version   string `json:"Version"`
		Statement []struct {
			Effect   string   `json:"Effect"`
			Action   []string `json:"Action"`
			Resource string   `json:"Resource"`
		} `json:"Statement"`
	}{
		Version: "2012-10-17",
		Statement: []struct {
			Effect   string   `json:"Effect"`
			Action   []string `json:"Action"`
			Resource string   `json:"Resource"`
		}{{
			Effect:   "Allow",
			Action:   []string{action},
			Resource: "arn:aws:s3:::" + bucket + "/" + prefix + "*",
		}},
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

var safeSessionByte = buildSafeSessionTable()

func buildSafeSessionTable() [256]bool {
	var tbl [256]bool
	for c := byte('a'); c <= 'z'; c++ {
		tbl[c] = true
	}
	for c := byte('A'); c <= 'Z'; c++ {
		tbl[c] = true
	}
	for c := byte('0'); c <= '9'; c++ {
		tbl[c] = true
	}
	for _, c := range []byte("_-.,=@") {
		tbl[c] = true
	}
	return tbl
}

func appendSafeSessionBytes(dst []byte, s string) []byte {
	for i := range len(s) {
		if len(dst) >= 64 {
			return dst
		}
		if c := s[i]; safeSessionByte[c] {
			dst = append(dst, c)
		}
	}
	return dst
}

func sanitizeSessionName(key stsCacheKey) string {
	var actionLabel string
	switch key.action {
	case "s3:GetObject":
		actionLabel = "get"
	case "s3:PutObject":
		actionLabel = "put"
	default:
		actionLabel = strings.ToLower(strings.TrimPrefix(key.action, "s3:"))
	}
	var buf [64]byte
	out := append(buf[:0], "chef-"...)
	out = appendSafeSessionBytes(out, string(key.scope))
	if len(out) < 64 {
		out = append(out, '-')
	}
	out = appendSafeSessionBytes(out, actionLabel)
	if len(out) < 64 {
		out = append(out, '-')
	}
	out = appendSafeSessionBytes(out, key.tenant)
	if len(out) < 2 {
		return "chef-storage"
	}
	return string(out)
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
