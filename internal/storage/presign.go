package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

var (
	// PresignMethodGet requests a presigned object download URL.
	PresignMethodGet = "GET"
	// PresignMethodPut requests a presigned object upload URL.
	PresignMethodPut = "PUT"

	// ErrPresignForbidden indicates cache policy or secret binding denied presigning.
	ErrPresignForbidden = errors.New("storage: presign forbidden")
	// ErrPresignInvalid indicates invalid presign input or cache store configuration.
	ErrPresignInvalid = errors.New("storage: invalid presign request")
	// ErrCacheStoreNotFound indicates no matching CacheStore entity exists.
	ErrCacheStoreNotFound = errors.New("storage: cache store not found")
)

// PresignRequest identifies one attempt-scoped artifact transfer to presign.
type PresignRequest struct {
	Scope        Scope
	TenantID     string
	JobID        string
	AttemptID    string
	ArtifactPath string
	Method       string
	MaxTTL       time.Duration
}

// PresignResult holds the generated SigV4 URL and its UTC expiry timestamp.
type PresignResult struct {
	URL       string
	ExpiresAt time.Time
}

// PresignerConfig configures EntityPresigner with control-plane entities,
// secret resolution, and Class-C S3 defaults.
type PresignerConfig struct {
	Entities     domain.EntityStore
	Resolver     *auth.Resolver
	Binding      string
	Region       string
	Version      string
	UsePathStyle bool
	ScanLimit    int
	Clock        domain.Clock
}

func (c PresignerConfig) validate() error {
	switch {
	case c.Entities == nil:
		return errors.New("storage: entity store is required")
	case c.Resolver == nil:
		return errors.New("storage: auth resolver is required")
	case strings.TrimSpace(c.Binding) == "":
		return errors.New("storage: secret binding is required")
	case strings.TrimSpace(c.Region) == "":
		return errors.New("storage: region is required")
	case strings.TrimSpace(c.Version) == "":
		return errors.New("storage: version is required")
	case c.ScanLimit < 1:
		return errors.New("storage: scan limit must be positive")
	case c.Clock == nil:
		return errors.New("storage: clock is required")
	default:
		return nil
	}
}

// EntityPresigner issues SigV4 presigned URLs scoped by storage.Guard using
// CacheStore entities and bucket credentials resolved through auth.Resolver.
type EntityPresigner struct {
	cfg PresignerConfig
}

// NewEntityPresigner validates cfg and constructs an EntityPresigner.
func NewEntityPresigner(cfg PresignerConfig) (*EntityPresigner, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &EntityPresigner{cfg: cfg}, nil
}

// Presign validates cachePolicy and req, enforces trusted/untrusted and tenant
// isolation via storage.Guard, resolves bucket credentials through auth.Resolver,
// and signs a SigV4 GET or PUT URL bounded by both CacheStore.PresignTTLSec and
// req.MaxTTL.
func (p *EntityPresigner) Presign(ctx context.Context, cachePolicy string, req PresignRequest) (PresignResult, error) {
	if err := validatePresignRequest(cachePolicy, req); err != nil {
		return PresignResult{}, err
	}
	store, err := p.loadCacheStore(ctx, cachePolicy)
	if err != nil {
		return PresignResult{}, err
	}
	objectKey, err := resolveAttemptArtifactKey(store.NamespacePolicy, req)
	if err != nil {
		return PresignResult{}, err
	}
	creds, region, err := p.resolveBucketCredentials(ctx, store.SecretRef)
	if err != nil {
		return PresignResult{}, err
	}
	ttl, err := boundedPresignTTL(store.PresignTTLSec, req.MaxTTL)
	if err != nil {
		return PresignResult{}, err
	}
	presignedURL, err := p.signURL(ctx, store, objectKey, req.Method, creds, region, ttl)
	if err != nil {
		return PresignResult{}, err
	}
	return PresignResult{
		URL:       presignedURL,
		ExpiresAt: p.cfg.Clock.Now().UTC().Add(ttl),
	}, nil
}

func validatePresignRequest(cachePolicy string, req PresignRequest) error {
	switch req.Method {
	case PresignMethodGet, PresignMethodPut:
	default:
		return fmt.Errorf("%w: unsupported method %q", ErrPresignInvalid, req.Method)
	}
	if req.JobID == "" || strings.Contains(req.JobID, "/") {
		return fmt.Errorf("%w: invalid job id", ErrPresignInvalid)
	}
	if req.AttemptID == "" || strings.Contains(req.AttemptID, "/") {
		return fmt.Errorf("%w: invalid attempt id", ErrPresignInvalid)
	}
	if req.ArtifactPath == "" {
		return fmt.Errorf("%w: artifact path is required", ErrPresignInvalid)
	}
	if cachePolicy == "none" {
		return fmt.Errorf("%w: execution profile disables artifact storage", ErrPresignForbidden)
	}
	if cachePolicy == "read-only" && req.Method == PresignMethodPut {
		return fmt.Errorf("%w: execution profile cache policy is read-only", ErrPresignForbidden)
	}
	return nil
}

func resolveAttemptArtifactKey(policy domain.NamespacePolicy, req PresignRequest) (string, error) {
	guard, err := NewGuard(NamespacePolicy{
		Trusted:   policy.Trusted,
		Untrusted: policy.Untrusted,
	})
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrPresignInvalid, err)
	}
	scopedPath := req.JobID + "/" + req.AttemptID + "/" + req.ArtifactPath
	objectKey, err := guard.Resolve(req.Scope, req.TenantID, scopedPath)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrPresignInvalid, err)
	}
	if err := guard.Authorize(req.Scope, req.TenantID, objectKey); err != nil {
		return "", fmt.Errorf("%w: %v", ErrPresignForbidden, err)
	}
	return objectKey, nil
}

func (p *EntityPresigner) loadCacheStore(ctx context.Context, cachePolicy string) (domain.CacheStore, error) {
	if domain.ValidateEntityID(domain.KindCacheStore, cachePolicy) == nil {
		raw, _, err := p.cfg.Entities.Load(ctx, domain.KindCacheStore, cachePolicy)
		if err != nil {
			return domain.CacheStore{}, fmt.Errorf("%w: %s", ErrCacheStoreNotFound, cachePolicy)
		}
		var cs domain.CacheStore
		if err := json.Unmarshal(raw, &cs); err != nil {
			return domain.CacheStore{}, fmt.Errorf("storage: decode cache store %q: %w", cachePolicy, err)
		}
		return cs, nil
	}
	var stores []domain.CacheStore
	cursor := ""
	for {
		items, next, err := p.cfg.Entities.Scan(ctx, domain.KindCacheStore, cursor, p.cfg.ScanLimit)
		if err != nil {
			return domain.CacheStore{}, fmt.Errorf("storage: scan cache stores: %w", err)
		}
		for _, raw := range items {
			var cs domain.CacheStore
			if err := json.Unmarshal(raw, &cs); err != nil {
				return domain.CacheStore{}, fmt.Errorf("storage: decode cache store: %w", err)
			}
			stores = append(stores, cs)
		}
		if next == "" {
			break
		}
		cursor = next
	}
	if len(stores) == 0 {
		return domain.CacheStore{}, ErrCacheStoreNotFound
	}
	slices.SortFunc(stores, func(a, b domain.CacheStore) int {
		return strings.Compare(a.ID, b.ID)
	})
	return stores[0], nil
}

type s3SecretMaterial struct {
	AccessKeyID     string `json:"access_key_id"`
	SecretAccessKey string `json:"secret_access_key"`
	SessionToken    string `json:"session_token,omitempty"`
	Region          string `json:"region,omitempty"`
}

func (p *EntityPresigner) resolveBucketCredentials(ctx context.Context, secretRefID string) (aws.Credentials, string, error) {
	if err := domain.ValidateEntityID(domain.KindSecretRef, secretRefID); err != nil {
		return aws.Credentials{}, "", fmt.Errorf("%w: invalid cache store secret_ref %q", ErrPresignInvalid, secretRefID)
	}
	raw, _, err := p.cfg.Entities.Load(ctx, domain.KindSecretRef, secretRefID)
	if err != nil {
		return aws.Credentials{}, "", fmt.Errorf("%w: cache store secret_ref %q", ErrCacheStoreNotFound, secretRefID)
	}
	var sr domain.SecretRef
	if err := json.Unmarshal(raw, &sr); err != nil {
		return aws.Credentials{}, "", fmt.Errorf("storage: decode secret ref %q: %w", secretRefID, err)
	}
	secret, err := p.cfg.Resolver.Resolve(ctx, auth.SecretRef{
		Provider:        string(sr.Provider),
		ExternalURI:     sr.ExternalURI,
		AllowedBindings: sr.AllowedBindings,
	}, p.cfg.Binding)
	if err != nil {
		if errors.Is(err, auth.ErrSecretBindingDenied) {
			return aws.Credentials{}, "", fmt.Errorf("%w: %v", ErrPresignForbidden, err)
		}
		return aws.Credentials{}, "", fmt.Errorf("storage: resolve bucket secret %q: %w", secretRefID, err)
	}
	return parseBucketCredentials(secret, p.cfg.Region)
}

func parseBucketCredentials(secret auth.Secret, defaultRegion string) (aws.Credentials, string, error) {
	trimmed := strings.TrimSpace(secret.Reveal())
	if trimmed == "" {
		return aws.Credentials{}, "", fmt.Errorf("%w: bucket secret is empty", ErrPresignInvalid)
	}
	region := defaultRegion
	if strings.HasPrefix(trimmed, "{") {
		var mat s3SecretMaterial
		if err := json.Unmarshal([]byte(trimmed), &mat); err != nil {
			return aws.Credentials{}, "", fmt.Errorf("%w: invalid bucket secret JSON", ErrPresignInvalid)
		}
		if mat.AccessKeyID == "" || mat.SecretAccessKey == "" {
			return aws.Credentials{}, "", fmt.Errorf("%w: bucket secret missing access_key_id or secret_access_key", ErrPresignInvalid)
		}
		if mat.Region != "" {
			region = mat.Region
		}
		return aws.Credentials{
			AccessKeyID:     mat.AccessKeyID,
			SecretAccessKey: mat.SecretAccessKey,
			SessionToken:    mat.SessionToken,
		}, region, nil
	}
	accessKey, secretKey, ok := strings.Cut(trimmed, ":")
	if !ok || accessKey == "" || secretKey == "" {
		return aws.Credentials{}, "", fmt.Errorf("%w: bucket secret must be JSON or access_key:secret_key", ErrPresignInvalid)
	}
	return aws.Credentials{
		AccessKeyID:     accessKey,
		SecretAccessKey: secretKey,
	}, region, nil
}

func boundedPresignTTL(storeTTLSec int64, maxTTL time.Duration) (time.Duration, error) {
	if storeTTLSec < 1 {
		return 0, fmt.Errorf("%w: cache store presign_ttl_sec must be positive", ErrPresignInvalid)
	}
	ttl := time.Duration(storeTTLSec) * time.Second
	if maxTTL > 0 && ttl > maxTTL {
		ttl = maxTTL
	}
	if ttl <= 0 {
		return 0, fmt.Errorf("%w: presign TTL must be positive", ErrPresignInvalid)
	}
	return ttl, nil
}

func (p *EntityPresigner) signURL(ctx context.Context, store domain.CacheStore, objectKey, method string, creds aws.Credentials, region string, ttl time.Duration) (string, error) {
	if store.Endpoint == "" || store.Bucket == "" {
		return "", fmt.Errorf("%w: cache store endpoint and bucket are required", ErrPresignInvalid)
	}
	hc, err := httpclient.New("storage", p.cfg.Version)
	if err != nil {
		return "", fmt.Errorf("storage: http client: %w", err)
	}
	awsCfg := aws.Config{
		Region: region,
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return creds, nil
		}),
		HTTPClient:                 hc,
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	}
	s3Client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(store.Endpoint)
		o.UsePathStyle = p.cfg.UsePathStyle
	})
	presigner := s3.NewPresignClient(s3Client)
	switch method {
	case PresignMethodGet:
		out, err := presigner.PresignGetObject(ctx, &s3.GetObjectInput{
			Bucket: aws.String(store.Bucket),
			Key:    aws.String(objectKey),
		}, s3.WithPresignExpires(ttl))
		if err != nil {
			return "", fmt.Errorf("storage: presign GET: %w", err)
		}
		return out.URL, nil
	case PresignMethodPut:
		out, err := presigner.PresignPutObject(ctx, &s3.PutObjectInput{
			Bucket: aws.String(store.Bucket),
			Key:    aws.String(objectKey),
		}, s3.WithPresignExpires(ttl))
		if err != nil {
			return "", fmt.Errorf("storage: presign PUT: %w", err)
		}
		return out.URL, nil
	default:
		return "", fmt.Errorf("%w: unsupported method %q", ErrPresignInvalid, method)
	}
}
