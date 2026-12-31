package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	sysclock "github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"github.com/aws/aws-sdk-go-v2/aws"
)

// CacheStoreSpec carries the non-secret CacheStore configuration needed to
// construct a tenant- and trust-tier-isolated presigner.
type CacheStoreSpec struct {
	ID              string
	Revision        int64
	Endpoint        string
	Bucket          string
	SecretRef       string
	SecretRotation  int64
	PresignTTL      time.Duration
	PartSizeBytes   int64
	Namespaces      NamespacePolicy
}

// CacheStoreCredentials carries resolved object-storage signing material
// obtained from a CacheStore's SecretRef on the server side only.
type CacheStoreCredentials struct {
	AccessKeyID     string `json:"access_key_id"`
	SecretAccessKey string `json:"secret_access_key"`
	SessionToken    string `json:"session_token,omitempty"`
	Region          string `json:"region,omitempty"`
	STSEndpoint     string `json:"sts_endpoint,omitempty"`
	STSRoleARN      string `json:"sts_role_arn,omitempty"`
	UsePathStyle    bool   `json:"use_path_style,omitempty"`
	Assumer         STSAssumer `json:"-"`
}

// ParseCacheStoreCredentials decodes and validates a JSON secret payload bound
// to a CacheStore's SecretRef.
func ParseCacheStoreCredentials(raw []byte) (CacheStoreCredentials, error) {
	var creds CacheStoreCredentials
	if err := json.Unmarshal(raw, &creds); err != nil {
		return CacheStoreCredentials{}, fmt.Errorf("storage: decode cache store credentials: %w", err)
	}
	creds.AccessKeyID = strings.TrimSpace(creds.AccessKeyID)
	creds.SecretAccessKey = strings.TrimSpace(creds.SecretAccessKey)
	creds.SessionToken = strings.TrimSpace(creds.SessionToken)
	creds.Region = strings.TrimSpace(creds.Region)
	creds.STSEndpoint = strings.TrimSpace(creds.STSEndpoint)
	creds.STSRoleARN = strings.TrimSpace(creds.STSRoleARN)
	if creds.AccessKeyID == "" || creds.SecretAccessKey == "" {
		return CacheStoreCredentials{}, errors.New("storage: cache store credentials require access_key_id and secret_access_key")
	}
	return creds, nil
}

// CacheStoreCredentialResolver resolves signing credentials for a CacheStore's
// SecretRef on the node plane. Raw credentials never leave the server.
type CacheStoreCredentialResolver interface {
	ResolveCacheStoreCredentials(ctx context.Context, secretRefID string) (CacheStoreCredentials, int64, error)
}

// CachePresignItem describes one relative cache key and HTTP method to presign.
type CachePresignItem struct {
	Key        string
	Method     string
	Conditions PutConditions
}

// PresignedCacheItem carries one Guard-scoped presigned cache URL.
type PresignedCacheItem struct {
	Key        string
	Method     string
	URL        string
	StorageKey string
	ExpiresAt  time.Time
	Headers    map[string]string
}

// CacheStorePresigner signs tenant- and trust-tier-scoped cache GET/PUT URLs
// for one CacheStore using storage.Guard namespace isolation.
type CacheStorePresigner struct {
	guard        *Guard
	stsPresigner *Presigner
	presignCfg   s3PresignConfig
	creds        aws.Credentials
	presignTTL   time.Duration
	now          func() time.Time
}

// PresignItem resolves and authorizes item.Key under (scope, tenant) via
// storage.Guard before minting a presigned GET or PUT URL.
func (p *CacheStorePresigner) PresignItem(ctx context.Context, scope Scope, tenant, attemptID string, item CachePresignItem) (PresignedCacheItem, error) {
	if item.Method != http.MethodGet && item.Method != http.MethodPut {
		return PresignedCacheItem{}, fmt.Errorf("%w: unsupported cache presign method %q", ErrInvalidPresignInput, item.Method)
	}
	resolvedKey, err := p.guard.Resolve(scope, tenant, item.Key)
	if err != nil {
		return PresignedCacheItem{}, fmt.Errorf("%w: %w", ErrInvalidPresignInput, err)
	}
	if err := p.guard.Authorize(scope, tenant, resolvedKey); err != nil {
		return PresignedCacheItem{}, fmt.Errorf("%w: %w", ErrInvalidPresignInput, err)
	}
	if p.stsPresigner != nil {
		res, err := p.stsPresigner.PresignWithConditions(ctx, scope, tenant, attemptID, item.Key, item.Method, item.Conditions)
		if err != nil {
			return PresignedCacheItem{}, err
		}
		if err := p.guard.Authorize(scope, tenant, res.Key); err != nil {
			return PresignedCacheItem{}, fmt.Errorf("%w: %w", ErrInvalidPresignInput, err)
		}
		return PresignedCacheItem{
			Key:        item.Key,
			Method:     item.Method,
			URL:        res.URL,
			StorageKey: res.Key,
			ExpiresAt:  res.ExpiresAt,
			Headers:    res.Headers,
		}, nil
	}
	signTime := p.now().UTC()
	signedURL, headers, err := presignS3URLWithConditions(p.presignCfg, p.creds, "", [32]byte{}, resolvedKey, item.Method, signTime, item.Conditions)
	if err != nil {
		return PresignedCacheItem{}, err
	}
	return PresignedCacheItem{
		Key:        item.Key,
		Method:     item.Method,
		URL:        signedURL,
		StorageKey: resolvedKey,
		ExpiresAt:  signTime.Add(p.presignTTL),
		Headers:    headers,
	}, nil
}

// PresignBatch validates and signs every requested cache item under the same
// trust scope and tenant. Any invalid key or authorization failure aborts the
// entire batch fail-closed.
func (p *CacheStorePresigner) PresignBatch(ctx context.Context, scope Scope, tenant, attemptID string, items []CachePresignItem) ([]PresignedCacheItem, error) {
	if len(items) == 0 {
		return nil, fmt.Errorf("%w: cache presign batch is empty", ErrInvalidPresignInput)
	}
	out := make([]PresignedCacheItem, 0, len(items))
	for _, item := range items {
		signed, err := p.PresignItem(ctx, scope, tenant, attemptID, item)
		if err != nil {
			return nil, err
		}
		out = append(out, signed)
	}
	return out, nil
}

// CacheStoreFactoryConfig configures dynamic CacheStore presigner construction.
type CacheStoreFactoryConfig struct {
	Resolver         CacheStoreCredentialResolver
	DefaultRegion    string
	STSTimeout       time.Duration
	MaxResponseBytes int64
	Version          string
	Clock            func() time.Time
}

type cachePresignerKey struct {
	storeID        string
	revision       int64
	secretRef      string
	secretRotation int64
}

type staticCacheCredsProvider struct {
	creds aws.Credentials
}

func (p staticCacheCredsProvider) Retrieve(_ context.Context) (aws.Credentials, error) {
	return p.creds, nil
}

// CacheStorePresignerFactory builds and caches Guard-enforced presigners for
// dynamic CacheStore records resolved from the control plane catalog.
type CacheStorePresignerFactory struct {
	resolver         CacheStoreCredentialResolver
	defaultRegion    string
	stsTimeout       time.Duration
	maxResponseBytes int64
	version          string
	clock            func() time.Time

	mu    sync.RWMutex
	cache map[cachePresignerKey]*CacheStorePresigner
}

// NewCacheStorePresignerFactory validates cfg and returns a dynamic CacheStore
// presigner factory.
func NewCacheStorePresignerFactory(cfg CacheStoreFactoryConfig) (*CacheStorePresignerFactory, error) {
	if cfg.Resolver == nil {
		return nil, errors.New("storage: cache store credential resolver is required")
	}
	if cfg.Version == "" {
		return nil, errors.New("storage: version is required")
	}
	clock := cfg.Clock
	if clock == nil {
		clock = sysclock.Now
	}
	region := strings.TrimSpace(cfg.DefaultRegion)
	if region == "" {
		region = "auto"
	}
	return &CacheStorePresignerFactory{
		resolver:         cfg.Resolver,
		defaultRegion:    region,
		stsTimeout:       cfg.STSTimeout,
		maxResponseBytes: cfg.MaxResponseBytes,
		version:          cfg.Version,
		clock:            clock,
		cache:            make(map[cachePresignerKey]*CacheStorePresigner),
	}, nil
}

// ForStore returns a Guard-enforced CacheStorePresigner for spec, reusing a
// cached instance when the store revision and SecretRef rotation match.
func (f *CacheStorePresignerFactory) ForStore(ctx context.Context, spec CacheStoreSpec) (*CacheStorePresigner, error) {
	if strings.TrimSpace(spec.ID) == "" || strings.TrimSpace(spec.SecretRef) == "" {
		return nil, fmt.Errorf("%w: cache store id and secret_ref are required", ErrInvalidPresignInput)
	}
	if spec.PresignTTL <= 0 {
		return nil, fmt.Errorf("%w: cache store presign TTL must be positive", ErrInvalidPresignInput)
	}
	creds, rotation, err := f.resolver.ResolveCacheStoreCredentials(ctx, spec.SecretRef)
	if err != nil {
		return nil, fmt.Errorf("storage: resolve cache store %q credentials: %w", spec.ID, err)
	}
	if rotation == 0 {
		rotation = spec.SecretRotation
	}
	key := cachePresignerKey{
		storeID:        spec.ID,
		revision:       spec.Revision,
		secretRef:      spec.SecretRef,
		secretRotation: rotation,
	}
	f.mu.RLock()
	if existing, ok := f.cache[key]; ok {
		f.mu.RUnlock()
		return existing, nil
	}
	f.mu.RUnlock()

	built, err := f.buildPresigner(spec, creds)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	f.cache[key] = built
	f.mu.Unlock()
	return built, nil
}

func (f *CacheStorePresignerFactory) buildPresigner(spec CacheStoreSpec, creds CacheStoreCredentials) (*CacheStorePresigner, error) {
	guard, err := NewGuard(spec.Namespaces)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidPresignInput, err)
	}
	region := creds.Region
	if region == "" {
		region = f.defaultRegion
	}
	awsCreds := aws.Credentials{
		AccessKeyID:     creds.AccessKeyID,
		SecretAccessKey: creds.SecretAccessKey,
		SessionToken:    creds.SessionToken,
		Source:          "cache_store_secret_ref",
	}
	if creds.STSRoleARN != "" || creds.Assumer != nil {
		stsPresigner, err := NewPresigner(PresignerConfig{
			Endpoint:         spec.Endpoint,
			Bucket:           spec.Bucket,
			Region:           region,
			STSEndpoint:      creds.STSEndpoint,
			STSRoleARN:       creds.STSRoleARN,
			BaseCredentials:  staticCacheCredsProvider{creds: awsCreds},
			Namespaces:       spec.Namespaces,
			PresignTTL:       spec.PresignTTL,
			STSTimeout:       f.stsTimeout,
			MaxResponseBytes: f.maxResponseBytes,
			UsePathStyle:     creds.UsePathStyle,
			Version:          f.version,
			Assumer:          creds.Assumer,
			Clock:            f.clock,
		})
		if err != nil {
			return nil, err
		}
		return &CacheStorePresigner{
			guard:        guard,
			stsPresigner: stsPresigner,
			presignTTL:   spec.PresignTTL,
			now:          f.clock,
		}, nil
	}
	presignCfg, err := newS3PresignConfig(spec.Endpoint, spec.Bucket, region, spec.PresignTTL, creds.UsePathStyle)
	if err != nil {
		return nil, err
	}
	return &CacheStorePresigner{
		guard:      guard,
		presignCfg: presignCfg,
		creds:      awsCreds,
		presignTTL: spec.PresignTTL,
		now:        f.clock,
	}, nil
}
