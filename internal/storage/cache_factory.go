package storage

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	sysclock "github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"github.com/aws/aws-sdk-go-v2/aws"
)

// CacheStoreSpec carries the storage-layer coordinates resolved from a
// control-plane CacheStore entity without importing internal/domain.
type CacheStoreSpec struct {
	ID          string
	Revision    int64
	Endpoint    string
	Bucket      string
	SecretRefID string
	PresignTTL  time.Duration
	Namespaces  NamespacePolicy
}

// CacheStoreCredentials is the JSON secret document stored behind
// CacheStore.SecretRef. When STSRoleARN is set, the factory assumes prefix-
// scoped STS sessions; otherwise it signs SigV4 URLs directly with the
// resolved S3/R2 access key pair while still enforcing storage.Guard isolation.
type CacheStoreCredentials struct {
	AccessKeyID     string `json:"access_key_id"`
	SecretAccessKey string `json:"secret_access_key"`
	SessionToken    string `json:"session_token,omitempty"`
	Region          string `json:"region,omitempty"`
	STSEndpoint     string `json:"sts_endpoint,omitempty"`
	STSRoleARN      string `json:"sts_role_arn,omitempty"`
	UsePathStyle    bool   `json:"use_path_style,omitempty"`
}

// CacheSecretResolver resolves raw secret bytes for a CacheStore SecretRef ID.
type CacheSecretResolver interface {
	ResolveCacheSecret(ctx context.Context, secretRefID string) ([]byte, error)
}

// CachePresignerFactoryConfig configures dynamic CacheStore presigner
// construction. All timeouts and limits are injected as Class-C configuration.
type CachePresignerFactoryConfig struct {
	Resolver         CacheSecretResolver
	DefaultRegion    string
	STSTimeout       time.Duration
	MaxResponseBytes int64
	Version          string
	AssumerFactory   func(CacheStoreCredentials) STSAssumer
	Clock            func() time.Time
}

func (c CachePresignerFactoryConfig) validate() error {
	if c.Resolver == nil {
		return errors.New("storage: cache secret resolver is required")
	}
	if c.STSTimeout <= 0 {
		return errors.New("storage: cache factory STS timeout must be positive")
	}
	if c.MaxResponseBytes <= 0 {
		return errors.New("storage: cache factory max response bytes must be positive")
	}
	if strings.TrimSpace(c.Version) == "" {
		return errors.New("storage: cache factory version is required")
	}
	return nil
}

type cachePresignerKey struct {
	revision    int64
	secretRefID string
	secretHash  [sha256.Size]byte
	endpoint    string
	bucket      string
	presignTTL  time.Duration
	namespaces  NamespacePolicy
}

type cachePresignerEntry struct {
	key       cachePresignerKey
	presigner *Presigner
}

// CachePresignerFactory dynamically builds and caches storage.Presigner
// instances per CacheStore entity using CacheStore.SecretRef and storage.Guard.
type CachePresignerFactory struct {
	cfg   CachePresignerFactoryConfig
	clock func() time.Time

	mu      sync.RWMutex
	entries map[string]cachePresignerEntry
}

// NewCachePresignerFactory validates cfg and constructs a dynamic CacheStore
// presigner factory.
func NewCachePresignerFactory(cfg CachePresignerFactoryConfig) (*CachePresignerFactory, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	clk := cfg.Clock
	if clk == nil {
		clk = sysclock.Now
	}
	return &CachePresignerFactory{
		cfg:     cfg,
		clock:   clk,
		entries: make(map[string]cachePresignerEntry),
	}, nil
}

type staticCacheCredsProvider struct {
	creds aws.Credentials
}

func (p staticCacheCredsProvider) Retrieve(_ context.Context) (aws.Credentials, error) {
	return p.creds, nil
}

type directCredentialsAssumer struct {
	creds aws.Credentials
	clock func() time.Time
}

func (a directCredentialsAssumer) AssumeRole(_ context.Context, input STSAssumeRoleInput) (aws.Credentials, error) {
	out := a.creds
	dur := time.Duration(input.DurationSeconds) * time.Second
	if dur <= 0 {
		dur = time.Duration(MinSTSSessionDurationSec) * time.Second
	}
	out.CanExpire = true
	out.Expires = a.clock().UTC().Add(dur)
	return out, nil
}

// PresignCacheObject resolves or builds a Guard-enforced Presigner for spec,
// validates the key against storage.Guard.Resolve and storage.Guard.Authorize,
// and mints a short-lived SigV4 presigned URL.
func (f *CachePresignerFactory) PresignCacheObject(
	ctx context.Context,
	spec CacheStoreSpec,
	scope Scope,
	tenant, attemptID, key, method string,
	cond PutConditions,
) (PresignedURL, error) {
	presigner, err := f.presignerFor(ctx, spec)
	if err != nil {
		return PresignedURL{}, err
	}
	resolved, err := presigner.guard.Resolve(scope, tenant, key)
	if err != nil {
		return PresignedURL{}, fmt.Errorf("%w: %w", ErrInvalidPresignInput, err)
	}
	if err := presigner.guard.Authorize(scope, tenant, resolved); err != nil {
		return PresignedURL{}, fmt.Errorf("%w: %w", ErrInvalidPresignInput, err)
	}
	return presigner.presignResolvedWithConditions(ctx, scope, tenant, resolved, method, cond)
}

func (f *CachePresignerFactory) presignerFor(ctx context.Context, spec CacheStoreSpec) (*Presigner, error) {
	if strings.TrimSpace(spec.ID) == "" || strings.TrimSpace(spec.SecretRefID) == "" {
		return nil, fmt.Errorf("%w: cache store id and secret_ref are required", ErrInvalidPresignInput)
	}
	rawSecret, err := f.cfg.Resolver.ResolveCacheSecret(ctx, spec.SecretRefID)
	if err != nil {
		return nil, fmt.Errorf("storage: resolve cache store %q secret: %w", spec.ID, err)
	}
	key := cachePresignerKey{
		revision:    spec.Revision,
		secretRefID: spec.SecretRefID,
		secretHash:  sha256.Sum256(rawSecret),
		endpoint:    spec.Endpoint,
		bucket:      spec.Bucket,
		presignTTL:  spec.PresignTTL,
		namespaces:  spec.Namespaces,
	}
	f.mu.RLock()
	if entry, ok := f.entries[spec.ID]; ok && entry.key == key {
		f.mu.RUnlock()
		return entry.presigner, nil
	}
	f.mu.RUnlock()

	creds, err := parseCacheStoreCredentials(rawSecret, f.cfg.DefaultRegion)
	if err != nil {
		return nil, fmt.Errorf("storage: cache store %q credentials: %w", spec.ID, err)
	}
	presigner, err := f.buildPresigner(spec, creds)
	if err != nil {
		return nil, fmt.Errorf("storage: build cache store %q presigner: %w", spec.ID, err)
	}

	f.mu.Lock()
	f.entries[spec.ID] = cachePresignerEntry{
		key:       key,
		presigner: presigner,
	}
	f.mu.Unlock()
	return presigner, nil
}

func parseCacheStoreCredentials(raw []byte, defaultRegion string) (CacheStoreCredentials, error) {
	var creds CacheStoreCredentials
	if err := json.Unmarshal(raw, &creds); err != nil {
		return CacheStoreCredentials{}, fmt.Errorf("decode json: %w", err)
	}
	creds.AccessKeyID = strings.TrimSpace(creds.AccessKeyID)
	creds.SecretAccessKey = strings.TrimSpace(creds.SecretAccessKey)
	creds.SessionToken = strings.TrimSpace(creds.SessionToken)
	creds.Region = strings.TrimSpace(creds.Region)
	creds.STSEndpoint = strings.TrimSpace(creds.STSEndpoint)
	creds.STSRoleARN = strings.TrimSpace(creds.STSRoleARN)
	if creds.Region == "" {
		creds.Region = strings.TrimSpace(defaultRegion)
	}
	if creds.AccessKeyID == "" || creds.SecretAccessKey == "" {
		return CacheStoreCredentials{}, errors.New("access_key_id and secret_access_key are required")
	}
	if creds.Region == "" {
		return CacheStoreCredentials{}, errors.New("region is required")
	}
	return creds, nil
}

func (f *CachePresignerFactory) buildPresigner(spec CacheStoreSpec, creds CacheStoreCredentials) (*Presigner, error) {
	baseCreds := aws.Credentials{
		AccessKeyID:     creds.AccessKeyID,
		SecretAccessKey: creds.SecretAccessKey,
		SessionToken:    creds.SessionToken,
		Source:          "cache_store_secret_ref",
	}
	roleARN := creds.STSRoleARN
	var assumer STSAssumer
	if f.cfg.AssumerFactory != nil {
		assumer = f.cfg.AssumerFactory(creds)
	}
	if assumer == nil && roleARN == "" {
		// Direct S3/R2 signing mode: reuse Presigner's Guard + SigV4 pipeline
		// without an external STS endpoint.
		roleARN = "arn:chef:cache:direct:" + spec.ID
		assumer = directCredentialsAssumer{creds: baseCreds, clock: f.clock}
	}
	return NewPresigner(PresignerConfig{
		Endpoint:         spec.Endpoint,
		Bucket:           spec.Bucket,
		Region:           creds.Region,
		STSEndpoint:      creds.STSEndpoint,
		STSRoleARN:       roleARN,
		BaseCredentials:  staticCacheCredsProvider{creds: baseCreds},
		Namespaces:       spec.Namespaces,
		PresignTTL:       spec.PresignTTL,
		STSTimeout:       f.cfg.STSTimeout,
		MaxResponseBytes: f.cfg.MaxResponseBytes,
		UsePathStyle:     creds.UsePathStyle,
		Version:          f.cfg.Version,
		Assumer:          assumer,
		Clock:            f.clock,
	})
}
