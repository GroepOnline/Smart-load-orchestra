package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
)

// CachePresignerWireConfig configures the Plane 2 CacheStore presigner backed
// by domain.KindSecretRef resolution and storage.CacheStorePresignerFactory.
type CachePresignerWireConfig struct {
	Entities         domain.EntityStore
	Resolver         *auth.Resolver
	Binding          string
	DefaultRegion    string
	STSTimeout       time.Duration
	MaxResponseBytes int64
	Version          string
}

type cacheStoreSecretResolver struct {
	entities domain.EntityStore
	resolver *auth.Resolver
	binding  string
}

func (r cacheStoreSecretResolver) ResolveCacheStoreCredentials(ctx context.Context, secretRefID string) (storage.CacheStoreCredentials, int64, error) {
	if r.entities == nil || r.resolver == nil {
		return storage.CacheStoreCredentials{}, 0, errors.New("node plane: cache store secret resolver is not configured")
	}
	rawRef, _, err := r.entities.Load(ctx, domain.KindSecretRef, secretRefID)
	if err != nil {
		return storage.CacheStoreCredentials{}, 0, fmt.Errorf("load secret_ref %q: %w", secretRefID, err)
	}
	var ref domain.SecretRef
	if err := json.Unmarshal(rawRef, &ref); err != nil {
		return storage.CacheStoreCredentials{}, 0, fmt.Errorf("decode secret_ref %q: %w", secretRefID, err)
	}
	secret, err := r.resolver.Resolve(ctx, auth.SecretRef{
		Provider:        string(ref.Provider),
		ExternalURI:     ref.ExternalURI,
		AllowedBindings: ref.AllowedBindings,
	}, r.binding)
	if err != nil {
		return storage.CacheStoreCredentials{}, 0, fmt.Errorf("resolve secret_ref %q: %w", secretRefID, err)
	}
	creds, err := storage.ParseCacheStoreCredentials(secret.RevealBytes())
	if err != nil {
		return storage.CacheStoreCredentials{}, 0, err
	}
	return creds, ref.RotationVersion, nil
}

type cacheStorePresignerAdapter struct {
	factory *storage.CacheStorePresignerFactory
}

func (a cacheStorePresignerAdapter) PresignCacheBatch(ctx context.Context, req CachePresignBatchRequest) ([]PresignedCacheItem, error) {
	scope, err := storage.ScopeForTrustTier(req.TrustTier)
	if err != nil {
		return nil, err
	}
	presigner, err := a.factory.ForStore(ctx, storage.CacheStoreSpec{
		ID:            req.CacheStore.ID,
		Revision:      req.CacheStore.Revision,
		Endpoint:      req.CacheStore.Endpoint,
		Bucket:        req.CacheStore.Bucket,
		SecretRef:     req.CacheStore.SecretRef,
		PresignTTL:    time.Duration(req.CacheStore.PresignTTLSec) * time.Second,
		PartSizeBytes: req.CacheStore.PartSizeBytes,
		Namespaces: storage.NamespacePolicy{
			Trusted:   req.CacheStore.NamespacePolicy.Trusted,
			Untrusted: req.CacheStore.NamespacePolicy.Untrusted,
		},
	})
	if err != nil {
		return nil, err
	}
	items := make([]storage.CachePresignItem, 0, len(req.Items))
	for _, it := range req.Items {
		items = append(items, storage.CachePresignItem{
			Key:    it.Key,
			Method: it.Method,
			Conditions: storage.PutConditions{
				SHA256Hex:        it.SHA256,
				ContentLength:    it.SizeBytes,
				HasContentLength: it.HasSizeBytes,
			},
		})
	}
	signed, err := presigner.PresignBatch(ctx, scope, req.TenantID, req.AttemptID, items)
	if err != nil {
		return nil, err
	}
	out := make([]PresignedCacheItem, 0, len(signed))
	for _, s := range signed {
		out = append(out, PresignedCacheItem{
			Key:        s.Key,
			Method:     s.Method,
			URL:        s.URL,
			ExpiresAt:  s.ExpiresAt,
			Headers:    s.Headers,
			StorageKey: s.StorageKey,
		})
	}
	return out, nil
}

// NewWiredCachePresignerWithFallback constructs a wired CachePresigner using
// cfg.Resolver when provided, or lazily creating a file-backed auth.Resolver
// from CHEF_SECRET_FILE_ROOT when configured.
func NewWiredCachePresignerWithFallback(cfg CachePresignerWireConfig) (CachePresigner, io.Closer, error) {
	var ownedCloser io.Closer
	if cfg.Resolver == nil {
		fileRoot := strings.TrimSpace(os.Getenv("CHEF_SECRET_FILE_ROOT"))
		if fileRoot == "" {
			return nil, nil, nil
		}
		r, err := auth.NewResolver(auth.ResolverConfig{FileRoot: fileRoot, MaxSecretBytes: cfg.MaxResponseBytes})
		if err != nil {
			return nil, nil, fmt.Errorf("node plane: cache secret resolver: %w", err)
		}
		cfg.Resolver = r
		ownedCloser = r
	}
	if strings.TrimSpace(cfg.DefaultRegion) == "" {
		cfg.DefaultRegion = strings.TrimSpace(os.Getenv("CHEF_STORAGE_REGION"))
	}
	p, err := NewWiredCachePresigner(cfg)
	if err != nil {
		if ownedCloser != nil {
			_ = ownedCloser.Close()
		}
		return nil, nil, fmt.Errorf("node plane: cache store presigner factory: %w", err)
	}
	return p, ownedCloser, nil
}

// NewWiredCachePresigner constructs a CachePresigner wired to the dynamic
// storage.CacheStorePresignerFactory and domain.KindSecretRef resolution.
func NewWiredCachePresigner(cfg CachePresignerWireConfig) (CachePresigner, error) {
	binding := cfg.Binding
	if binding == "" {
		binding = "cache_store"
	}
	factory, err := storage.NewCacheStorePresignerFactory(storage.CacheStoreFactoryConfig{
		Resolver: cacheStoreSecretResolver{
			entities: cfg.Entities,
			resolver: cfg.Resolver,
			binding:  binding,
		},
		DefaultRegion:    cfg.DefaultRegion,
		STSTimeout:       cfg.STSTimeout,
		MaxResponseBytes: cfg.MaxResponseBytes,
		Version:          cfg.Version,
	})
	if err != nil {
		return nil, err
	}
	return cacheStorePresignerAdapter{factory: factory}, nil
}
