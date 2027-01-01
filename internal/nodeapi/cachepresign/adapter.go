package cachepresign

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
)

// StorageCachePresignerConfig configures the dynamic CacheStore presigner
// adapter wired into the node plane.
type StorageCachePresignerConfig struct {
	Entities         domain.EntityStore
	Resolver         *auth.Resolver
	FileRoot         string
	SecretBinding    string
	DefaultRegion    string
	STSTimeout       time.Duration
	MaxResponseBytes int64
	Version          string
	Clock            func() time.Time
}

type entityCacheSecretResolver struct {
	entities domain.EntityStore
	resolver *auth.Resolver
	binding  string
}

func (r entityCacheSecretResolver) ResolveCacheSecret(ctx context.Context, secretRefID string) ([]byte, error) {
	raw, _, err := r.entities.Load(ctx, domain.KindSecretRef, secretRefID)
	if err != nil {
		return nil, fmt.Errorf("load secret ref %q: %w", secretRefID, err)
	}
	var ref domain.SecretRef
	if err := json.Unmarshal(raw, &ref); err != nil {
		return nil, fmt.Errorf("decode secret ref %q: %w", secretRefID, err)
	}
	binding := r.binding
	if binding == "" {
		binding = "cache"
		if !slices.Contains(ref.AllowedBindings, "cache") && slices.Contains(ref.AllowedBindings, "cache_store") {
			binding = "cache_store"
		}
	}
	sec, err := r.resolver.Resolve(ctx, auth.SecretRef{
		Provider:        string(ref.Provider),
		ExternalURI:     ref.ExternalURI,
		AllowedBindings: ref.AllowedBindings,
	}, binding)
	if err != nil {
		return nil, err
	}
	return sec.RevealBytes(), nil
}

type storageCachePresigner struct {
	factory *storage.CachePresignerFactory
	closer  io.Closer
}

// NewStorageCachePresigner builds a nodeapi.CachePresigner backed by
// storage.CachePresignerFactory and domain SecretRef resolution.
func NewStorageCachePresigner(cfg StorageCachePresignerConfig) (CachePresigner, io.Closer, error) {
	if cfg.Entities == nil {
		return nil, nil, errors.New("nodeapi: entity store is required for cache presigner")
	}
	resolver := cfg.Resolver
	var ownedCloser io.Closer
	if resolver == nil {
		r, err := auth.NewResolver(auth.ResolverConfig{
			FileRoot:       cfg.FileRoot,
			MaxSecretBytes: cfg.MaxResponseBytes,
		})
		if err != nil {
			return nil, nil, fmt.Errorf("nodeapi: cache secret resolver: %w", err)
		}
		resolver = r
		ownedCloser = r
	}
	factory, err := storage.NewCachePresignerFactory(storage.CachePresignerFactoryConfig{
		Resolver: entityCacheSecretResolver{
			entities: cfg.Entities,
			resolver: resolver,
			binding:  strings.TrimSpace(cfg.SecretBinding),
		},
		DefaultRegion:    strings.TrimSpace(cfg.DefaultRegion),
		STSTimeout:       cfg.STSTimeout,
		MaxResponseBytes: cfg.MaxResponseBytes,
		Version:          cfg.Version,
		Clock:            cfg.Clock,
	})
	if err != nil {
		if ownedCloser != nil {
			_ = ownedCloser.Close()
		}
		return nil, nil, err
	}
	return &storageCachePresigner{factory: factory, closer: ownedCloser}, ownedCloser, nil
}

func (p *storageCachePresigner) PresignCacheBatch(ctx context.Context, in CachePresignBatchInput) ([]PresignedCacheItem, error) {
	scope, err := storage.ScopeForTrustTier(in.TrustTier)
	if err != nil {
		return nil, err
	}
	spec := storage.CacheStoreSpec{
		ID:          in.CacheStore.ID,
		Revision:    in.CacheStore.Revision,
		Endpoint:    in.CacheStore.Endpoint,
		Bucket:      in.CacheStore.Bucket,
		SecretRefID: in.CacheStore.SecretRef,
		PresignTTL:  time.Duration(in.CacheStore.PresignTTLSec) * time.Second,
		Namespaces: storage.NamespacePolicy{
			Trusted:   in.CacheStore.NamespacePolicy.Trusted,
			Untrusted: in.CacheStore.NamespacePolicy.Untrusted,
		},
	}
	out := make([]PresignedCacheItem, 0, len(in.Items))
	for _, item := range in.Items {
		var cond storage.PutConditions
		if item.SHA256 != "" {
			cond.SHA256Hex = item.SHA256
		}
		if item.SizeBytes != nil {
			cond.ContentLength = *item.SizeBytes
			cond.HasContentLength = true
		}
		res, err := p.factory.PresignCacheObject(ctx, spec, scope, in.TenantID, in.AttemptID, item.Key, item.Method, cond)
		if err != nil {
			return nil, err
		}
		out = append(out, PresignedCacheItem{
			Key:       item.Key,
			Method:    item.Method,
			URL:       res.URL,
			ExpiresAt: res.ExpiresAt,
			Headers:   res.Headers,
		})
	}
	return out, nil
}
