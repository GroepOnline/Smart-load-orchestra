package control

import (
	"context"
	"errors"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func requireCacheStoreGuard(svc *Service, cacheStoreID *string) func(context.Context) error {
	if cacheStoreID == nil || *cacheStoreID == "" {
		return nil
	}
	id := *cacheStoreID
	return func(ctx context.Context) error {
		_, _, err := svc.deps.Entities.Load(ctx, domain.KindCacheStore, id)
		if errors.Is(err, redisstore.ErrNotFound) {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("cache_store_id %q does not exist", id), err)
		}
		if err != nil {
			return translateError(err)
		}
		return nil
	}
}

// --- Standard CRUD Operations (Pool, ExecutionProfile, CacheStore, SecretRef, Source, TenantQuota, WebhookDestination) ---

func (s *catalogCRUDService) ListPools(ctx context.Context, cursor string, limit int) (ListPage[domain.Pool], error) {
	return listEntities[domain.Pool](ctx, s.svc, domain.KindPool, cursor, limit)
}
func (s *catalogCRUDService) CreatePool(ctx context.Context, opts MutateOptions, p domain.Pool) (domain.Pool, int64, error) {
	return createEntity(ctx, s.svc, domain.KindPool, opts, p, func(v *domain.Pool) *domain.Envelope { return &v.Envelope }, nil, requireCacheStoreGuard(s.svc, p.CacheStoreID))
}
func (s *catalogCRUDService) GetPool(ctx context.Context, id string) (domain.Pool, int64, error) {
	return getEntity[domain.Pool](ctx, s.svc, domain.KindPool, id)
}
func (s *catalogCRUDService) PutPool(ctx context.Context, id string, opts MutateOptions, p domain.Pool) (domain.Pool, int64, error) {
	return putEntity(ctx, s.svc, domain.KindPool, id, opts, p, func(v *domain.Pool) *domain.Envelope { return &v.Envelope }, nil, requireCacheStoreGuard(s.svc, p.CacheStoreID))
}
func (s *catalogCRUDService) DeletePool(ctx context.Context, id string, opts MutateOptions) error {
	guard := func(ctx context.Context, _ string) error {
		if s.svc.deps.Attempts == nil {
			return conflict(ErrCodeStateConflict, "pool runtime state cannot be inspected", nil)
		}
		active, err := s.svc.deps.Attempts.HasPoolRuntimeState(ctx, id)
		if err != nil {
			return translateError(err)
		}
		if active {
			return conflict(ErrCodeStateConflict, "pool still has runtime or budget reconciliation state", nil)
		}
		return nil
	}
	return deleteEntity(ctx, s.svc, domain.KindPool, id, opts, nil, guard)
}

func (s *catalogCRUDService) ListExecutionProfiles(ctx context.Context, cursor string, limit int) (ListPage[domain.ExecutionProfile], error) {
	return listEntities[domain.ExecutionProfile](ctx, s.svc, domain.KindExecutionProfile, cursor, limit)
}
func (s *catalogCRUDService) CreateExecutionProfile(ctx context.Context, opts MutateOptions, p domain.ExecutionProfile) (domain.ExecutionProfile, int64, error) {
	return createEntity(ctx, s.svc, domain.KindExecutionProfile, opts, p, func(v *domain.ExecutionProfile) *domain.Envelope { return &v.Envelope }, nil, requireCacheStoreGuard(s.svc, p.CacheStoreID))
}
func (s *catalogCRUDService) GetExecutionProfile(ctx context.Context, id string) (domain.ExecutionProfile, int64, error) {
	return getEntity[domain.ExecutionProfile](ctx, s.svc, domain.KindExecutionProfile, id)
}
func (s *catalogCRUDService) PutExecutionProfile(ctx context.Context, id string, opts MutateOptions, p domain.ExecutionProfile) (domain.ExecutionProfile, int64, error) {
	return putEntity(ctx, s.svc, domain.KindExecutionProfile, id, opts, p, func(v *domain.ExecutionProfile) *domain.Envelope { return &v.Envelope }, nil, requireCacheStoreGuard(s.svc, p.CacheStoreID))
}
func (s *catalogCRUDService) DeleteExecutionProfile(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s.svc, domain.KindExecutionProfile, id, opts, nil)
}

func (s *catalogCRUDService) ListCacheStores(ctx context.Context, cursor string, limit int) (ListPage[domain.CacheStore], error) {
	return listEntities[domain.CacheStore](ctx, s.svc, domain.KindCacheStore, cursor, limit)
}
func (s *catalogCRUDService) CreateCacheStore(ctx context.Context, opts MutateOptions, c domain.CacheStore) (domain.CacheStore, int64, error) {
	return createEntity(ctx, s.svc, domain.KindCacheStore, opts, c, func(v *domain.CacheStore) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *catalogCRUDService) GetCacheStore(ctx context.Context, id string) (domain.CacheStore, int64, error) {
	return getEntity[domain.CacheStore](ctx, s.svc, domain.KindCacheStore, id)
}
func (s *catalogCRUDService) PutCacheStore(ctx context.Context, id string, opts MutateOptions, c domain.CacheStore) (domain.CacheStore, int64, error) {
	return putEntity(ctx, s.svc, domain.KindCacheStore, id, opts, c, func(v *domain.CacheStore) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *catalogCRUDService) DeleteCacheStore(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s.svc, domain.KindCacheStore, id, opts, nil)
}

func (s *catalogCRUDService) ListSecretRefs(ctx context.Context, cursor string, limit int) (ListPage[domain.SecretRef], error) {
	return listEntities[domain.SecretRef](ctx, s.svc, domain.KindSecretRef, cursor, limit)
}
func (s *catalogCRUDService) CreateSecretRef(ctx context.Context, opts MutateOptions, sr domain.SecretRef) (domain.SecretRef, int64, error) {
	return createEntity(ctx, s.svc, domain.KindSecretRef, opts, sr, func(v *domain.SecretRef) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *catalogCRUDService) GetSecretRef(ctx context.Context, id string) (domain.SecretRef, int64, error) {
	return getEntity[domain.SecretRef](ctx, s.svc, domain.KindSecretRef, id)
}
func (s *catalogCRUDService) PutSecretRef(ctx context.Context, id string, opts MutateOptions, sr domain.SecretRef) (domain.SecretRef, int64, error) {
	return putEntity(ctx, s.svc, domain.KindSecretRef, id, opts, sr, func(v *domain.SecretRef) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *catalogCRUDService) DeleteSecretRef(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s.svc, domain.KindSecretRef, id, opts, nil)
}

func (s *catalogCRUDService) ListSources(ctx context.Context, cursor string, limit int) (ListPage[domain.Source], error) {
	return listEntities[domain.Source](ctx, s.svc, domain.KindSource, cursor, limit)
}
func (s *catalogCRUDService) CreateSource(ctx context.Context, opts MutateOptions, src domain.Source) (domain.Source, int64, error) {
	return createEntity(ctx, s.svc, domain.KindSource, opts, src, func(v *domain.Source) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *catalogCRUDService) GetSource(ctx context.Context, id string) (domain.Source, int64, error) {
	return getEntity[domain.Source](ctx, s.svc, domain.KindSource, id)
}
func (s *catalogCRUDService) PutSource(ctx context.Context, id string, opts MutateOptions, src domain.Source) (domain.Source, int64, error) {
	return putEntity(ctx, s.svc, domain.KindSource, id, opts, src, func(v *domain.Source) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *catalogCRUDService) DeleteSource(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s.svc, domain.KindSource, id, opts, nil)
}

func (s *catalogCRUDService) ListWebhookDestinations(ctx context.Context, cursor string, limit int) (ListPage[domain.WebhookDestination], error) {
	return listEntities[domain.WebhookDestination](ctx, s.svc, domain.KindWebhookDestination, cursor, limit)
}
func (s *catalogCRUDService) CreateWebhookDestination(ctx context.Context, opts MutateOptions, w domain.WebhookDestination) (domain.WebhookDestination, int64, error) {
	return createEntity(ctx, s.svc, domain.KindWebhookDestination, opts, w, func(v *domain.WebhookDestination) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *catalogCRUDService) GetWebhookDestination(ctx context.Context, id string) (domain.WebhookDestination, int64, error) {
	return getEntity[domain.WebhookDestination](ctx, s.svc, domain.KindWebhookDestination, id)
}
func (s *catalogCRUDService) PutWebhookDestination(ctx context.Context, id string, opts MutateOptions, w domain.WebhookDestination) (domain.WebhookDestination, int64, error) {
	return putEntity(ctx, s.svc, domain.KindWebhookDestination, id, opts, w, func(v *domain.WebhookDestination) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *catalogCRUDService) DeleteWebhookDestination(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s.svc, domain.KindWebhookDestination, id, opts, nil)
}
