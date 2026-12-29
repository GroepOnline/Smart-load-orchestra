package control

import (
	"context"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// --- Standard CRUD Operations (Pool, ExecutionProfile, CacheStore, SecretRef, Source, TenantQuota, WebhookDestination) ---

func (s *entityCRUDService) ListPools(ctx context.Context, cursor string, limit int) (ListPage[domain.Pool], error) {
	return listEntities[domain.Pool](ctx, s.svc, domain.KindPool, cursor, limit)
}
func (s *entityCRUDService) CreatePool(ctx context.Context, opts MutateOptions, p domain.Pool) (domain.Pool, int64, error) {
	return createEntity(ctx, s.svc, domain.KindPool, opts, p, func(v *domain.Pool) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *entityCRUDService) GetPool(ctx context.Context, id string) (domain.Pool, int64, error) {
	return getEntity[domain.Pool](ctx, s.svc, domain.KindPool, id)
}
func (s *entityCRUDService) PutPool(ctx context.Context, id string, opts MutateOptions, p domain.Pool) (domain.Pool, int64, error) {
	return putEntity(ctx, s.svc, domain.KindPool, id, opts, p, func(v *domain.Pool) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *entityCRUDService) DeletePool(ctx context.Context, id string, opts MutateOptions) error {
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

func (s *entityCRUDService) ListExecutionProfiles(ctx context.Context, cursor string, limit int) (ListPage[domain.ExecutionProfile], error) {
	return listEntities[domain.ExecutionProfile](ctx, s.svc, domain.KindExecutionProfile, cursor, limit)
}
func (s *entityCRUDService) CreateExecutionProfile(ctx context.Context, opts MutateOptions, p domain.ExecutionProfile) (domain.ExecutionProfile, int64, error) {
	return createEntity(ctx, s.svc, domain.KindExecutionProfile, opts, p, func(v *domain.ExecutionProfile) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *entityCRUDService) GetExecutionProfile(ctx context.Context, id string) (domain.ExecutionProfile, int64, error) {
	return getEntity[domain.ExecutionProfile](ctx, s.svc, domain.KindExecutionProfile, id)
}
func (s *entityCRUDService) PutExecutionProfile(ctx context.Context, id string, opts MutateOptions, p domain.ExecutionProfile) (domain.ExecutionProfile, int64, error) {
	return putEntity(ctx, s.svc, domain.KindExecutionProfile, id, opts, p, func(v *domain.ExecutionProfile) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *entityCRUDService) DeleteExecutionProfile(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s.svc, domain.KindExecutionProfile, id, opts, nil)
}

func (s *entityCRUDService) ListCacheStores(ctx context.Context, cursor string, limit int) (ListPage[domain.CacheStore], error) {
	return listEntities[domain.CacheStore](ctx, s.svc, domain.KindCacheStore, cursor, limit)
}
func (s *entityCRUDService) CreateCacheStore(ctx context.Context, opts MutateOptions, c domain.CacheStore) (domain.CacheStore, int64, error) {
	return createEntity(ctx, s.svc, domain.KindCacheStore, opts, c, func(v *domain.CacheStore) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *entityCRUDService) GetCacheStore(ctx context.Context, id string) (domain.CacheStore, int64, error) {
	return getEntity[domain.CacheStore](ctx, s.svc, domain.KindCacheStore, id)
}
func (s *entityCRUDService) PutCacheStore(ctx context.Context, id string, opts MutateOptions, c domain.CacheStore) (domain.CacheStore, int64, error) {
	return putEntity(ctx, s.svc, domain.KindCacheStore, id, opts, c, func(v *domain.CacheStore) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *entityCRUDService) DeleteCacheStore(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s.svc, domain.KindCacheStore, id, opts, nil)
}

func (s *entityCRUDService) ListSecretRefs(ctx context.Context, cursor string, limit int) (ListPage[domain.SecretRef], error) {
	return listEntities[domain.SecretRef](ctx, s.svc, domain.KindSecretRef, cursor, limit)
}
func (s *entityCRUDService) CreateSecretRef(ctx context.Context, opts MutateOptions, sr domain.SecretRef) (domain.SecretRef, int64, error) {
	return createEntity(ctx, s.svc, domain.KindSecretRef, opts, sr, func(v *domain.SecretRef) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *entityCRUDService) GetSecretRef(ctx context.Context, id string) (domain.SecretRef, int64, error) {
	return getEntity[domain.SecretRef](ctx, s.svc, domain.KindSecretRef, id)
}
func (s *entityCRUDService) PutSecretRef(ctx context.Context, id string, opts MutateOptions, sr domain.SecretRef) (domain.SecretRef, int64, error) {
	return putEntity(ctx, s.svc, domain.KindSecretRef, id, opts, sr, func(v *domain.SecretRef) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *entityCRUDService) DeleteSecretRef(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s.svc, domain.KindSecretRef, id, opts, nil)
}

func (s *entityCRUDService) ListSources(ctx context.Context, cursor string, limit int) (ListPage[domain.Source], error) {
	return listEntities[domain.Source](ctx, s.svc, domain.KindSource, cursor, limit)
}
func (s *entityCRUDService) CreateSource(ctx context.Context, opts MutateOptions, src domain.Source) (domain.Source, int64, error) {
	return createEntity(ctx, s.svc, domain.KindSource, opts, src, func(v *domain.Source) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *entityCRUDService) GetSource(ctx context.Context, id string) (domain.Source, int64, error) {
	return getEntity[domain.Source](ctx, s.svc, domain.KindSource, id)
}
func (s *entityCRUDService) PutSource(ctx context.Context, id string, opts MutateOptions, src domain.Source) (domain.Source, int64, error) {
	return putEntity(ctx, s.svc, domain.KindSource, id, opts, src, func(v *domain.Source) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *entityCRUDService) DeleteSource(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s.svc, domain.KindSource, id, opts, nil)
}

func (s *entityCRUDService) ListWebhookDestinations(ctx context.Context, cursor string, limit int) (ListPage[domain.WebhookDestination], error) {
	return listEntities[domain.WebhookDestination](ctx, s.svc, domain.KindWebhookDestination, cursor, limit)
}
func (s *entityCRUDService) CreateWebhookDestination(ctx context.Context, opts MutateOptions, w domain.WebhookDestination) (domain.WebhookDestination, int64, error) {
	return createEntity(ctx, s.svc, domain.KindWebhookDestination, opts, w, func(v *domain.WebhookDestination) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *entityCRUDService) GetWebhookDestination(ctx context.Context, id string) (domain.WebhookDestination, int64, error) {
	return getEntity[domain.WebhookDestination](ctx, s.svc, domain.KindWebhookDestination, id)
}
func (s *entityCRUDService) PutWebhookDestination(ctx context.Context, id string, opts MutateOptions, w domain.WebhookDestination) (domain.WebhookDestination, int64, error) {
	return putEntity(ctx, s.svc, domain.KindWebhookDestination, id, opts, w, func(v *domain.WebhookDestination) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *entityCRUDService) DeleteWebhookDestination(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s.svc, domain.KindWebhookDestination, id, opts, nil)
}
