package control

import (
	"context"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// --- Standard CRUD Operations (Pool, ExecutionProfile, CacheStore, SecretRef, Source, TenantQuota, WebhookDestination) ---

func (s *Service) ListPools(ctx context.Context, cursor string, limit int) (ListPage[domain.Pool], error) {
	return listEntities[domain.Pool](ctx, s, domain.KindPool, cursor, limit)
}
func (s *Service) CreatePool(ctx context.Context, opts MutateOptions, p domain.Pool) (domain.Pool, int64, error) {
	return createEntity(ctx, s, domain.KindPool, opts, p, func(v *domain.Pool) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *Service) GetPool(ctx context.Context, id string) (domain.Pool, int64, error) {
	return getEntity[domain.Pool](ctx, s, domain.KindPool, id)
}
func (s *Service) PutPool(ctx context.Context, id string, opts MutateOptions, p domain.Pool) (domain.Pool, int64, error) {
	return putEntity(ctx, s, domain.KindPool, id, opts, p, func(v *domain.Pool) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *Service) DeletePool(ctx context.Context, id string, opts MutateOptions) error {
	guard := func(ctx context.Context, _ string) error {
		if s.deps.Attempts == nil {
			return conflict(ErrCodeStateConflict, "pool runtime state cannot be inspected", nil)
		}
		active, err := s.deps.Attempts.HasPoolRuntimeState(ctx, id)
		if err != nil {
			return translateError(err)
		}
		if active {
			return conflict(ErrCodeStateConflict, "pool still has runtime or budget reconciliation state", nil)
		}
		return nil
	}
	return deleteEntity(ctx, s, domain.KindPool, id, opts, nil, guard)
}

func (s *Service) ListExecutionProfiles(ctx context.Context, cursor string, limit int) (ListPage[domain.ExecutionProfile], error) {
	return listEntities[domain.ExecutionProfile](ctx, s, domain.KindExecutionProfile, cursor, limit)
}
func (s *Service) CreateExecutionProfile(ctx context.Context, opts MutateOptions, p domain.ExecutionProfile) (domain.ExecutionProfile, int64, error) {
	return createEntity(ctx, s, domain.KindExecutionProfile, opts, p, func(v *domain.ExecutionProfile) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *Service) GetExecutionProfile(ctx context.Context, id string) (domain.ExecutionProfile, int64, error) {
	return getEntity[domain.ExecutionProfile](ctx, s, domain.KindExecutionProfile, id)
}
func (s *Service) PutExecutionProfile(ctx context.Context, id string, opts MutateOptions, p domain.ExecutionProfile) (domain.ExecutionProfile, int64, error) {
	return putEntity(ctx, s, domain.KindExecutionProfile, id, opts, p, func(v *domain.ExecutionProfile) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *Service) DeleteExecutionProfile(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s, domain.KindExecutionProfile, id, opts, nil)
}

func (s *Service) ListCacheStores(ctx context.Context, cursor string, limit int) (ListPage[domain.CacheStore], error) {
	return listEntities[domain.CacheStore](ctx, s, domain.KindCacheStore, cursor, limit)
}
func (s *Service) CreateCacheStore(ctx context.Context, opts MutateOptions, c domain.CacheStore) (domain.CacheStore, int64, error) {
	return createEntity(ctx, s, domain.KindCacheStore, opts, c, func(v *domain.CacheStore) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *Service) GetCacheStore(ctx context.Context, id string) (domain.CacheStore, int64, error) {
	return getEntity[domain.CacheStore](ctx, s, domain.KindCacheStore, id)
}
func (s *Service) PutCacheStore(ctx context.Context, id string, opts MutateOptions, c domain.CacheStore) (domain.CacheStore, int64, error) {
	return putEntity(ctx, s, domain.KindCacheStore, id, opts, c, func(v *domain.CacheStore) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *Service) DeleteCacheStore(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s, domain.KindCacheStore, id, opts, nil)
}

func (s *Service) ListSecretRefs(ctx context.Context, cursor string, limit int) (ListPage[domain.SecretRef], error) {
	return listEntities[domain.SecretRef](ctx, s, domain.KindSecretRef, cursor, limit)
}
func (s *Service) CreateSecretRef(ctx context.Context, opts MutateOptions, sr domain.SecretRef) (domain.SecretRef, int64, error) {
	return createEntity(ctx, s, domain.KindSecretRef, opts, sr, func(v *domain.SecretRef) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *Service) GetSecretRef(ctx context.Context, id string) (domain.SecretRef, int64, error) {
	return getEntity[domain.SecretRef](ctx, s, domain.KindSecretRef, id)
}
func (s *Service) PutSecretRef(ctx context.Context, id string, opts MutateOptions, sr domain.SecretRef) (domain.SecretRef, int64, error) {
	return putEntity(ctx, s, domain.KindSecretRef, id, opts, sr, func(v *domain.SecretRef) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *Service) DeleteSecretRef(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s, domain.KindSecretRef, id, opts, nil)
}

func (s *Service) ListSources(ctx context.Context, cursor string, limit int) (ListPage[domain.Source], error) {
	return listEntities[domain.Source](ctx, s, domain.KindSource, cursor, limit)
}
func (s *Service) CreateSource(ctx context.Context, opts MutateOptions, src domain.Source) (domain.Source, int64, error) {
	return createEntity(ctx, s, domain.KindSource, opts, src, func(v *domain.Source) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *Service) GetSource(ctx context.Context, id string) (domain.Source, int64, error) {
	return getEntity[domain.Source](ctx, s, domain.KindSource, id)
}
func (s *Service) PutSource(ctx context.Context, id string, opts MutateOptions, src domain.Source) (domain.Source, int64, error) {
	return putEntity(ctx, s, domain.KindSource, id, opts, src, func(v *domain.Source) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *Service) DeleteSource(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s, domain.KindSource, id, opts, nil)
}

func (s *Service) ListTenantQuotas(ctx context.Context, cursor string, limit int) (ListPage[domain.TenantQuota], error) {
	return listEntities[domain.TenantQuota](ctx, s, domain.KindTenantQuota, cursor, limit)
}
func (s *Service) CreateTenantQuota(ctx context.Context, opts MutateOptions, q domain.TenantQuota) (domain.TenantQuota, int64, error) {
	return createEntity(ctx, s, domain.KindTenantQuota, opts, q, func(v *domain.TenantQuota) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *Service) GetTenantQuota(ctx context.Context, id string) (domain.TenantQuota, int64, error) {
	return getEntity[domain.TenantQuota](ctx, s, domain.KindTenantQuota, id)
}
func (s *Service) PutTenantQuota(ctx context.Context, id string, opts MutateOptions, q domain.TenantQuota) (domain.TenantQuota, int64, error) {
	return putEntity(ctx, s, domain.KindTenantQuota, id, opts, q, func(v *domain.TenantQuota) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *Service) DeleteTenantQuota(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s, domain.KindTenantQuota, id, opts, nil)
}

func (s *Service) ListWebhookDestinations(ctx context.Context, cursor string, limit int) (ListPage[domain.WebhookDestination], error) {
	return listEntities[domain.WebhookDestination](ctx, s, domain.KindWebhookDestination, cursor, limit)
}
func (s *Service) CreateWebhookDestination(ctx context.Context, opts MutateOptions, w domain.WebhookDestination) (domain.WebhookDestination, int64, error) {
	return createEntity(ctx, s, domain.KindWebhookDestination, opts, w, func(v *domain.WebhookDestination) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *Service) GetWebhookDestination(ctx context.Context, id string) (domain.WebhookDestination, int64, error) {
	return getEntity[domain.WebhookDestination](ctx, s, domain.KindWebhookDestination, id)
}
func (s *Service) PutWebhookDestination(ctx context.Context, id string, opts MutateOptions, w domain.WebhookDestination) (domain.WebhookDestination, int64, error) {
	return putEntity(ctx, s, domain.KindWebhookDestination, id, opts, w, func(v *domain.WebhookDestination) *domain.Envelope { return &v.Envelope }, nil)
}
func (s *Service) DeleteWebhookDestination(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s, domain.KindWebhookDestination, id, opts, nil)
}
