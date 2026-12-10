package control

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type validatablePtr[T any] interface {
	*T
	Validate() error
}

func (s *Service) nowUTC() time.Time {
	return s.deps.Clock.Now().UTC()
}

func (s *Service) normalizeLimit(limit int) (int, error) {
	if limit == 0 {
		return s.cfg.DefaultPageLimit, nil
	}
	if limit < 1 || limit > s.cfg.MaxPageLimit {
		return 0, badRequest(fmt.Sprintf("limit must be between 1 and %d", s.cfg.MaxPageLimit), nil)
	}
	return limit, nil
}

func (s *Service) shardFor(key string) int64 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int64(h.Sum32() % uint32(s.cfg.EventShardCount))
}

func (s *Service) emitEvent(ctx context.Context, eventType, routingKey string, fromSys, toSys *string, data map[string]any) error {
	id, err := s.deps.IDs.NewEntityID(domain.KindEvent)
	if err != nil {
		return err
	}
	return s.emitEventWithID(ctx, id, eventType, routingKey, fromSys, toSys, data)
}

func (s *Service) newEventWithID(id, eventType, routingKey string, fromSys, toSys *string, data map[string]any) domain.Event {
	now := s.nowUTC()
	if data == nil {
		data = map[string]any{}
	}
	return domain.Event{
		Envelope: domain.Envelope{
			ID:            id,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		Type:         eventType,
		Shard:        s.shardFor(routingKey),
		FromSystemID: fromSys,
		ToSystemID:   toSys,
		Data:         data,
	}
}

func (s *Service) emitEventWithID(ctx context.Context, id, eventType, routingKey string, fromSys, toSys *string, data map[string]any) error {
	return s.appendEvent(ctx, s.newEventWithID(id, eventType, routingKey, fromSys, toSys, data))
}

func (s *Service) appendEvent(ctx context.Context, ev domain.Event) error {
	// Telemetry is a durable read model, not a view over webhook delivery state:
	// persist the canonical event document before appending the delivery outbox.
	// Recovery with the same deterministic event ID treats an existing document
	// as proof of the earlier phase and continues with the outbox append.
	raw, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	if err := s.deps.Entities.Create(ctx, domain.KindEvent, raw); err != nil && !errors.Is(err, redisstore.ErrAlreadyExists) {
		return translateError(err)
	}
	return translateError(s.deps.Outbox.Append(ctx, ev))
}

// sagaEventID derives a stable Event ULID for one Idempotency-Key saga. The
// outbox is keyed by event id, so Phase-2 recovery can safely republish a
// missing event without creating a duplicate when the first append did land.
func sagaEventID(opts MutateOptions, op, target string) string {
	return deterministicEventID("control-saga-event-v1", idempotencyTenant(opts), op, target, opts.IdempotencyKey)
}

func deterministicEventID(parts ...string) string {
	return deterministicEntityID(domain.KindEvent, parts...)
}

func deterministicEntityID(kind domain.EntityKind, parts ...string) string {
	h := sha256.New()
	for _, part := range parts {
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(len(part)))
		_, _ = h.Write(size[:])
		_, _ = h.Write([]byte(part))
	}
	sum := h.Sum(nil)
	ms := int64(binary.BigEndian.Uint64(sum[:8]) & 0x000007ffffffffff)
	var entropy [10]byte
	copy(entropy[:], sum[8:18])
	var u domain.ULID
	u[0] = byte(ms >> 40)
	u[1] = byte(ms >> 32)
	u[2] = byte(ms >> 24)
	u[3] = byte(ms >> 16)
	u[4] = byte(ms >> 8)
	u[5] = byte(ms)
	copy(u[6:], entropy[:])
	return kind.Prefix() + "_" + u.String()
}

func (s *Service) validateRawAndDomain(ctx context.Context, kind domain.EntityKind, payload json.RawMessage, v func() error) error {
	if err := s.deps.Validator.Validate(ctx, kind, payload); err != nil {
		return unprocessable(ErrCodeUnprocessable, err.Error(), err)
	}
	if err := v(); err != nil {
		return translateError(err)
	}
	return nil
}

func getEntity[T any](ctx context.Context, s *Service, kind domain.EntityKind, id string) (T, int64, error) {
	var zero T
	if err := domain.ValidateEntityID(kind, id); err != nil {
		return zero, 0, badRequest(err.Error(), err)
	}
	raw, rev, err := s.deps.Entities.Load(ctx, kind, id)
	if err != nil {
		return zero, 0, translateError(err)
	}
	var entity T
	if err := json.Unmarshal(raw, &entity); err != nil {
		return zero, 0, fmt.Errorf("control: decode %s %q: %w", kind, id, err)
	}
	return entity, rev, nil
}

func listEntities[T any](ctx context.Context, s *Service, kind domain.EntityKind, cursor string, limit int) (ListPage[T], error) {
	var zero ListPage[T]
	n, err := s.normalizeLimit(limit)
	if err != nil {
		return zero, err
	}
	raws, next, err := s.deps.Entities.Scan(ctx, kind, cursor, n)
	if err != nil {
		return zero, translateError(err)
	}
	items := make([]T, 0, len(raws))
	for _, raw := range raws {
		var item T
		if err := json.Unmarshal(raw, &item); err != nil {
			return zero, fmt.Errorf("control: decode %s list item: %w", kind, err)
		}
		items = append(items, item)
	}
	return ListPage[T]{Items: items, NextCursor: next}, nil
}

func prepareCreateID(s *Service, kind domain.EntityKind, env *domain.Envelope) (string, error) {
	if env.ID != "" {
		if err := domain.ValidateEntityID(kind, env.ID); err != nil {
			return "", unprocessable(ErrCodeUnprocessable, err.Error(), err)
		}
		return env.ID, nil
	}
	return s.deps.IDs.NewEntityID(kind)
}

// runGuards executes the approval guards in order, stopping at the first
// failure. Guards run after validation and before any store write, so a
// request that fails 422 never spends an approval.
func runGuards(ctx context.Context, guards []func(context.Context) error) error {
	for _, guard := range guards {
		if guard == nil {
			continue
		}
		if err := guard(ctx); err != nil {
			return err
		}
	}
	return nil
}

func runDeleteGuards(ctx context.Context, lifecycle string, guards []func(context.Context, string) error) error {
	for _, guard := range guards {
		if guard == nil {
			continue
		}
		if err := guard(ctx, lifecycle); err != nil {
			return err
		}
	}
	return nil
}

func createEntity[T any, PT validatablePtr[T]](
	ctx context.Context,
	s *Service,
	kind domain.EntityKind,
	opts MutateOptions,
	entity T,
	envOf func(*T) *domain.Envelope,
	afterCreate func(context.Context, T) error,
	guards ...func(context.Context) error,
) (T, int64, error) {
	var zero T
	reqEnv := envOf(&entity)
	candidateID, err := prepareCreateID(s, kind, reqEnv)
	if err != nil {
		return zero, 0, err
	}
	res, err := runIdempotent(ctx, s, opts, "create:"+string(kind), "", entity, candidateID, "",
		func(ctx context.Context, assignedID string, recovering bool) (idemOutcome[T], error) {
			var out idemOutcome[T]
			now := s.nowUTC()
			cur := entity
			e := envOf(&cur)
			e.ID = assignedID
			e.SchemaVersion = domain.SchemaV1
			e.Revision = 1
			e.CreatedAt = now
			e.UpdatedAt = now
			raw, err := json.Marshal(cur)
			if err != nil {
				return out, err
			}
			if err := s.validateRawAndDomain(ctx, kind, raw, func() error { return PT(&cur).Validate() }); err != nil {
				return out, err
			}
			if err := runGuards(ctx, guards); err != nil {
				return out, err
			}
			if opts.DryRun {
				return idemOutcome[T]{Value: cur, Revision: 1, Status: 201}, nil
			}
			if recovering {
				eventID := sagaEventID(opts, "create:"+string(kind), "")
				if recovered, rev, ok, err := recoverCreatedEntity(ctx, s, kind, assignedID, afterCreate, eventID); err != nil {
					return out, err
				} else if ok {
					return idemOutcome[T]{Value: recovered, Revision: rev, Status: 201}, nil
				}
			}
			if err := s.deps.Entities.Create(ctx, kind, raw); err != nil {
				return out, translateError(err)
			}
			if afterCreate != nil {
				if err := afterCreate(ctx, cur); err != nil {
					return out, err
				}
			}
			if err := s.emitEventWithID(ctx, sagaEventID(opts, "create:"+string(kind), ""), string(kind)+".created", assignedID, nil, nil, map[string]any{"id": assignedID}); err != nil {
				return out, err
			}
			return idemOutcome[T]{Value: cur, Revision: 1, Status: 201}, nil
		})
	if err != nil {
		return zero, 0, err
	}
	return res.Value, res.Revision, nil
}

func recoverCreatedEntity[T any](
	ctx context.Context,
	s *Service,
	kind domain.EntityKind,
	assignedID string,
	afterCreate func(context.Context, T) error,
	eventID string,
) (T, int64, bool, error) {
	var zero T
	existing, rev, err := s.deps.Entities.Load(ctx, kind, assignedID)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			return zero, 0, false, nil
		}
		return zero, 0, false, translateError(err)
	}
	var recovered T
	if err := json.Unmarshal(existing, &recovered); err != nil {
		return zero, 0, false, fmt.Errorf("control: decode recovered %s %q: %w", kind, assignedID, err)
	}
	if afterCreate != nil {
		if err := afterCreate(ctx, recovered); err != nil {
			return zero, 0, false, err
		}
	}
	if err := s.emitEventWithID(ctx, eventID, string(kind)+".created", assignedID, nil, nil, map[string]any{"id": assignedID}); err != nil {
		return zero, 0, false, err
	}
	return recovered, rev, true, nil
}

func preparePutEntity[T any](s *Service, kind domain.EntityKind, id string, opts MutateOptions, entity T, envOf func(*T) *domain.Envelope) (parsedPrecondition, string, error) {
	if err := domain.ValidateEntityID(kind, id); err != nil {
		return parsedPrecondition{}, "", badRequest(err.Error(), err)
	}
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return parsedPrecondition{}, "", err
	}
	e := envOf(&entity)
	if e.ID != "" && e.ID != id {
		return parsedPrecondition{}, "", badRequest(fmt.Sprintf("path id %q does not match payload id %q", id, e.ID), nil)
	}
	mutationID, err := mutationEventID(opts, "put", kind, id, pre.revision, entity)
	if err != nil {
		return parsedPrecondition{}, "", err
	}
	return pre, mutationID, nil
}

func putEntity[T any, PT validatablePtr[T]](
	ctx context.Context,
	s *Service,
	kind domain.EntityKind,
	id string,
	opts MutateOptions,
	entity T,
	envOf func(*T) *domain.Envelope,
	afterSave func(ctx context.Context, prev, next T) error,
	guards ...func(context.Context) error,
) (T, int64, error) {
	var zero T
	pre, mutationID, err := preparePutEntity(s, kind, id, opts, entity, envOf)
	if err != nil {
		return zero, 0, err
	}
	e := envOf(&entity)
	prevRaw, curRev, lifecycle, err := s.deps.Entities.LoadWithLifecycle(ctx, kind, id)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			if recovered, rev, handled, recErr := maybeRecoverPutMutation(ctx, s, kind, id, mutationID, opts.DryRun, afterSave); handled {
				return recovered, rev, recErr
			}
		}
		return zero, 0, translateError(err)
	}
	if recovered, rev, handled, recErr := maybeRecoverPutMutation(ctx, s, kind, id, mutationID, opts.DryRun, afterSave); handled {
		return recovered, rev, recErr
	}
	if curRev != pre.revision {
		return zero, 0, preconditionFailed(fmt.Sprintf("revision mismatch: expected %d, got %d", curRev, pre.revision), nil)
	}
	var prev T
	if err := json.Unmarshal(prevRaw, &prev); err != nil {
		return zero, 0, fmt.Errorf("control: decode existing %s %q: %w", kind, id, err)
	}
	prevEnv := envOf(&prev)
	e.ID = id
	e.SchemaVersion = domain.SchemaV1
	e.Revision = curRev + 1
	e.CreatedAt = prevEnv.CreatedAt
	e.UpdatedAt = s.nowUTC()

	raw, err := json.Marshal(entity)
	if err != nil {
		return zero, 0, err
	}
	if err := s.validateRawAndDomain(ctx, kind, raw, func() error { return PT(&entity).Validate() }); err != nil {
		return zero, 0, err
	}
	// Guards run after the If-Match and domain checks and before the mutation
	// journal or store write. An approval is consumed here, so a request that
	// would have failed with 412/422 must never reach it.
	for _, guard := range guards {
		if guard == nil {
			continue
		}
		if err := guard(ctx); err != nil {
			return zero, 0, err
		}
	}
	if opts.DryRun {
		return entity, curRev + 1, nil
	}
	updated, newRev, err := executePutMutation(ctx, s, kind, id, pre.revision, curRev, prevRaw, raw, mutationID, lifecycle, prev, entity, afterSave)
	if err != nil {
		return zero, 0, err
	}
	return updated, newRev, nil
}

func deleteEntity(ctx context.Context, s *Service, kind domain.EntityKind, id string, opts MutateOptions, afterDelete func(context.Context, json.RawMessage) error, guards ...func(context.Context, string) error) error {
	if err := domain.ValidateEntityID(kind, id); err != nil {
		return badRequest(err.Error(), err)
	}
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return err
	}
	mutationID, err := mutationEventID(opts, "delete", kind, id, pre.revision, struct{}{})
	if err != nil {
		return err
	}
	prevRaw, curRev, lifecycle, err := s.deps.Entities.LoadWithLifecycle(ctx, kind, id)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) && !opts.DryRun {
			if ok, recErr := recoverDeleteMutation(ctx, s, kind, id, mutationID, afterDelete); ok || recErr != nil {
				return recErr
			}
			// No retained journal means the exactly-once window has closed: an
			// absent entity and a committed-but-reaped delete are indistinguishable.
			// Every delete operation documents the ordinary 404 for that case, so
			// do not invent an undocumented 409 that would also fire for an id
			// that never existed.
		}
		return translateError(err)
	}
	if !opts.DryRun {
		if ok, recErr := recoverDeleteMutation(ctx, s, kind, id, mutationID, afterDelete); ok || recErr != nil {
			return recErr
		}
	}
	if curRev != pre.revision {
		return preconditionFailed(fmt.Sprintf("revision mismatch: expected %d, got %d", curRev, pre.revision), nil)
	}
	if err := runDeleteGuards(ctx, lifecycle, guards); err != nil {
		return err
	}
	if opts.DryRun {
		return nil
	}
	return executeDeleteMutation(ctx, s, kind, id, pre.revision, curRev, prevRaw, mutationID, lifecycle, afterDelete)
}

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
