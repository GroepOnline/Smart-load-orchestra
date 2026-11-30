package control

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"reflect"
	"strings"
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

func (s *Service) emitEventWithID(ctx context.Context, id, eventType, routingKey string, fromSys, toSys *string, data map[string]any) error {
	now := s.nowUTC()
	if data == nil {
		data = map[string]any{}
	}
	ev := domain.Event{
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
	return translateError(s.deps.Outbox.Append(ctx, ev))
}

// sagaEventID derives a stable Event ULID for one Idempotency-Key saga. The
// outbox is keyed by event id, so Phase-2 recovery can safely republish a
// missing event without creating a duplicate when the first append did land.
func sagaEventID(opts MutateOptions, op, target string) string {
	return deterministicEventID("control-saga-event-v1", idempotencyTenant(opts), op, target, opts.IdempotencyKey)
}

func deterministicEventID(parts ...string) string {
	h := sha256.New()
	for _, part := range parts {
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(len(part)))
		_, _ = h.Write(size[:])
		_, _ = h.Write([]byte(part))
	}
	sum := h.Sum(nil)
	ms := int64(binary.BigEndian.Uint64(sum[:8]) & 0x0000ffffffffffff)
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
	return domain.KindEvent.Prefix() + "_" + u.String()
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

func createEntity[T any, PT validatablePtr[T]](
	ctx context.Context,
	s *Service,
	kind domain.EntityKind,
	opts MutateOptions,
	entity T,
	envOf func(*T) *domain.Envelope,
	afterCreate func(context.Context, T) error,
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

func mutationLifecycle(ctx context.Context, s *Service, kind domain.EntityKind, id string) (string, error) {
	generation, err := s.deps.Entities.LoadLifecycle(ctx, kind, id)
	if errors.Is(err, redisstore.ErrNotFound) {
		return "uncreated", nil
	}
	if err != nil {
		return "", translateError(err)
	}
	return generation, nil
}

func updateMutationOptions(opts MutateOptions, kind domain.EntityKind, id string, revision int64, lifecycle string, entity any) (MutateOptions, error) {
	mutationOpts := opts
	if mutationOpts.IdempotencyKey != "" {
		return mutationOpts, nil
	}
	op := "put:" + string(kind)
	reqHash, err := canonicalRequestHash(op, id, entity)
	if err != nil {
		return MutateOptions{}, err
	}
	mutationOpts.IdempotencyKey = fmt.Sprintf("ifmatch-rev-%d-life-%s-%s", revision, lifecycle, reqHash)
	return mutationOpts, nil
}

func entityPayloadAlreadyApplied(existing json.RawMessage, desired any) (bool, error) {
	desiredRaw, err := json.Marshal(desired)
	if err != nil {
		return false, err
	}
	decode := func(raw json.RawMessage) (map[string]any, error) {
		var obj map[string]any
		if err := json.Unmarshal(raw, &obj); err != nil {
			return nil, err
		}
		delete(obj, "revision")
		delete(obj, "created_at")
		delete(obj, "updated_at")
		return obj, nil
	}
	existingObj, err := decode(existing)
	if err != nil {
		return false, err
	}
	desiredObj, err := decode(desiredRaw)
	if err != nil {
		return false, err
	}
	return reflect.DeepEqual(existingObj, desiredObj), nil
}

func emitUpdatedEvent(ctx context.Context, s *Service, kind domain.EntityKind, id string, revision int64, eventID string) error {
	return s.emitEventWithID(ctx, eventID, string(kind)+".updated", id, nil, nil, map[string]any{"id": id, "revision": revision})
}

func emitDeletedEvent(ctx context.Context, s *Service, kind domain.EntityKind, id string, revision int64, eventID string) error {
	return s.emitEventWithID(ctx, eventID, string(kind)+".deleted", id, nil, nil, map[string]any{"id": id, "revision": revision})
}

func saveEntityWithLifecycle(ctx context.Context, s *Service, kind domain.EntityKind, raw json.RawMessage, revision int64, lifecycle string) (int64, error) {
	if lifecycle != "" && lifecycle != "uncreated" {
		return s.deps.Entities.SaveWithLifecycle(ctx, kind, raw, revision, lifecycle)
	}
	return s.deps.Entities.Save(ctx, kind, raw, revision)
}

func executePutEntity[T any, PT validatablePtr[T]](
	ctx context.Context,
	s *Service,
	kind domain.EntityKind,
	id string,
	pre parsedPrecondition,
	opts MutateOptions,
	entity T,
	envOf func(*T) *domain.Envelope,
	afterSave func(ctx context.Context, next T) error,
	lifecycle string,
	recovering bool,
) (idemOutcome[T], error) {
	var out idemOutcome[T]
	prevRaw, curRev, err := s.deps.Entities.Load(ctx, kind, id)
	if err != nil {
		err = translateError(err)
		if recovering {
			return out, err
		}
		return out, beforeSideEffects(err)
	}
	targetRev := pre.revision + 1
	if curRev != pre.revision {
		if recovering && curRev >= targetRev {
			return recoverPutEntity(ctx, s, kind, id, pre.revision, curRev, prevRaw, entity, envOf, afterSave, lifecycle, sagaEventID(opts, "put:"+string(kind), id))
		}
		return out, beforeSideEffects(preconditionFailed(fmt.Sprintf("revision mismatch: expected %d, got %d", curRev, pre.revision), nil))
	}
	var prev T
	if err := json.Unmarshal(prevRaw, &prev); err != nil {
		return out, beforeSideEffects(fmt.Errorf("control: decode existing %s %q: %w", kind, id, err))
	}
	prevEnv := envOf(&prev)
	e := envOf(&entity)
	e.ID = id
	e.SchemaVersion = domain.SchemaV1
	e.Revision = targetRev
	e.CreatedAt = prevEnv.CreatedAt
	e.UpdatedAt = s.nowUTC()

	raw, err := json.Marshal(entity)
	if err != nil {
		return out, beforeSideEffects(err)
	}
	if err := s.validateRawAndDomain(ctx, kind, raw, func() error { return PT(&entity).Validate() }); err != nil {
		return out, beforeSideEffects(err)
	}
	if opts.DryRun {
		return idemOutcome[T]{Value: entity, Revision: targetRev}, nil
	}
	newRev, err := saveEntityWithLifecycle(ctx, s, kind, raw, pre.revision, lifecycle)
	if err != nil {
		return out, translateError(err)
	}
	if afterSave != nil {
		if err := afterSave(ctx, entity); err != nil {
			return out, err
		}
	}
	if err := emitUpdatedEvent(ctx, s, kind, id, newRev, sagaEventID(opts, "put:"+string(kind), id)); err != nil {
		return out, err
	}
	return idemOutcome[T]{Value: entity, Revision: newRev}, nil
}

func putEntity[T any, PT validatablePtr[T]](
	ctx context.Context,
	s *Service,
	kind domain.EntityKind,
	id string,
	opts MutateOptions,
	entity T,
	envOf func(*T) *domain.Envelope,
	afterSave func(ctx context.Context, next T) error,
) (T, int64, error) {
	var zero T
	if err := domain.ValidateEntityID(kind, id); err != nil {
		return zero, 0, badRequest(err.Error(), err)
	}
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return zero, 0, err
	}
	e := envOf(&entity)
	if e.ID != "" && e.ID != id {
		return zero, 0, badRequest(fmt.Sprintf("path id %q does not match payload id %q", id, e.ID), nil)
	}
	lifecycle, err := mutationLifecycle(ctx, s, kind, id)
	if err != nil {
		return zero, 0, err
	}
	mutationOpts, err := updateMutationOptions(opts, kind, id, pre.revision, lifecycle, entity)
	if err != nil {
		return zero, 0, err
	}
	res, err := runIdempotent(ctx, s, mutationOpts, "put:"+string(kind), id, entity, id, "",
		func(ctx context.Context, _ string, recovering bool) (idemOutcome[T], error) {
			return executePutEntity[T, PT](ctx, s, kind, id, pre, mutationOpts, entity, envOf, afterSave, lifecycle, recovering)
		})
	if err != nil {
		return zero, 0, err
	}
	return res.Value, res.Revision, nil
}

func recoverPutEntity[T any](
	ctx context.Context,
	s *Service,
	kind domain.EntityKind,
	id string,
	baseRev int64,
	curRev int64,
	storedRaw json.RawMessage,
	entity T,
	envOf func(*T) *domain.Envelope,
	afterSave func(ctx context.Context, next T) error,
	lifecycle string,
	eventID string,
) (idemOutcome[T], error) {
	var out idemOutcome[T]
	targetRev := baseRev + 1
	var recovered T
	if err := json.Unmarshal(storedRaw, &recovered); err != nil {
		return out, fmt.Errorf("control: decode recovered %s %q: %w", kind, id, err)
	}
	desired := entity
	desiredEnv := envOf(&desired)
	desiredEnv.ID = id
	desiredEnv.SchemaVersion = domain.SchemaV1
	applied, err := entityPayloadAlreadyApplied(storedRaw, desired)
	if err != nil {
		return out, err
	}
	if curRev != targetRev || !applied {
		return out, preconditionFailed(fmt.Sprintf("revision mismatch: expected %d, got %d", baseRev, curRev), nil)
	}
	if lifecycle != "" && lifecycle != "uncreated" {
		currentLifecycle, err := mutationLifecycle(ctx, s, kind, id)
		if err != nil {
			return out, err
		}
		if currentLifecycle != lifecycle {
			return out, preconditionFailed("put recovery belongs to a previous entity incarnation", nil)
		}
	}
	if afterSave != nil {
		if err := afterSave(ctx, recovered); err != nil {
			return out, err
		}
	}
	if err := emitUpdatedEvent(ctx, s, kind, id, targetRev, eventID); err != nil {
		return out, err
	}
	return idemOutcome[T]{Value: recovered, Revision: targetRev}, nil
}

type deleteRecoveryState struct {
	Raw       json.RawMessage `json:"raw"`
	Lifecycle string          `json:"lifecycle"`
}

func deleteRecoveryToken(raw json.RawMessage, lifecycle string) string {
	payload, err := json.Marshal(deleteRecoveryState{Raw: raw, Lifecycle: lifecycle})
	if err != nil {
		return "raw64:" + base64.RawURLEncoding.EncodeToString(raw)
	}
	return "state64:" + base64.RawURLEncoding.EncodeToString(payload)
}

func decodeDeleteRecoveryToken(token string) (json.RawMessage, string, bool, error) {
	if encoded, ok := strings.CutPrefix(token, "state64:"); ok {
		raw, err := base64.RawURLEncoding.DecodeString(encoded)
		if err != nil {
			return nil, "", false, fmt.Errorf("control: decode delete recovery token: %w", err)
		}
		var state deleteRecoveryState
		if err := json.Unmarshal(raw, &state); err != nil {
			return nil, "", false, fmt.Errorf("control: decode delete recovery state: %w", err)
		}
		return state.Raw, state.Lifecycle, true, nil
	}
	encoded, ok := strings.CutPrefix(token, "raw64:")
	if !ok {
		return nil, "", false, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return nil, "", false, fmt.Errorf("control: decode delete recovery token: %w", err)
	}
	return json.RawMessage(raw), "", true, nil
}

func prepareDeleteMutation(ctx context.Context, s *Service, kind domain.EntityKind, id string, opts MutateOptions, afterDelete func(context.Context, json.RawMessage) error) (parsedPrecondition, MutateOptions, string, bool, error) {
	var zero parsedPrecondition
	if err := domain.ValidateEntityID(kind, id); err != nil {
		return zero, MutateOptions{}, "", true, badRequest(err.Error(), err)
	}
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return zero, MutateOptions{}, "", true, err
	}
	mutationOpts := opts
	candidateID := id
	lifecycle := "uncreated"
	prevRaw, curRev, loadErr := s.deps.Entities.Load(ctx, kind, id)
	switch {
	case loadErr == nil:
		var err error
		lifecycle, err = mutationLifecycle(ctx, s, kind, id)
		if err != nil {
			return pre, mutationOpts, candidateID, true, err
		}
		if curRev != pre.revision {
			return pre, mutationOpts, candidateID, true, preconditionFailed(fmt.Sprintf("revision mismatch: expected %d, got %d", curRev, pre.revision), nil)
		}
		candidateID = deleteRecoveryToken(prevRaw, lifecycle)
	case errors.Is(loadErr, redisstore.ErrNotFound):
		var err error
		lifecycle, err = mutationLifecycle(ctx, s, kind, id)
		if err != nil {
			return pre, mutationOpts, candidateID, true, err
		}
		// A retry after a completed first delete can no longer load the entity;
		// the idempotency record carries the recovery token from the first attempt.
		if opts.DryRun {
			return pre, mutationOpts, candidateID, true, translateError(loadErr)
		}
	default:
		return pre, mutationOpts, candidateID, true, translateError(loadErr)
	}
	if mutationOpts.IdempotencyKey == "" {
		mutationOpts.IdempotencyKey = fmt.Sprintf("ifmatch-rev-%d-life-%s", pre.revision, lifecycle)
	}
	if opts.DryRun {
		return pre, mutationOpts, candidateID, true, nil
	}
	return pre, mutationOpts, candidateID, false, nil
}

func requiredDeleteRecoveryState(kind domain.EntityKind, id, token string) (json.RawMessage, string, error) {
	raw, lifecycle, ok, err := decodeDeleteRecoveryToken(token)
	if err != nil {
		return nil, "", err
	}
	if !ok {
		return nil, "", fmt.Errorf("control: missing delete recovery state for %s %q", kind, id)
	}
	return raw, lifecycle, nil
}

func recoverCompletedDelete(ctx context.Context, s *Service, kind domain.EntityKind, id string, pre parsedPrecondition, opts MutateOptions, afterDelete func(context.Context, json.RawMessage) error, assignedID string) (idemOutcome[struct{}], error) {
	var out idemOutcome[struct{}]
	recoveredRaw, _, err := requiredDeleteRecoveryState(kind, id, assignedID)
	if err != nil {
		return out, err
	}
	if afterDelete != nil {
		if err := afterDelete(ctx, recoveredRaw); err != nil {
			return out, err
		}
	}
	if err := emitDeletedEvent(ctx, s, kind, id, pre.revision, sagaEventID(opts, "delete:"+string(kind), id)); err != nil {
		return out, err
	}
	return idemOutcome[struct{}]{Status: 204}, nil
}

func executeDeleteEntity(ctx context.Context, s *Service, kind domain.EntityKind, id string, pre parsedPrecondition, opts MutateOptions, afterDelete func(context.Context, json.RawMessage) error, assignedID string, recovering bool) (idemOutcome[struct{}], error) {
	var out idemOutcome[struct{}]
	prevRaw, curRev, err := s.deps.Entities.Load(ctx, kind, id)
	if errors.Is(err, redisstore.ErrNotFound) {
		if !recovering {
			return out, beforeSideEffects(translateError(err))
		}
		return recoverCompletedDelete(ctx, s, kind, id, pre, opts, afterDelete, assignedID)
	}
	if err != nil {
		return out, translateError(err)
	}
	if curRev != pre.revision {
		return out, beforeSideEffects(preconditionFailed(fmt.Sprintf("revision mismatch: expected %d, got %d", curRev, pre.revision), nil))
	}
	recoveredRaw, tokenLifecycle, err := requiredDeleteRecoveryState(kind, id, assignedID)
	if err != nil {
		return out, err
	}
	if !bytes.Equal(recoveredRaw, prevRaw) {
		return out, preconditionFailed("delete recovery entity payload no longer matches", nil)
	}
	if tokenLifecycle != "" && tokenLifecycle != "uncreated" {
		err = s.deps.Entities.RemoveWithLifecycle(ctx, kind, id, pre.revision, tokenLifecycle)
	} else {
		err = s.deps.Entities.Remove(ctx, kind, id, pre.revision)
	}
	if err != nil {
		return out, translateError(err)
	}
	if afterDelete != nil {
		if err := afterDelete(ctx, prevRaw); err != nil {
			return out, err
		}
	}
	if err := emitDeletedEvent(ctx, s, kind, id, pre.revision, sagaEventID(opts, "delete:"+string(kind), id)); err != nil {
		return out, err
	}
	return idemOutcome[struct{}]{Status: 204}, nil
}

func deleteEntity(ctx context.Context, s *Service, kind domain.EntityKind, id string, opts MutateOptions, afterDelete func(context.Context, json.RawMessage) error) error {
	pre, mutationOpts, candidateID, done, err := prepareDeleteMutation(ctx, s, kind, id, opts, afterDelete)
	if done {
		return err
	}
	_, err = runIdempotent(ctx, s, mutationOpts, "delete:"+string(kind), id, map[string]any{"id": id, "revision": pre.revision}, candidateID, "",
		func(ctx context.Context, assignedID string, recovering bool) (idemOutcome[struct{}], error) {
			return executeDeleteEntity(ctx, s, kind, id, pre, mutationOpts, afterDelete, assignedID, recovering)
		})
	return err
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
	return deleteEntity(ctx, s, domain.KindPool, id, opts, nil)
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
