package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// EntityStore implements domain.EntityStore and auxiliary Control Plane
// persistence (RuleOrder, RuleVersions, Schemas, SyncProposals, ConfigRevision,
// and Pool/Budget projections) over single-slot Valkey Lua scripts.
type EntityStore struct {
	pin             SlotClientProvider
	clock           domain.Clock
	writePin        Pin
	ledgerRetention atomicLedgerRetention
	push            atomicPushPublisher

	approvalIndexStore
	attemptIndexStore
	decisionTraceIndexStore
	eventIndexStore
	eventTriggerIndexStore
	jobIndexStore
	jobDependencyStore
	jobRetryIndexStore
	jobAdmissionStore
	controlAuxStore
	journalProjectionStore
	poolScheduleIndexStore
	systemDrainingIndexStore
	poolBacklogStore
	tenantQuotaIndexStore
	ilbPolicyStore
}

// NewEntityStore constructs a Control Plane EntityStore backed by pin and clock.
func NewEntityStore(pin SlotClientProvider, clock domain.Clock, writePin Pin) (*EntityStore, error) {
	if pin == nil {
		return nil, errors.New("redisstore: nil SlotClientProvider")
	}
	if clock == nil {
		return nil, errors.New("redisstore: nil Clock")
	}
	if err := writePin.Validate(); err != nil {
		return nil, err
	}
	s := &EntityStore{pin: pin, clock: clock, writePin: writePin}
	s.push.Set(NewPushFabric(pin))
	s.initCollaborators()
	return s, nil
}

// SetPushPublisher overrides the best-effort Valkey push publisher used by
// EntityStore event writes (primarily for tests using MemoryPushFabric).
func (s *EntityStore) SetPushPublisher(pub PushPublisher) {
	s.push.Set(pub)
}

func (s *EntityStore) nowMs() int64 { return s.clock.Now().UnixMilli() }

// Load reads an entity payload and revision by kind and id.
func (s *EntityStore) Load(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	entKey, err := EntitySlotKey(kind, id)
	if err != nil {
		return nil, 0, err
	}
	return s.loadDoc(ctx, entKey)
}

// LoadWithLifecycle atomically reads an entity payload, revision, and incarnation generation.
func (s *EntityStore) LoadWithLifecycle(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, string, error) {
	entKey, err := EntitySlotKey(kind, id)
	if err != nil {
		return nil, 0, "", err
	}
	return s.loadDocWithLifecycle(ctx, entKey)
}

// LoadLifecycle reads the persistent incarnation counter for an entity ID.
func (s *EntityStore) LoadLifecycle(ctx context.Context, kind domain.EntityKind, id string) (string, error) {
	lifeKey, err := EntityLifecycleKey(kind, id)
	if err != nil {
		return "", err
	}
	c, err := s.pin.Cmdable(ctx, lifeKey)
	if err != nil {
		return "", err
	}
	generation, err := c.HGet(ctx, lifeKey, "value").Result()
	if errors.Is(err, redis.Nil) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("redisstore: load lifecycle %q: %w", lifeKey, err)
	}
	return generation, nil
}

// Create stores a new entity (If-None-Match: * semantics, ErrAlreadyExists on conflict).
func (s *EntityStore) Create(ctx context.Context, kind domain.EntityKind, payload json.RawMessage) error {
	id, err := extractPayloadID(payload)
	if err != nil {
		return err
	}
	entKey, err := EntitySlotKey(kind, id)
	if err != nil {
		return err
	}
	idxKey, err := EntityIndexKey(kind)
	if err != nil {
		return err
	}
	lifeKey, err := EntityLifecycleKey(kind, id)
	if err != nil {
		return err
	}
	switch kind {
	case domain.KindApproval:
		return s.createApprovalDoc(ctx, entKey, idxKey, lifeKey, id, payload)
	case domain.KindEvent:
		return s.createEventDoc(ctx, entKey, idxKey, lifeKey, id, payload)
	case domain.KindEventTrigger:
		return s.createEventTriggerDoc(ctx, entKey, idxKey, lifeKey, id, payload)
	case domain.KindAttempt:
		return s.createAttemptDoc(ctx, entKey, idxKey, lifeKey, id, payload)
	case domain.KindDecisionTrace:
		return s.createEntityDoc(ctx, entKey, idxKey, lifeKey, DecisionTraceCreatedIndexKey(), id, payload)
	default:
		return s.createEntityDoc(ctx, entKey, idxKey, lifeKey, "", id, payload)
	}
}

// Save updates an existing entity if its current revision equals ifMatch.
func (s *EntityStore) Save(ctx context.Context, kind domain.EntityKind, payload json.RawMessage, ifMatch int64) (int64, error) {
	if ifMatch < 1 {
		return 0, ErrPreconditionRequired
	}
	if ifMatch == math.MaxInt64 {
		return 0, fmt.Errorf("%w: revision overflow", ErrBadInput)
	}
	id, err := extractPayloadID(payload)
	if err != nil {
		return 0, err
	}
	entKey, err := EntitySlotKey(kind, id)
	if err != nil {
		return 0, err
	}
	idxKey, err := EntityIndexKey(kind)
	if err != nil {
		return 0, err
	}
	stamped, err := stampPayloadRevision(payload, ifMatch+1)
	if err != nil {
		return 0, err
	}
	switch kind {
	case domain.KindApproval:
		return s.saveApprovalDoc(ctx, entKey, idxKey, id, ifMatch, stamped)
	case domain.KindEvent:
		return s.saveEventDoc(ctx, entKey, idxKey, id, ifMatch, stamped)
	case domain.KindEventTrigger:
		return s.saveEventTriggerDoc(ctx, entKey, idxKey, id, ifMatch, stamped)
	case domain.KindAttempt:
		return s.saveAttemptDoc(ctx, entKey, idxKey, id, ifMatch, stamped)
	default:
		return s.saveDoc(ctx, entKey, idxKey, id, ifMatch, stamped)
	}
}

// Remove deletes an entity if its current revision equals ifMatch.
func (s *EntityStore) Remove(ctx context.Context, kind domain.EntityKind, id string, ifMatch int64) error {
	if ifMatch < 1 {
		return ErrPreconditionRequired
	}
	entKey, err := EntitySlotKey(kind, id)
	if err != nil {
		return err
	}
	idxKey, err := EntityIndexKey(kind)
	if err != nil {
		return err
	}
	switch kind {
	case domain.KindApproval:
		return s.removeApprovalDoc(ctx, entKey, idxKey, id, ifMatch)
	case domain.KindEvent:
		return s.removeEventDoc(ctx, entKey, idxKey, id, ifMatch)
	case domain.KindEventTrigger:
		return s.removeEventTriggerDoc(ctx, entKey, idxKey, id, ifMatch)
	case domain.KindAttempt:
		return s.removeAttemptDoc(ctx, entKey, idxKey, id, ifMatch)
	case domain.KindDecisionTrace:
		return s.removeDocWithAuxIndex(ctx, entKey, idxKey, DecisionTraceCreatedIndexKey(), id, ifMatch)
	default:
		return s.removeDocWithAuxIndex(ctx, entKey, idxKey, "", id, ifMatch)
	}
}

// Scan returns up to limit entities of kind ordered lexicographically after cursor.
func (s *EntityStore) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	if limit < 1 {
		return nil, "", ErrBadInput
	}
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	idxKey, err := EntityIndexKey(kind)
	if err != nil {
		return nil, "", err
	}
	return s.scanIndex(ctx, idxKey, cursor, limit, func(id string) (string, error) {
		return EntitySlotKey(kind, id)
	})
}

func (s *EntityStore) scanIndex(ctx context.Context, idxKey, cursor string, limit int, keyFor func(string) (string, error)) ([]json.RawMessage, string, error) {
	c, err := s.pin.Cmdable(ctx, idxKey)
	if err != nil {
		return nil, "", err
	}
	batch, err := scanBatchCount(limit)
	if err != nil {
		return nil, "", err
	}
	items := make([]json.RawMessage, 0, limit)
	cur := cursor
	for {
		start := "-"
		if cur != "" {
			start = "(" + cur
		}
		ids, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
			Key:   idxKey,
			Start: start,
			Stop:  "+",
			ByLex: true,
			Count: batch,
		}).Result()
		if err != nil {
			return nil, "", fmt.Errorf("redisstore: scan %q: %w", idxKey, err)
		}
		if len(ids) == 0 {
			return items, "", nil
		}
		for start := 0; start < len(ids); {
			step := min(maxJobBatchLoadChunk, limit-len(items)+1)
			end := min(start+step, len(ids))
			var nextCursor string
			var done bool
			items, nextCursor, done, err = scanIndexChunk(ctx, c, idxKey, ids[start:end], keyFor, items, limit)
			if err != nil {
				return nil, "", err
			}
			if done {
				return items, nextCursor, nil
			}
			start = end
		}
		cur = ids[len(ids)-1]
		if int64(len(ids)) < batch {
			return items, "", nil
		}
	}
}

func scanIndexChunk(
	ctx context.Context,
	c redis.Cmdable,
	idxKey string,
	ids []string,
	keyFor func(string) (string, error),
	items []json.RawMessage,
	limit int,
) ([]json.RawMessage, string, bool, error) {
	validIDs := make([]string, 0, len(ids))
	entKeys := make([]string, 0, len(ids))
	for _, id := range ids {
		entKey, err := keyFor(id)
		if err != nil {
			continue
		}
		validIDs = append(validIDs, id)
		entKeys = append(entKeys, entKey)
	}
	if len(entKeys) == 0 {
		return items, "", false, nil
	}
	pipe := c.Pipeline()
	cmds := make([]*redis.SliceCmd, len(entKeys))
	for i, entKey := range entKeys {
		cmds[i] = pipe.HMGet(ctx, entKey, "payload", "rev")
	}
	_, execErr := pipe.Exec(ctx)
	for i, cmd := range cmds {
		vals, err := cmd.Result()
		if err != nil {
			return nil, "", false, fmt.Errorf("redisstore: load %q: %w", entKeys[i], err)
		}
		raw, _, err := parseEntityDocFields(entKeys[i], vals)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, "", false, err
		}
		if len(items) == limit {
			return items, itemsLastID(items, validIDs[i]), true, nil
		}
		items = append(items, raw)
	}
	if execErr != nil && !errors.Is(execErr, redis.Nil) {
		return nil, "", false, fmt.Errorf("redisstore: pipeline scan %q: %w", idxKey, execErr)
	}
	return items, "", false, nil
}

func itemsLastID(items []json.RawMessage, fallback string) string {
	if len(items) == 0 {
		return fallback
	}
	if id, err := extractPayloadID(items[len(items)-1]); err == nil {
		return id
	}
	return fallback
}

func (s *EntityStore) loadDocWithLifecycle(ctx context.Context, entKey string) (json.RawMessage, int64, string, error) {
	c, err := s.pin.Cmdable(ctx, entKey)
	if err != nil {
		return nil, 0, "", err
	}
	vals, err := c.HMGet(ctx, entKey, "payload", "rev", "generation").Result()
	if err != nil {
		return nil, 0, "", fmt.Errorf("redisstore: load %q: %w", entKey, err)
	}
	if len(vals) != 3 || vals[0] == nil || vals[1] == nil {
		return nil, 0, "", ErrNotFound
	}
	payloadStr, ok1 := vals[0].(string)
	revStr, ok2 := vals[1].(string)
	if !ok1 || !ok2 {
		return nil, 0, "", fmt.Errorf("redisstore: malformed entity record at %q", entKey)
	}
	rev, err := strconv.ParseInt(revStr, 10, 64)
	if err != nil || rev < 1 {
		return nil, 0, "", fmt.Errorf("redisstore: invalid revision %q at %q", revStr, entKey)
	}
	lifecycle, _ := vals[2].(string)
	return json.RawMessage(payloadStr), rev, lifecycle, nil
}

func (s *EntityStore) loadDoc(ctx context.Context, entKey string) (json.RawMessage, int64, error) {
	c, err := s.pin.Cmdable(ctx, entKey)
	if err != nil {
		return nil, 0, err
	}
	vals, err := c.HMGet(ctx, entKey, "payload", "rev").Result()
	if err != nil {
		return nil, 0, fmt.Errorf("redisstore: load %q: %w", entKey, err)
	}
	return parseEntityDocFields(entKey, vals)
}

func (s *EntityStore) createDoc(ctx context.Context, entKey, idxKey, id string, payload json.RawMessage) error {
	_, err := s.pin.Run(ctx, ControlEntityCreate,
		[]string{entKey, idxKey},
		[]any{s.nowMs(), id, string(payload)},
		s.writePin)
	return translateControl(err)
}

func (s *EntityStore) createEntityDoc(ctx context.Context, entKey, idxKey, lifeKey, jobIdxKey, id string, payload json.RawMessage) error {
	keys := []string{entKey, idxKey, lifeKey}
	if jobIdxKey != "" {
		keys = append(keys, jobIdxKey)
	}
	_, err := s.pin.Run(ctx, ControlEntityCreateLifecycle,
		keys,
		[]any{s.nowMs(), id, string(payload)},
		s.writePin)
	return translateControl(err)
}

func (s *EntityStore) saveDoc(ctx context.Context, entKey, idxKey, id string, ifMatch int64, payload json.RawMessage) (int64, error) {
	reply, err := s.pin.Run(ctx, ControlEntitySave,
		[]string{entKey, idxKey},
		[]any{s.nowMs(), id, ifMatch, string(payload)},
		s.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
}

func (s *EntityStore) removeDoc(ctx context.Context, entKey, idxKey, id string, ifMatch int64) error {
	return s.removeDocWithAuxIndex(ctx, entKey, idxKey, "", id, ifMatch)
}

func (s *EntityStore) removeDocWithAuxIndex(ctx context.Context, entKey, idxKey, jobIdxKey, id string, ifMatch int64) error {
	keys := []string{entKey, idxKey}
	if jobIdxKey != "" {
		keys = append(keys, jobIdxKey)
	}
	_, err := s.pin.Run(ctx, ControlEntityRemove,
		keys,
		[]any{id, ifMatch},
		s.writePin)
	return translateControl(err)
}

func extractPayloadID(payload json.RawMessage) (string, error) {
	var env struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(payload, &env); err != nil {
		return "", fmt.Errorf("%w: invalid entity JSON: %w", ErrBadInput, err)
	}
	if err := checkID("entity", env.ID); err != nil {
		return "", err
	}
	return env.ID, nil
}

func stampPayloadRevision(payload json.RawMessage, rev int64) (json.RawMessage, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(payload, &obj); err != nil || obj == nil {
		return nil, fmt.Errorf("%w: invalid entity JSON object", ErrBadInput)
	}
	encodedRev, err := json.Marshal(rev)
	if err != nil {
		return nil, err
	}
	obj["revision"] = encodedRev
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(out), nil
}
