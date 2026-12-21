package redisstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// EntityStore implements domain.EntityStore and auxiliary Control Plane
// persistence (RuleOrder, RuleVersions, Schemas, SyncProposals, ConfigRevision,
// and Pool/Budget projections) over single-slot Valkey Lua scripts.
type EntityStore struct {
	pin      SlotClientProvider
	clock    domain.Clock
	writePin Pin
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
	return &EntityStore{pin: pin, clock: clock, writePin: writePin}, nil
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
	return s.createEntityDoc(ctx, entKey, idxKey, lifeKey, id, payload)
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
	return s.saveDoc(ctx, entKey, idxKey, id, ifMatch, stamped)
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
	return s.removeDoc(ctx, entKey, idxKey, id, ifMatch)
}

// SaveWithJournal atomically updates an entity and writes its same-slot mutation journal.
func (s *EntityStore) SaveWithJournal(ctx context.Context, kind domain.EntityKind, payload json.RawMessage, ifMatch int64, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) (int64, error) {
	if ifMatch < 1 {
		return 0, ErrPreconditionRequired
	}
	if ifMatch == math.MaxInt64 {
		return 0, fmt.Errorf("%w: revision overflow", ErrBadInput)
	}
	if mutationID == "" || len(journal) == 0 || journalTTL < time.Millisecond {
		return 0, ErrBadInput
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
	itemsKey, err := EntityOutboxItemsKey(kind)
	if err != nil {
		return 0, err
	}
	pendingKey, err := EntityOutboxPendingKey(kind)
	if err != nil {
		return 0, err
	}
	expiresKey, err := EntityOutboxExpiresKey(kind)
	if err != nil {
		return 0, err
	}
	metaKey, err := EntityOutboxMetaKey(kind)
	if err != nil {
		return 0, err
	}
	stamped, err := stampPayloadRevision(payload, ifMatch+1)
	if err != nil {
		return 0, err
	}
	reply, err := s.pin.Run(ctx, ControlEntitySaveJournal,
		[]string{entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey},
		[]any{s.nowMs(), id, ifMatch, string(stamped), mutationID, string(journal), journalTTL.Milliseconds(), lifecycle},
		s.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
}

// RemoveWithJournal atomically deletes an entity and writes its same-slot mutation journal.
func (s *EntityStore) RemoveWithJournal(ctx context.Context, kind domain.EntityKind, id string, ifMatch int64, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) error {
	if ifMatch < 1 {
		return ErrPreconditionRequired
	}
	if mutationID == "" || len(journal) == 0 || journalTTL < time.Millisecond {
		return ErrBadInput
	}
	entKey, err := EntitySlotKey(kind, id)
	if err != nil {
		return err
	}
	idxKey, err := EntityIndexKey(kind)
	if err != nil {
		return err
	}
	itemsKey, err := EntityOutboxItemsKey(kind)
	if err != nil {
		return err
	}
	pendingKey, err := EntityOutboxPendingKey(kind)
	if err != nil {
		return err
	}
	expiresKey, err := EntityOutboxExpiresKey(kind)
	if err != nil {
		return err
	}
	metaKey, err := EntityOutboxMetaKey(kind)
	if err != nil {
		return err
	}
	_, err = s.pin.Run(ctx, ControlEntityRemoveJournal,
		[]string{entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey},
		[]any{id, ifMatch, s.nowMs(), mutationID, string(journal), journalTTL.Milliseconds(), lifecycle},
		s.writePin)
	return translateControl(err)
}

// LoadEntityJournal loads a same-kind-slot mutation journal by deterministic mutation id.
func (s *EntityStore) LoadEntityJournal(ctx context.Context, kind domain.EntityKind, mutationID string) (json.RawMessage, error) {
	if mutationID == "" {
		return nil, ErrBadInput
	}
	itemsKey, err := EntityOutboxItemsKey(kind)
	if err != nil {
		return nil, err
	}
	c, err := s.pin.Cmdable(ctx, itemsKey)
	if err != nil {
		return nil, err
	}
	raw, err := c.HGet(ctx, itemsKey, mutationID).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("redisstore: load mutation journal %q: %w", mutationID, err)
	}
	return json.RawMessage(raw), nil
}

// EntityJournalPending reports whether a mutation journal still needs outbox publication.
func (s *EntityStore) EntityJournalPending(ctx context.Context, kind domain.EntityKind, mutationID string) (bool, error) {
	if mutationID == "" {
		return false, ErrBadInput
	}
	pendingKey, err := EntityOutboxPendingKey(kind)
	if err != nil {
		return false, err
	}
	c, err := s.pin.Cmdable(ctx, pendingKey)
	if err != nil {
		return false, err
	}
	_, err = c.ZScore(ctx, pendingKey, mutationID).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return false, nil
		}
		return false, fmt.Errorf("redisstore: check mutation journal pending %q: %w", mutationID, err)
	}
	return true, nil
}

// EntityJournalEntry is one pending mutation journal payload plus its store identity.
type EntityJournalEntry struct {
	MutationID string
	Payload    json.RawMessage
}

// PendingEntityJournals returns unpublished same-kind-slot mutation journals in mutation order.
func (s *EntityStore) PendingEntityJournals(ctx context.Context, kind domain.EntityKind, limit int) ([]EntityJournalEntry, error) {
	if limit < 1 {
		return nil, ErrBadInput
	}
	itemsKey, err := EntityOutboxItemsKey(kind)
	if err != nil {
		return nil, err
	}
	pendingKey, err := EntityOutboxPendingKey(kind)
	if err != nil {
		return nil, err
	}
	c, err := s.pin.Cmdable(ctx, pendingKey)
	if err != nil {
		return nil, err
	}
	ids, err := c.ZRangeByScore(ctx, pendingKey, &redis.ZRangeBy{Min: "-inf", Max: "+inf", Count: int64(limit)}).Result()
	if err != nil {
		return nil, fmt.Errorf("redisstore: scan mutation journal pending %q: %w", pendingKey, err)
	}
	out := make([]EntityJournalEntry, 0, len(ids))
	for _, id := range ids {
		raw, err := c.HGet(ctx, itemsKey, id).Result()
		if err != nil {
			if errors.Is(err, redis.Nil) {
				continue
			}
			return nil, fmt.Errorf("redisstore: load pending mutation journal %q: %w", id, err)
		}
		out = append(out, EntityJournalEntry{MutationID: id, Payload: json.RawMessage(raw)})
	}
	return out, nil
}

// QuarantineEntityJournal removes a malformed journal from the pending prefix while retaining its payload for operator inspection.
func (s *EntityStore) QuarantineEntityJournal(ctx context.Context, kind domain.EntityKind, mutationID string) error {
	if mutationID == "" {
		return ErrBadInput
	}
	itemsKey, err := EntityOutboxItemsKey(kind)
	if err != nil {
		return err
	}
	pendingKey, err := EntityOutboxPendingKey(kind)
	if err != nil {
		return err
	}
	expiresKey, err := EntityOutboxExpiresKey(kind)
	if err != nil {
		return err
	}
	quarantineKey, err := EntityOutboxQuarantineKey(kind)
	if err != nil {
		return err
	}
	_, err = s.pin.Run(ctx, EntityJournalQuarantine,
		[]string{itemsKey, pendingKey, expiresKey, quarantineKey},
		[]any{mutationID, s.nowMs()},
		s.writePin)
	return translateControl(err)
}

// CompleteEntityJournal marks a mutation journal published while retaining it for recovery.
func (s *EntityStore) CompleteEntityJournal(ctx context.Context, kind domain.EntityKind, mutationID string) error {
	if mutationID == "" {
		return ErrBadInput
	}
	itemsKey, err := EntityOutboxItemsKey(kind)
	if err != nil {
		return err
	}
	pendingKey, err := EntityOutboxPendingKey(kind)
	if err != nil {
		return err
	}
	expiresKey, err := EntityOutboxExpiresKey(kind)
	if err != nil {
		return err
	}
	_, err = s.pin.Run(ctx, EntityJournalComplete,
		[]string{itemsKey, pendingKey, expiresKey},
		[]any{mutationID},
		s.writePin)
	return translateControl(err)
}

// ReapEntityJournals deletes expired mutation journals for one entity kind.
func (s *EntityStore) ReapEntityJournals(ctx context.Context, kind domain.EntityKind, limit int) (int64, error) {
	if limit < 1 {
		return 0, ErrBadInput
	}
	itemsKey, err := EntityOutboxItemsKey(kind)
	if err != nil {
		return 0, err
	}
	pendingKey, err := EntityOutboxPendingKey(kind)
	if err != nil {
		return 0, err
	}
	expiresKey, err := EntityOutboxExpiresKey(kind)
	if err != nil {
		return 0, err
	}
	reply, err := s.pin.Run(ctx, EntityJournalReap,
		[]string{itemsKey, pendingKey, expiresKey},
		[]any{s.nowMs(), limit},
		s.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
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

func (s *EntityStore) createEntityDoc(ctx context.Context, entKey, idxKey, lifeKey, id string, payload json.RawMessage) error {
	_, err := s.pin.Run(ctx, ControlEntityCreateLifecycle,
		[]string{entKey, idxKey, lifeKey},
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
	_, err := s.pin.Run(ctx, ControlEntityRemove,
		[]string{entKey, idxKey},
		[]any{id, ifMatch},
		s.writePin)
	return translateControl(err)
}

func extractPayloadID(payload json.RawMessage) (string, error) {
	var env struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(payload, &env); err != nil {
		return "", fmt.Errorf("%w: invalid entity JSON: %v", ErrBadInput, err)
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

func legacyJobConcurrencyKeyForIdentity(repo, group string) (string, error) {
	base, err := TenantKey("ctl-job")
	if err != nil {
		return "", err
	}
	if repo == "" || len(repo) > 256 || strings.TrimSpace(repo) != repo || group == "" || len(group) > 256 || strings.TrimSpace(group) != group {
		return "", fmt.Errorf("%w: malformed legacy workflow concurrency identity", ErrBadInput)
	}
	for _, r := range group {
		if r < 0x20 || r > 0x7e {
			return "", fmt.Errorf("%w: malformed workflow concurrency group", ErrBadInput)
		}
	}
	sum := sha256.Sum256([]byte(strings.ToLower(repo) + "\x00" + strings.ToLower(group)))
	return base + ":conc:" + hex.EncodeToString(sum[:]), nil
}

func jobConcurrencyKeyForIdentity(repositoryID int64, group string) (string, error) {
	base, err := TenantKey("ctl-job")
	if err != nil {
		return "", err
	}
	if repositoryID <= 0 || repositoryID > 9007199254740991 || group == "" || len(group) > 256 || strings.TrimSpace(group) != group {
		return "", fmt.Errorf("%w: malformed workflow concurrency identity", ErrBadInput)
	}
	for _, r := range group {
		if r < 0x20 || r > 0x7e {
			return "", fmt.Errorf("%w: malformed workflow concurrency group", ErrBadInput)
		}
	}
	sum := sha256.Sum256([]byte("repository-id:" + strconv.FormatInt(repositoryID, 10) + "\x00" + strings.ToLower(group)))
	return base + ":conc:" + hex.EncodeToString(sum[:]), nil
}

func jobConcurrencyScriptKey(payload json.RawMessage) (string, bool, error) {
	return jobConcurrencyScriptKeyMode(payload, false)
}

func jobConcurrencyScriptKeyForAdmission(payload json.RawMessage) (string, bool, error) {
	return jobConcurrencyScriptKeyMode(payload, true)
}

func jobConcurrencyScriptKeyMode(payload json.RawMessage, admission bool) (string, bool, error) {
	base, err := TenantKey("ctl-job")
	if err != nil {
		return "", false, err
	}
	noop := base + ":conc:none"
	var job domain.Job
	if err := json.Unmarshal(payload, &job); err != nil {
		return "", false, fmt.Errorf("%w: decode job concurrency payload: %v", ErrBadInput, err)
	}
	if job.Impact == nil || job.Impact.SourceEvent == nil || job.Impact.SourceEvent.Concurrency == nil {
		return noop, false, nil
	}
	if job.Impact.RepositoryID < 0 || job.Impact.RepositoryID > 9007199254740991 {
		return "", false, fmt.Errorf("%w: malformed workflow concurrency repository identity", ErrBadInput)
	}
	if job.Impact.RepositoryID == 0 {
		if admission {
			return "", false, fmt.Errorf("%w: workflow concurrency admission requires exact repository identity", ErrBadInput)
		}
		key, err := legacyJobConcurrencyKeyForIdentity(job.Impact.Repo, job.Impact.SourceEvent.Concurrency.Group)
		if err != nil {
			return "", false, err
		}
		return key, true, nil
	}
	key, err := jobConcurrencyKeyForIdentity(job.Impact.RepositoryID, job.Impact.SourceEvent.Concurrency.Group)
	if err != nil {
		return "", false, err
	}
	return key, true, nil
}

// JobConcurrencyPendingEntry is one FIFO waiting occupant of a workflow
// concurrency group. The ordering is maintained atomically inside the control
// slot; external callers must treat it as read-only evidence.
type JobConcurrencyPendingEntry struct {
	ID      string `json:"id"`
	SinceMS int64  `json:"since_ms"`
}

// JobConcurrencyState is the control-plane occupancy projection for one exact
// GitHub repository id plus case-insensitively normalized workflow concurrency group.
type JobConcurrencyState struct {
	Holder  string
	Pending []JobConcurrencyPendingEntry
}

func decodeJobConcurrencyPending(raw string) ([]JobConcurrencyPendingEntry, error) {
	if raw == "" {
		return []JobConcurrencyPendingEntry{}, nil
	}
	var pending []JobConcurrencyPendingEntry
	if err := json.Unmarshal([]byte(raw), &pending); err != nil {
		return nil, fmt.Errorf("%w: malformed workflow concurrency pending evidence", ErrConcurrencyConflict)
	}
	seen := make(map[string]struct{}, len(pending))
	for _, entry := range pending {
		if entry.ID == "" || entry.SinceMS < 0 || entry.SinceMS > 9007199254740991 {
			return nil, fmt.Errorf("%w: malformed workflow concurrency pending entry", ErrConcurrencyConflict)
		}
		if _, duplicate := seen[entry.ID]; duplicate {
			return nil, fmt.Errorf("%w: workflow concurrency pending evidence contains a duplicate occupant", ErrConcurrencyConflict)
		}
		seen[entry.ID] = struct{}{}
	}
	return pending, nil
}

// JobConcurrencyIdentityActivated reports whether the exact-repository-id
// occupancy cutover is activated. Before activation no id-keyed dispatch may
// run: a pre-identity name-keyed holder is invisible to the id-keyed occupancy,
// so dispatch could otherwise run two jobs of the same repository/group at once.
// The marker is written atomically with durable migration completion by the
// startup migration boundary, after legacy occupancy has been moved or proven
// absent and pre-boundary exact occupancy has been validated.
func (s *EntityStore) JobConcurrencyIdentityActivated(ctx context.Context) (bool, error) {
	base, err := TenantKey("ctl-job")
	if err != nil {
		return false, err
	}
	key := base + ":conc-id-activated"
	c, err := s.pin.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	raw, err := c.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("redisstore: read workflow concurrency activation: %w", err)
	}
	return strings.TrimSpace(raw) == "1", nil
}

// LoadJobConcurrencyState reads the durable occupancy state for one workflow
// concurrency group. It is a point-in-time read used to prepare inputs; every
// mutating admission or promotion remains validated atomically inside Lua.
func (s *EntityStore) LoadJobConcurrencyState(ctx context.Context, repositoryID int64, group string) (JobConcurrencyState, error) {
	key, err := jobConcurrencyKeyForIdentity(repositoryID, group)
	if err != nil {
		return JobConcurrencyState{}, err
	}
	c, err := s.pin.Cmdable(ctx, key)
	if err != nil {
		return JobConcurrencyState{}, err
	}
	fields, err := c.HGetAll(ctx, key).Result()
	if err != nil {
		return JobConcurrencyState{}, fmt.Errorf("redisstore: load workflow concurrency state: %w", err)
	}
	pending, err := decodeJobConcurrencyPending(fields["pending"])
	if err != nil {
		return JobConcurrencyState{}, err
	}
	if holder, exists := fields["holder"]; exists && holder == "" {
		return JobConcurrencyState{}, fmt.Errorf("%w: malformed workflow concurrency holder evidence", ErrConcurrencyConflict)
	}
	for _, entry := range pending {
		if entry.ID == fields["holder"] {
			return JobConcurrencyState{}, fmt.Errorf("%w: workflow concurrency holder is also pending", ErrConcurrencyConflict)
		}
	}
	return JobConcurrencyState{Holder: fields["holder"], Pending: pending}, nil
}

// PromoteJobConcurrency atomically moves the oldest pending occupant into the
// active holder position when the group has no active holder.
func (s *EntityStore) PromoteJobConcurrency(ctx context.Context, repositoryID int64, group string) (string, error) {
	concurrencyKey, err := jobConcurrencyKeyForIdentity(repositoryID, group)
	if err != nil {
		return "", err
	}
	concMember, err := JobConcurrencyQueuedMember(repositoryID, group)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		return "", err
	}
	reply, err := s.pin.Run(ctx, ControlJobConcurrencyPromote, []string{idxKey, concurrencyKey, JobConcurrencyQueuedIndexKey()}, []any{concMember}, s.writePin)
	if err != nil {
		return "", translateControl(err)
	}
	promoted, ok := reply.(string)
	if !ok {
		return "", fmt.Errorf("redisstore: malformed workflow concurrency promote reply %T %v", reply, reply)
	}
	return promoted, nil
}

// ReleaseStaleJobConcurrencyHolder atomically clears expectedHolderID when it
// is still the recorded holder (or when the holder field is already absent) for
// (repositoryID, group), promoting the oldest pending occupant if any or
// pruning the idle group from idx:conc_queued.
func (s *EntityStore) ReleaseStaleJobConcurrencyHolder(ctx context.Context, repositoryID int64, group, expectedHolderID string) (string, error) {
	if expectedHolderID == "" {
		return "", ErrBadInput
	}
	concurrencyKey, err := jobConcurrencyKeyForIdentity(repositoryID, group)
	if err != nil {
		return "", err
	}
	concMember, err := JobConcurrencyQueuedMember(repositoryID, group)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		return "", err
	}
	reply, err := s.pin.Run(ctx, ControlJobConcurrencyReleaseHolder, []string{idxKey, concurrencyKey, JobConcurrencyQueuedIndexKey()}, []any{concMember, expectedHolderID}, s.writePin)
	if err != nil {
		return "", translateControl(err)
	}
	promoted, ok := reply.(string)
	if !ok {
		return "", fmt.Errorf("redisstore: malformed workflow concurrency release reply %T %v", reply, reply)
	}
	return promoted, nil
}

func jobConcurrencyStateContains(state JobConcurrencyState, id string) bool {
	if state.Holder == id {
		return true
	}
	for _, entry := range state.Pending {
		if entry.ID == id {
			return true
		}
	}
	return false
}

func (s *EntityStore) jobConcurrencyKeyContains(ctx context.Context, key, id string) (bool, error) {
	c, err := s.pin.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	fields, err := c.HGetAll(ctx, key).Result()
	if err != nil {
		return false, fmt.Errorf("redisstore: load workflow concurrency occupant evidence: %w", err)
	}
	pending, err := decodeJobConcurrencyPending(fields["pending"])
	if err != nil {
		return false, err
	}
	if holder, exists := fields["holder"]; exists && holder == "" {
		return false, fmt.Errorf("%w: malformed workflow concurrency holder evidence", ErrConcurrencyConflict)
	}
	return jobConcurrencyStateContains(JobConcurrencyState{Holder: fields["holder"], Pending: pending}, id), nil
}

func (s *EntityStore) jobConcurrencyKeyFromPayload(ctx context.Context, payload json.RawMessage) (string, bool, error) {
	canonicalKey, enabled, err := jobConcurrencyScriptKey(payload)
	if err != nil || !enabled {
		return canonicalKey, enabled, err
	}
	var job domain.Job
	if err := json.Unmarshal(payload, &job); err != nil {
		return "", false, fmt.Errorf("%w: decode job concurrency payload: %v", ErrBadInput, err)
	}
	if job.Impact.RepositoryID == 0 {
		return canonicalKey, true, nil
	}
	legacyKey, err := legacyJobConcurrencyKeyForIdentity(job.Impact.Repo, job.Impact.SourceEvent.Concurrency.Group)
	if err != nil {
		return "", false, err
	}
	// Occupancy does not move between the exact (canonicalKey) and legacy
	// (legacyKey) namespaces during normal lifecycle execution; the startup
	// migration is the only move and it closes lifecycle traffic while it runs.
	// This read therefore selects whichever namespace currently holds the job
	// (returning legacyKey when only legacyMember is true so pre-migration
	// occupants release from their legacy key, canonicalKey otherwise, and
	// ErrConcurrencyConflict if present in both), while the release mutation
	// itself remains atomic in Lua.
	exactMember, err := s.jobConcurrencyKeyContains(ctx, canonicalKey, job.ID)
	if err != nil {
		return "", false, err
	}
	legacyMember, err := s.jobConcurrencyKeyContains(ctx, legacyKey, job.ID)
	if err != nil {
		return "", false, err
	}
	if exactMember && legacyMember {
		return "", false, fmt.Errorf("%w: workflow concurrency occupant exists in exact and legacy keys", ErrConcurrencyConflict)
	}
	if legacyMember {
		return legacyKey, true, nil
	}
	return canonicalKey, true, nil
}

func concurrencyScriptFlag(enabled bool) string {
	if enabled {
		return "1"
	}
	return ""
}

func pullRequestAdmissionBarrierScriptKey(payload json.RawMessage) (string, bool, error) {
	base, err := TenantKey("ctl-job")
	if err != nil {
		return "", false, err
	}
	noop := base + ":pr-cancel:none"
	var job domain.Job
	if err := json.Unmarshal(payload, &job); err != nil {
		return "", false, fmt.Errorf("%w: decode pull-request admission payload: %v", ErrBadInput, err)
	}
	if job.Impact == nil || job.Impact.SourceEvent == nil || job.Impact.SourceEvent.EventType != "pull_request" {
		return noop, false, nil
	}
	pullNumber := int64(job.Impact.SourceEvent.PullNumber)
	if job.Impact.RepositoryID < 1 || pullNumber < 1 {
		return "", false, fmt.Errorf("%w: pull_request admission requires exact repository and pull identity", ErrBadInput)
	}
	key, err := PullRequestAdmissionBarrierKey(job.Impact.RepositoryID, pullNumber)
	if err != nil {
		return "", false, err
	}
	return key, true, nil
}

// JobSupersedeMutation is the exact non-terminal job cancellation payload that
// must commit in the same single-slot transition as a replacement job admission.
type JobSupersedeMutation struct {
	ID       string `json:"id"`
	IfMatch  int64  `json:"if_match"`
	TenantID string `json:"tenant_id"`
	Payload  string `json:"payload"`
}

func validateJobSupersedeMutations(tenantID, admittedID string, mutations []JobSupersedeMutation) error {
	if tenantID == "" {
		return ErrBadInput
	}
	seen := make(map[string]struct{}, len(mutations))
	for _, mutation := range mutations {
		if mutation.ID == "" || mutation.ID == admittedID || mutation.TenantID != tenantID || mutation.IfMatch < 1 || mutation.IfMatch > math.MaxInt64-1 || mutation.Payload == "" {
			return ErrBadInput
		}
		if _, ok := seen[mutation.ID]; ok {
			return ErrBadInput
		}
		seen[mutation.ID] = struct{}{}
		payloadID, err := extractPayloadID(json.RawMessage(mutation.Payload))
		if err != nil {
			return err
		}
		if payloadID != mutation.ID {
			return ErrBadInput
		}
	}
	return nil
}

type jobSupersedeScriptMutation struct {
	ID              string `json:"id"`
	IfMatch         int64  `json:"if_match"`
	TenantID        string `json:"tenant_id"`
	Payload         string `json:"payload"`
	ConcGroupMember string `json:"conc_group_member,omitempty"`
}

func (s *EntityStore) jobAdmissionScriptInputs(ctx context.Context, id string, payload json.RawMessage, superseded []JobSupersedeMutation) ([]string, bool, string, []jobSupersedeScriptMutation, error) {
	entKey, err := EntitySlotKey(domain.KindJob, id)
	if err != nil {
		return nil, false, "", nil, err
	}
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		return nil, false, "", nil, err
	}
	lifeKey, err := EntityLifecycleKey(domain.KindJob, id)
	if err != nil {
		return nil, false, "", nil, err
	}
	concurrencyKey, concurrencyEnabled, err := jobConcurrencyScriptKeyForAdmission(payload)
	if err != nil {
		return nil, false, "", nil, err
	}
	newIdxKeys, err := jobSecondaryIndexKeysFromPayload(payload)
	if err != nil {
		return nil, false, "", nil, err
	}
	cancelledStateKey, err := JobStateIndexKey(domain.JobCancelled)
	if err != nil {
		return nil, false, "", nil, err
	}
	keys := []string{
		entKey, idxKey, JobAdmissionCountersKey(), JobAdmissionMembersKey(),
		lifeKey, concurrencyKey, JobConcurrencyQueuedIndexKey(), newIdxKeys.prKey, newIdxKeys.dedupeKey,
		newIdxKeys.stateKey, newIdxKeys.tenantKey, newIdxKeys.repoKey, newIdxKeys.poolKey, cancelledStateKey,
	}
	scriptSuperseded := make([]jobSupersedeScriptMutation, 0, len(superseded))
	for _, mutation := range superseded {
		mutationEntKey, err := EntitySlotKey(domain.KindJob, mutation.ID)
		if err != nil {
			return nil, false, "", nil, err
		}
		mutationConcurrencyKey, _, supIdxKeys, err := s.jobExistingConcurrencyAndIndexes(ctx, mutationEntKey)
		if err != nil {
			return nil, false, "", nil, err
		}
		keys = append(keys, mutationEntKey, mutationConcurrencyKey, supIdxKeys.prKey, supIdxKeys.dedupeKey, supIdxKeys.stateKey)
		scriptSuperseded = append(scriptSuperseded, jobSupersedeScriptMutation{
			ID:              mutation.ID,
			IfMatch:         mutation.IfMatch,
			TenantID:        mutation.TenantID,
			Payload:         mutation.Payload,
			ConcGroupMember: supIdxKeys.concGroupMember,
		})
	}
	barrierKey, _, err := pullRequestAdmissionBarrierScriptKey(payload)
	if err != nil {
		return nil, false, "", nil, err
	}
	keys = append(keys, barrierKey)
	return keys, concurrencyEnabled, newIdxKeys.concGroupMember, scriptSuperseded, nil
}

// CreateJobAdmission atomically admits a Job under tenant quota counters,
// creates its entity and cancels every non-terminal superseded job in one transition.
func (s *EntityStore) CreateJobAdmission(ctx context.Context, payload json.RawMessage, tenantID, admissionClass string, maxQueued, maxActive int64, superseded []JobSupersedeMutation) error {
	if tenantID == "" || admissionClass == "" || maxQueued < 0 || maxActive < 0 {
		return ErrBadInput
	}
	id, err := extractPayloadID(payload)
	if err != nil {
		return err
	}
	if err := validateJobSupersedeMutations(tenantID, id, superseded); err != nil {
		return err
	}
	keys, concurrencyEnabled, concGroupMember, scriptSuperseded, err := s.jobAdmissionScriptInputs(ctx, id, payload, superseded)
	if err != nil {
		return err
	}
	supersededJSON, err := json.Marshal(scriptSuperseded)
	if err != nil {
		return fmt.Errorf("%w: encode supersede mutations: %v", ErrBadInput, err)
	}
	_, err = s.pin.Run(ctx, ControlJobAdmissionCreate,
		keys,
		[]any{s.nowMs(), id, string(payload), tenantID, admissionClass, maxQueued, maxActive, string(supersededJSON), concurrencyScriptFlag(concurrencyEnabled), concGroupMember},
		s.writePin)
	return translateControl(err)
}

// SaveJobAdmission atomically saves a Job and moves its tenant admission counters.
func (s *EntityStore) SaveJobAdmission(ctx context.Context, payload json.RawMessage, ifMatch int64, tenantID, oldClass, newClass string) (int64, error) {
	if ifMatch < 1 {
		return 0, ErrPreconditionRequired
	}
	if tenantID == "" || oldClass == "" || newClass == "" {
		return 0, ErrBadInput
	}
	id, err := extractPayloadID(payload)
	if err != nil {
		return 0, err
	}
	entKey, err := EntitySlotKey(domain.KindJob, id)
	if err != nil {
		return 0, err
	}
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		return 0, err
	}
	concurrencyKey, concurrencyEnabled, oldIdxKeys, err := s.jobExistingConcurrencyAndIndexes(ctx, entKey)
	if err != nil {
		return 0, err
	}
	newIdxKeys, err := jobSecondaryIndexKeysFromPayload(payload)
	if err != nil {
		return 0, err
	}
	concMember := oldIdxKeys.concGroupMember
	if concMember == "" {
		concMember = newIdxKeys.concGroupMember
	}
	reply, err := s.pin.Run(ctx, ControlJobSave,
		[]string{
			entKey, idxKey, JobAdmissionCountersKey(), JobAdmissionMembersKey(),
			concurrencyKey, JobConcurrencyQueuedIndexKey(),
			oldIdxKeys.prKey, newIdxKeys.prKey, oldIdxKeys.dedupeKey, newIdxKeys.dedupeKey,
			oldIdxKeys.stateKey, newIdxKeys.stateKey, oldIdxKeys.tenantKey, newIdxKeys.tenantKey,
			oldIdxKeys.repoKey, newIdxKeys.repoKey, oldIdxKeys.poolKey, newIdxKeys.poolKey,
		},
		[]any{s.nowMs(), id, ifMatch, string(payload), tenantID, oldClass, newClass, concurrencyScriptFlag(concurrencyEnabled), concMember},
		s.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
}

func jobAdmissionJournalKeys(id string) ([]string, error) {
	entKey, err := EntitySlotKey(domain.KindJob, id)
	if err != nil {
		return nil, err
	}
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		return nil, err
	}
	itemsKey, err := EntityOutboxItemsKey(domain.KindJob)
	if err != nil {
		return nil, err
	}
	pendingKey, err := EntityOutboxPendingKey(domain.KindJob)
	if err != nil {
		return nil, err
	}
	expiresKey, err := EntityOutboxExpiresKey(domain.KindJob)
	if err != nil {
		return nil, err
	}
	metaKey, err := EntityOutboxMetaKey(domain.KindJob)
	if err != nil {
		return nil, err
	}
	return []string{entKey, idxKey, JobAdmissionCountersKey(), JobAdmissionMembersKey(), itemsKey, pendingKey, expiresKey, metaKey}, nil
}

// SaveJobAdmissionWithJournal atomically saves a Job, moves tenant admission counters, and writes its mutation journal.
func (s *EntityStore) SaveJobAdmissionWithJournal(ctx context.Context, payload json.RawMessage, ifMatch int64, tenantID, oldClass, newClass, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) (int64, error) {
	if ifMatch < 1 {
		return 0, ErrPreconditionRequired
	}
	if ifMatch == math.MaxInt64 {
		return 0, fmt.Errorf("%w: revision overflow", ErrBadInput)
	}
	if tenantID == "" || oldClass == "" || newClass == "" || mutationID == "" || len(journal) == 0 || journalTTL < time.Millisecond {
		return 0, ErrBadInput
	}
	id, err := extractPayloadID(payload)
	if err != nil {
		return 0, err
	}
	keys, err := jobAdmissionJournalKeys(id)
	if err != nil {
		return 0, err
	}
	concurrencyKey, concurrencyEnabled, oldIdxKeys, err := s.jobExistingConcurrencyAndIndexes(ctx, keys[0])
	if err != nil {
		return 0, err
	}
	newIdxKeys, err := jobSecondaryIndexKeysFromPayload(payload)
	if err != nil {
		return 0, err
	}
	concMember := oldIdxKeys.concGroupMember
	if concMember == "" {
		concMember = newIdxKeys.concGroupMember
	}
	keys = append(keys,
		concurrencyKey, JobConcurrencyQueuedIndexKey(),
		oldIdxKeys.prKey, newIdxKeys.prKey, oldIdxKeys.dedupeKey, newIdxKeys.dedupeKey,
		oldIdxKeys.stateKey, newIdxKeys.stateKey, oldIdxKeys.tenantKey, newIdxKeys.tenantKey,
		oldIdxKeys.repoKey, newIdxKeys.repoKey, oldIdxKeys.poolKey, newIdxKeys.poolKey,
	)
	reply, err := s.pin.Run(ctx, ControlJobSaveJournal,
		keys,
		[]any{s.nowMs(), id, ifMatch, string(payload), tenantID, oldClass, newClass, mutationID, string(journal), journalTTL.Milliseconds(), lifecycle, concurrencyScriptFlag(concurrencyEnabled), concMember},
		s.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
}

// RemoveJobAdmissionWithJournal atomically deletes a Job, releases admission, and writes its mutation journal.
func (s *EntityStore) RemoveJobAdmissionWithJournal(ctx context.Context, id string, ifMatch int64, tenantID, oldClass, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) error {
	if ifMatch < 1 {
		return ErrPreconditionRequired
	}
	if tenantID == "" || oldClass == "" || mutationID == "" || len(journal) == 0 || journalTTL < time.Millisecond {
		return ErrBadInput
	}
	keys, err := jobAdmissionJournalKeys(id)
	if err != nil {
		return err
	}
	concurrencyKey, concurrencyEnabled, oldIdxKeys, err := s.jobExistingConcurrencyAndIndexes(ctx, keys[0])
	if err != nil {
		return err
	}
	keys = append(keys,
		concurrencyKey, JobConcurrencyQueuedIndexKey(), oldIdxKeys.prKey, oldIdxKeys.dedupeKey,
		oldIdxKeys.stateKey, oldIdxKeys.tenantKey, oldIdxKeys.repoKey, oldIdxKeys.poolKey,
	)
	_, err = s.pin.Run(ctx, ControlJobRemoveJournal,
		keys,
		[]any{id, ifMatch, tenantID, oldClass, s.nowMs(), mutationID, string(journal), journalTTL.Milliseconds(), lifecycle, concurrencyScriptFlag(concurrencyEnabled), oldIdxKeys.concGroupMember},
		s.writePin)
	return translateControl(err)
}

// RemoveJobAdmission atomically deletes a Job and releases its tenant admission counter.
func (s *EntityStore) RemoveJobAdmission(ctx context.Context, id string, ifMatch int64, tenantID, oldClass string) error {
	if ifMatch < 1 {
		return ErrPreconditionRequired
	}
	if tenantID == "" || oldClass == "" {
		return ErrBadInput
	}
	entKey, err := EntitySlotKey(domain.KindJob, id)
	if err != nil {
		return err
	}
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		return err
	}
	concurrencyKey, concurrencyEnabled, oldIdxKeys, err := s.jobExistingConcurrencyAndIndexes(ctx, entKey)
	if err != nil {
		return err
	}
	_, err = s.pin.Run(ctx, ControlJobRemove,
		[]string{
			entKey, idxKey, JobAdmissionCountersKey(), JobAdmissionMembersKey(),
			concurrencyKey, JobConcurrencyQueuedIndexKey(), oldIdxKeys.prKey, oldIdxKeys.dedupeKey,
			oldIdxKeys.stateKey, oldIdxKeys.tenantKey, oldIdxKeys.repoKey, oldIdxKeys.poolKey,
		},
		[]any{id, ifMatch, tenantID, oldClass, concurrencyScriptFlag(concurrencyEnabled), oldIdxKeys.concGroupMember},
		s.writePin)
	return translateControl(err)
}

// --- Auxiliary Control Plane Storage ---

// LoadRuleOrder returns the singleton RuleOrder JSON and its revision.
func (s *EntityStore) LoadRuleOrder(ctx context.Context) (json.RawMessage, int64, error) {
	return s.loadDoc(ctx, RuleOrderSlotKey())
}

// CreateRuleOrder initializes the singleton RuleOrder document (revision 1).
func (s *EntityStore) CreateRuleOrder(ctx context.Context, payload json.RawMessage) error {
	return s.createDoc(ctx, RuleOrderSlotKey(), RuleOrderIndexKey(), "order", payload)
}

// SaveRuleOrder updates the singleton RuleOrder document with If-Match CAS.
func (s *EntityStore) SaveRuleOrder(ctx context.Context, payload json.RawMessage, ifMatch int64) (int64, error) {
	if ifMatch < 1 {
		return 0, ErrPreconditionRequired
	}
	return s.saveDoc(ctx, RuleOrderSlotKey(), RuleOrderIndexKey(), "order", ifMatch, payload)
}

// RecordRuleVersion stores an immutable revision snapshot for ruleID.
func (s *EntityStore) RecordRuleVersion(ctx context.Context, ruleID string, rev int64, payload json.RawMessage) error {
	if err := checkID("rule", ruleID); err != nil {
		return err
	}
	verKey, err := RuleVersionKey(ruleID, rev)
	if err != nil {
		return err
	}
	idxKey, err := RuleVersionIndexKey(ruleID)
	if err != nil {
		return err
	}
	_, err = s.pin.Run(ctx, ControlRuleVersionPut,
		[]string{verKey, idxKey},
		[]any{s.nowMs(), rev, string(payload)},
		s.writePin)
	return translateControl(err)
}

// GetRuleVersion loads a single historical revision of ruleID.
func (s *EntityStore) GetRuleVersion(ctx context.Context, ruleID string, rev int64) (json.RawMessage, error) {
	if err := checkID("rule", ruleID); err != nil {
		return nil, err
	}
	verKey, err := RuleVersionKey(ruleID, rev)
	if err != nil {
		return nil, err
	}
	c, err := s.pin.Cmdable(ctx, verKey)
	if err != nil {
		return nil, err
	}
	val, err := c.HGet(ctx, verKey, "payload").Result()
	if errors.Is(err, redis.Nil) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("redisstore: get rule version %q rev %d: %w", ruleID, rev, err)
	}
	return json.RawMessage(val), nil
}

func scanBatchCount(limit int) (int64, error) {
	if limit < 1 || limit == math.MaxInt {
		return 0, ErrBadInput
	}
	return int64(limit + 1), nil
}

// ListRuleVersions returns historical revisions of ruleID in ascending revision order.
func (s *EntityStore) ListRuleVersions(ctx context.Context, ruleID, cursor string, limit int) ([]json.RawMessage, string, error) {
	batch, err := scanBatchCount(limit)
	if err != nil {
		return nil, "", err
	}
	minScore := "-inf"
	if cursor != "" {
		rev, err := strconv.ParseInt(cursor, 10, 64)
		if err != nil || rev < 1 {
			return nil, "", fmt.Errorf("%w: invalid rule version cursor %q", ErrBadInput, cursor)
		}
		minScore = "(" + strconv.FormatInt(rev, 10)
	}
	idxKey, err := RuleVersionIndexKey(ruleID)
	if err != nil {
		return nil, "", err
	}
	c, err := s.pin.Cmdable(ctx, idxKey)
	if err != nil {
		return nil, "", err
	}
	revs, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
		Key:     idxKey,
		Start:   minScore,
		Stop:    "+inf",
		ByScore: true,
		Count:   batch,
	}).Result()
	if err != nil {
		return nil, "", fmt.Errorf("redisstore: list rule versions %q: %w", ruleID, err)
	}
	items := make([]json.RawMessage, 0, min(limit, len(revs)))
	var next string
	var lastRev string
	for _, r := range revs {
		revNum, err := strconv.ParseInt(r, 10, 64)
		if err != nil {
			continue
		}
		raw, err := s.GetRuleVersion(ctx, ruleID, revNum)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, "", err
		}
		if len(items) == limit {
			next = lastRev
			break
		}
		items = append(items, raw)
		lastRev = r
	}
	return items, next, nil
}

// LoadSchema loads a stored schema document and revision for kind.
func (s *EntityStore) LoadSchema(ctx context.Context, kind domain.EntityKind) (json.RawMessage, int64, error) {
	docKey, err := SchemaDocKey(kind)
	if err != nil {
		return nil, 0, err
	}
	return s.loadDoc(ctx, docKey)
}

// CreateSchema stores a new schema document (If-None-Match: *).
func (s *EntityStore) CreateSchema(ctx context.Context, kind domain.EntityKind, payload json.RawMessage) error {
	docKey, err := SchemaDocKey(kind)
	if err != nil {
		return err
	}
	return s.createDoc(ctx, docKey, SchemaIndexKey(), string(kind), payload)
}

// SaveSchema updates an existing schema document with If-Match CAS.
func (s *EntityStore) SaveSchema(ctx context.Context, kind domain.EntityKind, payload json.RawMessage, ifMatch int64) (int64, error) {
	if ifMatch < 1 {
		return 0, ErrPreconditionRequired
	}
	docKey, err := SchemaDocKey(kind)
	if err != nil {
		return 0, err
	}
	return s.saveDoc(ctx, docKey, SchemaIndexKey(), string(kind), ifMatch, payload)
}

// RemoveSchema deletes a stored schema document with If-Match CAS.
func (s *EntityStore) RemoveSchema(ctx context.Context, kind domain.EntityKind, ifMatch int64) error {
	if ifMatch < 1 {
		return ErrPreconditionRequired
	}
	docKey, err := SchemaDocKey(kind)
	if err != nil {
		return err
	}
	return s.removeDoc(ctx, docKey, SchemaIndexKey(), string(kind), ifMatch)
}

type storedSyncProposal struct {
	Proposal domain.SyncProposal  `json:"proposal"`
	State    domain.ProposalState `json:"state"`
}

// CreateSyncProposal stores a new SyncProposal and its internal FSM state.
func (s *EntityStore) CreateSyncProposal(ctx context.Context, p domain.SyncProposal) error {
	docKey, err := SyncProposalDocKey(p.ID)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(storedSyncProposal{Proposal: p, State: p.State})
	if err != nil {
		return err
	}
	return s.createDoc(ctx, docKey, SyncProposalIndexKey(), p.ID, raw)
}

// LoadSyncProposal loads a SyncProposal with its persisted ProposalState and revision.
func (s *EntityStore) LoadSyncProposal(ctx context.Context, id string) (domain.SyncProposal, int64, error) {
	docKey, err := SyncProposalDocKey(id)
	if err != nil {
		return domain.SyncProposal{}, 0, err
	}
	raw, rev, err := s.loadDoc(ctx, docKey)
	if err != nil {
		return domain.SyncProposal{}, 0, err
	}
	var env storedSyncProposal
	if err := json.Unmarshal(raw, &env); err != nil {
		return domain.SyncProposal{}, 0, err
	}
	env.Proposal.State = env.State
	return env.Proposal, rev, nil
}

// SaveSyncProposal updates a SyncProposal with If-Match CAS.
func (s *EntityStore) SaveSyncProposal(ctx context.Context, p domain.SyncProposal, ifMatch int64) (int64, error) {
	if ifMatch < 1 {
		return 0, ErrPreconditionRequired
	}
	docKey, err := SyncProposalDocKey(p.ID)
	if err != nil {
		return 0, err
	}
	raw, err := json.Marshal(storedSyncProposal{Proposal: p, State: p.State})
	if err != nil {
		return 0, err
	}
	return s.saveDoc(ctx, docKey, SyncProposalIndexKey(), p.ID, ifMatch, raw)
}

type configRevisionDocument struct {
	Kind        string `json:"kind"`
	ImportToken string `json:"import_token,omitempty"`
}

// LoadConfigRevision returns the stored ConfigBundle revision and import-saga ownership token, or ErrNotFound.
func (s *EntityStore) LoadConfigRevision(ctx context.Context) (int64, string, error) {
	raw, rev, err := s.loadDoc(ctx, ConfigRevisionKey())
	if err != nil {
		return 0, "", err
	}
	var doc configRevisionDocument
	if err := json.Unmarshal(raw, &doc); err != nil {
		return 0, "", fmt.Errorf("redisstore: decode config revision: %w", err)
	}
	return rev, doc.ImportToken, nil
}

// InitConfigRevision creates the ConfigBundle revision record at revision 1.
func (s *EntityStore) InitConfigRevision(ctx context.Context) error {
	return s.createDoc(ctx, ConfigRevisionKey(), ConfigRevisionIndexKey(), "rev", json.RawMessage(`{"kind":"config_revision"}`))
}

// BumpConfigRevision atomically advances ConfigBundle revision from ifMatch to ifMatch+1.
// importToken records which import saga performed the bump so Phase-2 recovery
// cannot mistake a concurrent writer's revision for its own partial write.
func (s *EntityStore) BumpConfigRevision(ctx context.Context, ifMatch int64, importToken string) (int64, error) {
	if ifMatch < 1 {
		return 0, ErrPreconditionRequired
	}
	raw, err := json.Marshal(configRevisionDocument{Kind: "config_revision", ImportToken: importToken})
	if err != nil {
		return 0, err
	}
	return s.saveDoc(ctx, ConfigRevisionKey(), ConfigRevisionIndexKey(), "rev", ifMatch, raw)
}

// --- Pool & Budget Projections ---

// SyncPoolSystem atomically projects the dispatch-admission view of a System
// into its pool slot. The control plane uses this complete projection so offer_attempt can compare and act
// against the same admission facts the scheduler used.
func (s *EntityStore) SyncPoolSystem(ctx context.Context, sys domain.System, entityRev int64) error {
	key, err := PoolSystemKey(sys.PoolID, sys.ID)
	if err != nil {
		return err
	}
	if sys.Status == "" || entityRev < 1 || sys.MaxConcurrency < 1 || sys.Resources.CPUMillis < 1 || sys.Resources.MemoryBytes < 1 {
		return ErrBadInput
	}
	disk := int64(0)
	if sys.Resources.DiskBytes != nil {
		if *sys.Resources.DiskBytes < 0 {
			return ErrBadInput
		}
		disk = *sys.Resources.DiskBytes
	}
	args := make([]any, 0, 10+len(sys.HandoffModes)+len(sys.SupportedIsolation)+len(sys.Capabilities))
	args = append(args, string(sys.Status), entityRev, sys.MaxConcurrency, sys.Resources.CPUMillis, sys.Resources.MemoryBytes, disk, len(sys.HandoffModes))
	for _, mode := range sys.HandoffModes {
		if mode == "" {
			return ErrBadInput
		}
		args = append(args, string(mode))
	}
	args = append(args, len(sys.SupportedIsolation))
	for _, isolation := range sys.SupportedIsolation {
		if isolation == "" {
			return ErrBadInput
		}
		args = append(args, isolation)
	}
	args = append(args, len(sys.Capabilities))
	for _, capability := range sys.Capabilities {
		if capability == "" {
			return ErrBadInput
		}
		args = append(args, capability)
	}
	_, err = s.pin.Run(ctx, ControlPoolSyncSys, []string{key}, args, s.writePin)
	return translateControl(err)
}

// ReserveBudget atomically reserves estimated units against {bud:<bid>}.
// The caller's validated absolute expiresAtMs is authoritative: translate it
// to the script's relative TTL on the store clock so the stored expiry is
// exactly that value instead of an independently derived one.
func (s *EntityStore) ReserveBudget(ctx context.Context, budgetID, reservationID string, estimatedUnits, expiresAtMs int64) (int64, int64, error) {
	if estimatedUnits < 1 || estimatedUnits > 1<<53-1 {
		return 0, 0, ErrBadEstimate
	}
	if reservationID == "" || expiresAtMs < 1 {
		return 0, 0, ErrBadInput
	}
	keys, err := budgetKeys(budgetID)
	if err != nil {
		return 0, 0, err
	}
	nowMs := s.nowMs()
	ttlMs := expiresAtMs - nowMs
	if ttlMs < 1 {
		return 0, 0, ErrBadInput
	}
	reply, err := s.pin.Run(ctx, BudgetReserve, keys[:], []any{nowMs, ttlMs, reservationID, estimatedUnits}, s.writePin)
	if err != nil {
		return 0, 0, translateControl(err)
	}
	reserved, err := int64At(reply, 0)
	if err != nil {
		return 0, 0, err
	}
	remaining, err := int64At(reply, 1)
	if err != nil {
		return 0, 0, err
	}
	return reserved, remaining, nil
}

// ReleaseBudget idempotently releases a live reservation and reports whether
// one existed. A false result is not an error: crash recovery can safely retry.
func (s *EntityStore) ReleaseBudget(ctx context.Context, budgetID, reservationID string) (bool, error) {
	if reservationID == "" {
		return false, ErrBadInput
	}
	keys, err := budgetKeys(budgetID)
	if err != nil {
		return false, err
	}
	reply, err := s.pin.Run(ctx, BudgetRelease, keys[:], []any{reservationID}, s.writePin)
	if err != nil {
		return false, translateControl(err)
	}
	released, err := int64Reply(reply)
	return released == 1, err
}

// SettleBudget converts a reservation into actual spend. The returned applied
// flag is false for an idempotent replay already present in the settled hash.
func (s *EntityStore) SettleBudget(ctx context.Context, budgetID, reservationID string, actualUnits int64) (bool, int64, error) {
	if actualUnits < 0 || actualUnits > 1<<53-1 {
		return false, 0, ErrBadActual
	}
	if reservationID == "" {
		return false, 0, ErrBadInput
	}
	keys, err := budgetKeys(budgetID)
	if err != nil {
		return false, 0, err
	}
	reply, err := s.pin.Run(ctx, BudgetSettle, keys[:], []any{reservationID, actualUnits}, s.writePin)
	if err != nil {
		return false, 0, translateControl(err)
	}
	applied, err := int64At(reply, 0)
	if err != nil {
		return false, 0, err
	}
	spent, err := int64At(reply, 2)
	if err != nil {
		return false, 0, err
	}
	return applied == 1, spent, nil
}

// SyncBudgetLimit projects a Budget's limit into {bud:<bid>}.
func (s *EntityStore) SyncBudgetLimit(ctx context.Context, budgetID string, limit, entityRev int64) error {
	key, err := BudgetKey(budgetID)
	if err != nil {
		return err
	}
	if limit < 1 || entityRev < 1 {
		return ErrBadInput
	}
	_, err = s.pin.Run(ctx, ControlBudgetSync, []string{key}, []any{limit, entityRev}, s.writePin)
	return translateControl(err)
}

// MarkPoolJobMeta records the Phase 2 job marker {pool:<pid>}:job:<jid>:meta.
func (s *EntityStore) MarkPoolJobMeta(ctx context.Context, poolID, jobID string) error {
	key, err := PoolJobMetaKey(poolID, jobID)
	if err != nil {
		return err
	}
	_, err = s.pin.Run(ctx, ControlPoolJobMeta, []string{key}, []any{s.nowMs(), jobID}, s.writePin)
	return translateControl(err)
}

// HasPoolJobMeta reports whether {pool:<pid>}:job:<jid>:meta exists.
func (s *EntityStore) HasPoolJobMeta(ctx context.Context, poolID, jobID string) (bool, error) {
	key, err := PoolJobMetaKey(poolID, jobID)
	if err != nil {
		return false, err
	}
	c, err := s.pin.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	n, err := c.Exists(ctx, key).Result()
	if err != nil {
		return false, fmt.Errorf("redisstore: exists %q: %w", key, err)
	}
	return n > 0, nil
}
