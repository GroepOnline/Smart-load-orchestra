package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func entityJournalKeys(kind domain.EntityKind, id string) (entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey string, err error) {
	if entKey, err = EntitySlotKey(kind, id); err != nil {
		return "", "", "", "", "", "", err
	}
	if idxKey, err = EntityIndexKey(kind); err != nil {
		return "", "", "", "", "", "", err
	}
	if itemsKey, err = EntityOutboxItemsKey(kind); err != nil {
		return "", "", "", "", "", "", err
	}
	if pendingKey, err = EntityOutboxPendingKey(kind); err != nil {
		return "", "", "", "", "", "", err
	}
	if expiresKey, err = EntityOutboxExpiresKey(kind); err != nil {
		return "", "", "", "", "", "", err
	}
	if metaKey, err = EntityOutboxMetaKey(kind); err != nil {
		return "", "", "", "", "", "", err
	}
	return entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, nil
}

// SaveWithJournal atomically updates an entity and writes its same-slot mutation journal.
func (s *journalProjectionStore) SaveWithJournal(ctx context.Context, kind domain.EntityKind, payload json.RawMessage, ifMatch int64, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) (int64, error) {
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
	entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, err := entityJournalKeys(kind, id)
	if err != nil {
		return 0, err
	}
	stamped, err := stampPayloadRevision(payload, ifMatch+1)
	if err != nil {
		return 0, err
	}
	if kind == domain.KindApproval {
		return s.store.saveApprovalDocWithJournal(ctx, entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, id, ifMatch, stamped, mutationID, journal, journalTTL, lifecycle)
	}
	if kind == domain.KindEvent {
		return s.store.saveEventDocWithJournal(ctx, entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, id, ifMatch, stamped, mutationID, journal, journalTTL, lifecycle)
	}
	if kind == domain.KindEventTrigger {
		return s.store.saveEventTriggerDocWithJournal(ctx, entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, id, ifMatch, stamped, mutationID, journal, journalTTL, lifecycle)
	}
	if kind == domain.KindAttempt {
		return s.store.saveAttemptDocWithJournal(ctx, entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, id, ifMatch, stamped, mutationID, journal, journalTTL, lifecycle)
	}
	reply, err := s.store.pin.Run(ctx, ControlEntitySaveJournal,
		[]string{entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey},
		[]any{s.store.nowMs(), id, ifMatch, string(stamped), mutationID, string(journal), journalTTL.Milliseconds(), lifecycle},
		s.store.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
}

// RemoveWithJournal atomically deletes an entity and writes its same-slot mutation journal.
func (s *journalProjectionStore) RemoveWithJournal(ctx context.Context, kind domain.EntityKind, id string, ifMatch int64, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) error {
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
	if kind == domain.KindApproval {
		return s.store.removeApprovalDocWithJournal(ctx, entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, id, ifMatch, mutationID, journal, journalTTL, lifecycle)
	}
	if kind == domain.KindEvent {
		return s.store.removeEventDocWithJournal(ctx, entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, id, ifMatch, mutationID, journal, journalTTL, lifecycle)
	}
	if kind == domain.KindEventTrigger {
		return s.store.removeEventTriggerDocWithJournal(ctx, entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, id, ifMatch, mutationID, journal, journalTTL, lifecycle)
	}
	if kind == domain.KindAttempt {
		return s.store.removeAttemptDocWithJournal(ctx, entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, id, ifMatch, mutationID, journal, journalTTL, lifecycle)
	}
	_, err = s.store.pin.Run(ctx, ControlEntityRemoveJournal,
		[]string{entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey},
		[]any{id, ifMatch, s.store.nowMs(), mutationID, string(journal), journalTTL.Milliseconds(), lifecycle},
		s.store.writePin)
	return translateControl(err)
}

// LoadEntityJournal loads a same-kind-slot mutation journal by deterministic mutation id.
func (s *journalProjectionStore) LoadEntityJournal(ctx context.Context, kind domain.EntityKind, mutationID string) (json.RawMessage, error) {
	if mutationID == "" {
		return nil, ErrBadInput
	}
	itemsKey, err := EntityOutboxItemsKey(kind)
	if err != nil {
		return nil, err
	}
	c, err := s.store.pin.Cmdable(ctx, itemsKey)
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
func (s *journalProjectionStore) EntityJournalPending(ctx context.Context, kind domain.EntityKind, mutationID string) (bool, error) {
	if mutationID == "" {
		return false, ErrBadInput
	}
	pendingKey, err := EntityOutboxPendingKey(kind)
	if err != nil {
		return false, err
	}
	c, err := s.store.pin.Cmdable(ctx, pendingKey)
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
func (s *journalProjectionStore) PendingEntityJournals(ctx context.Context, kind domain.EntityKind, limit int) ([]EntityJournalEntry, error) {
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
	c, err := s.store.pin.Cmdable(ctx, pendingKey)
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
func (s *journalProjectionStore) QuarantineEntityJournal(ctx context.Context, kind domain.EntityKind, mutationID string) error {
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
	_, err = s.store.pin.Run(ctx, EntityJournalQuarantine,
		[]string{itemsKey, pendingKey, expiresKey, quarantineKey},
		[]any{mutationID, s.store.nowMs()},
		s.store.writePin)
	return translateControl(err)
}

// CompleteEntityJournal marks a mutation journal published while retaining it for recovery.
func (s *journalProjectionStore) CompleteEntityJournal(ctx context.Context, kind domain.EntityKind, mutationID string) error {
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
	_, err = s.store.pin.Run(ctx, EntityJournalComplete,
		[]string{itemsKey, pendingKey, expiresKey},
		[]any{mutationID},
		s.store.writePin)
	return translateControl(err)
}

// ReapEntityJournals deletes expired mutation journals for one entity kind.
func (s *journalProjectionStore) ReapEntityJournals(ctx context.Context, kind domain.EntityKind, limit int) (int64, error) {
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
	reply, err := s.store.pin.Run(ctx, EntityJournalReap,
		[]string{itemsKey, pendingKey, expiresKey},
		[]any{s.store.nowMs(), limit},
		s.store.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
}
