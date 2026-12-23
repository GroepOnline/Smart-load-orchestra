package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type mutationJournalEntityStore interface {
	SaveWithJournal(ctx context.Context, kind domain.EntityKind, payload json.RawMessage, ifMatch int64, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) (int64, error)
	RemoveWithJournal(ctx context.Context, kind domain.EntityKind, id string, ifMatch int64, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) error
	LoadEntityJournal(ctx context.Context, kind domain.EntityKind, mutationID string) (json.RawMessage, error)
	EntityJournalPending(ctx context.Context, kind domain.EntityKind, mutationID string) (bool, error)
	PendingEntityJournals(ctx context.Context, kind domain.EntityKind, limit int) ([]redisstore.EntityJournalEntry, error)
	QuarantineEntityJournal(ctx context.Context, kind domain.EntityKind, mutationID string) error
	CompleteEntityJournal(ctx context.Context, kind domain.EntityKind, mutationID string) error
	ReapEntityJournals(ctx context.Context, kind domain.EntityKind, limit int) (int64, error)
}

type entityMutationJournal struct {
	Version         int             `json:"version"`
	MutationID      string          `json:"mutation_id"`
	Op              string          `json:"op"`
	Kind            string          `json:"kind"`
	EntityID        string          `json:"entity_id"`
	PrevRevision    int64           `json:"prev_revision"`
	NextRevision    int64           `json:"next_revision,omitempty"`
	PreviousPayload json.RawMessage `json:"previous_payload,omitempty"`
	ResponsePayload json.RawMessage `json:"response_payload,omitempty"`
	Lifecycle       string          `json:"lifecycle,omitempty"`
	Event           domain.Event    `json:"event"`
}

func mutationEventID(opts MutateOptions, op string, kind domain.EntityKind, id string, revision int64, payload any) (string, error) {
	opScoped := fmt.Sprintf("%s:%s:ifmatch:%d", op, kind, revision)
	hash, err := canonicalRequestHash(opScoped, id, payload)
	if err != nil {
		return "", err
	}
	return deterministicEventID("control-entity-mutation-v1", idempotencyTenant(opts), opScoped, id, hash), nil
}

func (s *Service) newMutationEvent(eventType, routingKey string, data map[string]any) (domain.Event, error) {
	id, err := s.deps.IDs.NewEntityID(domain.KindEvent)
	if err != nil {
		return domain.Event{}, err
	}
	return s.newEventWithID(id, eventType, routingKey, nil, nil, data), nil
}

func mutationJournalStore(s *Service) (mutationJournalEntityStore, error) {
	store, ok := s.deps.Entities.(mutationJournalEntityStore)
	if !ok {
		return nil, fmt.Errorf("control: entity store does not support mutation journals")
	}
	return store, nil
}

func buildEntityMutationJournal(mutationID, op string, kind domain.EntityKind, id string, prevRev, nextRev int64, prevRaw, responseRaw json.RawMessage, lifecycle string, ev domain.Event) (json.RawMessage, error) {
	journal := entityMutationJournal{
		Version:         1,
		MutationID:      mutationID,
		Op:              op,
		Kind:            string(kind),
		EntityID:        id,
		PrevRevision:    prevRev,
		NextRevision:    nextRev,
		PreviousPayload: append(json.RawMessage(nil), prevRaw...),
		ResponsePayload: append(json.RawMessage(nil), responseRaw...),
		Lifecycle:       lifecycle,
		Event:           ev,
	}
	raw, err := json.Marshal(journal)
	if err != nil {
		return nil, err
	}
	return raw, nil
}

func loadEntityMutationJournal(ctx context.Context, s *Service, kind domain.EntityKind, mutationID string) (entityMutationJournal, bool, error) {
	store, err := mutationJournalStore(s)
	if err != nil {
		return entityMutationJournal{}, false, err
	}
	raw, err := store.LoadEntityJournal(ctx, kind, mutationID)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			return entityMutationJournal{}, false, nil
		}
		return entityMutationJournal{}, false, translateError(err)
	}
	var journal entityMutationJournal
	if err := json.Unmarshal(raw, &journal); err != nil {
		return entityMutationJournal{}, false, fmt.Errorf("control: decode mutation journal %q: %w", mutationID, err)
	}
	if journal.Version != 1 || journal.MutationID != mutationID || journal.Kind != string(kind) || journal.Event.ID == "" {
		return entityMutationJournal{}, false, fmt.Errorf("control: malformed mutation journal %q", mutationID)
	}
	return journal, true, nil
}

type jobMutationJournalStore interface {
	EntityJournalPending(ctx context.Context, kind domain.EntityKind, mutationID string) (bool, error)
	SaveJobAdmissionWithJournal(ctx context.Context, payload json.RawMessage, ifMatch int64, tenantID, oldClass, newClass, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) (int64, error)
	RemoveJobAdmissionWithJournal(ctx context.Context, id string, ifMatch int64, tenantID, oldClass, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) error
	CompleteEntityJournal(ctx context.Context, kind domain.EntityKind, mutationID string) error
}

func jobMutationStore(s *Service) (jobMutationJournalStore, error) {
	store, ok := s.deps.Aux.(jobMutationJournalStore)
	if !ok {
		return nil, fmt.Errorf("control: aux store does not support job mutation journals")
	}
	return store, nil
}

func executeJobPutMutation(ctx context.Context, s *Service, id string, ifMatch, curRev int64, prevRaw, raw json.RawMessage, mutationID, lifecycle string, prev, next domain.Job) (domain.Job, int64, error) {
	var zero domain.Job
	store, err := jobMutationStore(s)
	if err != nil {
		return zero, 0, err
	}
	nextRev := curRev + 1
	ev, err := s.newMutationEvent("job.updated", id, map[string]any{"id": id, "revision": nextRev})
	if err != nil {
		return zero, 0, err
	}
	journal, err := buildEntityMutationJournal(mutationID, "put", domain.KindJob, id, curRev, nextRev, prevRaw, raw, lifecycle, ev)
	if err != nil {
		return zero, 0, err
	}
	if next.State == domain.JobCancelled {
		// See persistAdmittedJob: the pending cross-plane obligation must exist before
		// the terminal control mutation can commit.
		if err := s.enqueuePendingCancellationPropagation(ctx, prev); err != nil {
			return zero, 0, err
		}
	}
	newRev, err := store.SaveJobAdmissionWithJournal(ctx, raw, ifMatch, next.TenantID, jobAdmissionClass(prev.State), jobAdmissionClass(next.State), mutationID, journal, s.cfg.MutationJournalTTL, lifecycle)
	if err != nil {
		if errors.Is(err, redisstore.ErrRevisionMismatch) || errors.Is(err, redisstore.ErrNotFound) {
			if recovered, rev, ok, recErr := recoverPutMutation[domain.Job](ctx, s, domain.KindJob, id, mutationID, nil); ok || recErr != nil {
				return recovered, rev, recErr
			}
		}
		return zero, 0, translateError(err)
	}
	if next.State == domain.JobCancelled {
		s.activateCommittedCancellation(ctx, next)
	}
	if err := publishJournalEvent(ctx, s, store, domain.KindJob, entityMutationJournal{MutationID: mutationID, Event: ev}); err != nil {
		return zero, 0, err
	}
	return next, newRev, nil
}

func executeJobDeleteMutation(ctx context.Context, s *Service, id string, ifMatch, curRev int64, prevRaw json.RawMessage, mutationID, lifecycle string, prev domain.Job) error {
	store, err := jobMutationStore(s)
	if err != nil {
		return err
	}
	ev, err := s.newMutationEvent("job.deleted", id, map[string]any{"id": id})
	if err != nil {
		return err
	}
	journal, err := buildEntityMutationJournal(mutationID, "delete", domain.KindJob, id, curRev, 0, prevRaw, nil, lifecycle, ev)
	if err != nil {
		return err
	}
	if err := store.RemoveJobAdmissionWithJournal(ctx, id, ifMatch, prev.TenantID, jobAdmissionClass(prev.State), mutationID, journal, s.cfg.MutationJournalTTL, lifecycle); err != nil {
		if errors.Is(err, redisstore.ErrRevisionMismatch) || errors.Is(err, redisstore.ErrNotFound) {
			if ok, recErr := recoverDeleteMutation(ctx, s, domain.KindJob, id, mutationID, nil); ok || recErr != nil {
				return recErr
			}
		}
		return translateError(err)
	}
	return publishJournalEvent(ctx, s, store, domain.KindJob, entityMutationJournal{MutationID: mutationID, Event: ev})
}

func executePutMutation[T any](ctx context.Context, s *Service, kind domain.EntityKind, id string, ifMatch, curRev int64, prevRaw, raw json.RawMessage, mutationID, lifecycle string, prev, mutationNext T, afterSave func(ctx context.Context, prev, next T) error) (T, int64, error) {
	var zero T
	if afterSave != nil {
		if err := requireJournalableMutation(kind, "put"); err != nil {
			return zero, 0, err
		}
	}
	store, err := mutationJournalStore(s)
	if err != nil {
		return zero, 0, err
	}
	nextRev := curRev + 1
	ev, err := s.newMutationEvent(string(kind)+".updated", id, map[string]any{"id": id, "revision": nextRev})
	if err != nil {
		return zero, 0, err
	}
	journal, err := buildEntityMutationJournal(mutationID, "put", kind, id, curRev, nextRev, prevRaw, raw, lifecycle, ev)
	if err != nil {
		return zero, 0, err
	}
	newRev, err := store.SaveWithJournal(ctx, kind, raw, ifMatch, mutationID, journal, s.cfg.MutationJournalTTL, lifecycle)
	if err != nil {
		if errors.Is(err, redisstore.ErrRevisionMismatch) || errors.Is(err, redisstore.ErrNotFound) {
			if recovered, rev, ok, recErr := recoverPutMutation(ctx, s, kind, id, mutationID, afterSave); ok || recErr != nil {
				return recovered, rev, recErr
			}
		}
		return zero, 0, translateError(err)
	}
	if afterSave != nil {
		if err := afterSave(ctx, prev, mutationNext); err != nil {
			return zero, 0, err
		}
	}
	if err := publishJournalEvent(ctx, s, store, kind, entityMutationJournal{MutationID: mutationID, Event: ev}); err != nil {
		return zero, 0, err
	}
	return mutationNext, newRev, nil
}

func executeDeleteMutation(ctx context.Context, s *Service, kind domain.EntityKind, id string, ifMatch, curRev int64, prevRaw json.RawMessage, mutationID, lifecycle string, afterDelete func(context.Context, json.RawMessage) error) error {
	if afterDelete != nil {
		if err := requireJournalableMutation(kind, "delete"); err != nil {
			return err
		}
	}
	store, err := mutationJournalStore(s)
	if err != nil {
		return err
	}
	ev, err := s.newMutationEvent(string(kind)+".deleted", id, map[string]any{"id": id})
	if err != nil {
		return err
	}
	journal, err := buildEntityMutationJournal(mutationID, "delete", kind, id, curRev, 0, prevRaw, nil, lifecycle, ev)
	if err != nil {
		return err
	}
	if err := store.RemoveWithJournal(ctx, kind, id, ifMatch, mutationID, journal, s.cfg.MutationJournalTTL, lifecycle); err != nil {
		if errors.Is(err, redisstore.ErrRevisionMismatch) || errors.Is(err, redisstore.ErrNotFound) {
			if ok, recErr := recoverDeleteMutation(ctx, s, kind, id, mutationID, afterDelete); ok || recErr != nil {
				return recErr
			}
		}
		return translateError(err)
	}
	if afterDelete != nil {
		if err := afterDelete(ctx, prevRaw); err != nil {
			return err
		}
	}
	return publishJournalEvent(ctx, s, store, kind, entityMutationJournal{MutationID: mutationID, Event: ev})
}

func publishJournalEvent(ctx context.Context, s *Service, store interface {
	EntityJournalPending(context.Context, domain.EntityKind, string) (bool, error)
	CompleteEntityJournal(context.Context, domain.EntityKind, string) error
}, kind domain.EntityKind, journal entityMutationJournal) error {
	pending, err := store.EntityJournalPending(ctx, kind, journal.MutationID)
	if err != nil {
		return translateError(err)
	}
	if !pending {
		return nil
	}
	if err := s.appendEvent(ctx, journal.Event); err != nil {
		return err
	}
	return translateError(store.CompleteEntityJournal(ctx, kind, journal.MutationID))
}

// journalProjectionIsCurrent reports whether the journaled mutation still
// describes the live entity. A later put (higher revision) or a delete
// supersedes it: replaying the stale post-commit projection would roll live
// projections back to the journaled payload.
func journalProjectionIsCurrent(ctx context.Context, s *Service, kind domain.EntityKind, id, op string, nextRev int64, lifecycle string) (bool, error) {
	_, curRev, currentLifecycle, err := s.deps.Entities.LoadWithLifecycle(ctx, kind, id)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			if op != "delete" {
				return false, nil
			}
			if lifecycle == "" {
				return true, nil
			}
			persistentLifecycle, lifeErr := s.deps.Entities.LoadLifecycle(ctx, kind, id)
			if errors.Is(lifeErr, redisstore.ErrNotFound) {
				return false, nil
			}
			if lifeErr != nil {
				return false, translateError(lifeErr)
			}
			return persistentLifecycle == lifecycle, nil
		}
		return false, translateError(err)
	}
	if op != "put" || curRev != nextRev {
		return false, nil
	}
	return lifecycle == "" || currentLifecycle == lifecycle, nil
}

var (
	systemPutProjection    = projectionKey{op: "put", kind: domain.KindSystem}
	systemDeleteProjection = projectionKey{op: "delete", kind: domain.KindSystem}
	budgetPutProjection    = projectionKey{op: "put", kind: domain.KindBudget}
	leaseDeleteProjection  = projectionKey{op: "delete", kind: domain.KindExclusiveLease}
	// Rule put records an immutable revision snapshot (RecordRuleVersion); the
	// snapshot is idempotent for an identical payload and refuses a different
	// one, so replaying it is safe and cannot overwrite history.
	rulePutProjection = projectionKey{op: "put", kind: domain.KindRule}
)

// projectionKey identifies the post-commit effect one journal entry records.
type projectionKey struct {
	op   string
	kind domain.EntityKind
}

func projectionOf(journal entityMutationJournal) projectionKey {
	return projectionKey{op: journal.Op, kind: domain.EntityKind(journal.Kind)}
}

// journalProjectionPayloadValid rejects a structurally valid journal whose
// projection payload cannot be decoded, so one corrupt entry cannot starve the
// rest of a maintenance batch.
//
// It reports true for a journaled kind+op that owes no post-commit effect: there is
// nothing to replay, so nothing can be stale.
func journalProjectionPayloadValid(journal entityMutationJournal) bool {
	return projectionPayloadDecodable(journal) || !journalNeedsReplay(domain.EntityKind(journal.Kind), journal.Op)
}

func projectionPayloadDecodable(journal entityMutationJournal) bool {
	switch projectionOf(journal) {
	case systemPutProjection:
		var prev, next domain.System
		return json.Unmarshal(journal.PreviousPayload, &prev) == nil && json.Unmarshal(journal.ResponsePayload, &next) == nil
	case systemDeleteProjection:
		var prev domain.System
		return json.Unmarshal(journal.PreviousPayload, &prev) == nil
	case budgetPutProjection:
		var next domain.Budget
		return json.Unmarshal(journal.ResponsePayload, &next) == nil
	case leaseDeleteProjection:
		var prev domain.ExclusiveLease
		return json.Unmarshal(journal.PreviousPayload, &prev) == nil
	case rulePutProjection:
		var next domain.Rule
		return json.Unmarshal(journal.ResponsePayload, &next) == nil
	default:
		return false
	}
}

// mutationJournalProjections is the closed set of mutations whose post-commit
// effect is journaled, and therefore replayable. A mutation whose effect is not
// in this table must not write a journal: the journal is the only record that an
// effect is owed, so recording one with no way to replay it would claim a
// recovery guarantee that does not exist.
var mutationJournalProjections = map[projectionKey]bool{
	systemPutProjection:    true,
	systemDeleteProjection: true,
	budgetPutProjection:    true,
	leaseDeleteProjection:  true,
	rulePutProjection:      true,
}

// requireJournalableMutation fails closed for a kind+op that has no written
// replay path. It is the guard that keeps the three-case replay below from
// silently becoming the truth: adding a post-commit hook for a new kind without
// adding its replay fails here, at the mutation, instead of after a crash.
func requireJournalableMutation(kind domain.EntityKind, op string) error {
	if !mutationJournalProjections[projectionKey{op: op, kind: kind}] {
		return fmt.Errorf("control: %s %s has a post-commit effect with no mutation journal replay; refusing to claim recovery", op, kind)
	}
	return nil
}

// journalNeedsReplay reports whether a kind+op owes a post-commit effect that the
// journal must replay. A kind that is not in the table owes none: its journal
// records only that the entity was written, the event id derives from the mutation
// fingerprint, and the outbox append is idempotent, so a crash between commit and
// ack is covered by the outbox itself.
func journalNeedsReplay(kind domain.EntityKind, op string) bool {
	return mutationJournalProjections[projectionKey{op: op, kind: kind}]
}

// journalReplaySurvivesSupersede reports whether a post-commit effect remains
// required even after a later mutation superseded the journaled live state.
// Rule revision snapshots are immutable history that must be recorded for
// rollback, and a superseded system put that changed PoolID still owes the
// revision-fenced decommission of the previous pool projection.
func journalReplaySurvivesSupersede(kind domain.EntityKind, op string) bool {
	key := projectionKey{op: op, kind: kind}
	return key == rulePutProjection || key == systemPutProjection
}

// replayHook runs a post-commit hook when the kind+op actually has a replayable
// effect and either the live state still matches the journal or the effect is
// immutable history that must survive supersession. Extracted so the recovery
// paths stay within the cyclomatic budget.
func replayHook(fn func() error, current bool, kind domain.EntityKind, op string) error {
	if fn == nil || !journalNeedsReplay(kind, op) || (!current && !journalReplaySurvivesSupersede(kind, op)) {
		return nil
	}
	return fn()
}

// replayMutationProjection reapplies the post-commit side effect recorded by a
// journal during maintenance replay. It mirrors the projections installed by
// the inline mutation path via the same named Service methods. When current is
// false, only effects that survive supersession (such as old-pool decommission
// on a pool reassignment or immutable rule history) are applied.
func replayMutationProjection(ctx context.Context, s *Service, journal entityMutationJournal, current bool) error {
	switch projectionOf(journal) {
	case systemPutProjection:
		var prev, next domain.System
		if err := json.Unmarshal(journal.PreviousPayload, &prev); err != nil {
			return fmt.Errorf("control: decode journaled previous system %q: %w", journal.EntityID, err)
		}
		if err := json.Unmarshal(journal.ResponsePayload, &next); err != nil {
			return fmt.Errorf("control: decode journaled system %q: %w", journal.EntityID, err)
		}
		if !current {
			if prev.PoolID != "" && prev.PoolID != next.PoolID {
				return s.syncDecommissionedPoolProjection(ctx, prev, next.Revision)
			}
			return nil
		}
		return s.syncUpdatedSystemProjection(ctx, prev, next)
	case systemDeleteProjection:
		var prev domain.System
		if err := json.Unmarshal(journal.PreviousPayload, &prev); err != nil {
			return fmt.Errorf("control: decode journaled deleted system %q: %w", journal.EntityID, err)
		}
		return s.syncDeletedSystemProjection(ctx, prev)
	case budgetPutProjection:
		var next domain.Budget
		if err := json.Unmarshal(journal.ResponsePayload, &next); err != nil {
			return fmt.Errorf("control: decode journaled budget %q: %w", journal.EntityID, err)
		}
		return s.syncBudgetProjection(ctx, next)
	case leaseDeleteProjection:
		var prev domain.ExclusiveLease
		if err := json.Unmarshal(journal.PreviousPayload, &prev); err != nil {
			return fmt.Errorf("control: decode journaled lease %q: %w", journal.EntityID, err)
		}
		return s.releaseLeaseProjection(ctx, prev)
	case rulePutProjection:
		var next domain.Rule
		if err := json.Unmarshal(journal.ResponsePayload, &next); err != nil {
			return fmt.Errorf("control: decode journaled rule %q: %w", journal.EntityID, err)
		}
		return s.recordRuleProjection(ctx, next)
	default:
		return fmt.Errorf("control: %s %s journal has no replay path", journal.Op, journal.Kind)
	}
}

func maybeRecoverPutMutation[T any](ctx context.Context, s *Service, kind domain.EntityKind, id, mutationID string, dryRun bool, afterSave func(ctx context.Context, prev, next T) error) (T, int64, bool, error) {
	var zero T
	if dryRun {
		return zero, 0, false, nil
	}
	recovered, rev, ok, err := recoverPutMutation(ctx, s, kind, id, mutationID, afterSave)
	if !ok && err == nil {
		return zero, 0, false, nil
	}
	return recovered, rev, true, err
}

func decodePutJournalPayloads[T any](kind domain.EntityKind, id string, journal entityMutationJournal) (T, T, error) {
	var prev, next T
	if len(journal.PreviousPayload) > 0 {
		if err := json.Unmarshal(journal.PreviousPayload, &prev); err != nil {
			return prev, next, fmt.Errorf("control: decode journaled previous %s/%s: %w", kind, id, err)
		}
	}
	if err := json.Unmarshal(journal.ResponsePayload, &next); err != nil {
		return prev, next, fmt.Errorf("control: decode journaled response %s/%s: %w", kind, id, err)
	}
	return prev, next, nil
}

func recoverPutMutation[T any](ctx context.Context, s *Service, kind domain.EntityKind, id, mutationID string, afterSave func(ctx context.Context, prev, next T) error) (T, int64, bool, error) {
	var zero T
	store, err := mutationJournalStore(s)
	if err != nil {
		return zero, 0, false, err
	}
	journal, ok, err := loadEntityMutationJournal(ctx, s, kind, mutationID)
	if err != nil || !ok {
		return zero, 0, ok, err
	}
	if journal.Op != "put" || journal.EntityID != id || len(journal.ResponsePayload) == 0 {
		return zero, 0, true, fmt.Errorf("control: mutation journal %q does not match put %s/%s", mutationID, kind, id)
	}
	prev, next, err := decodePutJournalPayloads[T](kind, id, journal)
	if err != nil {
		return zero, 0, true, err
	}
	pending, err := store.EntityJournalPending(ctx, kind, mutationID)
	if err != nil {
		return zero, 0, true, translateError(err)
	}
	if !pending {
		return next, journal.NextRevision, true, nil
	}
	current, err := journalProjectionIsCurrent(ctx, s, kind, id, journal.Op, journal.NextRevision, journal.Lifecycle)
	if err != nil {
		return zero, 0, true, err
	}
	if err := replayHook(func() error { return afterSave(ctx, prev, next) }, current, kind, journal.Op); err != nil {
		return zero, 0, true, err
	}
	if err := publishJournalEvent(ctx, s, store, kind, journal); err != nil {
		return zero, 0, true, err
	}
	return next, journal.NextRevision, true, nil
}

func recoverDeleteMutation(ctx context.Context, s *Service, kind domain.EntityKind, id, mutationID string, afterDelete func(context.Context, json.RawMessage) error) (bool, error) {
	journal, ok, err := loadEntityMutationJournal(ctx, s, kind, mutationID)
	if err != nil || !ok {
		return ok, err
	}
	if journal.Op != "delete" || journal.EntityID != id {
		return true, fmt.Errorf("control: mutation journal %q does not match delete %s/%s", mutationID, kind, id)
	}
	store, err := mutationJournalStore(s)
	if err != nil {
		return true, err
	}
	pending, err := store.EntityJournalPending(ctx, kind, mutationID)
	if err != nil {
		return true, translateError(err)
	}
	if !pending {
		return true, nil
	}
	current, err := journalProjectionIsCurrent(ctx, s, kind, id, journal.Op, journal.NextRevision, journal.Lifecycle)
	if err != nil {
		return true, err
	}
	if err := replayHook(func() error { return afterDelete(ctx, journal.PreviousPayload) }, current, kind, journal.Op); err != nil {
		return true, err
	}
	if err := publishJournalEvent(ctx, s, store, kind, journal); err != nil {
		return true, err
	}
	return true, nil
}

// pendingJournalValid gates one pending entry before it is replayed. A
// malformed entry is skipped so it cannot starve the rest of a batch.
func pendingJournalValid(kind domain.EntityKind, journal entityMutationJournal) bool {
	return journal.Version == 1 && journal.Kind == string(kind) && journal.MutationID != "" && journal.EntityID != "" && journal.Event.ID != "" && journalProjectionPayloadValid(journal)
}

// publishPendingMutationJournal validates and replays one pending journal
// entry. It reports whether the entry was published.
func publishPendingMutationJournal(ctx context.Context, s *Service, store mutationJournalEntityStore, kind domain.EntityKind, entry redisstore.EntityJournalEntry) (bool, error) {
	var journal entityMutationJournal
	if err := json.Unmarshal(entry.Payload, &journal); err != nil {
		return false, translateError(store.QuarantineEntityJournal(ctx, kind, entry.MutationID))
	}
	if journal.MutationID != entry.MutationID || !pendingJournalValid(kind, journal) {
		return false, translateError(store.QuarantineEntityJournal(ctx, kind, entry.MutationID))
	}
	current, err := journalProjectionIsCurrent(ctx, s, kind, journal.EntityID, journal.Op, journal.NextRevision, journal.Lifecycle)
	if err != nil {
		return false, err
	}
	if journalNeedsReplay(domain.EntityKind(journal.Kind), journal.Op) && (current || journalReplaySurvivesSupersede(domain.EntityKind(journal.Kind), journal.Op)) {
		if err := replayMutationProjection(ctx, s, journal, current); err != nil {
			return false, err
		}
	}
	if err := publishJournalEvent(ctx, s, store, kind, journal); err != nil {
		return false, err
	}
	return true, nil
}

// PublishMutationJournals republishes journaled mutation events that were lost
// after the atomic entity+journal commit. Event ids are stable, so repeating a
// published event converges without duplicate outbox entries.
func (s *Service) PublishMutationJournals(ctx context.Context, limit int) (int, error) {
	if limit < 1 {
		return 0, badRequest("mutation journal publish limit must be >= 1", nil)
	}
	store, err := mutationJournalStore(s)
	if err != nil {
		return 0, err
	}
	published := 0
	for _, kind := range domain.EntityKinds() {
		entries, err := store.PendingEntityJournals(ctx, kind, limit)
		if err != nil {
			return published, translateError(err)
		}
		for _, entry := range entries {
			ok, err := publishPendingMutationJournal(ctx, s, store, kind, entry)
			if err != nil {
				return published, err
			}
			if ok {
				published++
			}
		}
	}
	return published, nil
}

// ReapMutationJournals removes expired mutation journals after their recovery window.
func (s *Service) ReapMutationJournals(ctx context.Context, limit int) (int64, error) {
	if limit < 1 {
		return 0, badRequest("mutation journal reap limit must be >= 1", nil)
	}
	store, err := mutationJournalStore(s)
	if err != nil {
		return 0, err
	}
	var reaped int64
	for _, kind := range domain.EntityKinds() {
		n, err := store.ReapEntityJournals(ctx, kind, limit)
		if err != nil {
			return reaped, translateError(err)
		}
		reaped += n
	}
	return reaped, nil
}
