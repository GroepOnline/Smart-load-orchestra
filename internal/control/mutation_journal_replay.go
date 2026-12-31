package control

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

var (
	systemPutProjection    = projectionKey{op: "put", kind: domain.KindSystem}
	systemDeleteProjection = projectionKey{op: "delete", kind: domain.KindSystem}
	budgetPutProjection    = projectionKey{op: "put", kind: domain.KindBudget}
	leaseDeleteProjection  = projectionKey{op: "delete", kind: domain.KindExclusiveLease}
	// Rule put records an immutable revision snapshot (RecordRuleVersion); the
	// snapshot is idempotent for an identical payload and refuses a different
	// one, so replaying it is safe and cannot overwrite history.
	rulePutProjection           = projectionKey{op: "put", kind: domain.KindRule}
	ruleDeleteProjection        = projectionKey{op: "delete", kind: domain.KindRule}
	tenantQuotaPutProjection    = projectionKey{op: "put", kind: domain.KindTenantQuota}
	tenantQuotaDeleteProjection = projectionKey{op: "delete", kind: domain.KindTenantQuota}
	jobPutProjection            = projectionKey{op: "put", kind: domain.KindJob}
	jobDeleteProjection         = projectionKey{op: "delete", kind: domain.KindJob}
	schedulePutProjection       = projectionKey{op: "put", kind: domain.KindSchedule}
	scheduleDeleteProjection    = projectionKey{op: "delete", kind: domain.KindSchedule}
	approvalPutProjection       = projectionKey{op: "put", kind: domain.KindApproval}
	approvalDeleteProjection    = projectionKey{op: "delete", kind: domain.KindApproval}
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

func jsonDecodable[T any](raw json.RawMessage) bool {
	var v T
	return json.Unmarshal(raw, &v) == nil
}

var projectionPayloadDecoders = map[projectionKey]func(entityMutationJournal) bool{
	systemPutProjection: func(j entityMutationJournal) bool {
		return jsonDecodable[domain.System](j.PreviousPayload) && jsonDecodable[domain.System](j.ResponsePayload)
	},
	systemDeleteProjection:      func(j entityMutationJournal) bool { return jsonDecodable[domain.System](j.PreviousPayload) },
	budgetPutProjection:         func(j entityMutationJournal) bool { return jsonDecodable[domain.Budget](j.ResponsePayload) },
	leaseDeleteProjection:       func(j entityMutationJournal) bool { return jsonDecodable[domain.ExclusiveLease](j.PreviousPayload) },
	rulePutProjection:           func(j entityMutationJournal) bool { return jsonDecodable[domain.Rule](j.ResponsePayload) },
	ruleDeleteProjection:        func(j entityMutationJournal) bool { return jsonDecodable[domain.Rule](j.PreviousPayload) },
	tenantQuotaPutProjection:    func(j entityMutationJournal) bool { return jsonDecodable[domain.TenantQuota](j.ResponsePayload) },
	tenantQuotaDeleteProjection: func(j entityMutationJournal) bool { return jsonDecodable[domain.TenantQuota](j.PreviousPayload) },
	jobPutProjection:            func(j entityMutationJournal) bool { return jsonDecodable[domain.Job](j.ResponsePayload) },
	jobDeleteProjection:         func(j entityMutationJournal) bool { return jsonDecodable[domain.Job](j.PreviousPayload) },
	schedulePutProjection:       func(j entityMutationJournal) bool { return jsonDecodable[domain.Schedule](j.ResponsePayload) },
	scheduleDeleteProjection:    func(j entityMutationJournal) bool { return jsonDecodable[domain.Schedule](j.PreviousPayload) },
	approvalPutProjection:       func(j entityMutationJournal) bool { return jsonDecodable[domain.Approval](j.ResponsePayload) },
	approvalDeleteProjection:    func(j entityMutationJournal) bool { return jsonDecodable[domain.Approval](j.PreviousPayload) },
}

func projectionPayloadDecodable(journal entityMutationJournal) bool {
	fn, ok := projectionPayloadDecoders[projectionOf(journal)]
	return ok && fn(journal)
}

// mutationJournalProjections is the closed set of mutations whose post-commit
// effect is journaled, and therefore replayable. A mutation whose effect is not
// in this table must not write a journal: the journal is the only record that an
// effect is owed, so recording one with no way to replay it would claim a
// recovery guarantee that does not exist.
var mutationJournalProjections = map[projectionKey]bool{
	systemPutProjection:         true,
	systemDeleteProjection:      true,
	budgetPutProjection:         true,
	leaseDeleteProjection:       true,
	rulePutProjection:           true,
	ruleDeleteProjection:        true,
	tenantQuotaPutProjection:    true,
	tenantQuotaDeleteProjection: true,
	jobPutProjection:            true,
	jobDeleteProjection:         true,
	schedulePutProjection:       true,
	scheduleDeleteProjection:    true,
	approvalPutProjection:       true,
	approvalDeleteProjection:    true,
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
	return key == rulePutProjection || key == systemPutProjection || key == jobPutProjection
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
var projectionReplayers = map[projectionKey]func(context.Context, *Service, entityMutationJournal, bool) error{
	systemPutProjection: replaySystemPutProjection,
	systemDeleteProjection: func(ctx context.Context, s *Service, j entityMutationJournal, _ bool) error {
		return replayJSONProjection(j.PreviousPayload, "deleted system", j.EntityID, func(prev domain.System) error {
			return s.syncDeletedSystemProjection(ctx, prev)
		})
	},
	budgetPutProjection: func(ctx context.Context, s *Service, j entityMutationJournal, _ bool) error {
		return replayJSONProjection(j.ResponsePayload, "budget", j.EntityID, func(next domain.Budget) error {
			return s.syncBudgetProjection(ctx, next)
		})
	},
	leaseDeleteProjection: func(ctx context.Context, s *Service, j entityMutationJournal, _ bool) error {
		return replayJSONProjection(j.PreviousPayload, "lease", j.EntityID, func(prev domain.ExclusiveLease) error {
			return s.releaseLeaseProjection(ctx, prev)
		})
	},
	rulePutProjection: func(ctx context.Context, s *Service, j entityMutationJournal, current bool) error {
		return s.replayRulePutJournal(ctx, j, current)
	},
	ruleDeleteProjection: func(ctx context.Context, s *Service, j entityMutationJournal, _ bool) error {
		return s.replayRuleDeleteJournal(ctx, j)
	},
	tenantQuotaPutProjection: func(ctx context.Context, s *Service, j entityMutationJournal, _ bool) error {
		return s.replayTenantQuotaPutJournal(ctx, j)
	},
	tenantQuotaDeleteProjection: func(ctx context.Context, s *Service, j entityMutationJournal, _ bool) error {
		return s.replayTenantQuotaDeleteJournal(ctx, j)
	},
	jobPutProjection: func(ctx context.Context, s *Service, j entityMutationJournal, _ bool) error {
		return replayJSONProjection(j.ResponsePayload, "job", j.EntityID, func(next domain.Job) error {
			return s.syncJobTerminalProjections(ctx, next)
		})
	},
	jobDeleteProjection: func(ctx context.Context, s *Service, j entityMutationJournal, _ bool) error {
		return s.wakeSchedulesForDeletedJob(ctx, j.EntityID)
	},
	schedulePutProjection: func(ctx context.Context, s *Service, j entityMutationJournal, _ bool) error {
		return replayJSONProjection(j.ResponsePayload, "schedule", j.EntityID, func(next domain.Schedule) error {
			return s.syncScheduleDueProjection(ctx, next)
		})
	},
	scheduleDeleteProjection: func(ctx context.Context, s *Service, j entityMutationJournal, _ bool) error {
		return s.clearDeletedScheduleProjection(ctx, j.EntityID)
	},
	approvalPutProjection: func(ctx context.Context, s *Service, j entityMutationJournal, _ bool) error {
		return replayJSONProjection(j.ResponsePayload, "approval", j.EntityID, func(next domain.Approval) error {
			if err := s.syncApprovalStatusIndex(ctx, next.ID, next.Status); err != nil {
				return err
			}
			return s.reconcileApprovalGateJobDecision(ctx, next)
		})
	},
	approvalDeleteProjection: func(ctx context.Context, s *Service, j entityMutationJournal, _ bool) error {
		return s.removeApprovalStatusIndex(ctx, j.EntityID)
	},
}

func replayMutationProjection(ctx context.Context, s *Service, journal entityMutationJournal, current bool) error {
	fn, ok := projectionReplayers[projectionOf(journal)]
	if !ok {
		return fmt.Errorf("control: %s %s journal has no replay path", journal.Op, journal.Kind)
	}
	return fn(ctx, s, journal, current)
}

func replayJSONProjection[T any](payload json.RawMessage, label, entityID string, apply func(T) error) error {
	var v T
	if err := json.Unmarshal(payload, &v); err != nil {
		return fmt.Errorf("control: decode journaled %s %q: %w", label, entityID, err)
	}
	return apply(v)
}

func replaySystemPutProjection(ctx context.Context, s *Service, journal entityMutationJournal, current bool) error {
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
}
