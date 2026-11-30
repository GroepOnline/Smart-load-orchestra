package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// ListSystems lists System records with cursor pagination.
func (s *Service) ListSystems(ctx context.Context, cursor string, limit int) (ListPage[domain.System], error) {
	return listEntities[domain.System](ctx, s, domain.KindSystem, cursor, limit)
}

// CreateSystem creates a System and projects its status into {pool:<pid>}:sys:<sid>.
func (s *Service) CreateSystem(ctx context.Context, opts MutateOptions, sys domain.System) (domain.System, int64, error) {
	return createEntity(ctx, s, domain.KindSystem, opts, sys, func(v *domain.System) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, created domain.System) error {
			return translateError(s.deps.Aux.SyncPoolSystemStatus(ctx, created.PoolID, created.ID, string(created.Status)))
		})
}

// GetSystem loads a System by ID.
func (s *Service) GetSystem(ctx context.Context, id string) (domain.System, int64, error) {
	return getEntity[domain.System](ctx, s, domain.KindSystem, id)
}

// PutSystem updates a System with If-Match CAS and syncs its pool projection.
func (s *Service) PutSystem(ctx context.Context, id string, opts MutateOptions, sys domain.System) (domain.System, int64, error) {
	return putEntity(ctx, s, domain.KindSystem, id, opts, sys, func(v *domain.System) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, next domain.System) error {
			return translateError(s.deps.Aux.SyncPoolSystemStatus(ctx, next.PoolID, next.ID, string(next.Status)))
		})
}

// DeleteSystem enforces ApprovalPolicy(systems:delete) and If-Match CAS, then deletes the System.
func (s *Service) DeleteSystem(ctx context.Context, id string, opts MutateOptions) error {
	if err := domain.ValidateEntityID(domain.KindSystem, id); err != nil {
		return badRequest(err.Error(), err)
	}
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return err
	}
	cur, curRev, err := getEntity[domain.System](ctx, s, domain.KindSystem, id)
	if err != nil {
		return err
	}
	if curRev != pre.revision {
		return preconditionFailed(fmt.Sprintf("revision mismatch: expected %d, got %d", curRev, pre.revision), nil)
	}
	if err := s.requireApproval(ctx, domain.ApprovalSystemsDelete, id, opts, "delete:system"); err != nil {
		return err
	}
	if opts.DryRun {
		return nil
	}
	if err := s.deps.Entities.Remove(ctx, domain.KindSystem, id, pre.revision); err != nil {
		return translateError(err)
	}
	if err := s.deps.Aux.SyncPoolSystemStatus(ctx, cur.PoolID, cur.ID, string(domain.SystemDecommissioned)); err != nil {
		return translateError(err)
	}
	return s.emitEvent(ctx, "system.deleted", id, &cur.ID, nil, map[string]any{"id": id})
}

func (s *Service) transitionSystem(ctx context.Context, opts MutateOptions, id string, event domain.SystemEvent) (AcceptedResult, error) {
	var zero AcceptedResult
	if err := domain.ValidateEntityID(domain.KindSystem, id); err != nil {
		return zero, badRequest(err.Error(), err)
	}
	preRev, err := preflightSystemRevision(ctx, s, id)
	if err != nil {
		return zero, err
	}
	expectedStatus := systemTransitionTarget(event)
	sagaToken := id + "#rev:" + strconv.FormatInt(preRev, 10)
	res, err := runIdempotent(ctx, s, opts, "system:"+string(event), id, map[string]string{"id": id, "event": string(event)}, sagaToken, "",
		func(ctx context.Context, assignedID string, recovering bool) (idemOutcome[AcceptedResult], error) {
			var out idemOutcome[AcceptedResult]
			if recovering {
				recovered, ok, err := s.recoverSystemTransition(ctx, opts, id, assignedID, event, expectedStatus)
				if err != nil || ok {
					return recovered, err
				}
			}
			sys, curRev, err := getEntity[domain.System](ctx, s, domain.KindSystem, id)
			if err != nil {
				return out, err
			}
			if err := sys.Apply(event); err != nil {
				return out, translateError(err)
			}
			sys.Revision = curRev + 1
			sys.UpdatedAt = s.nowUTC()
			raw, err := json.Marshal(sys)
			if err != nil {
				return out, err
			}
			if err := s.validateRawAndDomain(ctx, domain.KindSystem, raw, sys.Validate); err != nil {
				return out, err
			}
			if !opts.DryRun {
				if _, err := s.deps.Entities.Save(ctx, domain.KindSystem, raw, curRev); err != nil {
					return out, translateError(err)
				}
				if err := s.deps.Aux.SyncPoolSystemStatus(ctx, sys.PoolID, sys.ID, string(sys.Status)); err != nil {
					return out, translateError(err)
				}
				if err := s.emitEventWithID(ctx, sagaEventID(opts, "system:"+string(event), id), "system."+string(event), id, &sys.ID, nil, map[string]any{"id": id, "status": string(sys.Status)}); err != nil {
					return out, err
				}
			}
			return idemOutcome[AcceptedResult]{Value: AcceptedResult{ID: id, State: string(sys.Status)}, Status: 202}, nil
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

func preflightSystemRevision(ctx context.Context, s *Service, id string) (int64, error) {
	_, preRev, err := getEntity[domain.System](ctx, s, domain.KindSystem, id)
	if err != nil {
		return 0, err
	}
	return preRev, nil
}

func systemTransitionTarget(event domain.SystemEvent) domain.SystemStatus {
	switch event {
	case domain.SystemPause:
		return domain.SystemPaused
	case domain.SystemResume, domain.SystemRecover, domain.SystemApprove:
		return domain.SystemOnline
	case domain.SystemDrain:
		return domain.SystemDraining
	case domain.SystemReject:
		return domain.SystemRejected
	case domain.SystemDecommission:
		return domain.SystemDecommissioned
	case domain.SystemMarkUnhealth:
		return domain.SystemUnhealthy
	default:
		return ""
	}
}

func (s *Service) recoverSystemTransition(ctx context.Context, opts MutateOptions, id, sagaToken string, transitionEvent domain.SystemEvent, expectedStatus domain.SystemStatus) (idemOutcome[AcceptedResult], bool, error) {
	var out idemOutcome[AcceptedResult]
	parts := strings.Split(sagaToken, "#rev:")
	if len(parts) != 2 || parts[0] != id {
		return out, false, nil
	}
	preRev, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return out, false, nil
	}
	sys, curRev, err := getEntity[domain.System](ctx, s, domain.KindSystem, id)
	if err != nil {
		return out, false, err
	}
	if curRev != preRev+1 || sys.Status != expectedStatus {
		return out, false, nil
	}
	if !opts.DryRun {
		if err := s.deps.Aux.SyncPoolSystemStatus(ctx, sys.PoolID, sys.ID, string(sys.Status)); err != nil {
			return out, false, translateError(err)
		}
		if err := s.emitEventWithID(ctx, sagaEventID(opts, "system:"+string(transitionEvent), id), "system."+string(transitionEvent), id, &sys.ID, nil, map[string]any{"id": id, "status": string(sys.Status)}); err != nil {
			return out, false, err
		}
	}
	return idemOutcome[AcceptedResult]{Value: AcceptedResult{ID: id, State: string(sys.Status)}, Status: 202}, true, nil
}

// PauseSystem transitions an online System to paused.
func (s *Service) PauseSystem(ctx context.Context, opts MutateOptions, id string) (AcceptedResult, error) {
	return s.transitionSystem(ctx, opts, id, domain.SystemPause)
}

// ResumeSystem transitions a paused System back to online.
func (s *Service) ResumeSystem(ctx context.Context, opts MutateOptions, id string) (AcceptedResult, error) {
	return s.transitionSystem(ctx, opts, id, domain.SystemResume)
}

// DrainSystem transitions a System to draining.
func (s *Service) DrainSystem(ctx context.Context, opts MutateOptions, id string) (AcceptedResult, error) {
	return s.transitionSystem(ctx, opts, id, domain.SystemDrain)
}

// TestSystem triggers a non-destructive probe against a registered System.
func (s *Service) TestSystem(ctx context.Context, opts MutateOptions, id string) (AcceptedResult, error) {
	var zero AcceptedResult
	if err := domain.ValidateEntityID(domain.KindSystem, id); err != nil {
		return zero, badRequest(err.Error(), err)
	}
	res, err := runIdempotent(ctx, s, opts, "system:test", id, map[string]string{"id": id}, id, "",
		func(ctx context.Context, _ string, _ bool) (idemOutcome[AcceptedResult], error) {
			var out idemOutcome[AcceptedResult]
			sys, _, err := getEntity[domain.System](ctx, s, domain.KindSystem, id)
			if err != nil {
				return out, err
			}
			if s.deps.Prober != nil {
				if err := s.deps.Prober.Probe(ctx, sys); err != nil {
					return out, unprocessable(ErrCodeUnprocessable, err.Error(), err)
				}
			}
			if !opts.DryRun {
				if err := s.emitEventWithID(ctx, sagaEventID(opts, "system:test", id), "system.tested", id, &sys.ID, nil, map[string]any{"id": id, "status": string(sys.Status)}); err != nil {
					return out, err
				}
			}
			return idemOutcome[AcceptedResult]{Value: AcceptedResult{ID: id, State: "accepted"}, Status: 202}, nil
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

// GetSystemPricing returns the RateCard linked to System.RateCardRef.
func (s *Service) GetSystemPricing(ctx context.Context, id string) (domain.RateCard, int64, error) {
	var zero domain.RateCard
	sys, _, err := getEntity[domain.System](ctx, s, domain.KindSystem, id)
	if err != nil {
		return zero, 0, err
	}
	if sys.RateCardRef == nil || *sys.RateCardRef == "" {
		return zero, 0, notFound(fmt.Sprintf("system %q has no rate_card_ref", id), nil)
	}
	return getEntity[domain.RateCard](ctx, s, domain.KindRateCard, *sys.RateCardRef)
}

// --- Budgets ---

func (s *Service) ListBudgets(ctx context.Context, cursor string, limit int) (ListPage[domain.Budget], error) {
	return listEntities[domain.Budget](ctx, s, domain.KindBudget, cursor, limit)
}
func (s *Service) CreateBudget(ctx context.Context, opts MutateOptions, b domain.Budget) (domain.Budget, int64, error) {
	return createEntity(ctx, s, domain.KindBudget, opts, b, func(v *domain.Budget) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, created domain.Budget) error {
			return translateError(s.deps.Aux.SyncBudgetLimit(ctx, created.ID, created.Limit))
		})
}
func (s *Service) GetBudget(ctx context.Context, id string) (domain.Budget, int64, error) {
	return getEntity[domain.Budget](ctx, s, domain.KindBudget, id)
}

// PutBudget enforces ApprovalPolicy(budgets:increase) when limit increases, then saves and syncs {bud:<bid>}.
func (s *Service) PutBudget(ctx context.Context, id string, opts MutateOptions, b domain.Budget) (domain.Budget, int64, error) {
	if err := domain.ValidateEntityID(domain.KindBudget, id); err != nil {
		return domain.Budget{}, 0, badRequest(err.Error(), err)
	}
	prev, _, err := getEntity[domain.Budget](ctx, s, domain.KindBudget, id)
	if err == nil && b.Limit > prev.Limit {
		reqHash, err := canonicalRequestHash("put:budget", id, b)
		if err != nil {
			return domain.Budget{}, 0, err
		}
		if err := s.requireApproval(ctx, domain.ApprovalBudgetsIncrease, id, opts, "put:budget:"+reqHash); err != nil {
			return domain.Budget{}, 0, err
		}
	}
	return putEntity(ctx, s, domain.KindBudget, id, opts, b, func(v *domain.Budget) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, next domain.Budget) error {
			return translateError(s.deps.Aux.SyncBudgetLimit(ctx, next.ID, next.Limit))
		})
}

func (s *Service) DeleteBudget(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s, domain.KindBudget, id, opts, nil)
}

// --- ExclusiveLeases ---

func (s *Service) ListExclusiveLeases(ctx context.Context, cursor string, limit int) (ListPage[domain.ExclusiveLease], error) {
	return listEntities[domain.ExclusiveLease](ctx, s, domain.KindExclusiveLease, cursor, limit)
}

// CreateExclusiveLease enforces ApprovalPolicy(deploy:prod) for lease keys inside the configured deploy approval boundary and acquires the lease.
func (s *Service) CreateExclusiveLease(ctx context.Context, opts MutateOptions, l domain.ExclusiveLease) (domain.ExclusiveLease, int64, error) {
	if s.cfg.ApprovalPolicy.GuardsDeployKey(l.Key) {
		reqHash, err := canonicalRequestHash("create:exclusive_lease", l.Key, l)
		if err != nil {
			return domain.ExclusiveLease{}, 0, err
		}
		if err := s.requireApproval(ctx, domain.ApprovalDeployProd, l.Key, opts, "create:exclusive_lease:"+reqHash); err != nil {
			return domain.ExclusiveLease{}, 0, err
		}
	}
	return createEntity(ctx, s, domain.KindExclusiveLease, opts, l, func(v *domain.ExclusiveLease) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, created domain.ExclusiveLease) error {
			_, err := s.deps.Leases.Acquire(ctx, created.Key, created.HolderID, created.FenceToken, created.ExpiresAt)
			return translateError(err)
		})
}

func (s *Service) GetExclusiveLease(ctx context.Context, id string) (domain.ExclusiveLease, int64, error) {
	return getEntity[domain.ExclusiveLease](ctx, s, domain.KindExclusiveLease, id)
}

// PutExclusiveLease updates/renews an ExclusiveLease behind fence checks and the configured deploy approval boundary.
func (s *Service) PutExclusiveLease(ctx context.Context, id string, opts MutateOptions, l domain.ExclusiveLease) (domain.ExclusiveLease, int64, error) {
	cur, curRev, err := getEntity[domain.ExclusiveLease](ctx, s, domain.KindExclusiveLease, id)
	if err != nil {
		return domain.ExclusiveLease{}, 0, err
	}
	if l.Key != cur.Key || l.HolderID != cur.HolderID || l.FenceToken != cur.FenceToken {
		return domain.ExclusiveLease{}, 0, unprocessable(ErrCodeUnprocessable, "lease key, holder_id and fence_token are immutable", nil)
	}
	if s.cfg.ApprovalPolicy.GuardsDeployKey(cur.Key) {
		reqHash, err := canonicalRequestHash("put:exclusive_lease", id, l)
		if err != nil {
			return domain.ExclusiveLease{}, 0, err
		}
		if err := s.requireApproval(ctx, domain.ApprovalDeployProd, cur.Key, opts, "put:exclusive_lease:"+reqHash); err != nil {
			return domain.ExclusiveLease{}, 0, err
		}
	}
	// Renew the Redis lease before committing the entity update using only the
	// persisted key/holder/fence tuple. Renewal is idempotent for the same
	// expiry so a retry after a post-renew save failure can converge.
	if !opts.DryRun {
		pre, err := parsePrecondition(opts.Precondition, false)
		if err != nil {
			return domain.ExclusiveLease{}, 0, err
		}
		// A dry-run precondition probe would turn an already-advanced revision
		// into a 412 before putEntity's recovery path can run. Only probe and
		// renew while the stored revision still matches; once it advanced,
		// putEntity either replays/recovers the committed write or rejects a
		// genuinely stale If-Match without renewing the Redis lease.
		if curRev == pre.revision {
			validationOpts := opts
			validationOpts.DryRun = true
			if _, _, err := putEntity(ctx, s, domain.KindExclusiveLease, id, validationOpts, l, func(v *domain.ExclusiveLease) *domain.Envelope { return &v.Envelope }, nil); err != nil {
				return domain.ExclusiveLease{}, 0, err
			}
			if err := translateError(s.deps.Leases.Renew(ctx, cur.Key, cur.HolderID, cur.FenceToken, l.ExpiresAt)); err != nil {
				return domain.ExclusiveLease{}, 0, err
			}
		}
	}
	return putEntity(ctx, s, domain.KindExclusiveLease, id, opts, l, func(v *domain.ExclusiveLease) *domain.Envelope { return &v.Envelope }, nil)
}

func (s *Service) DeleteExclusiveLease(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s, domain.KindExclusiveLease, id, opts, func(ctx context.Context, prevRaw json.RawMessage) error {
		var prev domain.ExclusiveLease
		if err := json.Unmarshal(prevRaw, &prev); err != nil {
			return err
		}
		err := s.deps.Leases.Release(ctx, prev.Key, prev.HolderID, prev.FenceToken)
		if err != nil {
			if errors.Is(err, redisstore.ErrNoLease) {
				return nil
			}
			err = translateError(err)
			if ce, ok := AsControlError(err); ok && (ce.Code == ErrCodeLeaseExpired || ce.Code == ErrCodeStateConflict) {
				return nil
			}
			return err
		}
		return nil
	})
}
