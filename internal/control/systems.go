package control

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func (s *systemService) syncDecommissionedPoolProjection(ctx context.Context, prev domain.System, entityRev int64) error {
	decommissioned := prev
	decommissioned.Status = domain.SystemDecommissioned
	decommissioned.Revision = entityRev
	return translateError(s.svc.deps.Aux.SyncPoolSystem(ctx, decommissioned, decommissioned.Revision))
}

func (s *systemService) syncUpdatedSystemProjection(ctx context.Context, prev, next domain.System) error {
	if prev.PoolID != "" && prev.PoolID != next.PoolID {
		if err := s.svc.syncDecommissionedPoolProjection(ctx, prev, next.Revision); err != nil {
			return err
		}
	}
	return s.svc.syncSystemProjection(ctx, prev.PoolID, next)
}

func (s *systemService) ensureSystemPoolChangeAllowed(ctx context.Context, prev domain.System) error {
	if prev.Status == domain.SystemOnline {
		return conflict(ErrCodeStateConflict, "system must be drained or paused before changing pool_id", nil)
	}
	reserved, err := s.svc.deps.Aux.PoolSystemReservedSlots(ctx, prev.PoolID, prev.ID)
	if err != nil {
		return translateError(err)
	}
	if reserved > 0 {
		return conflict(ErrCodeStateConflict, "system still holds reserved attempt slots in its current pool; drain before changing pool_id", nil)
	}
	return nil
}

func (s *systemService) syncBudgetProjection(ctx context.Context, b domain.Budget) error {
	return translateError(s.svc.deps.Aux.SyncBudgetLimit(ctx, b.ID, b.Limit, b.Revision))
}

// ListSystems lists System records with cursor pagination.
func (s *systemService) ListSystems(ctx context.Context, cursor string, limit int) (ListPage[domain.System], error) {
	return listEntities[domain.System](ctx, s.svc, domain.KindSystem, cursor, limit)
}

// CreateSystem creates a System and projects its status into {pool:<pid>}:sys:<sid>.
func (s *systemService) CreateSystem(ctx context.Context, opts MutateOptions, sys domain.System) (domain.System, int64, error) {
	return createEntity(ctx, s.svc, domain.KindSystem, opts, sys, func(v *domain.System) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, created domain.System) error {
			if err := s.svc.syncSystemProjection(ctx, "", created); err != nil {
				return err
			}
			if created.Status == domain.SystemOnline {
				s.svc.NotifyPoolBacklogWake(ctx, created.PoolID)
			}
			return nil
		})
}

// GetSystem loads a System by ID.
func (s *systemService) GetSystem(ctx context.Context, id string) (domain.System, int64, error) {
	return getEntity[domain.System](ctx, s.svc, domain.KindSystem, id)
}

// PutSystem updates a System with If-Match CAS and syncs its pool projection.
func (s *systemService) PutSystem(ctx context.Context, id string, opts MutateOptions, sys domain.System) (domain.System, int64, error) {
	guard := func(ctx context.Context) error {
		prev, _, err := getEntity[domain.System](ctx, s.svc, domain.KindSystem, id)
		if err != nil {
			return err
		}
		if prev.PoolID == sys.PoolID {
			return nil
		}
		return s.svc.ensureSystemPoolChangeAllowed(ctx, prev)
	}
	return putEntity(ctx, s.svc, domain.KindSystem, id, opts, sys, func(v *domain.System) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, prev, next domain.System) error {
			if err := s.svc.syncUpdatedSystemProjection(ctx, prev, next); err != nil {
				return err
			}
			if next.Status == domain.SystemOnline && (prev.Status != domain.SystemOnline || next.MaxConcurrency > prev.MaxConcurrency || next.PoolID != prev.PoolID) {
				s.svc.NotifyPoolBacklogWake(ctx, next.PoolID)
			}
			return nil
		}, guard)
}

// DeleteSystem enforces ApprovalPolicy(systems:delete) inside the same
// precondition-checked delete path as the journaled mutation, then deletes the
// System and repairs its pool projection through the normal recovery path.
func (s *systemService) DeleteSystem(ctx context.Context, id string, opts MutateOptions) error {
	guard := func(ctx context.Context, lifecycle string) error {
		return s.svc.requireApproval(ctx, domain.ApprovalSystemsDelete, id, opts, "delete:system", lifecycle)
	}
	return deleteEntity(ctx, s.svc, domain.KindSystem, id, opts, func(ctx context.Context, prevRaw json.RawMessage) error {
		var prev domain.System
		if err := json.Unmarshal(prevRaw, &prev); err != nil {
			return err
		}
		return s.svc.syncDeletedSystemProjection(ctx, prev)
	}, guard)
}

func (s *systemService) transitionSystem(ctx context.Context, opts MutateOptions, id string, event domain.SystemEvent, actionOpts ...SystemActionOptions) (AcceptedResult, error) {
	var zero AcceptedResult
	if err := domain.ValidateEntityID(domain.KindSystem, id); err != nil {
		return zero, badRequest(err.Error(), err)
	}
	action, err := normalizeSystemActionOptions(event, actionOpts)
	if err != nil {
		return zero, err
	}
	requiredRev, reqPayload, err := systemTransitionRequest(id, event, opts, action)
	if err != nil {
		return zero, err
	}
	preRev, err := preflightSystemRevision(ctx, s.svc, id)
	if err != nil {
		return zero, err
	}
	expectedStatus := systemTransitionTarget(event)
	sagaToken := id + "#rev:" + strconv.FormatInt(preRev, 10)
	res, err := runIdempotent(ctx, s.svc, opts, "system:"+string(event), id, reqPayload, sagaToken, "",
		func(ctx context.Context, assignedID string, recovering bool) (idemOutcome[AcceptedResult], error) {
			return s.svc.executeSystemTransition(ctx, opts, id, assignedID, event, expectedStatus, requiredRev, action, recovering)
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

func systemTransitionRequest(id string, event domain.SystemEvent, opts MutateOptions, action normalizedSystemAction) (int64, map[string]any, error) {
	reqPayload := map[string]any{"id": id, "event": string(event)}
	if action.reason != "" {
		reqPayload["reason"] = action.reason
	}
	if action.deadlineSeconds != nil {
		reqPayload["deadline_seconds"] = *action.deadlineSeconds
	}
	if action.force != nil {
		reqPayload["force"] = *action.force
	}
	if event == domain.SystemApprove || event == domain.SystemReject {
		pre, err := parsePrecondition(opts.Precondition, false)
		if err != nil {
			return 0, nil, err
		}
		reqPayload["if_match"] = *opts.Precondition.IfMatch
		return pre.revision, reqPayload, nil
	}
	if opts.Precondition.IfMatch != nil || opts.Precondition.IfNoneMatch != nil {
		return 0, nil, badRequest("revision preconditions are supported only for system admission decisions", nil)
	}
	return 0, reqPayload, nil
}

func (s *systemService) executeSystemTransition(ctx context.Context, opts MutateOptions, id, sagaToken string, event domain.SystemEvent, expectedStatus domain.SystemStatus, requiredRev int64, action normalizedSystemAction, recovering bool) (idemOutcome[AcceptedResult], error) {
	var out idemOutcome[AcceptedResult]
	if recovering {
		recovered, ok, err := s.svc.recoverSystemTransition(ctx, opts, id, sagaToken, event, expectedStatus, requiredRev)
		if err != nil || ok {
			return recovered, err
		}
	}
	sys, curRev, err := getEntity[domain.System](ctx, s.svc, domain.KindSystem, id)
	if err != nil {
		return out, err
	}
	if requiredRev != 0 && curRev != requiredRev {
		return out, preconditionFailed(fmt.Sprintf("system revision is rev-%d, not the required rev-%d", curRev, requiredRev), nil)
	}
	prevStatus := sys.Status
	if err := sys.Apply(event); err != nil {
		return out, translateError(err)
	}
	now := s.svc.nowUTC()
	applySystemActionMetadataForTransition(&sys, prevStatus, event, action, now)
	sys.Revision = curRev + 1
	sys.UpdatedAt = now
	raw, err := json.Marshal(sys)
	if err != nil {
		return out, err
	}
	if err := s.svc.validateRawAndDomain(ctx, domain.KindSystem, raw, sys.Validate); err != nil {
		return out, err
	}
	if !opts.DryRun {
		if err := s.commitSystemTransition(ctx, opts, id, event, requiredRev, curRev, sys, raw); err != nil {
			return out, err
		}
	}
	return idemOutcome[AcceptedResult]{Value: AcceptedResult{ID: id, State: string(sys.Status)}, Status: 202}, nil
}

func (s *systemService) commitSystemTransition(ctx context.Context, opts MutateOptions, id string, event domain.SystemEvent, requiredRev, curRev int64, sys domain.System, raw []byte) error {
	if _, err := s.svc.deps.Entities.Save(ctx, domain.KindSystem, raw, curRev); err != nil {
		return translateError(err)
	}
	if err := s.svc.deps.Aux.SyncPoolSystem(ctx, sys, sys.Revision); err != nil {
		return translateError(err)
	}
	if err := s.svc.deps.Aux.SyncSystemDrainingIndex(ctx, sys.ID, sys.Status, sys.DrainDeadlineAt); err != nil {
		return translateError(err)
	}
	s.notifySystemDraining(ctx, sys)
	if err := s.svc.emitEventWithID(ctx, sagaEventID(opts, "system:"+string(event), id), "system."+string(event), id, &sys.ID, nil, systemTransitionEventData(event, sys, opts, requiredRev)); err != nil {
		return err
	}
	if sys.Status == domain.SystemOnline {
		s.svc.NotifyPoolBacklogWake(ctx, sys.PoolID)
	}
	return nil
}

func systemTransitionEventData(event domain.SystemEvent, sys domain.System, opts MutateOptions, requiredRev int64) map[string]any {
	data := map[string]any{"id": sys.ID, "status": string(sys.Status)}
	if sys.MaintenanceReason != nil {
		data["maintenance_reason"] = *sys.MaintenanceReason
	}
	if sys.DrainDeadlineAt != nil {
		data["drain_deadline_at"] = sys.DrainDeadlineAt.UTC().Format(time.RFC3339Nano)
	}
	if sys.DrainForce != nil {
		data["drain_force"] = *sys.DrainForce
	}
	if event != domain.SystemApprove && event != domain.SystemReject {
		return data
	}
	data["reviewed_revision"] = requiredRev
	data["resulting_revision"] = sys.Revision
	if opts.Reviewer != "" {
		data["reviewer"] = opts.Reviewer
	}
	if opts.Actor != nil {
		data["act"] = opts.Actor
	}
	return data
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

func (s *systemService) recoverSystemTransition(ctx context.Context, opts MutateOptions, id, sagaToken string, transitionEvent domain.SystemEvent, expectedStatus domain.SystemStatus, requiredRev int64) (idemOutcome[AcceptedResult], bool, error) {
	var out idemOutcome[AcceptedResult]
	parts := strings.Split(sagaToken, "#rev:")
	if len(parts) != 2 || parts[0] != id {
		return out, false, nil
	}
	preRev, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return out, false, nil //nolint:nilerr // unparseable replay token treated as not-found
	}
	sys, curRev, err := getEntity[domain.System](ctx, s.svc, domain.KindSystem, id)
	if err != nil {
		return out, false, err
	}
	if curRev != preRev+1 || sys.Status != expectedStatus {
		return out, false, nil
	}
	if !opts.DryRun {
		if err := s.svc.deps.Aux.SyncPoolSystem(ctx, sys, sys.Revision); err != nil {
			return out, false, translateError(err)
		}
		if err := s.svc.deps.Aux.SyncSystemDrainingIndex(ctx, sys.ID, sys.Status, sys.DrainDeadlineAt); err != nil {
			return out, false, translateError(err)
		}
		s.notifySystemDraining(ctx, sys)
		if err := s.svc.emitEventWithID(ctx, sagaEventID(opts, "system:"+string(transitionEvent), id), "system."+string(transitionEvent), id, &sys.ID, nil, systemTransitionEventData(transitionEvent, sys, opts, requiredRev)); err != nil {
			return out, false, err
		}
	}
	return idemOutcome[AcceptedResult]{Value: AcceptedResult{ID: id, State: string(sys.Status)}, Status: 202}, true, nil
}

// ApproveSystem admits a pending System as online capacity.
func (s *systemService) ApproveSystem(ctx context.Context, opts MutateOptions, id string) (AcceptedResult, error) {
	return s.svc.transitionSystem(ctx, opts, id, domain.SystemApprove)
}

// RejectSystem rejects a pending System as capacity.
func (s *systemService) RejectSystem(ctx context.Context, opts MutateOptions, id string) (AcceptedResult, error) {
	return s.svc.transitionSystem(ctx, opts, id, domain.SystemReject)
}

// PauseSystem transitions an online System to paused.
func (s *systemService) PauseSystem(ctx context.Context, opts MutateOptions, id string, actionOpts ...SystemActionOptions) (AcceptedResult, error) {
	return s.svc.transitionSystem(ctx, opts, id, domain.SystemPause, actionOpts...)
}

// ResumeSystem transitions a paused System back to online.
func (s *systemService) ResumeSystem(ctx context.Context, opts MutateOptions, id string) (AcceptedResult, error) {
	return s.svc.transitionSystem(ctx, opts, id, domain.SystemResume)
}

// DrainSystem transitions a System to draining.
func (s *systemService) DrainSystem(ctx context.Context, opts MutateOptions, id string, actionOpts ...SystemActionOptions) (AcceptedResult, error) {
	return s.svc.transitionSystem(ctx, opts, id, domain.SystemDrain, actionOpts...)
}

func (s *systemService) notifySystemDraining(ctx context.Context, sys domain.System) {
	if sys.Status != domain.SystemDraining || s.svc.deps.Push == nil || sys.PoolID == "" || sys.ID == "" {
		return
	}
	channel, err := redisstore.PoolNotifyChannel(sys.PoolID)
	if err != nil {
		return
	}
	sig := redisstore.NodePushSignal{
		Type:     "drain",
		PoolID:   sys.PoolID,
		SystemID: sys.ID,
		Reason:   "system_draining",
	}
	if sys.MaintenanceReason != nil && *sys.MaintenanceReason != "" {
		sig.Reason = *sys.MaintenanceReason
	}
	if sys.DrainDeadlineAt != nil {
		sig.DrainDeadlineAt = sys.DrainDeadlineAt.UTC().Format(time.RFC3339Nano)
	}
	if sys.DrainForce != nil {
		f := *sys.DrainForce
		sig.DrainForce = &f
	}
	payload, err := redisstore.EncodeNodePushSignal(sig)
	if err != nil {
		return
	}
	_ = s.svc.deps.Push.Publish(ctx, channel, payload)
}

// TestSystem triggers a non-destructive probe against a registered System.
func (s *systemService) TestSystem(ctx context.Context, opts MutateOptions, id string) (AcceptedResult, error) {
	var zero AcceptedResult
	if err := domain.ValidateEntityID(domain.KindSystem, id); err != nil {
		return zero, badRequest(err.Error(), err)
	}
	res, err := runIdempotent(ctx, s.svc, opts, "system:test", id, map[string]string{"id": id}, id, "",
		func(ctx context.Context, _ string, _ bool) (idemOutcome[AcceptedResult], error) {
			var out idemOutcome[AcceptedResult]
			sys, _, err := getEntity[domain.System](ctx, s.svc, domain.KindSystem, id)
			if err != nil {
				return out, err
			}
			if s.svc.deps.Prober != nil {
				if err := s.svc.deps.Prober.Probe(ctx, sys); err != nil {
					return out, unprocessable(ErrCodeUnprocessable, err.Error(), err)
				}
			}
			if !opts.DryRun {
				if err := s.svc.emitEventWithID(ctx, sagaEventID(opts, "system:test", id), "system.tested", id, &sys.ID, nil, map[string]any{"id": id, "status": string(sys.Status)}); err != nil {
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
func (s *systemService) GetSystemPricing(ctx context.Context, id string) (domain.RateCard, int64, error) {
	var zero domain.RateCard
	sys, _, err := getEntity[domain.System](ctx, s.svc, domain.KindSystem, id)
	if err != nil {
		return zero, 0, err
	}
	if sys.RateCardRef == nil || *sys.RateCardRef == "" {
		return zero, 0, notFound(fmt.Sprintf("system %q has no rate_card_ref", id), nil)
	}
	return getEntity[domain.RateCard](ctx, s.svc, domain.KindRateCard, *sys.RateCardRef)
}

// --- Budgets ---

func (s *systemService) ListBudgets(ctx context.Context, cursor string, limit int) (ListPage[domain.Budget], error) {
	return listEntities[domain.Budget](ctx, s.svc, domain.KindBudget, cursor, limit)
}
func (s *systemService) CreateBudget(ctx context.Context, opts MutateOptions, b domain.Budget) (domain.Budget, int64, error) {
	return createEntity(ctx, s.svc, domain.KindBudget, opts, b, func(v *domain.Budget) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, created domain.Budget) error {
			return s.svc.syncBudgetProjection(ctx, created)
		})
}
func (s *systemService) GetBudget(ctx context.Context, id string) (domain.Budget, int64, error) {
	return getEntity[domain.Budget](ctx, s.svc, domain.KindBudget, id)
}

// PutBudget enforces ApprovalPolicy(budgets:increase) when limit increases, then saves and syncs {bud:<bid>}.
func (s *systemService) PutBudget(ctx context.Context, id string, opts MutateOptions, b domain.Budget) (domain.Budget, int64, error) {
	if err := domain.ValidateEntityID(domain.KindBudget, id); err != nil {
		return domain.Budget{}, 0, badRequest(err.Error(), err)
	}
	prev, _, err := getEntity[domain.Budget](ctx, s.svc, domain.KindBudget, id)
	var guards []func(context.Context) error
	if err == nil && b.Limit > prev.Limit {
		reqHash, hashErr := canonicalRequestHash("put:budget", id, b)
		if hashErr != nil {
			return domain.Budget{}, 0, hashErr
		}
		operation := "put:budget:" + reqHash
		guards = append(guards, func(ctx context.Context) error {
			return s.svc.requireApproval(ctx, domain.ApprovalBudgetsIncrease, id, opts, operation)
		})
	}
	return putEntity(ctx, s.svc, domain.KindBudget, id, opts, b, func(v *domain.Budget) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, _, next domain.Budget) error {
			return s.svc.syncBudgetProjection(ctx, next)
		}, guards...)
}

func (s *systemService) DeleteBudget(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s.svc, domain.KindBudget, id, opts, nil)
}
