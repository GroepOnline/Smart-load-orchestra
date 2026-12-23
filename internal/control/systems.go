package control

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// Post-commit projections are kept as named methods so the inline recovery
// path and maintenance journal replay apply the exact same side effect.
func (s *Service) syncSystemProjection(ctx context.Context, sys domain.System) error {
	return translateError(s.deps.Aux.SyncPoolSystem(ctx, sys, sys.Revision))
}

func (s *Service) syncDeletedSystemProjection(ctx context.Context, sys domain.System) error {
	return s.syncDecommissionedPoolProjection(ctx, sys, sys.Revision)
}

func (s *Service) syncDecommissionedPoolProjection(ctx context.Context, prev domain.System, entityRev int64) error {
	decommissioned := prev
	decommissioned.Status = domain.SystemDecommissioned
	decommissioned.Revision = entityRev
	return s.syncSystemProjection(ctx, decommissioned)
}

func (s *Service) syncUpdatedSystemProjection(ctx context.Context, prev, next domain.System) error {
	if prev.PoolID != "" && prev.PoolID != next.PoolID {
		if err := s.syncDecommissionedPoolProjection(ctx, prev, next.Revision); err != nil {
			return err
		}
	}
	return s.syncSystemProjection(ctx, next)
}

func (s *Service) ensureSystemPoolChangeAllowed(ctx context.Context, prev domain.System) error {
	if prev.Status == domain.SystemOnline {
		return conflict(ErrCodeStateConflict, "system must be drained or paused before changing pool_id", nil)
	}
	reserved, err := s.deps.Aux.PoolSystemReservedSlots(ctx, prev.PoolID, prev.ID)
	if err != nil {
		return translateError(err)
	}
	if reserved > 0 {
		return conflict(ErrCodeStateConflict, "system still holds reserved attempt slots in its current pool; drain before changing pool_id", nil)
	}
	return nil
}

func (s *Service) syncBudgetProjection(ctx context.Context, b domain.Budget) error {
	return translateError(s.deps.Aux.SyncBudgetLimit(ctx, b.ID, b.Limit, b.Revision))
}

func (s *Service) releaseLeaseProjection(ctx context.Context, l domain.ExclusiveLease) error {
	err := s.deps.Leases.Release(ctx, l.Key, l.HolderID, l.FenceToken)
	if err != nil {
		err = translateError(err)
		// Missing, expired or superseded fence state already means this exact
		// lease no longer authorizes anything; retrying that post-delete projection
		// must converge without touching the newer fence.
		if ce, ok := AsControlError(err); ok && (ce.Code == ErrCodeLeaseExpired || ce.Code == ErrCodeStateConflict || ce.Code == ErrCodeFenceMismatch) {
			return nil
		}
		return err
	}
	return nil
}

// ListSystems lists System records with cursor pagination.
func (s *Service) ListSystems(ctx context.Context, cursor string, limit int) (ListPage[domain.System], error) {
	return listEntities[domain.System](ctx, s, domain.KindSystem, cursor, limit)
}

// CreateSystem creates a System and projects its status into {pool:<pid>}:sys:<sid>.
func (s *Service) CreateSystem(ctx context.Context, opts MutateOptions, sys domain.System) (domain.System, int64, error) {
	return createEntity(ctx, s, domain.KindSystem, opts, sys, func(v *domain.System) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, created domain.System) error {
			return s.syncSystemProjection(ctx, created)
		})
}

// GetSystem loads a System by ID.
func (s *Service) GetSystem(ctx context.Context, id string) (domain.System, int64, error) {
	return getEntity[domain.System](ctx, s, domain.KindSystem, id)
}

// PutSystem updates a System with If-Match CAS and syncs its pool projection.
func (s *Service) PutSystem(ctx context.Context, id string, opts MutateOptions, sys domain.System) (domain.System, int64, error) {
	guard := func(ctx context.Context) error {
		prev, _, err := getEntity[domain.System](ctx, s, domain.KindSystem, id)
		if err != nil {
			return err
		}
		if prev.PoolID == sys.PoolID {
			return nil
		}
		return s.ensureSystemPoolChangeAllowed(ctx, prev)
	}
	return putEntity(ctx, s, domain.KindSystem, id, opts, sys, func(v *domain.System) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, prev, next domain.System) error {
			return s.syncUpdatedSystemProjection(ctx, prev, next)
		}, guard)
}

// DeleteSystem enforces ApprovalPolicy(systems:delete) inside the same
// precondition-checked delete path as the journaled mutation, then deletes the
// System and repairs its pool projection through the normal recovery path.
func (s *Service) DeleteSystem(ctx context.Context, id string, opts MutateOptions) error {
	guard := func(ctx context.Context, lifecycle string) error {
		return s.requireApproval(ctx, domain.ApprovalSystemsDelete, id, opts, "delete:system", lifecycle)
	}
	return deleteEntity(ctx, s, domain.KindSystem, id, opts, func(ctx context.Context, prevRaw json.RawMessage) error {
		var prev domain.System
		if err := json.Unmarshal(prevRaw, &prev); err != nil {
			return err
		}
		return s.syncDeletedSystemProjection(ctx, prev)
	}, guard)
}

func (s *Service) transitionSystem(ctx context.Context, opts MutateOptions, id string, event domain.SystemEvent) (AcceptedResult, error) {
	var zero AcceptedResult
	if err := domain.ValidateEntityID(domain.KindSystem, id); err != nil {
		return zero, badRequest(err.Error(), err)
	}
	requiredRev, reqPayload, err := systemTransitionRequest(id, event, opts)
	if err != nil {
		return zero, err
	}
	preRev, err := preflightSystemRevision(ctx, s, id)
	if err != nil {
		return zero, err
	}
	expectedStatus := systemTransitionTarget(event)
	sagaToken := id + "#rev:" + strconv.FormatInt(preRev, 10)
	res, err := runIdempotent(ctx, s, opts, "system:"+string(event), id, reqPayload, sagaToken, "",
		func(ctx context.Context, assignedID string, recovering bool) (idemOutcome[AcceptedResult], error) {
			return s.executeSystemTransition(ctx, opts, id, assignedID, event, expectedStatus, requiredRev, recovering)
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

func systemTransitionRequest(id string, event domain.SystemEvent, opts MutateOptions) (int64, map[string]string, error) {
	reqPayload := map[string]string{"id": id, "event": string(event)}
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

func (s *Service) executeSystemTransition(ctx context.Context, opts MutateOptions, id, sagaToken string, event domain.SystemEvent, expectedStatus domain.SystemStatus, requiredRev int64, recovering bool) (idemOutcome[AcceptedResult], error) {
	var out idemOutcome[AcceptedResult]
	if recovering {
		recovered, ok, err := s.recoverSystemTransition(ctx, opts, id, sagaToken, event, expectedStatus, requiredRev)
		if err != nil || ok {
			return recovered, err
		}
	}
	sys, curRev, err := getEntity[domain.System](ctx, s, domain.KindSystem, id)
	if err != nil {
		return out, err
	}
	if requiredRev != 0 && curRev != requiredRev {
		return out, preconditionFailed(fmt.Sprintf("system revision is rev-%d, not the required rev-%d", curRev, requiredRev), nil)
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
		if err := s.deps.Aux.SyncPoolSystem(ctx, sys, sys.Revision); err != nil {
			return out, translateError(err)
		}
		if err := s.emitEventWithID(ctx, sagaEventID(opts, "system:"+string(event), id), "system."+string(event), id, &sys.ID, nil, systemTransitionEventData(event, sys, opts, requiredRev)); err != nil {
			return out, err
		}
	}
	return idemOutcome[AcceptedResult]{Value: AcceptedResult{ID: id, State: string(sys.Status)}, Status: 202}, nil
}

func systemTransitionEventData(event domain.SystemEvent, sys domain.System, opts MutateOptions, requiredRev int64) map[string]any {
	data := map[string]any{"id": sys.ID, "status": string(sys.Status)}
	if event != domain.SystemApprove && event != domain.SystemReject {
		return data
	}
	data["reviewed_revision"] = requiredRev
	data["resulting_revision"] = sys.Revision
	if opts.Reviewer != "" {
		data["reviewer"] = opts.Reviewer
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

func (s *Service) recoverSystemTransition(ctx context.Context, opts MutateOptions, id, sagaToken string, transitionEvent domain.SystemEvent, expectedStatus domain.SystemStatus, requiredRev int64) (idemOutcome[AcceptedResult], bool, error) {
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
		if err := s.deps.Aux.SyncPoolSystem(ctx, sys, sys.Revision); err != nil {
			return out, false, translateError(err)
		}
		if err := s.emitEventWithID(ctx, sagaEventID(opts, "system:"+string(transitionEvent), id), "system."+string(transitionEvent), id, &sys.ID, nil, systemTransitionEventData(transitionEvent, sys, opts, requiredRev)); err != nil {
			return out, false, err
		}
	}
	return idemOutcome[AcceptedResult]{Value: AcceptedResult{ID: id, State: string(sys.Status)}, Status: 202}, true, nil
}

// ApproveSystem admits a pending System as online capacity.
func (s *Service) ApproveSystem(ctx context.Context, opts MutateOptions, id string) (AcceptedResult, error) {
	return s.transitionSystem(ctx, opts, id, domain.SystemApprove)
}

// RejectSystem rejects a pending System as capacity.
func (s *Service) RejectSystem(ctx context.Context, opts MutateOptions, id string) (AcceptedResult, error) {
	return s.transitionSystem(ctx, opts, id, domain.SystemReject)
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
			return s.syncBudgetProjection(ctx, created)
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
	var guards []func(context.Context) error
	if err == nil && b.Limit > prev.Limit {
		reqHash, hashErr := canonicalRequestHash("put:budget", id, b)
		if hashErr != nil {
			return domain.Budget{}, 0, hashErr
		}
		operation := "put:budget:" + reqHash
		guards = append(guards, func(ctx context.Context) error {
			return s.requireApproval(ctx, domain.ApprovalBudgetsIncrease, id, opts, operation)
		})
	}
	return putEntity(ctx, s, domain.KindBudget, id, opts, b, func(v *domain.Budget) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, _, next domain.Budget) error {
			return s.syncBudgetProjection(ctx, next)
		}, guards...)
}

func (s *Service) DeleteBudget(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s, domain.KindBudget, id, opts, nil)
}

// --- ExclusiveLeases ---

func (s *Service) ListExclusiveLeases(ctx context.Context, cursor string, limit int) (ListPage[domain.ExclusiveLease], error) {
	return listEntities[domain.ExclusiveLease](ctx, s, domain.KindExclusiveLease, cursor, limit)
}

func validWorkerLeaseKey(key string) bool {
	prefix, rest, ok := strings.Cut(key, ":")
	if !ok || prefix != "worker" {
		return false
	}
	component, duty, found := strings.Cut(rest, ":")
	return found && component != "" && duty != "" && !strings.Contains(duty, ":")
}

func validateWorkerLeaseTTL(ttlMS int64) error {
	if ttlMS < 1 || ttlMS > math.MaxInt64/int64(time.Millisecond) {
		return unprocessable(ErrCodeUnprocessable, "worker lease ttl_ms is outside the portable duration range", nil)
	}
	return nil
}

// AcquireWorkerLease atomically allocates the next Redis fence and records a
// worker singleton lease entity. It is deliberately non-idempotent: retrying a
// timed-out acquisition as a new request can never replay an expired lock as
// success. If entity persistence fails after the atomic acquire, the service
// best-effort releases exactly the holder+fence it just created; expiry remains
// the safe fallback when compensation is impossible.
func (s *Service) AcquireWorkerLease(ctx context.Context, key, holderID string, ttlMS int64) (domain.ExclusiveLease, int64, error) {
	if !validWorkerLeaseKey(key) {
		return domain.ExclusiveLease{}, 0, unprocessable(ErrCodeUnprocessable, "worker lease key must match worker:<component>:<duty>", nil)
	}
	if strings.TrimSpace(holderID) == "" {
		return domain.ExclusiveLease{}, 0, unprocessable(ErrCodeUnprocessable, "worker lease holder_id is required", nil)
	}
	if err := validateWorkerLeaseTTL(ttlMS); err != nil {
		return domain.ExclusiveLease{}, 0, err
	}
	expiresAt := s.nowUTC().Add(time.Duration(ttlMS) * time.Millisecond)
	fence, err := s.deps.Leases.AcquireNext(ctx, key, holderID, expiresAt)
	if err != nil {
		return domain.ExclusiveLease{}, 0, translateError(err)
	}
	id, err := s.deps.IDs.NewEntityID(domain.KindExclusiveLease)
	if err != nil {
		if releaseErr := s.deps.Leases.Release(ctx, key, holderID, fence); releaseErr != nil {
			return domain.ExclusiveLease{}, 0, fmt.Errorf("allocate worker lease entity id: %w; compensation release failed: %v", err, translateError(releaseErr))
		}
		return domain.ExclusiveLease{}, 0, fmt.Errorf("allocate worker lease entity id: %w", err)
	}
	candidate := domain.ExclusiveLease{
		Envelope:   domain.Envelope{ID: id},
		Key:        key,
		HolderID:   holderID,
		FenceToken: fence,
		ExpiresAt:  expiresAt,
	}
	created, rev, err := createEntity(ctx, s, domain.KindExclusiveLease, MutateOptions{IdempotencyKey: "worker-lease-acquire:" + id + ":" + strconv.FormatInt(fence, 10)}, candidate,
		func(v *domain.ExclusiveLease) *domain.Envelope { return &v.Envelope }, nil)
	if err != nil {
		if releaseErr := s.deps.Leases.Release(ctx, key, holderID, fence); releaseErr != nil {
			return domain.ExclusiveLease{}, 0, fmt.Errorf("persist worker lease entity: %w; compensation release failed: %v", err, translateError(releaseErr))
		}
		return domain.ExclusiveLease{}, 0, err
	}
	if created.Key != key || created.HolderID != holderID || created.FenceToken != fence || !created.ExpiresAt.Equal(expiresAt) {
		return domain.ExclusiveLease{}, 0, fmt.Errorf("worker lease persistence returned inconsistent lease identity")
	}
	return created, rev, nil
}

// CreateExclusiveLease enforces ApprovalPolicy(deploy:prod) for lease keys inside the configured deploy approval boundary and acquires the lease.
func (s *Service) CreateExclusiveLease(ctx context.Context, opts MutateOptions, l domain.ExclusiveLease) (domain.ExclusiveLease, int64, error) {
	var guards []func(context.Context) error
	if s.cfg.ApprovalPolicy.GuardsDeployKey(l.Key) {
		reqHash, err := canonicalRequestHash("create:exclusive_lease", l.Key, l)
		if err != nil {
			return domain.ExclusiveLease{}, 0, err
		}
		operation := "create:exclusive_lease:" + reqHash
		guards = append(guards, func(ctx context.Context) error {
			return s.requireApproval(ctx, domain.ApprovalDeployProd, l.Key, opts, operation)
		})
	}
	return createEntity(ctx, s, domain.KindExclusiveLease, opts, l, func(v *domain.ExclusiveLease) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, created domain.ExclusiveLease) error {
			_, err := s.deps.Leases.Acquire(ctx, created.Key, created.HolderID, created.FenceToken, created.ExpiresAt)
			return translateError(err)
		}, guards...)
}

func (s *Service) GetExclusiveLease(ctx context.Context, id string) (domain.ExclusiveLease, int64, error) {
	return getEntity[domain.ExclusiveLease](ctx, s, domain.KindExclusiveLease, id)
}

// RenewWorkerLease extends one worker singleton lease using a server-side TTL.
// It reuses the ordinary lease update path so Redis renewal, If-Match,
// optimistic revisioning and mutation journaling remain identical, while the
// worker-only key boundary keeps this endpoint outside deploy lease administration.
func (s *Service) RenewWorkerLease(ctx context.Context, id string, opts MutateOptions, ttlMS int64) (domain.ExclusiveLease, int64, error) {
	if err := validateWorkerLeaseTTL(ttlMS); err != nil {
		return domain.ExclusiveLease{}, 0, err
	}
	cur, _, err := s.GetExclusiveLease(ctx, id)
	if err != nil {
		return domain.ExclusiveLease{}, 0, err
	}
	if !validWorkerLeaseKey(cur.Key) {
		return domain.ExclusiveLease{}, 0, unprocessable(ErrCodeUnprocessable, "lease is not a worker singleton lease", nil)
	}
	candidate := cur
	candidate.ExpiresAt = s.nowUTC().Add(time.Duration(ttlMS) * time.Millisecond)
	return s.PutExclusiveLease(ctx, id, opts, candidate)
}

// ReleaseWorkerLease releases one held worker singleton lease through the
// ordinary journaled lease-delete mutation. The worker-only key check happens
// before delegation; the delete path then owns If-Match validation, crash
// recovery and Redis release replay. Removing the current-state entity does
// not erase fence authority because Redis retains last_fence independently in
// the lease hash, while the mutation journal/outbox remain the audit evidence.
func (s *Service) ReleaseWorkerLease(ctx context.Context, id string, opts MutateOptions) error {
	cur, _, err := s.GetExclusiveLease(ctx, id)
	if err != nil {
		return err
	}
	if !validWorkerLeaseKey(cur.Key) {
		return unprocessable(ErrCodeUnprocessable, "lease is not a worker singleton lease", nil)
	}
	return s.DeleteExclusiveLease(ctx, id, opts)
}

// PutExclusiveLease updates/renews an ExclusiveLease behind fence checks and the configured deploy approval boundary.
func (s *Service) PutExclusiveLease(ctx context.Context, id string, opts MutateOptions, l domain.ExclusiveLease) (domain.ExclusiveLease, int64, error) {
	cur, _, err := getEntity[domain.ExclusiveLease](ctx, s, domain.KindExclusiveLease, id)
	if err != nil {
		return domain.ExclusiveLease{}, 0, err
	}
	if l.Key != cur.Key || l.HolderID != cur.HolderID || l.FenceToken != cur.FenceToken {
		return domain.ExclusiveLease{}, 0, unprocessable(ErrCodeUnprocessable, "lease key, holder_id and fence_token are immutable", nil)
	}
	var validationGuards, commitGuards []func(context.Context) error
	if s.cfg.ApprovalPolicy.GuardsDeployKey(cur.Key) {
		reqHash, err := canonicalRequestHash("put:exclusive_lease", id, l)
		if err != nil {
			return domain.ExclusiveLease{}, 0, err
		}
		operation := "put:exclusive_lease:" + reqHash
		validationOpts := opts
		validationOpts.DryRun = true
		validationGuards = append(validationGuards, func(ctx context.Context) error {
			return s.requireApprovalMode(ctx, domain.ApprovalDeployProd, cur.Key, validationOpts, operation, false)
		})
		commitGuards = append(commitGuards, func(ctx context.Context) error {
			return s.requireApproval(ctx, domain.ApprovalDeployProd, cur.Key, opts, operation)
		})
	}
	// Renew the Redis lease before committing the entity update using only the
	// persisted key/holder/fence tuple. Renewal is idempotent for the same
	// expiry so a retry after a post-renew save failure can converge.
	if !opts.DryRun {
		validationOpts := opts
		validationOpts.DryRun = true
		// The validation pass checks approval presence without spending it after
		// the If-Match and domain checks and before the Redis lease is renewed,
		// so a 412/422 never consumes one and renewal never happens without an
		// approvable mutation. The commit pass spends it only after renewal.
		if _, _, err := putEntity(ctx, s, domain.KindExclusiveLease, id, validationOpts, l, func(v *domain.ExclusiveLease) *domain.Envelope { return &v.Envelope }, nil, validationGuards...); err != nil {
			return domain.ExclusiveLease{}, 0, err
		}
		if err := translateError(s.deps.Leases.Renew(ctx, cur.Key, cur.HolderID, cur.FenceToken, l.ExpiresAt)); err != nil {
			return domain.ExclusiveLease{}, 0, err
		}
	}
	return putEntity(ctx, s, domain.KindExclusiveLease, id, opts, l, func(v *domain.ExclusiveLease) *domain.Envelope { return &v.Envelope }, nil, commitGuards...)
}

func (s *Service) DeleteExclusiveLease(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s, domain.KindExclusiveLease, id, opts, func(ctx context.Context, prevRaw json.RawMessage) error {
		var prev domain.ExclusiveLease
		if err := json.Unmarshal(prevRaw, &prev); err != nil {
			return err
		}
		return s.releaseLeaseProjection(ctx, prev)
	})
}
