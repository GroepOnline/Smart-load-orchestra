package control

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// RegistrationBinding is the exact reviewer-approved System evidence for a
// node registration. SystemRevision is input proof only; the registration
// stores the resulting System identity, not a mutable revision snapshot.
type RegistrationBinding struct {
	SystemID       string `json:"system_id"`
	SystemRevision int64  `json:"system_revision"`
}

// IsEmpty reports whether no filter predicates are set.
func (f RegistrationListFilter) IsEmpty() bool {
	return f.Status == nil
}

// Validate checks every populated registration filter predicate before querying storage.
func (f RegistrationListFilter) Validate() error {
	if f.Status != nil && !f.Status.Valid() {
		return badRequest(fmt.Sprintf("invalid registration status %q", *f.Status), nil)
	}
	return nil
}

// GetRegistration loads one Registration and its current revision.
func (s *Service) GetRegistration(ctx context.Context, id string) (domain.Registration, int64, error) {
	return getEntity[domain.Registration](ctx, s, domain.KindRegistration, id)
}

// ListRegistrations returns a cursor-paginated page of Registrations, using the
// secondary status index when filter.Status is set.
func (s *Service) ListRegistrations(ctx context.Context, filter RegistrationListFilter, cursor string, limit int) (ListPage[domain.Registration], error) {
	if err := filter.Validate(); err != nil {
		return ListPage[domain.Registration]{}, err
	}
	if filter.IsEmpty() {
		return listEntities[domain.Registration](ctx, s, domain.KindRegistration, cursor, limit)
	}
	return listRegistrationsFiltered(ctx, s, *filter.Status, cursor, limit)
}

func listRegistrationsFiltered(ctx context.Context, s *Service, status domain.RegistrationStatus, cursor string, limit int) (ListPage[domain.Registration], error) {
	var zero ListPage[domain.Registration]
	n, err := s.normalizeLimit(limit)
	if err != nil {
		return zero, err
	}
	if _, err := s.deps.Aux.BackfillRegistrationStatusIndexes(ctx, max(n, 64)); err != nil {
		return zero, translateError(err)
	}
	batchSize := max(n+1, 32)
	items := make([]domain.Registration, 0, n)
	var staleIDs []string
	scanCursor := cursor
	seenCursors := map[string]bool{cursor: true}
	hasMore := false

	for !hasMore {
		ids, batchNext, err := s.deps.Aux.ListRegistrationStatusIDs(ctx, status, scanCursor, batchSize)
		if err != nil {
			return zero, translateError(err)
		}
		var batchStale []string
		items, batchStale, hasMore, err = collectFilteredRegistrationBatch(ctx, s, status, ids, items, n)
		if err != nil {
			return zero, err
		}
		staleIDs = append(staleIDs, batchStale...)
		if hasMore || batchNext == "" {
			break
		}
		if seenCursors[batchNext] {
			return zero, conflict(ErrCodeStateConflict, "registration status index cursor did not make progress", nil)
		}
		seenCursors[batchNext] = true
		scanCursor = batchNext
	}

	if len(staleIDs) > 0 {
		// Best-effort lazy pruning: stale members are already excluded from the
		// response, so a transient prune failure must not fail the read.
		_ = s.deps.Aux.PruneRegistrationStatusIDs(ctx, status, staleIDs...)
	}
	var nextCursor string
	if hasMore && len(items) > 0 {
		nextCursor = items[len(items)-1].ID
	}
	return ListPage[domain.Registration]{Items: items, NextCursor: nextCursor}, nil
}

func collectFilteredRegistrationBatch(
	ctx context.Context,
	s *Service,
	status domain.RegistrationStatus,
	ids []string,
	items []domain.Registration,
	limit int,
) ([]domain.Registration, []string, bool, error) {
	if len(ids) == 0 {
		return items, nil, false, nil
	}
	for _, id := range ids {
		if err := domain.ValidateEntityID(domain.KindRegistration, id); err != nil {
			return nil, nil, false, badRequest(err.Error(), err)
		}
	}
	loaded, err := s.deps.Aux.LoadRegistrationsBatch(ctx, ids)
	if err != nil {
		return nil, nil, false, translateError(err)
	}
	if len(loaded) != len(ids) {
		return nil, nil, false, fmt.Errorf("control: unexpected batch registration load count %d for %d ids", len(loaded), len(ids))
	}
	var stale []string
	for i, entry := range loaded {
		id := ids[i]
		if !entry.Found {
			stale = append(stale, id)
			continue
		}
		var reg domain.Registration
		if err := json.Unmarshal(entry.Payload, &reg); err != nil {
			return nil, nil, false, fmt.Errorf("control: decode %s %q: %w", domain.KindRegistration, id, err)
		}
		if reg.Status != status {
			stale = append(stale, id)
			continue
		}
		if len(items) < limit {
			items = append(items, reg)
			continue
		}
		return items, stale, true, nil
	}
	return items, stale, false, nil
}

// ApproveRegistration approves a pending node Registration and binds it to a
// pending node-daemon System after exact revision and capability validation.
func (s *Service) ApproveRegistration(ctx context.Context, opts MutateOptions, id string, binding RegistrationBinding) (AcceptedResult, error) {
	return s.transitionRegistration(ctx, opts, id, domain.DecisionApprove, &binding)
}

// RejectRegistration rejects a pending node Registration without binding it.
func (s *Service) RejectRegistration(ctx context.Context, opts MutateOptions, id string) (AcceptedResult, error) {
	return s.transitionRegistration(ctx, opts, id, domain.DecisionReject, nil)
}

func (s *Service) transitionRegistration(ctx context.Context, opts MutateOptions, id string, event domain.DecisionEvent, binding *RegistrationBinding) (AcceptedResult, error) {
	var zero AcceptedResult
	if err := domain.ValidateEntityID(domain.KindRegistration, id); err != nil {
		return zero, badRequest(err.Error(), err)
	}
	requiredRev, reqPayload, err := registrationTransitionRequest(id, event, opts, binding)
	if err != nil {
		return zero, err
	}
	preRev, err := preflightRegistrationRevision(ctx, s, id)
	if err != nil {
		return zero, err
	}
	expectedStatus := registrationTransitionTarget(event)
	sagaToken := id + "#rev:" + strconv.FormatInt(preRev, 10)
	res, err := runIdempotent(ctx, s, opts, "registration:"+string(event), id, reqPayload, sagaToken, "",
		func(ctx context.Context, assignedID string, recovering bool) (idemOutcome[AcceptedResult], error) {
			return s.executeRegistrationTransition(ctx, opts, id, assignedID, event, binding, expectedStatus, requiredRev, recovering)
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

func registrationTransitionRequest(id string, event domain.DecisionEvent, opts MutateOptions, binding *RegistrationBinding) (int64, map[string]any, error) {
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return 0, nil, err
	}
	reqPayload := map[string]any{"id": id, "event": string(event), "if_match": *opts.Precondition.IfMatch}
	if event == domain.DecisionApprove {
		if binding == nil {
			return 0, nil, badRequest("registration approval binding is required", nil)
		}
		if err := domain.ValidateEntityID(domain.KindSystem, binding.SystemID); err != nil {
			return 0, nil, badRequest(err.Error(), err)
		}
		if binding.SystemRevision < 1 {
			return 0, nil, badRequest("system_revision must be positive exact reviewed revision evidence", nil)
		}
		reqPayload["system_id"] = binding.SystemID
		reqPayload["system_revision"] = binding.SystemRevision
	} else if binding != nil {
		return 0, nil, badRequest("registration rejection does not accept a system binding", nil)
	}
	return pre.revision, reqPayload, nil
}

func registrationTransitionTarget(event domain.DecisionEvent) domain.RegistrationStatus {
	switch event {
	case domain.DecisionApprove:
		return domain.RegistrationApproved
	case domain.DecisionReject:
		return domain.RegistrationRejected
	default:
		return ""
	}
}

func preflightRegistrationRevision(ctx context.Context, s *Service, id string) (int64, error) {
	_, preRev, err := getEntity[domain.Registration](ctx, s, domain.KindRegistration, id)
	if err != nil {
		return 0, err
	}
	return preRev, nil
}

func (s *Service) executeRegistrationTransition(ctx context.Context, opts MutateOptions, id, sagaToken string, event domain.DecisionEvent, binding *RegistrationBinding, expectedStatus domain.RegistrationStatus, requiredRev int64, recovering bool) (idemOutcome[AcceptedResult], error) {
	var out idemOutcome[AcceptedResult]
	if recovering {
		recovered, ok, err := s.recoverRegistrationTransition(ctx, opts, id, sagaToken, event, binding, expectedStatus)
		if err != nil || ok {
			return recovered, err
		}
	}
	prepared, err := s.prepareRegistrationTransition(ctx, id, event, binding, requiredRev)
	if err != nil {
		return out, err
	}
	if !opts.DryRun {
		if _, err := s.deps.Entities.Save(ctx, domain.KindRegistration, prepared.raw, prepared.revision); err != nil {
			return out, translateError(err)
		}
		if err := s.deps.Aux.SyncRegistrationStatusIndex(ctx, id, prepared.registration.Status); err != nil {
			return out, translateError(err)
		}
		if err := s.emitEventWithID(ctx, sagaEventID(opts, "registration:"+string(event), id), "registration."+string(event), id, nil, bindingSystemID(event, binding), registrationTransitionEventData(event, prepared.registration, binding, opts)); err != nil {
			return out, err
		}
	}
	return idemOutcome[AcceptedResult]{Value: AcceptedResult{ID: id, State: string(prepared.registration.Status)}, Status: 202}, nil
}

type preparedRegistrationTransition struct {
	registration domain.Registration
	raw          json.RawMessage
	revision     int64
}

func (s *Service) prepareRegistrationTransition(ctx context.Context, id string, event domain.DecisionEvent, binding *RegistrationBinding, requiredRev int64) (preparedRegistrationTransition, error) {
	var prepared preparedRegistrationTransition
	reg, curRev, err := getEntity[domain.Registration](ctx, s, domain.KindRegistration, id)
	if err != nil {
		return prepared, beforeSideEffects(err)
	}
	if curRev != requiredRev {
		return prepared, beforeSideEffects(preconditionFailed(fmt.Sprintf("registration revision is rev-%d, not the required rev-%d", curRev, requiredRev), nil))
	}
	if reg.SystemID != nil {
		return prepared, beforeSideEffects(conflict(ErrCodeStateConflict, "pending registration already carries system binding evidence", nil))
	}
	if event == domain.DecisionApprove {
		if err := s.validateRegistrationBinding(ctx, reg, *binding); err != nil {
			return prepared, beforeSideEffects(err)
		}
	}
	if err := reg.Apply(event); err != nil {
		return prepared, beforeSideEffects(translateError(err))
	}
	if event == domain.DecisionApprove {
		systemID := binding.SystemID
		reg.SystemID = &systemID
	}
	reg.Revision = curRev + 1
	reg.UpdatedAt = s.nowUTC()
	raw, err := json.Marshal(reg)
	if err != nil {
		return prepared, beforeSideEffects(err)
	}
	if err := s.validateRawAndDomain(ctx, domain.KindRegistration, raw, reg.Validate); err != nil {
		return prepared, beforeSideEffects(err)
	}
	return preparedRegistrationTransition{registration: reg, raw: raw, revision: curRev}, nil
}

func bindingSystemID(event domain.DecisionEvent, binding *RegistrationBinding) *string {
	if event != domain.DecisionApprove || binding == nil {
		return nil
	}
	return &binding.SystemID
}

func registrationTransitionEventData(event domain.DecisionEvent, reg domain.Registration, binding *RegistrationBinding, opts MutateOptions) map[string]any {
	data := map[string]any{
		"id":                    reg.ID,
		"status":                string(reg.Status),
		"registration_revision": reg.Revision,
	}
	if opts.Reviewer != "" {
		data["reviewer"] = opts.Reviewer
	}
	if event == domain.DecisionApprove && binding != nil {
		data["system_id"] = binding.SystemID
		data["system_revision"] = binding.SystemRevision
	}
	return data
}

func (s *Service) recoverRegistrationTransition(ctx context.Context, opts MutateOptions, id, sagaToken string, event domain.DecisionEvent, binding *RegistrationBinding, expectedStatus domain.RegistrationStatus) (idemOutcome[AcceptedResult], bool, error) {
	var out idemOutcome[AcceptedResult]
	parts := strings.Split(sagaToken, "#rev:")
	if len(parts) != 2 || parts[0] != id {
		return out, false, nil
	}
	preRev, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return out, false, nil
	}
	reg, curRev, err := getEntity[domain.Registration](ctx, s, domain.KindRegistration, id)
	if err != nil {
		return out, false, err
	}
	if curRev != preRev+1 || reg.Status != expectedStatus {
		return out, false, nil
	}
	if event == domain.DecisionApprove {
		if binding == nil || reg.SystemID == nil || *reg.SystemID != binding.SystemID {
			return out, false, nil
		}
	} else if reg.SystemID != nil {
		return out, false, nil
	}
	if !opts.DryRun {
		if err := s.deps.Aux.SyncRegistrationStatusIndex(ctx, id, reg.Status); err != nil {
			return out, false, translateError(err)
		}
		if err := s.emitEventWithID(ctx, sagaEventID(opts, "registration:"+string(event), id), "registration."+string(event), id, nil, bindingSystemID(event, binding), registrationTransitionEventData(event, reg, binding, opts)); err != nil {
			return out, false, err
		}
	}
	return idemOutcome[AcceptedResult]{Value: AcceptedResult{ID: id, State: string(reg.Status)}, Status: 202}, true, nil
}

func (s *Service) validateRegistrationBinding(ctx context.Context, reg domain.Registration, binding RegistrationBinding) error {
	sys, sysRev, err := getEntity[domain.System](ctx, s, domain.KindSystem, binding.SystemID)
	if err != nil {
		return err
	}
	if sysRev != binding.SystemRevision {
		return preconditionFailed(fmt.Sprintf("system revision is rev-%d, not the reviewed rev-%d", sysRev, binding.SystemRevision), nil)
	}
	if sys.Status != domain.SystemPending {
		return conflict(ErrCodeStateConflict, "registration binding is limited to pending Systems; online scale-out is a separate activation contract", nil)
	}
	adapter, _, err := getEntity[domain.AdapterType](ctx, s, domain.KindAdapterType, sys.AdapterTypeID)
	if err != nil {
		return err
	}
	if adapter.Name != domain.AdapterNodeDaemon {
		return unprocessable(ErrCodeUnprocessable, "registration binding requires a node-daemon System adapter", nil)
	}
	if reg.Resources.CPUMillis < sys.Resources.CPUMillis || reg.Resources.MemoryBytes < sys.Resources.MemoryBytes {
		return unprocessable(ErrCodeUnprocessable, "registration resources do not cover the reviewed System resources", nil)
	}
	if sys.Resources.DiskBytes != nil && (reg.Resources.DiskBytes == nil || *reg.Resources.DiskBytes < *sys.Resources.DiskBytes) {
		return unprocessable(ErrCodeUnprocessable, "registration disk evidence does not cover the reviewed System resources", nil)
	}
	required := make([]string, 0, len(sys.Capabilities)+len(sys.SupportedIsolation))
	required = append(required, sys.Capabilities...)
	required = append(required, sys.SupportedIsolation...)
	seen := make(map[string]bool, len(required))
	for _, capability := range required {
		if seen[capability] {
			continue
		}
		seen[capability] = true
		if !slices.Contains(reg.Capabilities, capability) {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("registration does not prove required system capability %q", capability), nil)
		}
	}
	return nil
}
