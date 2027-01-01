package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control/centralconfig"
	"github.com/GroepOnline/Smart-load-orchestra/internal/control/onboarding"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func isImportAllowedKind(kind domain.EntityKind) bool {
	return centralconfig.IsImportAllowedKind(kind)
}

// ExportConfig exports all Control Plane configuration entities into a deterministic ConfigBundle.
func (s *configPolicyService) ExportConfig(ctx context.Context) (ConfigBundle, error) {
	resources := make([]json.RawMessage, 0)
	for _, kind := range centralconfig.ExportOrder {
		cursor := ""
		for {
			items, next, err := s.svc.deps.Entities.Scan(ctx, kind, cursor, s.svc.cfg.MaxPageLimit)
			if err != nil {
				return ConfigBundle{}, translateError(err)
			}
			resources = append(resources, items...)
			if next == "" {
				break
			}
			cursor = next
		}
	}
	return ConfigBundle{Resources: resources}, nil
}

type validatedBundleItem struct {
	kind        domain.EntityKind
	id          string
	raw         json.RawMessage
	poolSys     *domain.System
	rule        *domain.Rule
	budget      *domain.Budget
	tenantQuota *domain.TenantQuota
}

// ImportConfig validates every resource in bundle BEFORE mutating any store,
// enforces If-Match against ConfigRevision/PlatformPolicy, supports ?dry_run=true,
// and returns Accepted + the updated revision.
func (s *configPolicyService) ImportConfig(ctx context.Context, opts MutateOptions, bundle ConfigBundle) (AcceptedResult, int64, error) {
	var zero AcceptedResult
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return zero, 0, err
	}
	if bundle.Resources == nil {
		return zero, 0, unprocessable(ErrCodeUnprocessable, "config bundle resources must be present", nil)
	}
	items, err := s.svc.validateBundleItems(ctx, bundle.Resources)
	if err != nil {
		return zero, 0, err
	}
	if opts.DryRun {
		return s.svc.validateImportDryRun(ctx, pre, items, opts)
	}

	mutationOpts, err := importMutationOptions(opts, pre.revision, bundle)
	if err != nil {
		return zero, 0, err
	}
	recoveryToken, err := canonicalRequestHash("config-import-recovery", "config-import", map[string]string{
		"tenant":          idempotencyTenant(mutationOpts),
		"idempotency_key": mutationOpts.IdempotencyKey,
	})
	if err != nil {
		return zero, 0, err
	}
	res, err := runIdempotent(ctx, s.svc, mutationOpts, "config:import", "config-import", bundle, recoveryToken, "",
		func(ctx context.Context, recoveryToken string, recovering bool) (idemOutcome[AcceptedResult], error) {
			curRev, revisionToken, fromConfigRev, err := s.svc.currentConfigRevision(ctx)
			if err != nil {
				return idemOutcome[AcceptedResult]{}, err
			}
			if err := checkImportRevision(curRev, pre.revision, revisionToken, recoveryToken, recovering); err != nil {
				return idemOutcome[AcceptedResult]{}, beforeSideEffects(err)
			}
			if err := s.svc.validateBundleImportApprovals(ctx, items, mutationOpts, false); err != nil {
				return idemOutcome[AcceptedResult]{}, beforeSideEffects(err)
			}
			newRev, err := s.svc.advanceImportConfigRevision(ctx, curRev, pre.revision, fromConfigRev, recovering, recoveryToken)
			if err != nil {
				return idemOutcome[AcceptedResult]{}, err
			}
			// Approvals are spent only after the config-revision CAS has
			// succeeded, so a stale If-Match (412) never burns one. Replays
			// short-circuit on the consumed token. A post-CAS approval failure is
			// deliberately not an ApprovalRequiredError: the idempotency record must
			// remain inflight so the same key recovers the partially committed saga.
			if err := s.svc.validateBundleImportApprovals(ctx, items, mutationOpts, true); err != nil {
				return idemOutcome[AcceptedResult]{}, postRevisionApprovalError(err)
			}
			if err := s.svc.persistBundleItems(ctx, items, recovering); err != nil {
				return idemOutcome[AcceptedResult]{}, err
			}
			if err := s.svc.emitEventWithID(ctx, sagaEventID(mutationOpts, "config:import", "config-import"), "config.imported", "config-import", nil, nil, map[string]any{
				"revision": newRev,
				"count":    len(items),
			}); err != nil {
				return idemOutcome[AcceptedResult]{}, err
			}
			return idemOutcome[AcceptedResult]{
				Value:    AcceptedResult{ID: "config-import", State: "accepted"},
				Revision: newRev,
				Status:   202,
			}, nil
		})
	if err != nil {
		return zero, 0, err
	}
	return res.Value, res.Revision, nil
}

// postRevisionApprovalError hides ApprovalRequiredError after the config
// revision CAS. executeIdempotent may abort validation-only approval errors,
// but at this point the saga has a committed revision fence and must remain
// recoverable under the same Idempotency-Key.
func postRevisionApprovalError(err error) error {
	if approvalRequired, ok := errors.AsType[*ApprovalRequiredError](err); ok {
		return conflict(ErrCodeStateConflict, fmt.Sprintf("approval consumption after config revision CAS failed; retry the same Idempotency-Key after deciding approval %s", approvalRequired.Approval.ID), nil)
	}
	return err
}

func (s *configPolicyService) validateImportDryRun(ctx context.Context, pre parsedPrecondition, items []validatedBundleItem, opts MutateOptions) (AcceptedResult, int64, error) {
	curRev, _, _, err := s.svc.currentConfigRevision(ctx)
	if err != nil {
		return AcceptedResult{}, 0, err
	}
	if curRev != pre.revision {
		return AcceptedResult{}, 0, preconditionFailed(fmt.Sprintf("config revision %d != %d", curRev, pre.revision), nil)
	}
	if err := s.svc.validateBundleImportApprovals(ctx, items, opts, false); err != nil {
		return AcceptedResult{}, 0, err
	}
	return AcceptedResult{ID: "config-import", State: "validated"}, curRev + 1, nil
}

func importMutationOptions(opts MutateOptions, revision int64, bundle ConfigBundle) (MutateOptions, error) {
	mutationOpts := opts
	if mutationOpts.IdempotencyKey != "" {
		return mutationOpts, nil
	}
	// If-Match plus the canonical bundle names the exact configuration
	// transition the caller intends. Including the bundle hash keeps a
	// different first writer on the same base revision on the normal 412
	// conflict path instead of colliding with this operation's replay record.
	reqHash, err := canonicalRequestHash("config:import", "config-import", bundle)
	if err != nil {
		return MutateOptions{}, err
	}
	mutationOpts.IdempotencyKey = fmt.Sprintf("ifmatch-rev-%d-%s", revision, reqHash)
	return mutationOpts, nil
}

func (s *configPolicyService) currentConfigRevision(ctx context.Context) (rev int64, revisionToken string, fromConfigRev bool, err error) {
	rev, revisionToken, err = s.svc.deps.Aux.LoadConfigRevision(ctx)
	if err == nil {
		return rev, revisionToken, true, nil
	}
	if !errors.Is(err, redisstore.ErrNotFound) {
		return 0, "", false, translateError(err)
	}
	_, polRev, polErr := s.svc.loadActivePolicy(ctx)
	if polErr != nil {
		return 0, "", false, polErr
	}
	return polRev, "", false, nil
}

func (s *configPolicyService) advanceConfigRevision(ctx context.Context, curRev int64, fromConfigRev bool, importToken string) (int64, error) {
	if !fromConfigRev {
		if err := s.svc.deps.Aux.InitConfigRevision(ctx); err != nil && !errors.Is(err, redisstore.ErrAlreadyExists) {
			return 0, translateError(err)
		}
		rev := int64(1)
		for rev <= curRev {
			next, err := s.svc.deps.Aux.BumpConfigRevision(ctx, rev, importToken)
			if err != nil {
				return 0, translateError(err)
			}
			rev = next
		}
		return rev, nil
	}
	newRev, err := s.svc.deps.Aux.BumpConfigRevision(ctx, curRev, importToken)
	if err != nil {
		return 0, translateError(err)
	}
	return newRev, nil
}

// checkImportRevision validates the import precondition before any bundle-side
// approval or revision mutation. Recovery may continue only when the stored
// revision proves this saga performed the target bump, or while catching up a
// partially initialized revision counter.
func checkImportRevision(curRev, baseRev int64, revisionToken, recoveryToken string, recovering bool) error {
	target := baseRev + 1
	if curRev == baseRev || (recovering && curRev < baseRev) {
		return nil
	}
	if recovering && curRev == target && revisionToken != "" && revisionToken == recoveryToken {
		return nil
	}
	return preconditionFailed(fmt.Sprintf("config revision %d != %d", curRev, baseRev), nil)
}

// validateBundleImportApprovals checks (consume=false) or spends (consume=true)
// the budgets:increase approvals a bundle needs.
func (s *configPolicyService) validateBundleImportApprovals(ctx context.Context, items []validatedBundleItem, opts MutateOptions, consume bool) error {
	for _, item := range items {
		if item.budget == nil {
			continue
		}
		if err := s.svc.validateBudgetImportApproval(ctx, item.budget, opts, consume); err != nil {
			return err
		}
	}
	return nil
}

// advanceImportConfigRevision performs the config-revision CAS once per import
// saga. Ownership of the target revision is validated before recovery reaches
// this function; the token is persisted with every bump this saga performs.
func (s *configPolicyService) advanceImportConfigRevision(ctx context.Context, curRev, baseRev int64, fromConfigRev, recovering bool, recoveryToken string) (int64, error) {
	target := baseRev + 1
	switch {
	case recovering && curRev == target:
		return curRev, nil
	case curRev == baseRev:
		return s.svc.advanceConfigRevision(ctx, curRev, fromConfigRev, recoveryToken)
	case recovering && curRev < baseRev:
		rev := curRev
		for rev < target {
			next, err := s.svc.deps.Aux.BumpConfigRevision(ctx, rev, recoveryToken)
			if err != nil {
				return 0, translateError(err)
			}
			if next <= rev {
				return 0, fmt.Errorf("control: ConfigRevision did not advance from %d", rev)
			}
			rev = next
		}
		return rev, nil
	default:
		return 0, preconditionFailed(fmt.Sprintf("config revision %d != %d", curRev, baseRev), nil)
	}
}

func (s *configPolicyService) loadOptionalPolicy(ctx context.Context) (*domain.PlatformPolicy, error) {
	active, _, err := s.svc.loadActivePolicy(ctx)
	if err == nil {
		return &active, nil
	}
	if isNotFoundControlError(err) {
		return nil, nil
	}
	return nil, err
}

// GetOnboardingStatus returns active ConfigRevision ETag, bootstrapped pool/profile defaults, and readiness hints.
func (s *configPolicyService) GetOnboardingStatus(ctx context.Context) (onboarding.Status, int64, error) {
	rev, _, _, err := s.svc.currentConfigRevision(ctx)
	if err != nil && !isNotFoundControlError(err) {
		return onboarding.Status{}, 0, err
	}
	pol, err := s.loadOptionalPolicy(ctx)
	if err != nil {
		return onboarding.Status{}, 0, err
	}
	snap, err := onboarding.LoadSnapshot(ctx, s.svc.deps.Entities, s.svc.cfg.MaxPageLimit)
	if err != nil {
		return onboarding.Status{}, 0, translateError(err)
	}
	return onboarding.BuildStatus(rev, pol, snap), rev, nil
}

// OnboardCIRepository validates and atomically persists CI repository entities with If-Match and Idempotency-Key.
func (s *configPolicyService) OnboardCIRepository(ctx context.Context, opts MutateOptions, req onboarding.CIRepositoryRequest) (onboarding.CIRepositoryResult, int64, error) {
	var zero onboarding.CIRepositoryResult
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return zero, 0, err
	}
	if opts.IdempotencyKey == "" {
		return zero, 0, badRequest("Idempotency-Key header is required", nil)
	}
	plan, items, err := s.prepareCIRepositoryPlan(ctx, req)
	if err != nil {
		return zero, 0, err
	}
	if opts.DryRun {
		return s.onboardCIRepositoryDryRun(ctx, pre.revision, plan.Result)
	}
	return s.commitOnboardCIRepository(ctx, opts, pre.revision, req, plan, items)
}

func (s *configPolicyService) prepareCIRepositoryPlan(ctx context.Context, req onboarding.CIRepositoryRequest) (onboarding.Plan, []validatedBundleItem, error) {
	snap, err := onboarding.LoadSnapshot(ctx, s.svc.deps.Entities, s.svc.cfg.MaxPageLimit)
	if err != nil {
		return onboarding.Plan{}, nil, translateError(err)
	}
	pol, err := s.loadOptionalPolicy(ctx)
	if err != nil {
		return onboarding.Plan{}, nil, err
	}
	plan, err := onboarding.PlanCIRepository(req, pol, snap, s.svc.nowUTC(), s.svc.deps.IDs.NewEntityID)
	if err != nil {
		return onboarding.Plan{}, nil, translateOnboardingError(err)
	}
	if plan.ExistingSecRef != "" {
		if _, _, loadErr := s.svc.deps.Entities.Load(ctx, domain.KindSecretRef, plan.ExistingSecRef); loadErr != nil {
			return onboarding.Plan{}, nil, translateError(loadErr)
		}
	}
	items, err := s.svc.validateBundleItems(ctx, plan.Resources)
	if err != nil {
		return onboarding.Plan{}, nil, err
	}
	return plan, items, nil
}

func (s *configPolicyService) onboardCIRepositoryDryRun(ctx context.Context, wantRev int64, res onboarding.CIRepositoryResult) (onboarding.CIRepositoryResult, int64, error) {
	curRev, _, _, err := s.svc.currentConfigRevision(ctx)
	if err != nil {
		return onboarding.CIRepositoryResult{}, 0, err
	}
	if curRev != wantRev {
		return onboarding.CIRepositoryResult{}, 0, preconditionFailed(fmt.Sprintf("config revision %d != %d", curRev, wantRev), nil)
	}
	res.ConfigRevision, res.ETag, res.DryRun = curRev+1, domain.ETag(curRev+1), true
	return res, curRev + 1, nil
}

func (s *configPolicyService) commitOnboardCIRepository(ctx context.Context, opts MutateOptions, wantRev int64, req onboarding.CIRepositoryRequest, plan onboarding.Plan, items []validatedBundleItem) (onboarding.CIRepositoryResult, int64, error) {
	recoveryToken, err := canonicalRequestHash("onboarding-ci-repo-recovery", req.Repository, map[string]string{"tenant": idempotencyTenant(opts), "idempotency_key": opts.IdempotencyKey})
	if err != nil {
		return onboarding.CIRepositoryResult{}, 0, err
	}
	res, err := runIdempotent(ctx, s.svc, opts, "onboarding:ci-repository", req.Repository, req, recoveryToken, "",
		func(ctx context.Context, token string, recovering bool) (idemOutcome[onboarding.CIRepositoryResult], error) {
			curRev, revisionToken, fromConfigRev, revErr := s.svc.currentConfigRevision(ctx)
			if revErr != nil {
				return idemOutcome[onboarding.CIRepositoryResult]{}, revErr
			}
			if chkErr := checkImportRevision(curRev, wantRev, revisionToken, token, recovering); chkErr != nil {
				return idemOutcome[onboarding.CIRepositoryResult]{}, beforeSideEffects(chkErr)
			}
			newRev, advErr := s.svc.advanceImportConfigRevision(ctx, curRev, wantRev, fromConfigRev, recovering, token)
			if advErr != nil {
				return idemOutcome[onboarding.CIRepositoryResult]{}, advErr
			}
			if persistErr := s.svc.persistBundleItems(ctx, items, recovering); persistErr != nil {
				return idemOutcome[onboarding.CIRepositoryResult]{}, persistErr
			}
			if evErr := s.svc.emitEventWithID(ctx, sagaEventID(opts, "onboarding:ci-repository", req.Repository), "onboarding.ci_repository.registered", plan.Result.SourceID, nil, nil, map[string]any{"repository": plan.Result.Repository, "source_id": plan.Result.SourceID, "rule_id": plan.Result.RuleID, "revision": newRev}); evErr != nil {
				return idemOutcome[onboarding.CIRepositoryResult]{}, evErr
			}
			out := plan.Result
			out.ConfigRevision, out.ETag = newRev, domain.ETag(newRev)
			return idemOutcome[onboarding.CIRepositoryResult]{Value: out, Revision: newRev, Status: 201}, nil
		})
	if err != nil {
		return onboarding.CIRepositoryResult{}, 0, err
	}
	return res.Value, res.Revision, nil
}

func isNotFoundControlError(err error) bool {
	ce, ok := errors.AsType[*ControlError](err)
	return ok && ce.StatusHint == 404
}

func translateOnboardingError(err error) error {
	switch {
	case errors.Is(err, onboarding.ErrNotFound):
		return notFound(err.Error(), err)
	case errors.Is(err, onboarding.ErrValidation):
		return unprocessable(ErrCodeUnprocessable, err.Error(), err)
	default:
		return translateError(err)
	}
}
