package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/control/centralconfig"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func (s *configPolicyService) validateBundleItems(ctx context.Context, resources []json.RawMessage) ([]validatedBundleItem, error) {
	items := make([]validatedBundleItem, 0, len(resources))
	var activePolicyID string
	for i, raw := range resources {
		var env struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(raw, &env); err != nil || env.ID == "" {
			return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("resources[%d]: missing or invalid id", i), err)
		}
		kind, err := domain.KindForID(env.ID)
		if err != nil || !isImportAllowedKind(kind) {
			return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("resources[%d]: unsupported entity id %q", i, env.ID), err)
		}
		if kind == domain.KindPlatformPolicy {
			// PlatformPolicy is a singleton: loadActivePolicy scans with limit 1,
			// so a second policy with a different (e.g. earlier-ULID) id would
			// silently hijack the active dispatch/dedupe/limits configuration.
			if activePolicyID == "" {
				active, _, loadErr := s.svc.loadActivePolicy(ctx)
				if loadErr != nil {
					return nil, translateError(loadErr)
				}
				activePolicyID = active.ID
			}
			if env.ID != activePolicyID {
				return nil, unprocessable(ErrCodeUnprocessable,
					fmt.Sprintf("resources[%d]: platform policy id %q does not match active policy %q", i, env.ID, activePolicyID), nil)
			}
		}
		if err := s.svc.deps.Validator.Validate(ctx, kind, raw); err != nil {
			return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("resources[%d] (%s): %v", i, kind, err), err)
		}
		item, err := validateTypedBundleItem(kind, env.ID, raw)
		if err != nil {
			return nil, translateError(err)
		}
		items = append(items, item)
	}
	return items, nil
}

func (s *configPolicyService) validateBudgetImportApproval(ctx context.Context, next *domain.Budget, opts MutateOptions, consume bool) error {
	existing, _, err := s.svc.deps.Entities.Load(ctx, domain.KindBudget, next.ID)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			return nil
		}
		return translateError(err)
	}
	var cur domain.Budget
	if err := json.Unmarshal(existing, &cur); err != nil {
		return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("existing budget %q is invalid", next.ID), err)
	}
	if next.Limit > cur.Limit {
		return s.svc.requireApprovalMode(ctx, domain.ApprovalBudgetsIncrease, next.ID, opts, "config:import", consume)
	}
	return nil
}

func validateTypedBundleItem(kind domain.EntityKind, id string, raw json.RawMessage) (validatedBundleItem, error) {
	item, err := centralconfig.ValidateTypedBundleItem(kind, id, raw)
	if err != nil {
		if errors.Is(err, centralconfig.ErrUnprocessableBundleItem) {
			return validatedBundleItem{}, unprocessable(ErrCodeUnprocessable, err.Error(), err)
		}
		return validatedBundleItem{}, err
	}
	return validatedBundleItem{
		kind: item.Kind, id: item.ID, raw: item.Raw,
		poolSys: item.PoolSys, rule: item.Rule, budget: item.Budget, tenantQuota: item.TenantQuota,
	}, nil
}

func (s *configPolicyService) validateNormalizedBundleItem(ctx context.Context, kind domain.EntityKind, id string, raw json.RawMessage) error {
	if err := s.svc.deps.Validator.Validate(ctx, kind, raw); err != nil {
		return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("normalized %s %s: %v", kind, id, err), err)
	}
	_, err := validateTypedBundleItem(kind, id, raw)
	return translateError(err)
}

func (s *configPolicyService) persistBundleItems(ctx context.Context, items []validatedBundleItem, recovering bool) error {
	for _, it := range items {
		if err := s.svc.persistBundleItem(ctx, it, recovering); err != nil {
			return err
		}
	}
	return nil
}

func (s *configPolicyService) persistBundleItem(ctx context.Context, it validatedBundleItem, recovering bool) error {
	existing, curRev, err := s.svc.deps.Entities.Load(ctx, it.kind, it.id)
	prevPoolID := ""
	prevTenantID := ""
	if err == nil {
		prevPoolID = centralconfig.ExistingPoolID(existing)
		prevTenantID = centralconfig.ExistingTenantID(existing)
		if recovering {
			applied, appliedErr := centralconfig.BundleItemAlreadyApplied(existing, it.raw)
			if appliedErr != nil {
				return appliedErr
			}
			if applied {
				return s.svc.syncBundleItemProjections(ctx, it, prevPoolID, prevTenantID, curRev)
			}
		}
	}
	projectionRev := int64(0)
	switch {
	case err == nil:
		projectionRev = curRev + 1
		normalized, err := centralconfig.NormalizeBundleEnvelope(it.raw, existing, projectionRev, s.svc.nowUTC())
		if err != nil {
			return err
		}
		if err := s.svc.validateNormalizedBundleItem(ctx, it.kind, it.id, normalized); err != nil {
			return err
		}
		if _, err := s.svc.deps.Entities.Save(ctx, it.kind, normalized, curRev); err != nil {
			return translateError(err)
		}
	case errors.Is(err, redisstore.ErrNotFound):
		projectionRev = 1
		normalized, err := centralconfig.NormalizeBundleEnvelope(it.raw, nil, projectionRev, s.svc.nowUTC())
		if err != nil {
			return err
		}
		if err := s.svc.validateNormalizedBundleItem(ctx, it.kind, it.id, normalized); err != nil {
			return err
		}
		if err := s.svc.deps.Entities.Create(ctx, it.kind, normalized); err != nil {
			return translateError(err)
		}
	default:
		return translateError(err)
	}
	return s.svc.syncBundleItemProjections(ctx, it, prevPoolID, prevTenantID, projectionRev)
}
