package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// SyncPricing evaluates external pricing data via PricingSource and persists a
// pending SyncProposal (202 Accepted).
func (s *ilbPricingService) SyncPricing(ctx context.Context, opts MutateOptions) (domain.SyncProposal, error) {
	var zero domain.SyncProposal
	candidateID, err := s.svc.deps.IDs.NewEntityID(domain.KindRateCard)
	if err != nil {
		return zero, err
	}
	res, err := runIdempotent(ctx, s.svc, opts, "pricing:sync", "", map[string]string{"op": "sync"}, candidateID, "",
		func(ctx context.Context, assignedID string, recovering bool) (idemOutcome[domain.SyncProposal], error) {
			var out idemOutcome[domain.SyncProposal]
			eventID := sagaEventID(opts, "pricing:sync", "")
			if recovering {
				if existing, rev, loadErr := s.svc.deps.Aux.LoadSyncProposal(ctx, assignedID); loadErr == nil {
					if !opts.DryRun {
						if err := s.svc.emitEventWithID(ctx, eventID, "pricing.sync_proposed", existing.ID, nil, nil, map[string]any{"proposal_id": existing.ID}); err != nil {
							return out, err
						}
					}
					return idemOutcome[domain.SyncProposal]{Value: existing, Revision: rev, Status: 202}, nil
				}
			}
			pol, _, polErr := s.svc.loadActivePolicy(ctx)
			var polPtr *domain.PlatformPolicy
			if polErr == nil {
				polPtr = &pol
			} else if ce, ok := AsControlError(polErr); !ok || ce.Code != ErrCodeNotFound {
				return out, polErr
			}
			prop, err := s.svc.buildProposal(ctx, assignedID, polPtr)
			if err != nil {
				return out, err
			}
			if err := prop.Validate(); err != nil {
				return out, translateError(err)
			}
			if !opts.DryRun {
				if err := s.svc.deps.Aux.CreateSyncProposal(ctx, prop); err != nil {
					return out, translateError(err)
				}
				if err := s.svc.emitEventWithID(ctx, eventID, "pricing.sync_proposed", prop.ID, nil, nil, map[string]any{"proposal_id": prop.ID}); err != nil {
					return out, err
				}
			}
			return idemOutcome[domain.SyncProposal]{Value: prop, Revision: 1, Status: 202}, nil
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

func (s *ilbPricingService) buildProposal(ctx context.Context, id string, pol *domain.PlatformPolicy) (domain.SyncProposal, error) {
	if s.svc.deps.Pricing != nil {
		prop, err := s.svc.deps.Pricing.Propose(ctx, pol, s.svc.nowUTC())
		if err != nil {
			return domain.SyncProposal{}, translateError(err)
		}
		if prop.ID == "" {
			prop.ID = id
		}
		if prop.State == "" {
			prop.State = domain.ProposalPending
		}
		return prop, nil
	}
	if pol != nil && len(pol.Limits) > 0 {
		for _, l := range pol.Limits {
			if l.SyncProposal != nil {
				return domain.SyncProposal{
					ID:            id,
					CurrentLimit:  l.SyncProposal.CurrentLimit,
					ProposedLimit: l.SyncProposal.ProposedLimit,
					Source:        l.SyncProposal.Source,
					ObservedAt:    l.SyncProposal.ObservedAt,
					State:         domain.ProposalPending,
				}, nil
			}
		}
	}
	return domain.SyncProposal{}, unprocessable(ErrCodeUnprocessable, "no pricing source configured and no policy sync_proposal present", nil)
}

// GetSyncProposal loads a SyncProposal by ID.
func (s *ilbPricingService) GetSyncProposal(ctx context.Context, id string) (domain.SyncProposal, error) {
	if id == "" {
		return domain.SyncProposal{}, badRequest("proposal id is required", nil)
	}
	prop, _, err := s.svc.deps.Aux.LoadSyncProposal(ctx, id)
	if err != nil {
		return domain.SyncProposal{}, translateError(err)
	}
	return prop, nil
}

// ApproveSyncProposal transitions a pending SyncProposal to approved and applies
// the proposed limit change to PlatformPolicy.
func (s *ilbPricingService) ApproveSyncProposal(ctx context.Context, opts MutateOptions, id string) (domain.SyncProposal, error) {
	return s.svc.decideSyncProposal(ctx, opts, id, domain.ProposalApprove)
}

// RejectSyncProposal transitions a pending SyncProposal to rejected.
func (s *ilbPricingService) RejectSyncProposal(ctx context.Context, opts MutateOptions, id string) (domain.SyncProposal, error) {
	return s.svc.decideSyncProposal(ctx, opts, id, domain.ProposalReject)
}

func (s *ilbPricingService) decideSyncProposal(ctx context.Context, opts MutateOptions, id string, ev domain.ProposalEvent) (domain.SyncProposal, error) {
	var zero domain.SyncProposal
	if id == "" {
		return zero, badRequest("proposal id is required", nil)
	}
	res, err := runIdempotent(ctx, s.svc, opts, "sync_proposal:"+string(ev), id, map[string]string{"id": id, "event": string(ev)}, id, "",
		func(ctx context.Context, _ string, recovering bool) (idemOutcome[domain.SyncProposal], error) {
			var out idemOutcome[domain.SyncProposal]
			prop, rev, err := s.svc.deps.Aux.LoadSyncProposal(ctx, id)
			if err != nil {
				return out, translateError(err)
			}
			op := "sync_proposal:" + string(ev)
			eventID := sagaEventID(opts, op, id)
			if recovering {
				if recovered, ok, err := s.svc.recoverSyncProposalDecision(ctx, prop, rev, ev, opts.DryRun, eventID); err != nil || ok {
					return recovered, err
				}
			}
			if err := prop.Apply(ev); err != nil {
				return out, translateError(err)
			}
			if !opts.DryRun {
				if _, err := s.svc.deps.Aux.SaveSyncProposal(ctx, prop, rev); err != nil {
					return out, translateError(err)
				}
				if ev == domain.ProposalApprove {
					if err := s.svc.applyProposalToPolicy(ctx, prop); err != nil {
						return out, err
					}
				}
				if err := s.svc.emitEventWithID(ctx, eventID, "pricing.sync_"+string(prop.State), id, nil, nil, map[string]any{
					"proposal_id":    id,
					"proposed_limit": prop.ProposedLimit,
					"state":          string(prop.State),
				}); err != nil {
					return out, err
				}
			}
			return idemOutcome[domain.SyncProposal]{Value: prop, Revision: rev + 1, Status: 200}, nil
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

func (s *ilbPricingService) recoverSyncProposalDecision(ctx context.Context, prop domain.SyncProposal, rev int64, ev domain.ProposalEvent, dryRun bool, eventID string) (idemOutcome[domain.SyncProposal], bool, error) {
	matched := (ev == domain.ProposalApprove && prop.State == domain.ProposalApproved) || (ev == domain.ProposalReject && prop.State == domain.ProposalRejected)
	if !matched {
		return idemOutcome[domain.SyncProposal]{}, false, nil
	}
	if !dryRun {
		if ev == domain.ProposalApprove {
			if err := s.svc.applyProposalToPolicy(ctx, prop); err != nil {
				return idemOutcome[domain.SyncProposal]{}, false, err
			}
		}
		if err := s.svc.emitEventWithID(ctx, eventID, "pricing.sync_"+string(prop.State), prop.ID, nil, nil, map[string]any{
			"proposal_id":    prop.ID,
			"proposed_limit": prop.ProposedLimit,
			"state":          string(prop.State),
		}); err != nil {
			return idemOutcome[domain.SyncProposal]{}, false, err
		}
	}
	return idemOutcome[domain.SyncProposal]{Value: prop, Revision: rev, Status: 200}, true, nil
}

func (s *ilbPricingService) applyProposalToPolicy(ctx context.Context, prop domain.SyncProposal) error {
	pol, rev, err := s.svc.loadActivePolicy(ctx)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			return nil
		}
		if ce, ok := AsControlError(err); ok && ce.StatusHint == 404 {
			return nil
		}
		return err
	}
	updated := false
	for i := range pol.Limits {
		if pol.Limits[i].SyncProposal != nil && pol.Limits[i].SyncProposal.Source == prop.Source && pol.Limits[i].Value == prop.ProposedLimit {
			return s.svc.emitSyncedPolicyEvent(ctx, pol.ID, pol.Revision, prop.ID)
		}
		if pol.Limits[i].Value == prop.CurrentLimit ||
			(pol.Limits[i].SyncProposal != nil && pol.Limits[i].SyncProposal.Source == prop.Source) {
			pol.Limits[i].Value = prop.ProposedLimit
			pol.Limits[i].SyncProposal = &domain.LimitSyncProposal{
				CurrentLimit:  prop.CurrentLimit,
				ProposedLimit: prop.ProposedLimit,
				Source:        prop.Source,
				ObservedAt:    prop.ObservedAt,
			}
			updated = true
			break
		}
	}
	if !updated {
		pol.Limits = append(pol.Limits, domain.Limit{
			Name:  fmt.Sprintf("synced_%s", prop.ID),
			Value: prop.ProposedLimit,
			Unit:  "units",
			SyncProposal: &domain.LimitSyncProposal{
				CurrentLimit:  prop.CurrentLimit,
				ProposedLimit: prop.ProposedLimit,
				Source:        prop.Source,
				ObservedAt:    prop.ObservedAt,
			},
		})
	}
	pol.Revision = rev + 1
	pol.UpdatedAt = s.svc.nowUTC()
	raw, err := json.Marshal(pol)
	if err != nil {
		return err
	}
	if err := s.svc.validateRawAndDomain(ctx, domain.KindPlatformPolicy, raw, pol.Validate); err != nil {
		return err
	}
	return s.svc.saveSyncedPolicy(ctx, pol, raw, rev, prop.ID)
}

func (s *ilbPricingService) saveSyncedPolicy(ctx context.Context, pol domain.PlatformPolicy, raw json.RawMessage, rev int64, proposalID string) error {
	newRev, err := s.svc.deps.Entities.Save(ctx, domain.KindPlatformPolicy, raw, rev)
	if err != nil {
		return translateError(err)
	}
	return s.svc.emitSyncedPolicyEvent(ctx, pol.ID, newRev, proposalID)
}

func (s *ilbPricingService) emitSyncedPolicyEvent(ctx context.Context, policyID string, rev int64, proposalID string) error {
	return s.svc.emitEventWithID(ctx, deterministicEventID("policy-sync-apply-v1", proposalID), "platform_policy.updated", policyID, nil, nil, map[string]any{"id": policyID, "revision": rev, "sync_proposal_id": proposalID})
}
