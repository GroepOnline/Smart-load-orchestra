package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

var exportOrder = []domain.EntityKind{
	domain.KindPlatformPolicy,
	domain.KindAdapterType,
	domain.KindPool,
	domain.KindSystem,
	domain.KindExecutionProfile,
	domain.KindCacheStore,
	domain.KindSecretRef,
	domain.KindSource,
	domain.KindRule,
	domain.KindBudget,
	domain.KindRateCard,
	domain.KindTenantQuota,
	domain.KindWebhookDestination,
}

// isImportAllowedKind restricts imports to the configuration kinds produced by
// ExportConfig. An allowlist (instead of a denylist) keeps operational entities —
// notably Approval records, which can bypass ApprovalPolicy gates — out of bundles.
func isImportAllowedKind(kind domain.EntityKind) bool {
	for _, allowed := range exportOrder {
		if kind == allowed {
			return true
		}
	}
	return false
}

// ExportConfig exports all Control Plane configuration entities into a deterministic ConfigBundle.
func (s *Service) ExportConfig(ctx context.Context) (ConfigBundle, error) {
	resources := make([]json.RawMessage, 0)
	for _, kind := range exportOrder {
		cursor := ""
		for {
			items, next, err := s.deps.Entities.Scan(ctx, kind, cursor, s.cfg.MaxPageLimit)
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
func (s *Service) ImportConfig(ctx context.Context, opts MutateOptions, bundle ConfigBundle) (AcceptedResult, int64, error) {
	var zero AcceptedResult
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return zero, 0, err
	}
	if bundle.Resources == nil {
		return zero, 0, unprocessable(ErrCodeUnprocessable, "config bundle resources must be present", nil)
	}
	items, err := s.validateBundleItems(ctx, bundle.Resources)
	if err != nil {
		return zero, 0, err
	}
	if opts.DryRun {
		return s.validateImportDryRun(ctx, pre, items, opts)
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
	res, err := runIdempotent(ctx, s, mutationOpts, "config:import", "config-import", bundle, recoveryToken, "",
		func(ctx context.Context, recoveryToken string, recovering bool) (idemOutcome[AcceptedResult], error) {
			curRev, revisionToken, fromConfigRev, err := s.currentConfigRevision(ctx)
			if err != nil {
				return idemOutcome[AcceptedResult]{}, err
			}
			if err := checkImportRevision(curRev, pre.revision, revisionToken, recoveryToken, recovering); err != nil {
				return idemOutcome[AcceptedResult]{}, beforeSideEffects(err)
			}
			if err := s.validateBundleImportApprovals(ctx, items, mutationOpts, false); err != nil {
				return idemOutcome[AcceptedResult]{}, beforeSideEffects(err)
			}
			newRev, err := s.advanceImportConfigRevision(ctx, curRev, pre.revision, fromConfigRev, recovering, recoveryToken)
			if err != nil {
				return idemOutcome[AcceptedResult]{}, err
			}
			// Approvals are spent only after the config-revision CAS has
			// succeeded, so a stale If-Match (412) never burns one. Replays
			// short-circuit on the consumed token. A post-CAS approval failure is
			// deliberately not an ApprovalRequiredError: the idempotency record must
			// remain inflight so the same key recovers the partially committed saga.
			if err := s.validateBundleImportApprovals(ctx, items, mutationOpts, true); err != nil {
				return idemOutcome[AcceptedResult]{}, postRevisionApprovalError(err)
			}
			if err := s.persistBundleItems(ctx, items, recovering); err != nil {
				return idemOutcome[AcceptedResult]{}, err
			}
			if err := s.emitEventWithID(ctx, sagaEventID(mutationOpts, "config:import", "config-import"), "config.imported", "config-import", nil, nil, map[string]any{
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
	var approvalRequired *ApprovalRequiredError
	if errors.As(err, &approvalRequired) {
		return conflict(ErrCodeStateConflict, fmt.Sprintf("approval consumption after config revision CAS failed; retry the same Idempotency-Key after deciding approval %s", approvalRequired.Approval.ID), nil)
	}
	return err
}

func (s *Service) validateImportDryRun(ctx context.Context, pre parsedPrecondition, items []validatedBundleItem, opts MutateOptions) (AcceptedResult, int64, error) {
	curRev, _, _, err := s.currentConfigRevision(ctx)
	if err != nil {
		return AcceptedResult{}, 0, err
	}
	if curRev != pre.revision {
		return AcceptedResult{}, 0, preconditionFailed(fmt.Sprintf("config revision %d != %d", curRev, pre.revision), nil)
	}
	if err := s.validateBundleImportApprovals(ctx, items, opts, false); err != nil {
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

func (s *Service) currentConfigRevision(ctx context.Context) (rev int64, revisionToken string, fromConfigRev bool, err error) {
	rev, revisionToken, err = s.deps.Aux.LoadConfigRevision(ctx)
	if err == nil {
		return rev, revisionToken, true, nil
	}
	if !errors.Is(err, redisstore.ErrNotFound) {
		return 0, "", false, translateError(err)
	}
	_, polRev, polErr := s.loadActivePolicy(ctx)
	if polErr != nil {
		return 0, "", false, polErr
	}
	return polRev, "", false, nil
}

func (s *Service) advanceConfigRevision(ctx context.Context, curRev int64, fromConfigRev bool, importToken string) (int64, error) {
	if !fromConfigRev {
		if err := s.deps.Aux.InitConfigRevision(ctx); err != nil && !errors.Is(err, redisstore.ErrAlreadyExists) {
			return 0, translateError(err)
		}
		rev := int64(1)
		for rev <= curRev {
			next, err := s.deps.Aux.BumpConfigRevision(ctx, rev, importToken)
			if err != nil {
				return 0, translateError(err)
			}
			rev = next
		}
		return rev, nil
	}
	newRev, err := s.deps.Aux.BumpConfigRevision(ctx, curRev, importToken)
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
func (s *Service) validateBundleImportApprovals(ctx context.Context, items []validatedBundleItem, opts MutateOptions, consume bool) error {
	for _, item := range items {
		if item.budget == nil {
			continue
		}
		if err := s.validateBudgetImportApproval(ctx, item.budget, opts, consume); err != nil {
			return err
		}
	}
	return nil
}

// advanceImportConfigRevision performs the config-revision CAS once per import
// saga. Ownership of the target revision is validated before recovery reaches
// this function; the token is persisted with every bump this saga performs.
func (s *Service) advanceImportConfigRevision(ctx context.Context, curRev, baseRev int64, fromConfigRev, recovering bool, recoveryToken string) (int64, error) {
	target := baseRev + 1
	switch {
	case recovering && curRev == target:
		return curRev, nil
	case curRev == baseRev:
		return s.advanceConfigRevision(ctx, curRev, fromConfigRev, recoveryToken)
	case recovering && curRev < baseRev:
		rev := curRev
		for rev < target {
			next, err := s.deps.Aux.BumpConfigRevision(ctx, rev, recoveryToken)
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

func (s *Service) validateBundleItems(ctx context.Context, resources []json.RawMessage) ([]validatedBundleItem, error) {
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
				active, _, loadErr := s.loadActivePolicy(ctx)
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
		if err := s.deps.Validator.Validate(ctx, kind, raw); err != nil {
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

var bundleValidators = map[domain.EntityKind]func(domain.EntityKind, string, json.RawMessage) (validatedBundleItem, error){
	domain.KindPlatformPolicy:   simpleBundleValidator[domain.PlatformPolicy],
	domain.KindAdapterType:      simpleBundleValidator[domain.AdapterType],
	domain.KindPool:             simpleBundleValidator[domain.Pool],
	domain.KindExecutionProfile: simpleBundleValidator[domain.ExecutionProfile],
	domain.KindCacheStore:       simpleBundleValidator[domain.CacheStore],
	domain.KindSecretRef:        simpleBundleValidator[domain.SecretRef],
	domain.KindSource:           simpleBundleValidator[domain.Source],
	domain.KindRule: func(kind domain.EntityKind, id string, raw json.RawMessage) (validatedBundleItem, error) {
		v, err := decodeValidated[domain.Rule](raw)
		return validatedBundleItem{kind: kind, id: id, raw: raw, rule: v}, err
	},
	domain.KindJob:           simpleBundleValidator[domain.Job],
	domain.KindDecisionTrace: simpleBundleValidator[domain.DecisionTrace],
	domain.KindRateCard:      simpleBundleValidator[domain.RateCard],
	domain.KindTenantQuota: func(kind domain.EntityKind, id string, raw json.RawMessage) (validatedBundleItem, error) {
		v, err := decodeValidated[domain.TenantQuota](raw)
		return validatedBundleItem{kind: kind, id: id, raw: raw, tenantQuota: v}, err
	},
	domain.KindApproval:           simpleBundleValidator[domain.Approval],
	domain.KindExclusiveLease:     simpleBundleValidator[domain.ExclusiveLease],
	domain.KindWebhookDestination: simpleBundleValidator[domain.WebhookDestination],
	domain.KindSystem: func(kind domain.EntityKind, id string, raw json.RawMessage) (validatedBundleItem, error) {
		v, err := decodeValidated[domain.System](raw)
		return validatedBundleItem{kind: kind, id: id, raw: raw, poolSys: v}, err
	},
	domain.KindBudget: func(kind domain.EntityKind, id string, raw json.RawMessage) (validatedBundleItem, error) {
		v, err := decodeValidated[domain.Budget](raw)
		return validatedBundleItem{kind: kind, id: id, raw: raw, budget: v}, err
	},
}

func simpleBundleValidator[T any, PT validatablePtr[T]](kind domain.EntityKind, id string, raw json.RawMessage) (validatedBundleItem, error) {
	return validatedBundleItem{kind: kind, id: id, raw: raw}, unmarshalAndValidate[T, PT](raw)
}

func validateTypedBundleItem(kind domain.EntityKind, id string, raw json.RawMessage) (validatedBundleItem, error) {
	fn, ok := bundleValidators[kind]
	if !ok {
		return validatedBundleItem{}, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("unsupported bundle kind %q", kind), nil)
	}
	return fn(kind, id, raw)
}

func unmarshalAndValidate[T any, PT validatablePtr[T]](raw json.RawMessage) error {
	_, err := decodeValidated[T, PT](raw)
	return err
}

func decodeValidated[T any, PT validatablePtr[T]](raw json.RawMessage) (*T, error) {
	var v T
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, unprocessable(ErrCodeUnprocessable, err.Error(), err)
	}
	if err := PT(&v).Validate(); err != nil {
		return nil, err
	}
	return &v, nil
}

func (s *Service) validateBudgetImportApproval(ctx context.Context, next *domain.Budget, opts MutateOptions, consume bool) error {
	existing, _, err := s.deps.Entities.Load(ctx, domain.KindBudget, next.ID)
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
		return s.requireApprovalMode(ctx, domain.ApprovalBudgetsIncrease, next.ID, opts, "config:import", consume)
	}
	return nil
}

func normalizeBundleEnvelope(raw, existing json.RawMessage, revision int64, now time.Time) (json.RawMessage, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, fmt.Errorf("control: decode bundle envelope: %w", err)
	}
	created := now.UTC()
	if existing != nil {
		var env domain.Envelope
		if err := json.Unmarshal(existing, &env); err != nil {
			return nil, fmt.Errorf("control: decode existing bundle envelope: %w", err)
		}
		created = env.CreatedAt.UTC()
	}
	revisionRaw, err := json.Marshal(revision)
	if err != nil {
		return nil, err
	}
	createdRaw, err := json.Marshal(created.Format(time.RFC3339Nano))
	if err != nil {
		return nil, err
	}
	updatedRaw, err := json.Marshal(now.UTC().Format(time.RFC3339Nano))
	if err != nil {
		return nil, err
	}
	obj["revision"] = revisionRaw
	obj["created_at"] = createdRaw
	obj["updated_at"] = updatedRaw
	normalized, err := json.Marshal(obj)
	if err != nil {
		return nil, err
	}
	return normalized, nil
}

func (s *Service) validateNormalizedBundleItem(ctx context.Context, kind domain.EntityKind, id string, raw json.RawMessage) error {
	if err := s.deps.Validator.Validate(ctx, kind, raw); err != nil {
		return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("normalized %s %s: %v", kind, id, err), err)
	}
	_, err := validateTypedBundleItem(kind, id, raw)
	return translateError(err)
}

func bundleItemAlreadyApplied(existing, desired json.RawMessage) (bool, error) {
	decode := func(raw json.RawMessage) (map[string]any, error) {
		var obj map[string]any
		if err := json.Unmarshal(raw, &obj); err != nil {
			return nil, err
		}
		delete(obj, "revision")
		delete(obj, "created_at")
		delete(obj, "updated_at")
		return obj, nil
	}
	existingObj, err := decode(existing)
	if err != nil {
		return false, fmt.Errorf("control: decode existing bundle item: %w", err)
	}
	desiredObj, err := decode(desired)
	if err != nil {
		return false, fmt.Errorf("control: decode desired bundle item: %w", err)
	}
	return reflect.DeepEqual(existingObj, desiredObj), nil
}

func (s *Service) persistBundleItems(ctx context.Context, items []validatedBundleItem, recovering bool) error {
	for _, it := range items {
		if err := s.persistBundleItem(ctx, it, recovering); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) persistBundleItem(ctx context.Context, it validatedBundleItem, recovering bool) error {
	existing, curRev, err := s.deps.Entities.Load(ctx, it.kind, it.id)
	prevPoolID := ""
	prevTenantID := ""
	if err == nil {
		prevPoolID = bundleExistingPoolID(existing)
		prevTenantID = bundleExistingTenantID(existing)
		if recovering {
			applied, appliedErr := bundleItemAlreadyApplied(existing, it.raw)
			if appliedErr != nil {
				return appliedErr
			}
			if applied {
				return s.syncBundleItemProjections(ctx, it, prevPoolID, prevTenantID, curRev)
			}
		}
	}
	projectionRev := int64(0)
	switch {
	case err == nil:
		projectionRev = curRev + 1
		normalized, err := normalizeBundleEnvelope(it.raw, existing, projectionRev, s.nowUTC())
		if err != nil {
			return err
		}
		if err := s.validateNormalizedBundleItem(ctx, it.kind, it.id, normalized); err != nil {
			return err
		}
		if _, err := s.deps.Entities.Save(ctx, it.kind, normalized, curRev); err != nil {
			return translateError(err)
		}
	case errors.Is(err, redisstore.ErrNotFound):
		projectionRev = 1
		normalized, err := normalizeBundleEnvelope(it.raw, nil, projectionRev, s.nowUTC())
		if err != nil {
			return err
		}
		if err := s.validateNormalizedBundleItem(ctx, it.kind, it.id, normalized); err != nil {
			return err
		}
		if err := s.deps.Entities.Create(ctx, it.kind, normalized); err != nil {
			return translateError(err)
		}
	default:
		return translateError(err)
	}
	return s.syncBundleItemProjections(ctx, it, prevPoolID, prevTenantID, projectionRev)
}
