package bootstrap

import (
	"encoding/json"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/controlendpoint"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// ValidateDeploymentContract validates the cross-entity deployment contract of
// one bootstrap bundle after each document has passed schema and domain
// validation.
func ValidateDeploymentContract(records []EntityRecord) error {
	byStem := make(map[string]json.RawMessage, len(records))
	for _, record := range records {
		if _, duplicate := byStem[record.Stem]; duplicate {
			return fmt.Errorf("duplicate bootstrap document %s.json", record.Stem)
		}
		byStem[record.Stem] = record.Raw
	}
	if err := validateRequiredDeploymentStems(byStem); err != nil {
		return err
	}

	policy, err := decodeEntity[domain.PlatformPolicy](byStem[string(domain.KindPlatformPolicy)])
	if err != nil {
		return fmt.Errorf("decode platform policy: %w", err)
	}
	if err := validateControlEndpoints(policy.ControlEndpoints); err != nil {
		return err
	}

	pool, err := decodeEntity[domain.Pool](byStem[string(domain.KindPool)])
	if err != nil {
		return fmt.Errorf("decode pool: %w", err)
	}
	adapter, err := decodeEntity[domain.AdapterType](byStem[string(domain.KindAdapterType)])
	if err != nil {
		return fmt.Errorf("decode adapter type: %w", err)
	}
	system, err := decodeEntity[domain.System](byStem[string(domain.KindSystem)])
	if err != nil {
		return fmt.Errorf("decode system: %w", err)
	}
	profile, err := decodeEntity[domain.ExecutionProfile](byStem[string(domain.KindExecutionProfile)])
	if err != nil {
		return fmt.Errorf("decode execution profile: %w", err)
	}
	if system.PoolID != pool.ID {
		return fmt.Errorf("system %s references missing pool %s", system.ID, system.PoolID)
	}
	if system.AdapterTypeID != adapter.ID {
		return fmt.Errorf("system %s references missing adapter type %s", system.ID, system.AdapterTypeID)
	}
	if len(profile.PreferredIsolationOrder) == 0 {
		return fmt.Errorf("execution profile %s preferred_isolation_order must not be empty", profile.ID)
	}

	raw, ok := byStem[string(domain.KindRule)]
	if !ok {
		return nil
	}
	return validateRuleContract(raw, pool, system, profile)
}

func validateRequiredDeploymentStems(byStem map[string]json.RawMessage) error {
	for _, stem := range []string{
		string(domain.KindPlatformPolicy),
		string(domain.KindPool),
		string(domain.KindSystem),
		string(domain.KindExecutionProfile),
	} {
		if _, ok := byStem[stem]; !ok {
			return fmt.Errorf("deployment bootstrap is missing %s.json", stem)
		}
	}
	return nil
}

func validateControlEndpoints(endpoints []string) error {
	if len(endpoints) == 0 {
		return fmt.Errorf("platform policy control_endpoints must contain at least one endpoint")
	}
	for i, endpoint := range endpoints {
		if _, err := controlendpoint.Validate(endpoint); err != nil {
			return fmt.Errorf("platform policy control_endpoints[%d]: %w", i, err)
		}
	}
	return nil
}

func validateRuleContract(raw json.RawMessage, pool domain.Pool, system domain.System, profile domain.ExecutionProfile) error {
	rule, err := decodeEntity[domain.Rule](raw)
	if err != nil {
		return fmt.Errorf("decode rule: %w", err)
	}
	if rule.PoolID != pool.ID {
		return fmt.Errorf("rule %s references missing pool %s", rule.ID, rule.PoolID)
	}
	if rule.ApplyProfile != profile.ID {
		return fmt.Errorf("rule %s references missing execution profile %s", rule.ID, rule.ApplyProfile)
	}
	return validateRuleSystemFit(rule, system, profile)
}

func decodeEntity[T any](raw json.RawMessage) (T, error) {
	var entity T
	err := json.Unmarshal(raw, &entity)
	return entity, err
}

func validateRuleSystemFit(rule domain.Rule, system domain.System, profile domain.ExecutionProfile) error {
	if system.PoolID != rule.PoolID {
		return fmt.Errorf("rule %s has no system in pool %s supporting execution profile %s isolation", rule.ID, rule.PoolID, rule.ApplyProfile)
	}
	for _, isolation := range profile.PreferredIsolationOrder {
		for _, supported := range system.SupportedIsolation {
			if isolation == supported {
				return nil
			}
		}
	}
	return fmt.Errorf("rule %s has no system in pool %s supporting execution profile %s isolation", rule.ID, rule.PoolID, rule.ApplyProfile)
}
