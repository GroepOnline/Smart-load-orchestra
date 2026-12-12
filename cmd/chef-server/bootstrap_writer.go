package main

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// loadEffectiveBootstrapRecords validates the bootstrap documents and returns
// the exact records the first-boot writer may persist. The Offline Contract
// environment overrides are part of the effective PlatformPolicy: persisting
// the pre-override file while the same server runs with overridden lease
// timings would create two conflicting sources of truth.
func loadEffectiveBootstrapRecords(validator *bootstrap.Validator, configDir string, contract offlineContract) ([]bootstrap.EntityRecord, error) {
	records, err := validator.LoadBootstrapDir(configDir)
	if err != nil {
		return nil, err
	}
	for i := range records {
		if records[i].Stem != string(domain.KindPlatformPolicy) {
			continue
		}
		var policy domain.PlatformPolicy
		if err := json.Unmarshal(records[i].Raw, &policy); err != nil {
			return nil, fmt.Errorf("decode bootstrap platform policy: %w", err)
		}
		policy.HeartbeatIntervalMs = contract.HeartbeatIntervalMS
		policy.AcceptTTLMs = contract.AcceptTTLMS
		policy.RunningLeaseTTLMs = contract.RunningLeaseTTLMS
		policy.ReaperIntervalMs = contract.ReaperIntervalMS
		policy.FailoverBudgetMs = contract.FailoverBudgetMS
		policy.SelfFenceMarginMs = contract.SelfFenceMarginMS
		policy.NodeJWTMaxTTLSec = contract.NodeJWTMaxTTLSec
		if err := policy.Validate(); err != nil {
			return nil, fmt.Errorf("effective bootstrap platform policy: %w", err)
		}
		raw, err := json.Marshal(policy)
		if err != nil {
			return nil, fmt.Errorf("encode effective bootstrap platform policy: %w", err)
		}
		if err := validator.Validate(context.Background(), domain.KindPlatformPolicy, raw); err != nil {
			return nil, fmt.Errorf("validate effective bootstrap platform policy: %w", err)
		}
		records[i].Raw = raw
	}
	if err := bootstrap.ValidateDeploymentContract(records); err != nil {
		return nil, err
	}
	return records, nil
}
