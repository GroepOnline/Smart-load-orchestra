package bootstrap

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// PolicyOverrides holds the offline-contract lease and token timing overrides
// applied to the bootstrap PlatformPolicy before initial persistence.
type PolicyOverrides struct {
	HeartbeatIntervalMS int64
	AcceptTTLMS         int64
	RunningLeaseTTLMS   int64
	ReaperIntervalMS    int64
	FailoverBudgetMS    int64
	SelfFenceMarginMS   int64
	NodeJWTMaxTTLSec    int64
}

// LoadEffectiveBootstrapRecords validates the bootstrap documents in configDir
// and returns the exact records the first-boot writer may persist with the
// effective offline-contract overrides applied to PlatformPolicy.
func LoadEffectiveBootstrapRecords(validator *Validator, configDir string, overrides PolicyOverrides) ([]EntityRecord, error) {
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
		policy.HeartbeatIntervalMs = overrides.HeartbeatIntervalMS
		policy.AcceptTTLMs = overrides.AcceptTTLMS
		policy.RunningLeaseTTLMs = overrides.RunningLeaseTTLMS
		policy.ReaperIntervalMs = overrides.ReaperIntervalMS
		policy.FailoverBudgetMs = overrides.FailoverBudgetMS
		policy.SelfFenceMarginMs = overrides.SelfFenceMarginMS
		policy.NodeJWTMaxTTLSec = overrides.NodeJWTMaxTTLSec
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
	if err := ValidateDeploymentContract(records); err != nil {
		return nil, err
	}
	return records, nil
}
