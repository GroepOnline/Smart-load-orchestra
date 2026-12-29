package control

import (
	"encoding/json"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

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
	domain.KindSchedule:           simpleBundleValidator[domain.Schedule],
	domain.KindEventTrigger:       simpleBundleValidator[domain.EventTrigger],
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
