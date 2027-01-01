package centralconfig

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// ErrUnprocessableBundleItem indicates a config bundle item failed decoding or validation.
var ErrUnprocessableBundleItem = errors.New("unprocessable bundle item")

// ValidatedBundleItem holds a decoded and domain-validated config bundle entry.
type ValidatedBundleItem struct {
	Kind        domain.EntityKind
	ID          string
	Raw         json.RawMessage
	PoolSys     *domain.System
	Rule        *domain.Rule
	Budget      *domain.Budget
	TenantQuota *domain.TenantQuota
}

type validatablePtr[T any] interface {
	*T
	Validate() error
}

var bundleValidators = map[domain.EntityKind]func(domain.EntityKind, string, json.RawMessage) (ValidatedBundleItem, error){
	domain.KindPlatformPolicy:   simpleBundleValidator[domain.PlatformPolicy],
	domain.KindAdapterType:      simpleBundleValidator[domain.AdapterType],
	domain.KindPool:             simpleBundleValidator[domain.Pool],
	domain.KindExecutionProfile: simpleBundleValidator[domain.ExecutionProfile],
	domain.KindCacheStore:       simpleBundleValidator[domain.CacheStore],
	domain.KindSecretRef:        simpleBundleValidator[domain.SecretRef],
	domain.KindSource:           simpleBundleValidator[domain.Source],
	domain.KindRule: func(kind domain.EntityKind, id string, raw json.RawMessage) (ValidatedBundleItem, error) {
		v, err := decodeValidated[domain.Rule](raw)
		return ValidatedBundleItem{Kind: kind, ID: id, Raw: raw, Rule: v}, err
	},
	domain.KindJob:           simpleBundleValidator[domain.Job],
	domain.KindDecisionTrace: simpleBundleValidator[domain.DecisionTrace],
	domain.KindRateCard:      simpleBundleValidator[domain.RateCard],
	domain.KindTenantQuota: func(kind domain.EntityKind, id string, raw json.RawMessage) (ValidatedBundleItem, error) {
		v, err := decodeValidated[domain.TenantQuota](raw)
		return ValidatedBundleItem{Kind: kind, ID: id, Raw: raw, TenantQuota: v}, err
	},
	domain.KindApproval:           simpleBundleValidator[domain.Approval],
	domain.KindExclusiveLease:     simpleBundleValidator[domain.ExclusiveLease],
	domain.KindWebhookDestination: simpleBundleValidator[domain.WebhookDestination],
	domain.KindSchedule:           simpleBundleValidator[domain.Schedule],
	domain.KindEventTrigger:       simpleBundleValidator[domain.EventTrigger],
	domain.KindSystem: func(kind domain.EntityKind, id string, raw json.RawMessage) (ValidatedBundleItem, error) {
		v, err := decodeValidated[domain.System](raw)
		return ValidatedBundleItem{Kind: kind, ID: id, Raw: raw, PoolSys: v}, err
	},
	domain.KindBudget: func(kind domain.EntityKind, id string, raw json.RawMessage) (ValidatedBundleItem, error) {
		v, err := decodeValidated[domain.Budget](raw)
		return ValidatedBundleItem{Kind: kind, ID: id, Raw: raw, Budget: v}, err
	},
}

func simpleBundleValidator[T any, PT validatablePtr[T]](kind domain.EntityKind, id string, raw json.RawMessage) (ValidatedBundleItem, error) {
	_, err := decodeValidated[T, PT](raw)
	return ValidatedBundleItem{Kind: kind, ID: id, Raw: raw}, err
}

// ValidateTypedBundleItem decodes and validates raw according to kind.
func ValidateTypedBundleItem(kind domain.EntityKind, id string, raw json.RawMessage) (ValidatedBundleItem, error) {
	fn, ok := bundleValidators[kind]
	if !ok {
		return ValidatedBundleItem{}, fmt.Errorf("%w: unsupported bundle kind %q", ErrUnprocessableBundleItem, kind)
	}
	return fn(kind, id, raw)
}

func decodeValidated[T any, PT validatablePtr[T]](raw json.RawMessage) (*T, error) {
	var v T
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnprocessableBundleItem, err)
	}
	if err := PT(&v).Validate(); err != nil {
		return nil, err
	}
	return &v, nil
}
