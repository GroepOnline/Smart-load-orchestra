package centralconfig

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// NormalizeBundleEnvelope sets revision, created_at, and updated_at on a raw
// configuration entity document while preserving created_at from existing.
func NormalizeBundleEnvelope(raw, existing json.RawMessage, revision int64, now time.Time) (json.RawMessage, error) {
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

// BundleItemAlreadyApplied compares existing and desired JSON documents
// ignoring volatile envelope revision and timestamp fields.
func BundleItemAlreadyApplied(existing, desired json.RawMessage) (bool, error) {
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

// ExportOrder defines the deterministic entity export/import ordering.
var ExportOrder = []domain.EntityKind{
	domain.KindPlatformPolicy,
	domain.KindAdapterType,
	domain.KindPool,
	domain.KindSystem,
	domain.KindExecutionProfile,
	domain.KindCacheStore,
	domain.KindSecretRef,
	domain.KindSource,
	domain.KindRule,
	domain.KindSchedule,
	domain.KindEventTrigger,
	domain.KindBudget,
	domain.KindRateCard,
	domain.KindTenantQuota,
	domain.KindWebhookDestination,
}

// IsImportAllowedKind restricts bundle imports to ExportOrder kinds.
func IsImportAllowedKind(kind domain.EntityKind) bool {
	return slices.Contains(ExportOrder, kind)
}

// ExistingPoolID extracts pool_id from an existing entity JSON blob, or "".
func ExistingPoolID(existing json.RawMessage) string {
	return extractJSONStringField(existing, "pool_id")
}

// ExistingTenantID extracts tenant_id from an existing entity JSON blob, or "".
func ExistingTenantID(existing json.RawMessage) string {
	return extractJSONStringField(existing, "tenant_id")
}

func extractJSONStringField(raw json.RawMessage, field string) string {
	if len(raw) == 0 {
		return ""
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(raw, &obj) != nil {
		return ""
	}
	var val string
	if json.Unmarshal(obj[field], &val) != nil {
		return ""
	}
	return val
}
