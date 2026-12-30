package valkey

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// InitialConfigStore is the persistence surface required by the explicit
// first-boot writer. *redisstore.EntityStore implements it.
type InitialConfigStore interface {
	Load(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error)
	Create(ctx context.Context, kind domain.EntityKind, payload json.RawMessage) error
	Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error)
	LoadConfigRevision(ctx context.Context) (int64, string, error)
	InitConfigRevision(ctx context.Context) error
	SyncPoolSystem(ctx context.Context, sys domain.System, entityRev int64) error
	SyncBudgetLimit(ctx context.Context, budgetID string, limit int64, entityRev int64) error
}

var initialConfigKinds = []domain.EntityKind{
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

type initialConfigItem struct {
	kind        domain.EntityKind
	id          string
	raw         json.RawMessage
	system      *domain.System
	rule        *domain.Rule
	budget      *domain.Budget
	tenantQuota *domain.TenantQuota
}

type poolIndexSyncStore interface {
	SyncSystemPoolIndex(ctx context.Context, id, prevPoolID, nextPoolID string) error
	SyncRulePoolIndex(ctx context.Context, id, prevPoolID, nextPoolID string) error
}

type tenantQuotaIndexSyncStore interface {
	SyncTenantQuotaTenantIndex(ctx context.Context, id, prevTenantID, nextTenantID string) error
}

// WriteInitialConfig persists a validated bootstrap bundle only while the
// control plane has no ConfigRevision. Individual entity writes are not
// cross-slot atomic; because bootstrap IDs and bytes are deterministic, a
// crashed writer can safely resume exact partial state. Foreign or differing
// pre-existing entity state fails closed instead of being overwritten.
func WriteInitialConfig(ctx context.Context, store InitialConfigStore, records []bootstrap.EntityRecord, scanLimit int) error {
	if store == nil {
		return errors.New("bootstrap: nil initial config store")
	}
	if scanLimit < 1 {
		return fmt.Errorf("bootstrap: scan limit must be positive, got %d", scanLimit)
	}
	if _, _, err := store.LoadConfigRevision(ctx); err == nil {
		return nil
	} else if !errors.Is(err, redisstore.ErrNotFound) {
		return fmt.Errorf("bootstrap: load config revision: %w", err)
	}
	items, err := validateInitialConfigRecords(records)
	if err != nil {
		return err
	}
	if err := validateInitialConfigStoreCapabilities(store, items); err != nil {
		return err
	}
	if err := verifyInitialConfigState(ctx, store, items, scanLimit); err != nil {
		return err
	}
	for _, item := range items {
		if err := createMissingInitialConfigItem(ctx, store, item); err != nil {
			return err
		}
	}
	for _, item := range items {
		if err := syncInitialConfigProjection(ctx, store, item); err != nil {
			return err
		}
	}
	if err := store.InitConfigRevision(ctx); err != nil && !errors.Is(err, redisstore.ErrAlreadyExists) {
		return fmt.Errorf("bootstrap: initialize config revision: %w", err)
	}
	return nil
}

func validateInitialConfigRecords(records []bootstrap.EntityRecord) ([]initialConfigItem, error) {
	if len(records) == 0 {
		return nil, errors.New("bootstrap: no initial config records")
	}
	items := make([]initialConfigItem, 0, len(records))
	seen := make(map[string]bool, len(records))
	policies := 0
	for _, record := range records {
		item, err := parseInitialConfigRecord(record)
		if err != nil {
			return nil, err
		}
		key := string(item.kind) + "\x00" + item.id
		if seen[key] {
			return nil, fmt.Errorf("bootstrap: duplicate %s entity %s", item.kind, item.id)
		}
		seen[key] = true
		if item.kind == domain.KindPlatformPolicy {
			policies++
		}
		items = append(items, item)
	}
	if policies != 1 {
		return nil, fmt.Errorf("bootstrap: initial config requires exactly one platform policy, got %d", policies)
	}
	for _, required := range []domain.EntityKind{domain.KindPlatformPolicy, domain.KindAdapterType, domain.KindPool, domain.KindSystem, domain.KindExecutionProfile} {
		if !slices.ContainsFunc(items, func(item initialConfigItem) bool { return item.kind == required }) {
			return nil, fmt.Errorf("bootstrap: initial config requires a %s document", required)
		}
	}
	slices.SortFunc(items, func(a, b initialConfigItem) int {
		ai, bi := slices.Index(initialConfigKinds, a.kind), slices.Index(initialConfigKinds, b.kind)
		if ai != bi {
			return ai - bi
		}
		return stringsCompare(a.id, b.id)
	})
	return items, nil
}

func parseInitialConfigRecord(record bootstrap.EntityRecord) (initialConfigItem, error) {
	var env domain.Envelope
	if err := json.Unmarshal(record.Raw, &env); err != nil || env.ID == "" {
		return initialConfigItem{}, fmt.Errorf("bootstrap: %s.json has no valid entity id: %w", record.Stem, err)
	}
	kind, err := domain.KindForID(env.ID)
	if err != nil {
		return initialConfigItem{}, fmt.Errorf("bootstrap: %s.json entity id: %w", record.Stem, err)
	}
	if record.Stem != kind.SchemaName() {
		return initialConfigItem{}, fmt.Errorf("bootstrap: %s.json contains %s entity %s", record.Stem, kind, env.ID)
	}
	if !slices.Contains(initialConfigKinds, kind) {
		return initialConfigItem{}, fmt.Errorf("bootstrap: %s entity %s is not configuration", kind, env.ID)
	}
	item := initialConfigItem{kind: kind, id: env.ID, raw: slices.Clone(record.Raw)}
	switch kind {
	case domain.KindSystem:
		var system domain.System
		if err := json.Unmarshal(record.Raw, &system); err != nil {
			return initialConfigItem{}, fmt.Errorf("bootstrap: decode system %s: %w", env.ID, err)
		}
		item.system = &system
	case domain.KindRule:
		var rule domain.Rule
		if err := json.Unmarshal(record.Raw, &rule); err != nil {
			return initialConfigItem{}, fmt.Errorf("bootstrap: decode rule %s: %w", env.ID, err)
		}
		item.rule = &rule
	case domain.KindBudget:
		var budget domain.Budget
		if err := json.Unmarshal(record.Raw, &budget); err != nil {
			return initialConfigItem{}, fmt.Errorf("bootstrap: decode budget %s: %w", env.ID, err)
		}
		item.budget = &budget
	case domain.KindTenantQuota:
		var quota domain.TenantQuota
		if err := json.Unmarshal(record.Raw, &quota); err != nil {
			return initialConfigItem{}, fmt.Errorf("bootstrap: decode tenant quota %s: %w", env.ID, err)
		}
		item.tenantQuota = &quota
	default:
		// Non-specialised initial config kinds only need raw JSON validation.
	}
	return item, nil
}

func stringsCompare(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

func verifyInitialConfigState(ctx context.Context, store InitialConfigStore, items []initialConfigItem, scanLimit int) error {
	expected := make(map[string]json.RawMessage, len(items))
	for _, item := range items {
		expected[string(item.kind)+"\x00"+item.id] = item.raw
	}
	for _, kind := range domain.EntityKinds() {
		cursor := ""
		for {
			resources, next, err := store.Scan(ctx, kind, cursor, scanLimit)
			if err != nil {
				return fmt.Errorf("bootstrap: scan existing %s state: %w", kind, err)
			}
			for _, raw := range resources {
				var env domain.Envelope
				if err := json.Unmarshal(raw, &env); err != nil || env.ID == "" {
					return fmt.Errorf("bootstrap: existing %s state has no valid entity id", kind)
				}
				key := string(kind) + "\x00" + env.ID
				desired, ok := expected[key]
				if !ok {
					return fmt.Errorf("bootstrap: foreign %s entity %s exists before first boot", kind, env.ID)
				}
				if !bytes.Equal(raw, desired) {
					return fmt.Errorf("bootstrap: conflicting %s entity %s exists before first boot", kind, env.ID)
				}
			}
			if next == "" {
				break
			}
			cursor = next
		}
	}
	return nil
}

func createMissingInitialConfigItem(ctx context.Context, store InitialConfigStore, item initialConfigItem) error {
	existing, _, err := store.Load(ctx, item.kind, item.id)
	if err == nil {
		if !bytes.Equal(existing, item.raw) {
			return fmt.Errorf("bootstrap: conflicting %s entity %s", item.kind, item.id)
		}
		return nil
	}
	if !errors.Is(err, redisstore.ErrNotFound) {
		return fmt.Errorf("bootstrap: load %s %s: %w", item.kind, item.id, err)
	}
	if err := store.Create(ctx, item.kind, item.raw); err != nil {
		if !errors.Is(err, redisstore.ErrAlreadyExists) {
			return fmt.Errorf("bootstrap: create %s %s: %w", item.kind, item.id, err)
		}
		existing, _, loadErr := store.Load(ctx, item.kind, item.id)
		if loadErr != nil {
			return fmt.Errorf("bootstrap: reload concurrently created %s %s: %w", item.kind, item.id, loadErr)
		}
		if !bytes.Equal(existing, item.raw) {
			return fmt.Errorf("bootstrap: conflicting concurrent %s configuration entity %s", item.kind, item.id)
		}
	}
	return nil
}

func syncInitialConfigProjection(ctx context.Context, store InitialConfigStore, item initialConfigItem) error {
	poolIndexer, _ := store.(poolIndexSyncStore)
	switch {
	case item.system != nil:
		if err := store.SyncPoolSystem(ctx, *item.system, item.system.Revision); err != nil {
			return fmt.Errorf("bootstrap: project system %s: %w", item.id, err)
		}
		if poolIndexer != nil {
			if err := poolIndexer.SyncSystemPoolIndex(ctx, item.system.ID, "", item.system.PoolID); err != nil {
				return fmt.Errorf("bootstrap: index system %s: %w", item.id, err)
			}
		}
	case item.rule != nil:
		if poolIndexer != nil {
			if err := poolIndexer.SyncRulePoolIndex(ctx, item.rule.ID, "", item.rule.PoolID); err != nil {
				return fmt.Errorf("bootstrap: index rule %s: %w", item.id, err)
			}
		}
	case item.budget != nil:
		if err := store.SyncBudgetLimit(ctx, item.budget.ID, item.budget.Limit, item.budget.Revision); err != nil {
			return fmt.Errorf("bootstrap: project budget %s: %w", item.id, err)
		}
	case item.tenantQuota != nil:
		quotaIndexer, ok := store.(tenantQuotaIndexSyncStore)
		if !ok {
			return fmt.Errorf("bootstrap: store cannot sync tenant quota tenant index for %s", item.id)
		}
		if err := quotaIndexer.SyncTenantQuotaTenantIndex(ctx, item.tenantQuota.ID, "", item.tenantQuota.TenantID); err != nil {
			return fmt.Errorf("bootstrap: index tenant quota %s: %w", item.id, err)
		}
	}
	return nil
}

func validateInitialConfigStoreCapabilities(store InitialConfigStore, items []initialConfigItem) error {
	for _, item := range items {
		if item.tenantQuota == nil {
			continue
		}
		if _, ok := store.(tenantQuotaIndexSyncStore); !ok {
			return fmt.Errorf("bootstrap: store cannot sync tenant quota tenant index for %s", item.id)
		}
	}
	return nil
}
