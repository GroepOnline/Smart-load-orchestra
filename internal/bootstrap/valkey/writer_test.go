package valkey_test

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
	bootstrapvalkey "github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap/valkey"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type fakeInitialConfigStore struct {
	entities       map[string]json.RawMessage
	configRevision bool
	creates        []string
	syncedSystems  []string
	syncedQuotas   []string
	initCalls      int
}

func newFakeInitialConfigStore() *fakeInitialConfigStore {
	return &fakeInitialConfigStore{entities: make(map[string]json.RawMessage)}
}

func fakeInitialKey(kind domain.EntityKind, id string) string {
	return string(kind) + "\x00" + id
}

func (f *fakeInitialConfigStore) Load(_ context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	raw, ok := f.entities[fakeInitialKey(kind, id)]
	if !ok {
		return nil, 0, redisstore.ErrNotFound
	}
	return slices.Clone(raw), 1, nil
}

func (f *fakeInitialConfigStore) Create(_ context.Context, kind domain.EntityKind, payload json.RawMessage) error {
	var env domain.Envelope
	if err := json.Unmarshal(payload, &env); err != nil {
		return err
	}
	key := fakeInitialKey(kind, env.ID)
	if _, exists := f.entities[key]; exists {
		return redisstore.ErrAlreadyExists
	}
	f.entities[key] = slices.Clone(payload)
	f.creates = append(f.creates, string(kind)+"/"+env.ID)
	return nil
}

func (f *fakeInitialConfigStore) Scan(_ context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	keys := make([]string, 0)
	prefix := string(kind) + "\x00"
	for key := range f.entities {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	start := 0
	if cursor != "" {
		parsed, err := strconv.Atoi(cursor)
		if err != nil {
			return nil, "", fmt.Errorf("invalid test cursor %q", cursor)
		}
		start = parsed
	}
	if start > len(keys) {
		return nil, "", nil
	}
	end := min(len(keys), start+limit)
	items := make([]json.RawMessage, 0, end-start)
	for _, key := range keys[start:end] {
		items = append(items, slices.Clone(f.entities[key]))
	}
	next := ""
	if end < len(keys) {
		next = strconv.Itoa(end)
	}
	return items, next, nil
}

func (f *fakeInitialConfigStore) InitConfigRevision(context.Context) error {
	f.initCalls++
	if f.configRevision {
		return redisstore.ErrAlreadyExists
	}
	f.configRevision = true
	return nil
}

func (f *fakeInitialConfigStore) LoadConfigRevision(context.Context) (int64, string, error) {
	if !f.configRevision {
		return 0, "", redisstore.ErrNotFound
	}
	return 1, "", nil
}

func (f *fakeInitialConfigStore) SyncPoolSystem(_ context.Context, sys domain.System, entityRev int64) error {
	if entityRev != 1 {
		return fmt.Errorf("entityRev=%d, want 1", entityRev)
	}
	f.syncedSystems = append(f.syncedSystems, sys.ID)
	return nil
}

func (f *fakeInitialConfigStore) SyncBudgetLimit(_ context.Context, budgetID string, _ int64, entityRev int64) error {
	if entityRev != 1 {
		return fmt.Errorf("entityRev=%d, want 1", entityRev)
	}
	return fmt.Errorf("unexpected budget projection %s", budgetID)
}

func (f *fakeInitialConfigStore) SyncTenantQuotaTenantIndex(_ context.Context, id, prevTenantID, nextTenantID string) error {
	f.syncedQuotas = append(f.syncedQuotas, id+":"+prevTenantID+"->"+nextTenantID)
	return nil
}

var repoRoot = filepath.Join("..", "..", "..")

func canonicalInitialRecords(t *testing.T) []bootstrap.EntityRecord {
	t.Helper()
	validator, err := bootstrap.CompileSchemas(filepath.Join(repoRoot, "schemas"))
	if err != nil {
		t.Fatal(err)
	}
	records, err := validator.LoadBootstrapDir(filepath.Join(repoRoot, "configs", "bootstrap"))
	if err != nil {
		t.Fatal(err)
	}
	if err := bootstrap.ValidateDeploymentContract(records); err != nil {
		t.Fatal(err)
	}
	return records
}

func TestWriteInitialConfigRejectsNonPositiveScanLimit(t *testing.T) {
	store := newFakeInitialConfigStore()
	if err := bootstrapvalkey.WriteInitialConfig(t.Context(), store, canonicalInitialRecords(t), 0); err == nil {
		t.Fatal("non-positive scan limit accepted")
	}
	if len(store.creates) != 0 || store.configRevision {
		t.Fatalf("invalid scan limit mutated state: creates=%v revision=%v", store.creates, store.configRevision)
	}
}

func TestWriteInitialConfigCreatesCanonicalBootstrap(t *testing.T) {
	store := newFakeInitialConfigStore()
	records := canonicalInitialRecords(t)
	if err := bootstrapvalkey.WriteInitialConfig(t.Context(), store, records, 100); err != nil {
		t.Fatal(err)
	}
	if len(store.creates) != len(records) {
		t.Fatalf("creates=%d want %d: %v", len(store.creates), len(records), store.creates)
	}
	if !store.configRevision || store.initCalls != 1 {
		t.Fatalf("config revision initialized=%v calls=%d", store.configRevision, store.initCalls)
	}
	var system domain.System
	for _, record := range records {
		if record.Stem != string(domain.KindSystem) {
			continue
		}
		if err := json.Unmarshal(record.Raw, &system); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(store.syncedSystems, []string{system.ID}) {
		t.Fatalf("synced systems=%v want [%s]", store.syncedSystems, system.ID)
	}
}

func TestWriteInitialConfigRecoversByteEqualPartialState(t *testing.T) {
	store := newFakeInitialConfigStore()
	records := canonicalInitialRecords(t)
	var first domain.Envelope
	if err := json.Unmarshal(records[0].Raw, &first); err != nil {
		t.Fatal(err)
	}
	kind, err := domain.KindForID(first.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Create(t.Context(), kind, records[0].Raw); err != nil {
		t.Fatal(err)
	}
	store.creates = nil
	if err := bootstrapvalkey.WriteInitialConfig(t.Context(), store, records, 100); err != nil {
		t.Fatal(err)
	}
	if len(store.creates) != len(records)-1 {
		t.Fatalf("recovery creates=%d want %d: %v", len(store.creates), len(records)-1, store.creates)
	}
	if !store.configRevision {
		t.Fatal("recovery did not initialize config revision")
	}
}

func TestWriteInitialConfigRejectsConflictingPartialState(t *testing.T) {
	store := newFakeInitialConfigStore()
	records := canonicalInitialRecords(t)
	conflicting := append(slices.Clone(records[0].Raw), ' ')
	var first domain.Envelope
	if err := json.Unmarshal(records[0].Raw, &first); err != nil {
		t.Fatal(err)
	}
	kind, err := domain.KindForID(first.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Create(t.Context(), kind, conflicting); err != nil {
		t.Fatal(err)
	}
	if err := bootstrapvalkey.WriteInitialConfig(t.Context(), store, records, 100); err == nil || !strings.Contains(err.Error(), "conflict") {
		t.Fatalf("err=%v, want conflict", err)
	}
	if store.configRevision {
		t.Fatal("conflicting partial state initialized config revision")
	}
}

func TestWriteInitialConfigRejectsForeignState(t *testing.T) {
	store := newFakeInitialConfigStore()
	foreign := `{"id":"polp_01KE5Q86002G7PT7N53C4F5A0T","schema_version":"1.0","revision":1,"created_at":"2026-01-05T00:00:00Z","updated_at":"2026-01-05T00:00:00Z","name":"foreign","tiers":[{"tier":1,"placement":"spread"}]}`
	if err := store.Create(t.Context(), domain.KindPool, json.RawMessage(foreign)); err != nil {
		t.Fatal(err)
	}
	if err := bootstrapvalkey.WriteInitialConfig(t.Context(), store, canonicalInitialRecords(t), 100); err == nil || !strings.Contains(err.Error(), "foreign") {
		t.Fatalf("err=%v, want foreign-state rejection", err)
	}
	if store.configRevision {
		t.Fatal("foreign state initialized config revision")
	}
}

func TestWriteInitialConfigRejectsForeignOperationalState(t *testing.T) {
	store := newFakeInitialConfigStore()
	foreign := `{"id":"job_01KE5Q86002G7PT7N53C4F5A0S","schema_version":"1.0","revision":1,"created_at":"2026-01-05T00:00:00Z","updated_at":"2026-01-05T00:00:00Z"}`
	if err := store.Create(t.Context(), domain.KindJob, json.RawMessage(foreign)); err != nil {
		t.Fatal(err)
	}
	if err := bootstrapvalkey.WriteInitialConfig(t.Context(), store, canonicalInitialRecords(t), 100); err == nil || !strings.Contains(err.Error(), "foreign") {
		t.Fatalf("err=%v, want foreign operational-state rejection", err)
	}
	if store.configRevision {
		t.Fatal("foreign operational state initialized config revision")
	}
}

func TestWriteInitialConfigNoopsAfterRevisionExists(t *testing.T) {
	store := newFakeInitialConfigStore()
	store.configRevision = true
	if err := bootstrapvalkey.WriteInitialConfig(t.Context(), store, canonicalInitialRecords(t), 100); err != nil {
		t.Fatal(err)
	}
	if len(store.creates) != 0 || store.initCalls != 0 {
		t.Fatalf("creates=%v initCalls=%d, want no bootstrap mutation", store.creates, store.initCalls)
	}
}

func TestWriteInitialConfigSyncsTenantQuotaIndex(t *testing.T) {
	store := newFakeInitialConfigStore()
	records := canonicalInitialRecords(t)
	quotaRaw := json.RawMessage(`{"id":"qta_01KE5Q86002G7PT7N53C4F5A0Q","schema_version":"1.0","revision":1,"created_at":"2026-01-05T00:00:00Z","updated_at":"2026-01-05T00:00:00Z","tenant_id":"tenant-boot","max_concurrent_jobs":5,"max_queued_jobs":20,"max_burst_spend_usd_24h":50,"max_api_rps":25,"max_active_ws_streams":4}`)
	records = append(records, bootstrap.EntityRecord{Stem: string(domain.KindTenantQuota), Raw: quotaRaw})

	if err := bootstrapvalkey.WriteInitialConfig(t.Context(), store, records, 100); err != nil {
		t.Fatal(err)
	}
	want := []string{"qta_01KE5Q86002G7PT7N53C4F5A0Q:->tenant-boot"}
	if !slices.Equal(store.syncedQuotas, want) {
		t.Fatalf("syncedQuotas=%v, want %v", store.syncedQuotas, want)
	}
}

type initialConfigStoreWithoutQuotaIndex struct {
	base *fakeInitialConfigStore
}

func (s *initialConfigStoreWithoutQuotaIndex) Load(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	return s.base.Load(ctx, kind, id)
}
func (s *initialConfigStoreWithoutQuotaIndex) Create(ctx context.Context, kind domain.EntityKind, payload json.RawMessage) error {
	return s.base.Create(ctx, kind, payload)
}
func (s *initialConfigStoreWithoutQuotaIndex) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	return s.base.Scan(ctx, kind, cursor, limit)
}
func (s *initialConfigStoreWithoutQuotaIndex) LoadConfigRevision(ctx context.Context) (int64, string, error) {
	return s.base.LoadConfigRevision(ctx)
}
func (s *initialConfigStoreWithoutQuotaIndex) InitConfigRevision(ctx context.Context) error {
	return s.base.InitConfigRevision(ctx)
}
func (s *initialConfigStoreWithoutQuotaIndex) SyncPoolSystem(ctx context.Context, sys domain.System, entityRev int64) error {
	return s.base.SyncPoolSystem(ctx, sys, entityRev)
}
func (s *initialConfigStoreWithoutQuotaIndex) SyncBudgetLimit(ctx context.Context, budgetID string, limit, entityRev int64) error {
	return s.base.SyncBudgetLimit(ctx, budgetID, limit, entityRev)
}

func TestWriteInitialConfigFailsWhenStoreCannotSyncTenantQuotaIndex(t *testing.T) {
	base := newFakeInitialConfigStore()
	store := &initialConfigStoreWithoutQuotaIndex{base: base}
	records := canonicalInitialRecords(t)
	quotaRaw := json.RawMessage(`{"id":"qta_01KE5Q86002G7PT7N53C4F5A0Q","schema_version":"1.0","revision":1,"created_at":"2026-01-05T00:00:00Z","updated_at":"2026-01-05T00:00:00Z","tenant_id":"tenant-boot","max_concurrent_jobs":5,"max_queued_jobs":20,"max_burst_spend_usd_24h":50,"max_api_rps":25,"max_active_ws_streams":4}`)
	records = append(records, bootstrap.EntityRecord{Stem: string(domain.KindTenantQuota), Raw: quotaRaw})

	err := bootstrapvalkey.WriteInitialConfig(t.Context(), store, records, 100)
	if err == nil || !strings.Contains(err.Error(), "tenant quota tenant index") {
		t.Fatalf("WriteInitialConfig err=%v, want missing tenant quota index sync error", err)
	}
	if base.configRevision || base.initCalls != 0 {
		t.Fatalf("configRevision=%v initCalls=%d, want uninitialized when tenant quota index sync is unsupported", base.configRevision, base.initCalls)
	}
	if len(base.creates) != 0 {
		t.Fatalf("creates=%v, want no entities written when tenant quota index sync is unsupported", base.creates)
	}
}

func TestWriteInitialConfigValidationAndSameKindOrdering(t *testing.T) {
	store := newFakeInitialConfigStore()
	valid := canonicalInitialRecords(t)
	if err := bootstrapvalkey.WriteInitialConfig(t.Context(), nil, valid, 100); err == nil {
		t.Fatal("expected error for nil store")
	}
	if err := bootstrapvalkey.WriteInitialConfig(t.Context(), store, nil, 100); err == nil {
		t.Fatal("expected error for empty records")
	}
	if err := bootstrapvalkey.WriteInitialConfig(t.Context(), store, valid, 0); err == nil {
		t.Fatal("expected error for non-positive scanLimit")
	}

	badCases := []struct {
		name    string
		records []bootstrap.EntityRecord
	}{
		{name: "invalid json", records: []bootstrap.EntityRecord{{Stem: "pool", Raw: json.RawMessage(`{`)}}},
		{name: "unknown id prefix", records: []bootstrap.EntityRecord{{Stem: "pool", Raw: json.RawMessage(`{"id":"unk_01KE5Q86002G7PT7N53C4F5A0T"}`)}}},
		{name: "stem mismatch", records: []bootstrap.EntityRecord{{Stem: "rule", Raw: json.RawMessage(`{"id":"polp_01KE5Q86002G7PT7N53C4F5A0T"}`)}}},
		{name: "non-config entity", records: []bootstrap.EntityRecord{{Stem: "job", Raw: json.RawMessage(`{"id":"job_01KE5Q86002G7PT7N53C4F5A0S"}`)}}},
		{name: "duplicate entity", records: []bootstrap.EntityRecord{valid[0], valid[0]}},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if err := bootstrapvalkey.WriteInitialConfig(t.Context(), newFakeInitialConfigStore(), tc.records, 100); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}

	// Two pools in reverse ID order exercise same-kind ordering.
	poolA := json.RawMessage(`{"id":"polp_01KE5Q86002G7PT7N53C4F5A0A","schema_version":"1.0","revision":1,"created_at":"2026-01-05T00:00:00Z","updated_at":"2026-01-05T00:00:00Z","name":"pool-a","tiers":[{"tier":1,"placement":"spread"}]}`)
	poolB := json.RawMessage(`{"id":"polp_01KE5Q86002G7PT7N53C4F5A0B","schema_version":"1.0","revision":1,"created_at":"2026-01-05T00:00:00Z","updated_at":"2026-01-05T00:00:00Z","name":"pool-b","tiers":[{"tier":1,"placement":"spread"}]}`)
	multiStore := newFakeInitialConfigStore()
	multiRecords := append(slices.Clone(valid),
		bootstrap.EntityRecord{Stem: "pool", Raw: poolB},
		bootstrap.EntityRecord{Stem: "pool", Raw: poolA},
	)
	if err := bootstrapvalkey.WriteInitialConfig(t.Context(), multiStore, multiRecords, 100); err != nil {
		t.Fatalf("WriteInitialConfig multi-pool failed: %v", err)
	}
	idxA := slices.Index(multiStore.creates, "pool/polp_01KE5Q86002G7PT7N53C4F5A0A")
	idxB := slices.Index(multiStore.creates, "pool/polp_01KE5Q86002G7PT7N53C4F5A0B")
	if idxA < 0 || idxB < 0 || idxA >= idxB {
		t.Fatalf("pool creation order idxA=%d idxB=%d in %v, want pool-a before pool-b", idxA, idxB, multiStore.creates)
	}
}

type racingInitialConfigStore struct {
	*fakeInitialConfigStore
	conflict bool
	raced    bool
}

func (s *racingInitialConfigStore) Create(ctx context.Context, kind domain.EntityKind, payload json.RawMessage) error {
	if !s.raced {
		s.raced = true
		stored := payload
		if s.conflict {
			stored = append(slices.Clone(payload), ' ')
		}
		if err := s.fakeInitialConfigStore.Create(ctx, kind, stored); err != nil {
			return err
		}
		return redisstore.ErrAlreadyExists
	}
	return s.fakeInitialConfigStore.Create(ctx, kind, payload)
}

func TestWriteInitialConfigConcurrentCreateRace(t *testing.T) {
	records := canonicalInitialRecords(t)

	sameRace := &racingInitialConfigStore{fakeInitialConfigStore: newFakeInitialConfigStore()}
	if err := bootstrapvalkey.WriteInitialConfig(t.Context(), sameRace, records, 100); err != nil {
		t.Fatalf("identical concurrent create failed: %v", err)
	}

	conflictRace := &racingInitialConfigStore{fakeInitialConfigStore: newFakeInitialConfigStore(), conflict: true}
	if err := bootstrapvalkey.WriteInitialConfig(t.Context(), conflictRace, records, 100); err == nil || !strings.Contains(err.Error(), "conflicting concurrent") {
		t.Fatalf("conflicting concurrent create err=%v, want conflict", err)
	}
}
