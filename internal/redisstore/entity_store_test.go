package redisstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func testProjectionSystem(poolID, sysID string, status domain.SystemStatus) domain.System {
	return domain.System{
		Envelope: domain.Envelope{ID: sysID, SchemaVersion: domain.SchemaV1, Revision: 1},
		PoolID:   poolID, Tier: 1, Resources: domain.Resources{CPUMillis: 1000, MemoryBytes: 1024},
		SupportedIsolation: []string{"moby-rootless"}, HandoffModes: []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities: []string{"linux"}, TrustPolicy: "trusted", MaxConcurrency: 1, Status: status,
	}
}

func TestControlKeysAndPinProviders(t *testing.T) {
	if _, err := EntitySlotKey("unknown", "id1"); !errors.Is(err, ErrKey) {
		t.Fatalf("bad kind err=%v", err)
	}
	if _, err := EntitySlotKey(domain.KindPool, ""); !errors.Is(err, ErrKey) {
		t.Fatalf("empty id err=%v", err)
	}
	if _, err := EntitySlotKey(domain.KindPool, "bad{id"); !errors.Is(err, ErrKey) {
		t.Fatalf("brace id err=%v", err)
	}
	if _, err := EntityIndexKey("unknown"); !errors.Is(err, ErrKey) {
		t.Fatalf("bad index kind err=%v", err)
	}
	k1, err := EntitySlotKey(domain.KindPool, "polp_1")
	if err != nil {
		t.Fatal(err)
	}
	k2, err := EntityIndexKey(domain.KindPool)
	if err != nil {
		t.Fatal(err)
	}
	if !SameSlot(k1, k2) {
		t.Fatalf("entity slot %q and index %q differ", k1, k2)
	}
	lifeKey, err := EntityLifecycleKey(domain.KindPool, "polp_1")
	if err != nil {
		t.Fatal(err)
	}
	if !SameSlot(k1, lifeKey) {
		t.Fatalf("entity slot %q and lifecycle %q differ", k1, lifeKey)
	}
	if !SameSlot(RuleOrderSlotKey(), RuleOrderIndexKey()) {
		t.Fatal("RuleOrder keys differ in slot")
	}
	if !SameSlot(ConfigRevisionKey(), ConfigRevisionIndexKey()) {
		t.Fatal("ConfigRevision keys differ in slot")
	}
	if _, err := RuleVersionKey("rul_1", 0); !errors.Is(err, ErrKey) {
		t.Fatalf("rev 0 err=%v", err)
	}
	rv1, err := RuleVersionKey("rul_1", 1)
	if err != nil {
		t.Fatal(err)
	}
	rvIdx, err := RuleVersionIndexKey("rul_1")
	if err != nil {
		t.Fatal(err)
	}
	if !SameSlot(rv1, rvIdx) {
		t.Fatal("RuleVersion keys differ in slot")
	}
	if _, err := SchemaDocKey("bad"); !errors.Is(err, ErrKey) {
		t.Fatalf("bad schema kind err=%v", err)
	}
	if _, err := SyncProposalDocKey(""); !errors.Is(err, ErrKey) {
		t.Fatalf("empty proposal id err=%v", err)
	}
	if _, err := ExclusiveLeaseKey("a{b"); !errors.Is(err, ErrKey) {
		t.Fatalf("bad lease key err=%v", err)
	}
	if _, err := IdempotencySlotKey("t1", ""); !errors.Is(err, ErrKey) {
		t.Fatalf("empty idem key err=%v", err)
	}
	if _, err := PoolJobMetaKey("p1", "j{1"); !errors.Is(err, ErrKey) {
		t.Fatalf("bad job meta err=%v", err)
	}
	if _, err := OutboxItemsKey(-1); !errors.Is(err, ErrKey) {
		t.Fatalf("bad outbox shard err=%v", err)
	}
	if _, err := OutboxPendingKey(-1); !errors.Is(err, ErrKey) {
		t.Fatalf("bad outbox pending shard err=%v", err)
	}

	ctx := context.Background()
	var nilSP *StandalonePin
	if _, err := nilSP.Cmdable(ctx, k1); !errors.Is(err, ErrPinConfig) {
		t.Fatalf("nil standalone Cmdable err=%v", err)
	}
	var nilCP *ClusterPin
	if _, err := nilCP.Cmdable(ctx, k1); !errors.Is(err, ErrPinConfig) {
		t.Fatalf("nil cluster Cmdable err=%v", err)
	}
	cpErr := &ClusterPin{resolver: stubResolver{err: errors.New("down")}}
	if _, err := cpErr.Cmdable(ctx, ""); !errors.Is(err, ErrKey) {
		t.Fatalf("empty key cluster Cmdable err=%v", err)
	}
	if _, err := cpErr.Cmdable(ctx, k1); err == nil {
		t.Fatal("expected resolver error")
	}
}

func TestEntityStoreConstructors(t *testing.T) {
	f := newFakeServer(t)
	pin := NewStandalonePin(newClient(t, f.addr))
	clock := newTestClock()
	if _, err := NewEntityStore(nil, clock, Pin{}); err == nil {
		t.Fatal("expected nil pin error")
	}
	if _, err := NewEntityStore(pin, nil, Pin{}); err == nil {
		t.Fatal("expected nil clock error")
	}
	if _, err := NewEntityStore(pin, clock, Pin{Local: 2, Timeout: time.Second}); !errors.Is(err, ErrPinConfig) {
		t.Fatalf("expected ErrPinConfig, got %v", err)
	}
}

func TestEntityStoreCRUDAndScan(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	p1 := json.RawMessage(`{"id":"polp_01ARZ3NDEKTSV4RRFFQ69G5FA1","revision":1,"name":"a"}`)
	p2 := json.RawMessage(`{"id":"polp_01ARZ3NDEKTSV4RRFFQ69G5FA2","revision":1,"name":"b"}`)
	p3 := json.RawMessage(`{"id":"polp_01ARZ3NDEKTSV4RRFFQ69G5FA3","revision":1,"name":"c"}`)

	if err := env.entities.Create(ctx, domain.KindPool, p1); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindPool, p1); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("duplicate Create err=%v, want ErrAlreadyExists", err)
	}
	if err := env.entities.Create(ctx, domain.KindPool, p2); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindPool, p3); err != nil {
		t.Fatal(err)
	}

	raw, rev, err := env.entities.Load(ctx, domain.KindPool, "polp_01ARZ3NDEKTSV4RRFFQ69G5FA1")
	if err != nil || rev != 1 || string(raw) != string(p1) {
		t.Fatalf("Load rev=%d raw=%s err=%v", rev, raw, err)
	}
	if _, _, err := env.entities.Load(ctx, domain.KindPool, "polp_missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing Load err=%v", err)
	}

	// Save preconditions & CAS
	if _, err := env.entities.Save(ctx, domain.KindPool, p1, 0); !errors.Is(err, ErrPreconditionRequired) {
		t.Fatalf("ifMatch=0 err=%v", err)
	}
	if _, err := env.entities.Save(ctx, domain.KindPool, json.RawMessage(`{"id":"polp_missing"}`), 1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing Save err=%v", err)
	}
	if _, err := env.entities.Save(ctx, domain.KindPool, p1, 9); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("stale Save err=%v", err)
	}
	p1v2 := json.RawMessage(`{"id":"polp_01ARZ3NDEKTSV4RRFFQ69G5FA1","revision":1,"name":"a2"}`)
	newRev, err := env.entities.Save(ctx, domain.KindPool, p1v2, 1)
	if err != nil || newRev != 2 {
		t.Fatalf("Save newRev=%d err=%v", newRev, err)
	}
	loaded, rev, err := env.entities.Load(ctx, domain.KindPool, "polp_01ARZ3NDEKTSV4RRFFQ69G5FA1")
	if err != nil || rev != 2 {
		t.Fatalf("post-Save Load rev=%d err=%v", rev, err)
	}
	var doc map[string]any
	if err := json.Unmarshal(loaded, &doc); err != nil || doc["revision"] != float64(2) || doc["name"] != "a2" {
		t.Fatalf("unexpected saved doc %v", doc)
	}

	// Scan pagination + stale index skipping
	idxKey, _ := EntityIndexKey(domain.KindPool)
	env.fake.mu.Lock()
	env.fake.zset(idxKey)["polp_01ARZ3NDEKTSV4RRFFQ69G5FA0"] = 0 // stale member with no hash
	env.fake.mu.Unlock()

	page1, next1, err := env.entities.Scan(ctx, domain.KindPool, "", 2)
	if err != nil || len(page1) != 2 || next1 != "polp_01ARZ3NDEKTSV4RRFFQ69G5FA2" {
		t.Fatalf("page1 len=%d next=%q err=%v", len(page1), next1, err)
	}
	page2, next2, err := env.entities.Scan(ctx, domain.KindPool, next1, 2)
	if err != nil || len(page2) != 1 || next2 != "" {
		t.Fatalf("page2 len=%d next=%q err=%v", len(page2), next2, err)
	}
	if _, _, err := env.entities.Scan(ctx, domain.KindPool, "", 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("limit=0 err=%v", err)
	}
	if _, _, err := env.entities.Scan(ctx, domain.KindPool, "bad{cur", 2); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad cursor err=%v", err)
	}

	// Remove preconditions & CAS
	if err := env.entities.Remove(ctx, domain.KindPool, "polp_01ARZ3NDEKTSV4RRFFQ69G5FA1", 0); !errors.Is(err, ErrPreconditionRequired) {
		t.Fatalf("remove ifMatch=0 err=%v", err)
	}
	if err := env.entities.Remove(ctx, domain.KindPool, "polp_01ARZ3NDEKTSV4RRFFQ69G5FA1", 1); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("remove stale err=%v", err)
	}
	if err := env.entities.Remove(ctx, domain.KindPool, "polp_01ARZ3NDEKTSV4RRFFQ69G5FA1", 2); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Remove(ctx, domain.KindPool, "polp_01ARZ3NDEKTSV4RRFFQ69G5FA1", 2); !errors.Is(err, ErrNotFound) {
		t.Fatalf("remove missing err=%v", err)
	}
	lifecycle, err := env.entities.LoadLifecycle(ctx, domain.KindPool, "polp_01ARZ3NDEKTSV4RRFFQ69G5FA1")
	if err != nil || lifecycle != "1" {
		t.Fatalf("post-delete lifecycle=%q err=%v", lifecycle, err)
	}
	if err := env.entities.Create(ctx, domain.KindPool, p1); err != nil {
		t.Fatal(err)
	}
	_, rev, lifecycle, err = env.entities.LoadWithLifecycle(ctx, domain.KindPool, "polp_01ARZ3NDEKTSV4RRFFQ69G5FA1")
	if err != nil || rev != 1 || lifecycle != "2" {
		t.Fatalf("recreated rev=%d lifecycle=%q err=%v", rev, lifecycle, err)
	}
	updated := json.RawMessage(`{"id":"polp_01ARZ3NDEKTSV4RRFFQ69G5FA1","revision":2,"name":"a3"}`)
	journal := json.RawMessage(`{"mutation_id":"mut_lifecycle"}`)
	if _, err := env.entities.SaveWithJournal(ctx, domain.KindPool, updated, 1, "mut_lifecycle", journal, time.Minute, "1"); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("prior-incarnation save err=%v, want ErrRevisionMismatch", err)
	}
	if _, err := env.entities.SaveWithJournal(ctx, domain.KindPool, updated, 1, "mut_lifecycle", journal, time.Minute, "2"); err != nil {
		t.Fatalf("current-incarnation save err=%v", err)
	}
	if err := env.entities.RemoveWithJournal(ctx, domain.KindPool, "polp_01ARZ3NDEKTSV4RRFFQ69G5FA1", 2, "mut_lifecycle_delete", journal, time.Minute, "1"); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("prior-incarnation remove err=%v, want ErrRevisionMismatch", err)
	}
	if err := env.entities.RemoveWithJournal(ctx, domain.KindPool, "polp_01ARZ3NDEKTSV4RRFFQ69G5FA1", 2, "mut_lifecycle_delete", journal, time.Minute, "2"); err != nil {
		t.Fatalf("current-incarnation remove err=%v", err)
	}
}

func TestEntityStoreAuxiliaryAndCluster(t *testing.T) {
	f := newFakeServer(t)
	ctx := context.Background()
	cluster := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs: []string{f.addr},
		ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
			return []redis.ClusterSlot{{
				Start: 0, End: 16383,
				Nodes: []redis.ClusterNode{{ID: "n1", Addr: f.addr}},
			}}, nil
		},
	})
	t.Cleanup(func() { _ = cluster.Close() })

	clock := newTestClock()
	entities, err := NewEntityStore(NewClusterPin(cluster), clock, Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}

	// RuleOrder
	order1 := json.RawMessage(`{"rule_ids":["rul_1"]}`)
	if err := entities.CreateRuleOrder(ctx, order1); err != nil {
		t.Fatal(err)
	}
	gotOrder, rev, err := entities.LoadRuleOrder(ctx)
	if err != nil || rev != 1 || string(gotOrder) != string(order1) {
		t.Fatalf("LoadRuleOrder rev=%d err=%v", rev, err)
	}
	if _, err := entities.SaveRuleOrder(ctx, order1, 0); !errors.Is(err, ErrPreconditionRequired) {
		t.Fatalf("SaveRuleOrder 0 err=%v", err)
	}
	order2 := json.RawMessage(`{"rule_ids":["rul_2","rul_1"]}`)
	if rev, err = entities.SaveRuleOrder(ctx, order2, 1); err != nil || rev != 2 {
		t.Fatalf("SaveRuleOrder rev=%d err=%v", rev, err)
	}

	// RuleVersions
	for i := int64(1); i <= 3; i++ {
		if err := entities.RecordRuleVersion(ctx, "rul_01ARZ3NDEKTSV4RRFFQ69G5FA1", i, json.RawMessage(`{"revision":`+string(rune('0'+i))+`}`)); err != nil {
			t.Fatal(err)
		}
	}
	v2, err := entities.GetRuleVersion(ctx, "rul_01ARZ3NDEKTSV4RRFFQ69G5FA1", 2)
	if err != nil || len(v2) == 0 {
		t.Fatalf("GetRuleVersion err=%v", err)
	}
	if _, err := entities.GetRuleVersion(ctx, "rul_01ARZ3NDEKTSV4RRFFQ69G5FA1", 99); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetRuleVersion missing err=%v", err)
	}
	vs1, next, err := entities.ListRuleVersions(ctx, "rul_01ARZ3NDEKTSV4RRFFQ69G5FA1", "", 2)
	if err != nil || len(vs1) != 2 || next != "2" {
		t.Fatalf("ListRuleVersions p1 len=%d next=%q err=%v", len(vs1), next, err)
	}
	vs2, next2, err := entities.ListRuleVersions(ctx, "rul_01ARZ3NDEKTSV4RRFFQ69G5FA1", next, 2)
	if err != nil || len(vs2) != 1 || next2 != "" {
		t.Fatalf("ListRuleVersions p2 len=%d next=%q err=%v", len(vs2), next2, err)
	}
	if _, _, err := entities.ListRuleVersions(ctx, "rul_01ARZ3NDEKTSV4RRFFQ69G5FA1", "bad", 2); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad version cursor err=%v", err)
	}

	// Schemas
	schemaDoc := json.RawMessage(`{"type":"object"}`)
	if err := entities.CreateSchema(ctx, domain.KindPool, schemaDoc); err != nil {
		t.Fatal(err)
	}
	if _, rev, err := entities.LoadSchema(ctx, domain.KindPool); err != nil || rev != 1 {
		t.Fatalf("LoadSchema rev=%d err=%v", rev, err)
	}
	if _, err := entities.SaveSchema(ctx, domain.KindPool, schemaDoc, 1); err != nil {
		t.Fatal(err)
	}
	if err := entities.RemoveSchema(ctx, domain.KindPool, 2); err != nil {
		t.Fatal(err)
	}

	// SyncProposal
	sp := domain.SyncProposal{
		ID:            "prop_1",
		CurrentLimit:  10,
		ProposedLimit: 20,
		Source:        "https://example.invalid/rates",
		ObservedAt:    clock.Now().UTC(),
		State:         domain.ProposalPending,
	}
	if err := entities.CreateSyncProposal(ctx, sp); err != nil {
		t.Fatal(err)
	}
	loadedSP, spRev, err := entities.LoadSyncProposal(ctx, "prop_1")
	if err != nil || spRev != 1 || loadedSP.State != domain.ProposalPending {
		t.Fatalf("LoadSyncProposal %+v rev=%d err=%v", loadedSP, spRev, err)
	}
	sp.State = domain.ProposalApproved
	if spRev, err = entities.SaveSyncProposal(ctx, sp, 1); err != nil || spRev != 2 {
		t.Fatalf("SaveSyncProposal rev=%d err=%v", spRev, err)
	}

	// ConfigRevision
	if _, _, err := entities.LoadConfigRevision(ctx); !errors.Is(err, ErrNotFound) {
		t.Fatalf("initial LoadConfigRevision err=%v", err)
	}
	if err := entities.InitConfigRevision(ctx); err != nil {
		t.Fatal(err)
	}
	if rev, err := entities.BumpConfigRevision(ctx, 1, "token-1"); err != nil || rev != 2 {
		t.Fatalf("BumpConfigRevision rev=%d err=%v", rev, err)
	}
	if rev, token, err := entities.LoadConfigRevision(ctx); err != nil || rev != 2 || token != "token-1" {
		t.Fatalf("LoadConfigRevision rev=%d token=%q err=%v", rev, token, err)
	}

	// Projections
	if err := entities.SyncPoolSystem(ctx, testProjectionSystem("p1", "s1", domain.SystemOnline), 1); err != nil {
		t.Fatal(err)
	}
	if err := entities.SyncBudgetLimit(ctx, "b1", 500, 1); err != nil {
		t.Fatal(err)
	}
	if has, err := entities.HasPoolJobMeta(ctx, "p1", "j1"); err != nil || has {
		t.Fatalf("HasPoolJobMeta before mark: has=%v err=%v", has, err)
	}
	if err := entities.MarkPoolJobMeta(ctx, "p1", "j1"); err != nil {
		t.Fatal(err)
	}
	if has, err := entities.HasPoolJobMeta(ctx, "p1", "j1"); err != nil || !has {
		t.Fatalf("HasPoolJobMeta after mark: has=%v err=%v", has, err)
	}
}

func TestEntityStoreProjectionSyncIgnoresOlderRevisions(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	if err := env.entities.SyncPoolSystem(ctx, testProjectionSystem("p1", "s1", domain.SystemOnline), 2); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.SyncPoolSystem(ctx, testProjectionSystem("p1", "s1", domain.SystemPaused), 1); err != nil {
		t.Fatal(err)
	}
	sysKey, err := PoolSystemKey("p1", "s1")
	if err != nil {
		t.Fatal(err)
	}
	status, err := env.pin.Cmdable(ctx, sysKey)
	if err != nil {
		t.Fatal(err)
	}
	got, err := status.HGet(ctx, sysKey, "status").Result()
	if err != nil || got != "online" {
		t.Fatalf("status=%q err=%v, want newer online projection retained", got, err)
	}
	if err := env.entities.SyncPoolSystem(ctx, testProjectionSystem("p1", "s1", domain.SystemDecommissioned), 2); err != nil {
		t.Fatal(err)
	}
	got, err = status.HGet(ctx, sysKey, "status").Result()
	if err != nil || got != "decommissioned" {
		t.Fatalf("status=%q err=%v, want same-revision decommission tombstone projected", got, err)
	}

	if err := env.entities.SyncBudgetLimit(ctx, "b1", 200, 2); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.SyncBudgetLimit(ctx, "b1", 100, 1); err != nil {
		t.Fatal(err)
	}
	budKey, err := BudgetKey("b1")
	if err != nil {
		t.Fatal(err)
	}
	bud, err := env.pin.Cmdable(ctx, budKey)
	if err != nil {
		t.Fatal(err)
	}
	limit, err := bud.HGet(ctx, budKey, "limit").Result()
	if err != nil || limit != "200" {
		t.Fatalf("limit=%q err=%v, want newer budget projection retained", limit, err)
	}
}

func TestEntityStoreEdgeErrors(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	if _, _, err := env.entities.Load(ctx, "bad", "id"); !errors.Is(err, ErrKey) {
		t.Fatalf("Load bad kind err=%v", err)
	}
	if err := env.entities.Create(ctx, domain.KindPool, json.RawMessage(`not-json`)); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Create bad json err=%v", err)
	}
	if err := env.entities.Create(ctx, "bad", json.RawMessage(`{"id":"x"}`)); !errors.Is(err, ErrKey) {
		t.Fatalf("Create bad kind err=%v", err)
	}
	if _, err := env.entities.Save(ctx, domain.KindPool, json.RawMessage(`not-json`), 1); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Save bad json err=%v", err)
	}
	if _, err := env.entities.Save(ctx, "bad", json.RawMessage(`{"id":"x"}`), 1); !errors.Is(err, ErrKey) {
		t.Fatalf("Save bad kind err=%v", err)
	}
	if err := env.entities.Remove(ctx, "bad", "x", 1); !errors.Is(err, ErrKey) {
		t.Fatalf("Remove bad kind err=%v", err)
	}
	if _, _, err := env.entities.Scan(ctx, "bad", "", 1); !errors.Is(err, ErrKey) {
		t.Fatalf("Scan bad kind err=%v", err)
	}
	if err := env.entities.RecordRuleVersion(ctx, "bad{id", 1, json.RawMessage(`{}`)); !errors.Is(err, ErrKey) {
		t.Fatalf("RecordRuleVersion bad id err=%v", err)
	}
	if err := env.entities.RecordRuleVersion(ctx, "rul_1", 0, json.RawMessage(`{}`)); !errors.Is(err, ErrKey) {
		t.Fatalf("RecordRuleVersion rev 0 err=%v", err)
	}
	if _, err := env.entities.GetRuleVersion(ctx, "bad{id", 1); !errors.Is(err, ErrKey) {
		t.Fatalf("GetRuleVersion bad id err=%v", err)
	}
	if _, err := env.entities.GetRuleVersion(ctx, "rul_1", 0); !errors.Is(err, ErrKey) {
		t.Fatalf("GetRuleVersion rev 0 err=%v", err)
	}
	if _, _, err := env.entities.ListRuleVersions(ctx, "rul_1", "", 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("ListRuleVersions limit 0 err=%v", err)
	}
	if _, _, err := env.entities.ListRuleVersions(ctx, "bad{id", "", 1); !errors.Is(err, ErrKey) {
		t.Fatalf("ListRuleVersions bad id err=%v", err)
	}
	if _, _, err := env.entities.LoadSchema(ctx, "bad"); !errors.Is(err, ErrKey) {
		t.Fatalf("LoadSchema bad kind err=%v", err)
	}
	if err := env.entities.CreateSchema(ctx, "bad", json.RawMessage(`{}`)); !errors.Is(err, ErrKey) {
		t.Fatalf("CreateSchema bad kind err=%v", err)
	}
	if _, err := env.entities.SaveSchema(ctx, domain.KindPool, json.RawMessage(`{}`), 0); !errors.Is(err, ErrPreconditionRequired) {
		t.Fatalf("SaveSchema rev 0 err=%v", err)
	}
	if _, err := env.entities.SaveSchema(ctx, "bad", json.RawMessage(`{}`), 1); !errors.Is(err, ErrKey) {
		t.Fatalf("SaveSchema bad kind err=%v", err)
	}
	if err := env.entities.RemoveSchema(ctx, domain.KindPool, 0); !errors.Is(err, ErrPreconditionRequired) {
		t.Fatalf("RemoveSchema rev 0 err=%v", err)
	}
	if err := env.entities.RemoveSchema(ctx, "bad", 1); !errors.Is(err, ErrKey) {
		t.Fatalf("RemoveSchema bad kind err=%v", err)
	}
	if err := env.entities.CreateSyncProposal(ctx, domain.SyncProposal{}); !errors.Is(err, ErrKey) {
		t.Fatalf("CreateSyncProposal empty id err=%v", err)
	}
	if _, _, err := env.entities.LoadSyncProposal(ctx, ""); !errors.Is(err, ErrKey) {
		t.Fatalf("LoadSyncProposal empty id err=%v", err)
	}
	if _, err := env.entities.SaveSyncProposal(ctx, domain.SyncProposal{}, 0); !errors.Is(err, ErrPreconditionRequired) {
		t.Fatalf("SaveSyncProposal rev 0 err=%v", err)
	}
	if _, err := env.entities.SaveSyncProposal(ctx, domain.SyncProposal{}, 1); !errors.Is(err, ErrKey) {
		t.Fatalf("SaveSyncProposal empty id err=%v", err)
	}
	if _, err := env.entities.BumpConfigRevision(ctx, 0, ""); !errors.Is(err, ErrPreconditionRequired) {
		t.Fatalf("BumpConfigRevision rev 0 err=%v", err)
	}
	badKeySys := testProjectionSystem("", "s1", domain.SystemOnline)
	if err := env.entities.SyncPoolSystem(ctx, badKeySys, 1); !errors.Is(err, ErrKey) {
		t.Fatalf("SyncPoolSystem empty pool err=%v", err)
	}
	badInputSys := testProjectionSystem("p1", "s1", "")
	if err := env.entities.SyncPoolSystem(ctx, badInputSys, 1); !errors.Is(err, ErrBadInput) {
		t.Fatalf("SyncPoolSystem empty status err=%v", err)
	}
	if err := env.entities.SyncBudgetLimit(ctx, "", 10, 1); !errors.Is(err, ErrKey) {
		t.Fatalf("SyncBudgetLimit empty id err=%v", err)
	}
	if err := env.entities.SyncBudgetLimit(ctx, "b1", 0, 1); !errors.Is(err, ErrBadInput) {
		t.Fatalf("SyncBudgetLimit 0 err=%v", err)
	}
	if err := env.entities.MarkPoolJobMeta(ctx, "", "j1"); !errors.Is(err, ErrKey) {
		t.Fatalf("MarkPoolJobMeta empty pool err=%v", err)
	}
	if _, err := env.entities.HasPoolJobMeta(ctx, "", "j1"); !errors.Is(err, ErrKey) {
		t.Fatalf("HasPoolJobMeta empty pool err=%v", err)
	}
}

func TestEntityStoreRejectsRevisionAndLimitOverflow(t *testing.T) {
	if _, err := scanBatchCount(math.MaxInt); !errors.Is(err, ErrBadInput) {
		t.Fatalf("scanBatchCount(MaxInt) err=%v, want ErrBadInput", err)
	}
	if got, err := scanBatchCount(1); err != nil || got != 2 {
		t.Fatalf("scanBatchCount(1)=%d,%v", got, err)
	}
	payload := json.RawMessage(`{"id":"polp_01ARZ3NDEKTSV4RRFFQ69G5FZZ"}`)
	if _, err := (&EntityStore{}).Save(context.Background(), domain.KindPool, payload, math.MaxInt64); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Save MaxInt64 err=%v, want ErrBadInput", err)
	}
}

func TestEntityStoreMutationJournalLifecycle(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	payload := json.RawMessage(`{"id":"polp_01ARZ3NDEKTSV4RRFFQ69G5FA1","revision":1,"name":"a"}`)
	if err := env.entities.Create(ctx, domain.KindPool, payload); err != nil {
		t.Fatal(err)
	}
	journal := json.RawMessage(`{"mutation_id":"mut_1","op":"put"}`)
	updated := json.RawMessage(`{"id":"polp_01ARZ3NDEKTSV4RRFFQ69G5FA1","revision":2,"name":"b"}`)
	rev, err := env.entities.SaveWithJournal(ctx, domain.KindPool, updated, 1, "mut_1", journal, time.Minute, "")
	if err != nil || rev != 2 {
		t.Fatalf("SaveWithJournal rev=%d err=%v", rev, err)
	}
	got, err := env.entities.LoadEntityJournal(ctx, domain.KindPool, "mut_1")
	if err != nil || string(got) != string(journal) {
		t.Fatalf("journal=%s err=%v", got, err)
	}
	pending, err := env.entities.PendingEntityJournals(ctx, domain.KindPool, 10)
	if err != nil || len(pending) != 1 || string(pending[0].Payload) != string(journal) {
		t.Fatalf("pending=%d err=%v", len(pending), err)
	}
	isPending, err := env.entities.EntityJournalPending(ctx, domain.KindPool, "mut_1")
	if err != nil || !isPending {
		t.Fatalf("EntityJournalPending before complete=%v err=%v", isPending, err)
	}
	if err := env.entities.CompleteEntityJournal(ctx, domain.KindPool, "mut_1"); err != nil {
		t.Fatal(err)
	}
	pending, err = env.entities.PendingEntityJournals(ctx, domain.KindPool, 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("pending after complete=%d err=%v", len(pending), err)
	}
	isPending, err = env.entities.EntityJournalPending(ctx, domain.KindPool, "mut_1")
	if err != nil || isPending {
		t.Fatalf("EntityJournalPending after complete=%v err=%v", isPending, err)
	}
	for _, keyFn := range []func(domain.EntityKind) (string, error){EntityOutboxItemsKey, EntityOutboxPendingKey, EntityOutboxExpiresKey, EntityOutboxMetaKey, EntityOutboxQuarantineKey} {
		key, err := keyFn(domain.KindPool)
		if err != nil {
			t.Fatal(err)
		}
		entKey, _ := EntitySlotKey(domain.KindPool, "polp_01ARZ3NDEKTSV4RRFFQ69G5FA1")
		if !SameSlot(entKey, key) {
			t.Fatalf("%q not same slot as %q", key, entKey)
		}
	}
	removeJournal := json.RawMessage(`{"mutation_id":"mut_2","op":"delete"}`)
	if err := env.entities.RemoveWithJournal(ctx, domain.KindPool, "polp_01ARZ3NDEKTSV4RRFFQ69G5FA1", 2, "mut_2", removeJournal, time.Minute, ""); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.entities.Load(ctx, domain.KindPool, "polp_01ARZ3NDEKTSV4RRFFQ69G5FA1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("load after remove err=%v", err)
	}
	got, err = env.entities.LoadEntityJournal(ctx, domain.KindPool, "mut_2")
	if err != nil || string(got) != string(removeJournal) {
		t.Fatalf("remove journal=%s err=%v", got, err)
	}
	env.clock.Advance(2 * time.Minute)
	reaped, err := env.entities.ReapEntityJournals(ctx, domain.KindPool, 10)
	if err != nil || reaped != 1 {
		t.Fatalf("reaped=%d err=%v", reaped, err)
	}
	if _, err := env.entities.LoadEntityJournal(ctx, domain.KindPool, "mut_1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("completed journal after reap err=%v", err)
	}
	if _, err := env.entities.LoadEntityJournal(ctx, domain.KindPool, "mut_2"); err != nil {
		t.Fatalf("pending journal must survive reap: %v", err)
	}
	pending, err = env.entities.PendingEntityJournals(ctx, domain.KindPool, 10)
	if err != nil || len(pending) != 1 || string(pending[0].Payload) != string(removeJournal) {
		t.Fatalf("pending after reap=%d err=%v", len(pending), err)
	}
}

func TestEntityStoreQuarantineEntityJournal(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	if err := env.entities.Create(ctx, domain.KindPool, json.RawMessage(`{"id":"polp_01ARZ3NDEKTSV4RRFFQ69G5FA1","revision":1,"name":"q"}`)); err != nil {
		t.Fatal(err)
	}
	payload := json.RawMessage(`{"id":"polp_01ARZ3NDEKTSV4RRFFQ69G5FA1","revision":2,"name":"q"}`)
	journal := json.RawMessage(`{"mutation_id":"mut_q","op":"put"}`)
	rev, err := env.entities.SaveWithJournal(ctx, domain.KindPool, payload, 1, "mut_q", journal, time.Minute, "")
	if err != nil || rev != 2 {
		t.Fatalf("SaveWithJournal rev=%d err=%v", rev, err)
	}
	if err := env.entities.QuarantineEntityJournal(ctx, domain.KindPool, "mut_q"); err != nil {
		t.Fatal(err)
	}
	pending, err := env.entities.PendingEntityJournals(ctx, domain.KindPool, 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("pending after quarantine=%d err=%v", len(pending), err)
	}
	got, err := env.entities.LoadEntityJournal(ctx, domain.KindPool, "mut_q")
	if err != nil || string(got) != string(journal) {
		t.Fatalf("quarantined journal payload=%s err=%v", got, err)
	}
	if err := env.entities.QuarantineEntityJournal(ctx, domain.KindPool, ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty quarantine id err=%v", err)
	}
}

func TestEntityStoreMutationJournalValidation(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	payload := json.RawMessage(`{"id":"polp_01ARZ3NDEKTSV4RRFFQ69G5FA1","revision":2}`)
	journal := json.RawMessage(`{"mutation_id":"mut_bad"}`)
	if _, err := env.entities.SaveWithJournal(ctx, domain.KindPool, payload, 0, "mut_bad", journal, time.Minute, ""); !errors.Is(err, ErrPreconditionRequired) {
		t.Fatalf("SaveWithJournal zero revision err=%v", err)
	}
	if _, err := env.entities.SaveWithJournal(ctx, domain.KindPool, payload, math.MaxInt64, "mut_bad", journal, time.Minute, ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("SaveWithJournal MaxInt64 err=%v, want ErrBadInput", err)
	}
	if _, err := env.entities.SaveJobAdmissionWithJournal(ctx, payload, math.MaxInt64, "tenant", "queued", "active", "mut_bad", journal, time.Minute, ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("SaveJobAdmissionWithJournal MaxInt64 err=%v, want ErrBadInput", err)
	}
	if _, err := env.entities.SaveWithJournal(ctx, domain.KindPool, payload, 1, "", journal, time.Minute, ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("SaveWithJournal empty mutation err=%v", err)
	}
	if err := env.entities.RemoveWithJournal(ctx, domain.KindPool, "polp_01ARZ3NDEKTSV4RRFFQ69G5FA1", 0, "mut_bad", journal, time.Minute, ""); !errors.Is(err, ErrPreconditionRequired) {
		t.Fatalf("RemoveWithJournal zero revision err=%v", err)
	}
	if err := env.entities.RemoveWithJournal(ctx, domain.KindPool, "polp_01ARZ3NDEKTSV4RRFFQ69G5FA1", 1, "", journal, time.Minute, ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("RemoveWithJournal empty mutation err=%v", err)
	}
	if _, err := env.entities.LoadEntityJournal(ctx, domain.KindPool, ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("LoadEntityJournal empty mutation err=%v", err)
	}
	if _, err := env.entities.PendingEntityJournals(ctx, domain.KindPool, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("PendingEntityJournals zero limit err=%v", err)
	}
	if err := env.entities.CompleteEntityJournal(ctx, domain.KindPool, ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("CompleteEntityJournal empty mutation err=%v", err)
	}
	if _, err := env.entities.ReapEntityJournals(ctx, domain.KindPool, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("ReapEntityJournals zero limit err=%v", err)
	}
	jobPayload := json.RawMessage(`{"id":"job_01ARZ3NDEKTSV4RRFFQ69G5FA1","revision":2}`)
	if _, err := env.entities.SaveJobAdmissionWithJournal(ctx, jobPayload, 0, "t1", "queued", "active", "mut_job_bad", journal, time.Minute, ""); !errors.Is(err, ErrPreconditionRequired) {
		t.Fatalf("SaveJobAdmissionWithJournal zero revision err=%v", err)
	}
	if _, err := env.entities.SaveJobAdmissionWithJournal(ctx, jobPayload, 1, "t1", "queued", "active", "", journal, time.Minute, ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("SaveJobAdmissionWithJournal empty mutation err=%v", err)
	}
	if err := env.entities.RemoveJobAdmissionWithJournal(ctx, "job_01ARZ3NDEKTSV4RRFFQ69G5FA1", 0, "t1", "active", "mut_job_bad", journal, time.Minute, ""); !errors.Is(err, ErrPreconditionRequired) {
		t.Fatalf("RemoveJobAdmissionWithJournal zero revision err=%v", err)
	}
	if err := env.entities.RemoveJobAdmissionWithJournal(ctx, "job_01ARZ3NDEKTSV4RRFFQ69G5FA1", 1, "t1", "active", "", journal, time.Minute, ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("RemoveJobAdmissionWithJournal empty mutation err=%v", err)
	}
	for _, keyFn := range []func(domain.EntityKind) (string, error){EntityOutboxItemsKey, EntityOutboxPendingKey, EntityOutboxExpiresKey, EntityOutboxMetaKey} {
		if _, err := keyFn(domain.EntityKind("bad")); err == nil {
			t.Fatal("invalid journal key kind accepted")
		}
	}
}

func TestEntityStoreJobAdmissionDirectLifecycle(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	id := "job_01ARZ3NDEKTSV4RRFFQ69G5FA2"
	payload := json.RawMessage(`{"id":"` + id + `","revision":1,"tenant_id":"t1","state":"queued"}`)
	if err := env.entities.CreateJobAdmission(ctx, payload, "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	updated := json.RawMessage(`{"id":"` + id + `","revision":2,"tenant_id":"t1","state":"active"}`)
	rev, err := env.entities.SaveJobAdmission(ctx, updated, 1, "t1", "queued", "active")
	if err != nil || rev != 2 {
		t.Fatalf("SaveJobAdmission rev=%d err=%v", rev, err)
	}
	if _, err := env.entities.SaveJobAdmission(ctx, updated, 0, "t1", "queued", "active"); !errors.Is(err, ErrPreconditionRequired) {
		t.Fatalf("SaveJobAdmission zero revision err=%v", err)
	}
	if _, err := env.entities.SaveJobAdmission(ctx, updated, 1, "", "queued", "active"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("SaveJobAdmission empty tenant err=%v", err)
	}
	if err := env.entities.RemoveJobAdmission(ctx, id, 2, "t1", "active"); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.RemoveJobAdmission(ctx, id, 0, "t1", "active"); !errors.Is(err, ErrPreconditionRequired) {
		t.Fatalf("RemoveJobAdmission zero revision err=%v", err)
	}
	if err := env.entities.RemoveJobAdmission(ctx, id, 2, "", "active"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("RemoveJobAdmission empty tenant err=%v", err)
	}
}

func TestJobConcurrencyScriptKeyValidation(t *testing.T) {
	if _, _, err := jobConcurrencyScriptKey(json.RawMessage(`{`)); !errors.Is(err, ErrBadInput) {
		t.Fatalf("invalid JSON err=%v, want ErrBadInput", err)
	}
	key, enabled, err := jobConcurrencyScriptKey(json.RawMessage(`{"id":"job_01ARZ3NDEKTSV4RRFFQ69G5FB0"}`))
	if err != nil || enabled || key == "" {
		t.Fatalf("missing concurrency key=%q enabled=%v err=%v", key, enabled, err)
	}
	payload := func(repo string, repositoryID int64, group string) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"impact":{"repo":%q,"repository_id":%d,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":true}}}}`, repo, repositoryID, group))
	}
	missingID := json.RawMessage(`{"impact":{"repo":"GroepOnline/cloudflare","source_event":{"concurrency":{"group":"group","cancel_in_progress":true}}}}`)
	for name, raw := range map[string]json.RawMessage{
		"negative repository id": payload("GroepOnline/cloudflare", -1, "group"),
		"unsafe repository id":   payload("GroepOnline/cloudflare", 9007199254740992, "group"),
		"empty group":            payload("GroepOnline/cloudflare", 1001, ""),
		"group whitespace":       payload("GroepOnline/cloudflare", 1001, "group "),
		"group non ascii":        payload("GroepOnline/cloudflare", 1001, "groep€"),
	} {
		if _, _, err := jobConcurrencyScriptKey(raw); !errors.Is(err, ErrBadInput) {
			t.Fatalf("%s err=%v, want ErrBadInput", name, err)
		}
	}
	legacyMissing, legacyMissingEnabled, err := jobConcurrencyScriptKey(missingID)
	if err != nil || !legacyMissingEnabled {
		t.Fatalf("legacy missing repository id key enabled=%v err=%v", legacyMissingEnabled, err)
	}
	legacyZero, legacyZeroEnabled, err := jobConcurrencyScriptKey(payload("GroepOnline/cloudflare", 0, "group"))
	if err != nil || !legacyZeroEnabled || legacyZero != legacyMissing {
		t.Fatalf("zero repository id does not preserve legacy occupancy key missing=%q zero=%q err=%v", legacyMissing, legacyZero, err)
	}
	for name, raw := range map[string]json.RawMessage{
		"missing repository id": missingID,
		"zero repository id":    payload("GroepOnline/cloudflare", 0, "group"),
	} {
		if _, _, err := jobConcurrencyScriptKeyForAdmission(raw); !errors.Is(err, ErrBadInput) {
			t.Fatalf("admission %s err=%v, want ErrBadInput", name, err)
		}
	}
	first, firstEnabled, err := jobConcurrencyScriptKey(payload("GroepOnline/cloudflare", 1001, "Deployment verifier CI-19"))
	if err != nil || !firstEnabled {
		t.Fatalf("valid key enabled=%v err=%v", firstEnabled, err)
	}
	renamed, renamedEnabled, err := jobConcurrencyScriptKey(payload("GroepOnline/renamed-cloudflare", 1001, "deployment verifier ci-19"))
	if err != nil || !renamedEnabled || first != renamed {
		t.Fatalf("same exact repository id keys first=%q renamed=%q enabled=%v/%v err=%v", first, renamed, firstEnabled, renamedEnabled, err)
	}
	contradictory, contradictoryEnabled, err := jobConcurrencyScriptKey(payload("GroepOnline/cloudflare", 2002, "deployment verifier ci-19"))
	if err != nil || !contradictoryEnabled || first == contradictory {
		t.Fatalf("different exact repository ids collide first=%q contradictory=%q enabled=%v/%v err=%v", first, contradictory, firstEnabled, contradictoryEnabled, err)
	}
}

func TestEntityStoreJobAdmissionConcurrencyGuard(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	payload := func(id, repo, group string, revision int, state string) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":%d,"tenant_id":"t1","state":%q,"impact":{"repository_id":1001,"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":true}}}}`, id, revision, state, repo, group))
	}
	firstID := "job_01ARZ3NDEKTSV4RRFFQ69G5FB0"
	conflictID := "job_01ARZ3NDEKTSV4RRFFQ69G5FB1"
	releasedID := "job_01ARZ3NDEKTSV4RRFFQ69G5FB2"
	removeID := "job_01ARZ3NDEKTSV4RRFFQ69G5FB3"
	removeReleasedID := "job_01ARZ3NDEKTSV4RRFFQ69G5FB4"
	journalID := "job_01ARZ3NDEKTSV4RRFFQ69G5FB5"
	journalReleasedID := "job_01ARZ3NDEKTSV4RRFFQ69G5FB6"

	if err := env.entities.CreateJobAdmission(ctx, payload(firstID, "GroepOnline/cloudflare", "Deployment verifier CI-19", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.CreateJobAdmission(ctx, payload(conflictID, "groepOnline/cloudflare", "deployment verifier ci-19", 1, "queued"), "t1", "queued", 10, 10, nil); !errors.Is(err, ErrConcurrencyConflict) {
		t.Fatalf("same normalized group err=%v, want ErrConcurrencyConflict", err)
	}

	terminal := payload(firstID, "GroepOnline/cloudflare", "Deployment verifier CI-19", 2, "succeeded")
	if rev, err := env.entities.SaveJobAdmission(ctx, terminal, 1, "t1", "queued", "none"); err != nil || rev != 2 {
		t.Fatalf("terminal SaveJobAdmission rev=%d err=%v", rev, err)
	}
	if err := env.entities.CreateJobAdmission(ctx, payload(releasedID, "GroepOnline/cloudflare", "deployment verifier ci-19", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatalf("create after terminal release: %v", err)
	}

	if err := env.entities.CreateJobAdmission(ctx, payload(removeID, "GroepOnline/cloudflare", "remove-group", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.RemoveJobAdmission(ctx, removeID, 1, "t1", "queued"); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.CreateJobAdmission(ctx, payload(removeReleasedID, "GroepOnline/cloudflare", "REMOVE-GROUP", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatalf("create after delete release: %v", err)
	}

	if err := env.entities.CreateJobAdmission(ctx, payload(journalID, "GroepOnline/cloudflare", "journal-group", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	journal := json.RawMessage(`{"mutation_id":"mut_job_concurrency_release"}`)
	if rev, err := env.entities.SaveJobAdmissionWithJournal(ctx, payload(journalID, "GroepOnline/cloudflare", "journal-group", 2, "failed"), 1, "t1", "queued", "none", "mut_job_concurrency_release", journal, time.Minute, ""); err != nil || rev != 2 {
		t.Fatalf("journal terminal save rev=%d err=%v", rev, err)
	}
	if err := env.entities.CreateJobAdmission(ctx, payload(journalReleasedID, "GroepOnline/cloudflare", "JOURNAL-GROUP", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatalf("create after journal release: %v", err)
	}
}

func TestDecodeJobConcurrencyPendingBoundaries(t *testing.T) {
	if pending, err := decodeJobConcurrencyPending(""); err != nil || len(pending) != 0 {
		t.Fatalf("empty pending=%+v err=%v", pending, err)
	}
	pending, err := decodeJobConcurrencyPending(`[{"id":"job_a","since_ms":1},{"id":"job_b","since_ms":2}]`)
	if err != nil || len(pending) != 2 || pending[0].ID != "job_a" || pending[1].ID != "job_b" {
		t.Fatalf("valid pending=%+v err=%v", pending, err)
	}
	for name, raw := range map[string]string{
		"malformed json":  `[{`,
		"empty id":        `[{"id":"","since_ms":1}]`,
		"negative millis": `[{"id":"job_a","since_ms":-1}]`,
		"unsafe millis":   `[{"id":"job_a","since_ms":9007199254740992}]`,
		"duplicate id":    `[{"id":"job_a","since_ms":1},{"id":"job_a","since_ms":2}]`,
	} {
		if _, err := decodeJobConcurrencyPending(raw); !errors.Is(err, ErrConcurrencyConflict) {
			t.Fatalf("%s err=%v, want ErrConcurrencyConflict", name, err)
		}
	}
}

func TestEntityStoreJobConcurrencyLoadAndPromote(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	payload := func(id, repo, group string, revision int, state string, cancel bool) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":%d,"tenant_id":"t1","state":%q,"impact":{"repository_id":1001,"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":%t}}}}`, id, revision, state, repo, group, cancel))
	}
	mutation := func(id, repo, group string, cancel bool) JobSupersedeMutation {
		return JobSupersedeMutation{ID: id, IfMatch: 1, TenantID: "t1", Payload: string(payload(id, repo, group, 2, "cancelled", cancel))}
	}
	firstID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE0"
	replacementID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE1"
	repo := "GroepOnline/cloudflare"
	group := "Deployment verifier CI-19"
	if err := env.entities.CreateJobAdmission(ctx, payload(firstID, repo, group, 1, "queued", true), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.CreateJobAdmission(ctx, payload(replacementID, repo, group, 1, "queued", true), "t1", "queued", 10, 10, []JobSupersedeMutation{mutation(firstID, repo, group, true)}); err != nil {
		t.Fatalf("replacement admission: %v", err)
	}
	state, err := env.entities.LoadJobConcurrencyState(ctx, 1001, "deployment verifier ci-19")
	if err != nil {
		t.Fatal(err)
	}
	if state.Holder != "" || len(state.Pending) != 1 || state.Pending[0].ID != replacementID || state.Pending[0].SinceMS < 0 {
		t.Fatalf("pre-promotion state=%+v", state)
	}
	promoted, err := env.entities.PromoteJobConcurrency(ctx, 1001, "DEPLOYMENT VERIFIER CI-19")
	if err != nil || promoted != replacementID {
		t.Fatalf("promoted=%q err=%v, want %q", promoted, err, replacementID)
	}
	state, err = env.entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil {
		t.Fatal(err)
	}
	if state.Holder != replacementID || len(state.Pending) != 0 {
		t.Fatalf("post-promotion state=%+v", state)
	}
	if promoted, err := env.entities.PromoteJobConcurrency(ctx, 1001, group); err != nil || promoted != "" {
		t.Fatalf("repeat promote=%q err=%v, want empty", promoted, err)
	}
	if _, err := env.entities.LoadJobConcurrencyState(ctx, 0, group); !errors.Is(err, ErrBadInput) {
		t.Fatalf("malformed load identity err=%v, want ErrBadInput", err)
	}
	if _, err := env.entities.PromoteJobConcurrency(ctx, 1001, ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("malformed promote identity err=%v, want ErrBadInput", err)
	}
	concurrencyKey := ""
	for key, fields := range env.fake.db {
		if strings.HasPrefix(key, "{tenant:ctl-job}:conc:") && fields["holder"] == replacementID {
			concurrencyKey = key
			break
		}
	}
	if concurrencyKey == "" {
		t.Fatal("replacement concurrency holder key not found")
	}
	env.fake.db[concurrencyKey]["holder"] = ""
	if _, err := env.entities.LoadJobConcurrencyState(ctx, 1001, group); !errors.Is(err, ErrConcurrencyConflict) {
		t.Fatalf("empty holder load err=%v, want ErrConcurrencyConflict", err)
	}
	if _, err := env.entities.PromoteJobConcurrency(ctx, 1001, group); !errors.Is(err, ErrConcurrencyConflict) {
		t.Fatalf("empty holder promote err=%v, want ErrConcurrencyConflict", err)
	}
	env.fake.db[concurrencyKey]["holder"] = replacementID
	env.fake.db[concurrencyKey]["pending"] = fmt.Sprintf(`[{"id":%q,"since_ms":1}]`, replacementID)
	if _, err := env.entities.LoadJobConcurrencyState(ctx, 1001, group); !errors.Is(err, ErrConcurrencyConflict) {
		t.Fatalf("holder-pending overlap load err=%v, want ErrConcurrencyConflict", err)
	}
	if _, err := env.entities.PromoteJobConcurrency(ctx, 1001, group); !errors.Is(err, ErrConcurrencyConflict) {
		t.Fatalf("holder-pending overlap promote err=%v, want ErrConcurrencyConflict", err)
	}
}

func TestEntityStoreJobMutationJournalLifecycle(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	id := "job_01ARZ3NDEKTSV4RRFFQ69G5FA1"
	payload := json.RawMessage(`{"id":"` + id + `","revision":1,"tenant_id":"t1","state":"queued"}`)
	if err := env.entities.CreateJobAdmission(ctx, payload, "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	updated := json.RawMessage(`{"id":"` + id + `","revision":2,"tenant_id":"t1","state":"active"}`)
	journal := json.RawMessage(`{"mutation_id":"mut_job_1"}`)
	rev, err := env.entities.SaveJobAdmissionWithJournal(ctx, updated, 1, "t1", "queued", "active", "mut_job_1", journal, time.Minute, "")
	if err != nil || rev != 2 {
		t.Fatalf("SaveJobAdmissionWithJournal rev=%d err=%v", rev, err)
	}
	pending, err := env.entities.PendingEntityJournals(ctx, domain.KindJob, 10)
	if err != nil || len(pending) != 1 {
		t.Fatalf("job pending=%d err=%v", len(pending), err)
	}
	removeJournal := json.RawMessage(`{"mutation_id":"mut_job_2"}`)
	if err := env.entities.RemoveJobAdmissionWithJournal(ctx, id, 2, "t1", "active", "mut_job_2", removeJournal, time.Minute, ""); err != nil {
		t.Fatal(err)
	}
	got, err := env.entities.LoadEntityJournal(ctx, domain.KindJob, "mut_job_2")
	if err != nil || string(got) != string(removeJournal) {
		t.Fatalf("job remove journal=%s err=%v", got, err)
	}
}

func TestEntityStoreJobAdmissionAtomicSupersede(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	payload := func(id, repo, group string, revision int, state string) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":%d,"tenant_id":"t1","state":%q,"impact":{"repository_id":1001,"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":true}}}}`, id, revision, state, repo, group))
	}
	mutation := func(id, repo, group string) JobSupersedeMutation {
		return JobSupersedeMutation{ID: id, IfMatch: 1, TenantID: "t1", Payload: string(payload(id, repo, group, 2, "cancelled"))}
	}
	firstID := "job_01ARZ3NDEKTSV4RRFFQ69G5FC0"
	replacementID := "job_01ARZ3NDEKTSV4RRFFQ69G5FC1"
	if err := env.entities.CreateJobAdmission(ctx, payload(firstID, "GroepOnline/cloudflare", "atomic", 1, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.CreateJobAdmission(ctx, payload(replacementID, "GroepOnline/cloudflare", "atomic", 1, "queued"), "t1", "queued", 10, 10, []JobSupersedeMutation{mutation(firstID, "GroepOnline/cloudflare", "atomic")}); err != nil {
		t.Fatalf("atomic supersede: %v", err)
	}
	oldRaw, rev, err := env.entities.Load(ctx, domain.KindJob, firstID)
	if err != nil {
		t.Fatal(err)
	}
	if rev != 2 || !strings.Contains(string(oldRaw), `"state":"cancelled"`) {
		t.Fatalf("superseded rev=%d payload=%s", rev, oldRaw)
	}
	staleMutation := mutation(replacementID, "GroepOnline/cloudflare", "atomic")
	staleMutation.IfMatch = 99
	rejectedID := "job_01ARZ3NDEKTSV4RRFFQ69G5FC2"
	if err := env.entities.CreateJobAdmission(ctx, payload(rejectedID, "GroepOnline/cloudflare", "atomic", 1, "queued"), "t1", "queued", 10, 10, []JobSupersedeMutation{staleMutation}); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("stale supersede err=%v, want ErrRevisionMismatch", err)
	}
	if _, _, err := env.entities.Load(ctx, domain.KindJob, rejectedID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("partial replacement exists after stale supersede err=%v", err)
	}
}

func TestValidateJobSupersedeMutationsBoundaries(t *testing.T) {
	id := "job_01ARZ3NDEKTSV4RRFFQ69G5FD0"
	supersededID := "job_01ARZ3NDEKTSV4RRFFQ69G5FD1"
	validPayload := fmt.Sprintf(`{"id":%q,"revision":2,"tenant_id":"t1","state":"cancelled"}`, supersededID)
	valid := JobSupersedeMutation{ID: supersededID, IfMatch: 1, TenantID: "t1", Payload: validPayload}
	if err := validateJobSupersedeMutations("t1", id, []JobSupersedeMutation{valid}); err != nil {
		t.Fatalf("valid mutation: %v", err)
	}
	for name, mutations := range map[string][]JobSupersedeMutation{
		"empty id":            {{ID: "", IfMatch: 1, TenantID: "t1", Payload: validPayload}},
		"admitted id":         {{ID: id, IfMatch: 1, TenantID: "t1", Payload: validPayload}},
		"tenant mismatch":     {{ID: supersededID, IfMatch: 1, TenantID: "other", Payload: validPayload}},
		"zero revision":       {{ID: supersededID, IfMatch: 0, TenantID: "t1", Payload: validPayload}},
		"overflow revision":   {{ID: supersededID, IfMatch: math.MaxInt64, TenantID: "t1", Payload: validPayload}},
		"empty payload":       {{ID: supersededID, IfMatch: 1, TenantID: "t1"}},
		"invalid payload":     {{ID: supersededID, IfMatch: 1, TenantID: "t1", Payload: `{`}},
		"payload id mismatch": {{ID: supersededID, IfMatch: 1, TenantID: "t1", Payload: fmt.Sprintf(`{"id":%q}`, id)}},
		"duplicate":           {valid, valid},
	} {
		if err := validateJobSupersedeMutations("t1", id, mutations); !errors.Is(err, ErrBadInput) {
			t.Fatalf("%s err=%v, want ErrBadInput", name, err)
		}
	}
	if err := validateJobSupersedeMutations("", id, []JobSupersedeMutation{valid}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty tenant err=%v, want ErrBadInput", err)
	}
}

func TestMigrateLegacyJobConcurrencyWithFakeStore(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	id := "job_01ARZ3NDEKTSV4RRFFQ69G5FE9"
	repo, group := "GroepOnline/cloudflare", "fake migration"
	payload := json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":1,"tenant_id":"t1","state":"queued","impact":{"repository_id":1001,"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":false}}}}`, id, repo, group))
	if err := env.entities.Create(ctx, domain.KindJob, payload); err != nil {
		t.Fatal(err)
	}
	legacyKey, err := legacyJobConcurrencyKeyForIdentity(repo, group)
	if err != nil {
		t.Fatal(err)
	}
	client, err := env.pin.Cmdable(ctx, legacyKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, legacyKey, "holder", id).Err(); err != nil {
		t.Fatal(err)
	}
	report, err := env.entities.MigrateLegacyJobConcurrency(ctx, 100)
	if err != nil {
		t.Fatalf("fake migration: %v", err)
	}
	if report.MigratedGroups != 1 || report.MigratedLegacyKeys != 1 {
		t.Fatalf("migration report=%+v, want one group/key", report)
	}
	state, err := env.entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil || state.Holder != id {
		t.Fatalf("exact occupancy=%+v err=%v, want migrated holder", state, err)
	}
}

func TestMigrateLegacyJobConcurrencyReportExcludesConcurrentlyDrainedGroup(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5F30"
	repo, group := "GroepOnline/cloudflare", "concurrently drained migration"
	seedFakeMigrationJob(t, env.entities, jobID, 1001, repo, group, "queued")
	legacyKey := fakeMigrationLegacyKey(repo, group)
	seedFakeMigrationOccupancy(t, env.entities, legacyKey, "holder", jobID)
	exactKey, err := jobConcurrencyKeyForIdentity(1001, group)
	if err != nil {
		t.Fatal(err)
	}
	drained := false
	env.fake.mu.Lock()
	env.fake.onCommand = func(args []string) {
		if drained || len(args) < 2 || !strings.EqualFold(args[0], "EVALSHA") || !strings.EqualFold(args[1], ControlJobConcurrencyMigrateLegacy.SHA) {
			return
		}
		drained = true
		delete(env.fake.db, legacyKey)
		env.fake.db[exactKey] = map[string]string{"holder": jobID}
	}
	env.fake.mu.Unlock()

	report, err := env.entities.MigrateLegacyJobConcurrency(ctx, 100)
	if err != nil {
		t.Fatalf("concurrently drained migration: %v", err)
	}
	if !drained {
		t.Fatal("test did not reach the migration script boundary")
	}
	if report.MigratedGroups != 0 || report.MigratedLegacyKeys != 0 {
		t.Fatalf("migration report=%+v, want no migrated groups/keys after concurrent drain", report)
	}
	state, err := env.entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil || state.Holder != jobID {
		t.Fatalf("exact occupancy=%+v err=%v, want converged holder", state, err)
	}
}

func seedFakeMigrationJob(t *testing.T, entities *EntityStore, id string, repositoryID int64, repo, group, state string) {
	t.Helper()
	idJSON, _ := json.Marshal(id)
	stateJSON, _ := json.Marshal(state)
	repoJSON, _ := json.Marshal(repo)
	groupJSON, _ := json.Marshal(group)
	payload := json.RawMessage(fmt.Sprintf(`{"id":%s,"revision":1,"tenant_id":"t1","state":%s,"impact":{"repository_id":%d,"repo":%s,"source_event":{"concurrency":{"group":%s,"cancel_in_progress":false}}}}`, idJSON, stateJSON, repositoryID, repoJSON, groupJSON))
	if err := entities.Create(context.Background(), domain.KindJob, payload); err != nil {
		t.Fatal(err)
	}
}

func seedFakeMigrationOccupancy(t *testing.T, entities *EntityStore, key string, fields ...string) {
	t.Helper()
	if len(fields) == 0 || len(fields)%2 != 0 {
		t.Fatalf("odd occupancy fields %v", fields)
	}
	client, err := entities.pin.Cmdable(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	args := make([]any, 0, len(fields))
	for _, field := range fields {
		args = append(args, field)
	}
	if err := client.HSet(context.Background(), key, args...).Err(); err != nil {
		t.Fatal(err)
	}
}

func fakeMigrationLegacyKey(repo, group string) string {
	sum := sha256.Sum256([]byte(strings.ToLower(repo) + "\x00" + strings.ToLower(group)))
	return "{tenant:ctl-job}:conc:" + hex.EncodeToString(sum[:])
}

func TestMigrateLegacyJobConcurrencyFakeStoreFailureBoundaries(t *testing.T) {
	ctx := context.Background()
	newEnv := func(t *testing.T) (*controlTestEnv, *EntityStore) {
		env := newControlTestEnv(t, 16)
		return env, env.entities
	}
	base, err := TenantKey("ctl-job")
	if err != nil {
		t.Fatal(err)
	}
	completeKey := base + ":conc-id-migration-complete"
	activationKey := base + ":conc-id-activated"

	t.Run("invalid scan limit", func(t *testing.T) {
		_, entities := newEnv(t)
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 0); !errors.Is(err, ErrBadInput) {
			t.Fatalf("scan limit err=%v, want ErrBadInput", err)
		}
	})

	t.Run("durable completion does not reactivate rollback", func(t *testing.T) {
		_, entities := newEnv(t)
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); err != nil {
			t.Fatal(err)
		}
		client, err := entities.pin.Cmdable(ctx, activationKey)
		if err != nil {
			t.Fatal(err)
		}
		if err := client.Del(ctx, activationKey).Err(); err != nil {
			t.Fatal(err)
		}
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); err != nil {
			t.Fatal(err)
		}
		if err := client.Get(ctx, activationKey).Err(); !errors.Is(err, redis.Nil) {
			t.Fatalf("rollback activation err=%v, want redis.Nil", err)
		}
		if value, err := client.Get(ctx, completeKey).Result(); err != nil || value != "1" {
			t.Fatalf("completion marker=%q err=%v, want durable completion", value, err)
		}
	})

	t.Run("malformed completion marker", func(t *testing.T) {
		_, entities := newEnv(t)
		client, err := entities.pin.Cmdable(ctx, completeKey)
		if err != nil {
			t.Fatal(err)
		}
		if err := client.Set(ctx, completeKey, "corrupt", 0).Err(); err != nil {
			t.Fatal(err)
		}
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, ErrConcurrencyConflict) {
			t.Fatalf("malformed completion err=%v, want ErrConcurrencyConflict", err)
		}
	})

	t.Run("legacy occupancy reappearing after completion fails", func(t *testing.T) {
		_, entities := newEnv(t)
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); err != nil {
			t.Fatal(err)
		}
		group := "completed reappearance"
		jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5F10"
		seedFakeMigrationJob(t, entities, jobID, 1001, "GroepOnline/cloudflare", group, "queued")
		legacyKey := fakeMigrationLegacyKey("GroepOnline/cloudflare", group)
		seedFakeMigrationOccupancy(t, entities, legacyKey, "holder", jobID)
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, ErrConcurrencyConflict) {
			t.Fatalf("post-completion legacy key err=%v, want ErrConcurrencyConflict", err)
		}
	})

	t.Run("pre identity active job", func(t *testing.T) {
		_, entities := newEnv(t)
		group := "fake pre identity"
		jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5F11"
		seedFakeMigrationJob(t, entities, jobID, 0, "GroepOnline/cloudflare", group, "queued")
		legacyKey := fakeMigrationLegacyKey("GroepOnline/cloudflare", group)
		seedFakeMigrationOccupancy(t, entities, legacyKey, "holder", jobID)
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, ErrConcurrencyConflict) {
			t.Fatalf("pre-identity err=%v, want ErrConcurrencyConflict", err)
		}
	})

	t.Run("unknown occupancy key", func(t *testing.T) {
		_, entities := newEnv(t)
		unknownKey := fakeMigrationLegacyKey("GroepOnline/unowned", "fake unknown")
		seedFakeMigrationOccupancy(t, entities, unknownKey, "holder", "job_01ARZ3NDEKTSV4RRFFQ69G5F12")
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, ErrConcurrencyConflict) {
			t.Fatalf("unknown key err=%v, want ErrConcurrencyConflict", err)
		}
	})

	t.Run("contradictory exact ids", func(t *testing.T) {
		_, entities := newEnv(t)
		repo, group := "GroepOnline/cloudflare", "fake contradictory ids"
		firstID := "job_01ARZ3NDEKTSV4RRFFQ69G5F13"
		secondID := "job_01ARZ3NDEKTSV4RRFFQ69G5F14"
		seedFakeMigrationJob(t, entities, firstID, 1001, repo, group, "queued")
		seedFakeMigrationJob(t, entities, secondID, 2002, repo, group, "queued")
		legacyKey := fakeMigrationLegacyKey(repo, group)
		seedFakeMigrationOccupancy(t, entities, legacyKey, "holder", firstID)
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, ErrConcurrencyConflict) {
			t.Fatalf("contradictory ids err=%v, want ErrConcurrencyConflict", err)
		}
	})

	t.Run("exact only wrong identity occupant", func(t *testing.T) {
		_, entities := newEnv(t)
		repo, group := "GroepOnline/cloudflare", "fake exact only wrong occupant"
		ownerID := "job_01ARZ3NDEKTSV4RRFFQ69G5F31"
		wrongID := "job_01ARZ3NDEKTSV4RRFFQ69G5F32"
		seedFakeMigrationJob(t, entities, ownerID, 1001, repo, group, "queued")
		seedFakeMigrationJob(t, entities, wrongID, 2002, "GroepOnline/other-repository", group, "queued")
		exactKey, err := jobConcurrencyKeyForIdentity(1001, group)
		if err != nil {
			t.Fatal(err)
		}
		seedFakeMigrationOccupancy(t, entities, exactKey, "holder", ownerID, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":100}]`, wrongID))
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, ErrConcurrencyConflict) {
			t.Fatalf("exact-only wrong identity err=%v, want ErrConcurrencyConflict", err)
		}
	})

	t.Run("exact legacy split occupancy", func(t *testing.T) {
		_, entities := newEnv(t)
		repo, group := "GroepOnline/cloudflare", "fake split occupancy"
		holderID := "job_01ARZ3NDEKTSV4RRFFQ69G5F15"
		pendingID := "job_01ARZ3NDEKTSV4RRFFQ69G5F16"
		seedFakeMigrationJob(t, entities, holderID, 1001, repo, group, "queued")
		seedFakeMigrationJob(t, entities, pendingID, 1001, repo, group, "queued")
		exactKey, err := jobConcurrencyKeyForIdentity(1001, group)
		if err != nil {
			t.Fatal(err)
		}
		legacyKey := fakeMigrationLegacyKey(repo, group)
		seedFakeMigrationOccupancy(t, entities, exactKey, "holder", holderID)
		seedFakeMigrationOccupancy(t, entities, legacyKey, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":100}]`, pendingID))
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, ErrConcurrencyConflict) {
			t.Fatalf("split occupancy err=%v, want ErrConcurrencyConflict", err)
		}
	})

	t.Run("duplicate legacy holders", func(t *testing.T) {
		_, entities := newEnv(t)
		group := "fake duplicate holders"
		firstID := "job_01ARZ3NDEKTSV4RRFFQ69G5F17"
		secondID := "job_01ARZ3NDEKTSV4RRFFQ69G5F18"
		seedFakeMigrationJob(t, entities, firstID, 1001, "GroepOnline/old-name", group, "queued")
		seedFakeMigrationJob(t, entities, secondID, 1001, "GroepOnline/new-name", group, "queued")
		seedFakeMigrationOccupancy(t, entities, fakeMigrationLegacyKey("GroepOnline/old-name", group), "holder", firstID)
		seedFakeMigrationOccupancy(t, entities, fakeMigrationLegacyKey("GroepOnline/new-name", group), "holder", secondID)
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, ErrConcurrencyConflict) {
			t.Fatalf("duplicate holders err=%v, want ErrConcurrencyConflict", err)
		}
	})

	t.Run("wrong identity occupant", func(t *testing.T) {
		_, entities := newEnv(t)
		repo, group := "GroepOnline/cloudflare", "fake wrong occupant"
		ownerID := "job_01ARZ3NDEKTSV4RRFFQ69G5F19"
		wrongID := "job_01ARZ3NDEKTSV4RRFFQ69G5F1A"
		seedFakeMigrationJob(t, entities, ownerID, 1001, repo, group, "queued")
		seedFakeMigrationJob(t, entities, wrongID, 1001, "GroepOnline/other-repository", group, "queued")
		legacyKey := fakeMigrationLegacyKey(repo, group)
		seedFakeMigrationOccupancy(t, entities, legacyKey, "holder", ownerID, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":100}]`, wrongID))
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, ErrConcurrencyConflict) {
			t.Fatalf("wrong identity err=%v, want ErrConcurrencyConflict", err)
		}
	})

	t.Run("terminal occupant", func(t *testing.T) {
		_, entities := newEnv(t)
		repo, group := "GroepOnline/cloudflare", "fake terminal occupant"
		ownerID := "job_01ARZ3NDEKTSV4RRFFQ69G5F1B"
		terminalID := "job_01ARZ3NDEKTSV4RRFFQ69G5F1C"
		seedFakeMigrationJob(t, entities, ownerID, 1001, repo, group, "queued")
		seedFakeMigrationJob(t, entities, terminalID, 1001, repo, group, "succeeded")
		legacyKey := fakeMigrationLegacyKey(repo, group)
		seedFakeMigrationOccupancy(t, entities, legacyKey, "holder", ownerID, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":100}]`, terminalID))
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, ErrConcurrencyConflict) {
			t.Fatalf("terminal occupant err=%v, want ErrConcurrencyConflict", err)
		}
	})

	t.Run("missing occupant entity", func(t *testing.T) {
		_, entities := newEnv(t)
		repo, group := "GroepOnline/cloudflare", "fake missing occupant"
		ownerID := "job_01ARZ3NDEKTSV4RRFFQ69G5F1D"
		missingID := "job_01ARZ3NDEKTSV4RRFFQ69G5F1E"
		seedFakeMigrationJob(t, entities, ownerID, 1001, repo, group, "queued")
		legacyKey := fakeMigrationLegacyKey(repo, group)
		seedFakeMigrationOccupancy(t, entities, legacyKey, "holder", missingID)
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, ErrConcurrencyConflict) {
			t.Fatalf("missing occupant err=%v, want ErrConcurrencyConflict", err)
		}
	})

	t.Run("malformed stored job payload", func(t *testing.T) {
		_, entities := newEnv(t)
		jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5F24"
		seedFakeMigrationJob(t, entities, jobID, 1001, "GroepOnline/cloudflare", "fake malformed job", "queued")
		entityKey, err := EntitySlotKey(domain.KindJob, jobID)
		if err != nil {
			t.Fatal(err)
		}
		client, err := entities.pin.Cmdable(ctx, entityKey)
		if err != nil {
			t.Fatal(err)
		}
		if err := client.HSet(ctx, entityKey, "payload", "not-json").Err(); err != nil {
			t.Fatal(err)
		}
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, ErrBadInput) {
			t.Fatalf("malformed job err=%v, want ErrBadInput", err)
		}
	})

	t.Run("invalid stored job state", func(t *testing.T) {
		_, entities := newEnv(t)
		group := "fake invalid stored state"
		jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5F25"
		seedFakeMigrationJob(t, entities, jobID, 1001, "GroepOnline/cloudflare", group, "bogus")
		legacyKey := fakeMigrationLegacyKey("GroepOnline/cloudflare", group)
		seedFakeMigrationOccupancy(t, entities, legacyKey, "holder", jobID)
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, ErrConcurrencyConflict) {
			t.Fatalf("invalid state err=%v, want ErrConcurrencyConflict", err)
		}
	})

	t.Run("job without concurrency impact is ignored", func(t *testing.T) {
		_, entities := newEnv(t)
		jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5F26"
		payload := json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":1,"tenant_id":"t1","state":"queued","impact":{"repository_id":1001,"repo":"GroepOnline/cloudflare"}}`, jobID))
		if err := entities.Create(ctx, domain.KindJob, payload); err != nil {
			t.Fatal(err)
		}
		report, err := entities.MigrateLegacyJobConcurrency(ctx, 100)
		if err != nil {
			t.Fatal(err)
		}
		if report.ScannedJobs != 1 || report.MigratedGroups != 0 {
			t.Fatalf("report=%+v, want one ignored job and no migration", report)
		}
	})

	t.Run("malformed exact group", func(t *testing.T) {
		_, entities := newEnv(t)
		jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5F27"
		seedFakeMigrationJob(t, entities, jobID, 1001, "GroepOnline/cloudflare", "bad\x00group", "queued")
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, ErrBadInput) {
			t.Fatalf("malformed exact group err=%v, want ErrBadInput", err)
		}
	})

	t.Run("malformed legacy repository", func(t *testing.T) {
		_, entities := newEnv(t)
		jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5F28"
		seedFakeMigrationJob(t, entities, jobID, 1001, "", "valid group", "queued")
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, ErrBadInput) {
			t.Fatalf("malformed legacy repository err=%v, want ErrBadInput", err)
		}
	})

	t.Run("empty occupant identity", func(t *testing.T) {
		_, entities := newEnv(t)
		repo, group := "GroepOnline/cloudflare", "fake empty occupant"
		jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5F29"
		seedFakeMigrationJob(t, entities, jobID, 1001, repo, group, "queued")
		legacyKey := fakeMigrationLegacyKey(repo, group)
		seedFakeMigrationOccupancy(t, entities, legacyKey, "holder", "")
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, ErrConcurrencyConflict) {
			t.Fatalf("empty occupant err=%v, want ErrConcurrencyConflict", err)
		}
	})

	t.Run("malformed occupant identity", func(t *testing.T) {
		_, entities := newEnv(t)
		repo, group := "GroepOnline/cloudflare", "fake malformed occupant"
		jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5F2A"
		seedFakeMigrationJob(t, entities, jobID, 1001, repo, group, "queued")
		legacyKey := fakeMigrationLegacyKey(repo, group)
		seedFakeMigrationOccupancy(t, entities, legacyKey, "holder", "bad{id")
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, ErrConcurrencyConflict) {
			t.Fatalf("malformed occupant err=%v, want ErrConcurrencyConflict", err)
		}
	})

	t.Run("malformed pending evidence", func(t *testing.T) {
		_, entities := newEnv(t)
		repo, group := "GroepOnline/cloudflare", "fake malformed pending evidence"
		jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5F2B"
		seedFakeMigrationJob(t, entities, jobID, 1001, repo, group, "queued")
		legacyKey := fakeMigrationLegacyKey(repo, group)
		seedFakeMigrationOccupancy(t, entities, legacyKey, "pending", "not-json")
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, ErrConcurrencyConflict) {
			t.Fatalf("malformed pending err=%v, want ErrConcurrencyConflict", err)
		}
	})

	t.Run("holder pending overlap remains atomic", func(t *testing.T) {
		_, entities := newEnv(t)
		repo, group := "GroepOnline/cloudflare", "fake holder pending overlap"
		jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5F2C"
		seedFakeMigrationJob(t, entities, jobID, 1001, repo, group, "queued")
		legacyKey := fakeMigrationLegacyKey(repo, group)
		seedFakeMigrationOccupancy(t, entities, legacyKey, "holder", jobID, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":100}]`, jobID))
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, ErrConcurrencyConflict) {
			t.Fatalf("holder/pending overlap err=%v, want ErrConcurrencyConflict", err)
		}
	})

	t.Run("unknown pending field", func(t *testing.T) {
		_, entities := newEnv(t)
		repo, group := "GroepOnline/cloudflare", "fake unknown pending field"
		jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5F1F"
		seedFakeMigrationJob(t, entities, jobID, 1001, repo, group, "queued")
		legacyKey := fakeMigrationLegacyKey(repo, group)
		seedFakeMigrationOccupancy(t, entities, legacyKey, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":100,"unexpected":"evidence"}]`, jobID))
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, ErrConcurrencyConflict) {
			t.Fatalf("unknown pending field err=%v, want ErrConcurrencyConflict", err)
		}
	})
}

func TestMigrateLegacyJobConcurrencyFakeStoreValidatesExactOnlyOccupancy(t *testing.T) {
	env := newControlTestEnv(t, 16)
	entities := env.entities
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "fake exact only valid"
	holderID := "job_01ARZ3NDEKTSV4RRFFQ69G5F33"
	pendingID := "job_01ARZ3NDEKTSV4RRFFQ69G5F34"
	seedFakeMigrationJob(t, entities, holderID, 1001, repo, group, "queued")
	seedFakeMigrationJob(t, entities, pendingID, 1001, repo, group, "queued")
	exactKey, err := jobConcurrencyKeyForIdentity(1001, group)
	if err != nil {
		t.Fatal(err)
	}
	seedFakeMigrationOccupancy(t, entities, exactKey, "holder", holderID, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":100}]`, pendingID))
	report, err := entities.MigrateLegacyJobConcurrency(ctx, 1)
	if err != nil {
		t.Fatalf("exact-only migration validation: %v", err)
	}
	if report.ScannedJobs != 2 || report.OccupancyKeys != 1 || report.MigratedGroups != 0 || report.MigratedLegacyKeys != 0 {
		t.Fatalf("exact-only report=%+v, want validation without migration counts", report)
	}
	state, err := entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil {
		t.Fatal(err)
	}
	if state.Holder != holderID || len(state.Pending) != 1 || state.Pending[0].ID != pendingID {
		t.Fatalf("exact-only occupancy=%+v, want holder %s pending %s", state, holderID, pendingID)
	}
}

func TestMigrateLegacyJobConcurrencyFakeStoreErrorPropagation(t *testing.T) {
	ctx := context.Background()

	newEnv := func(t *testing.T) (*controlTestEnv, *EntityStore) {
		env := newControlTestEnv(t, 16)
		return env, env.entities
	}
	base, err := TenantKey("ctl-job")
	if err != nil {
		t.Fatal(err)
	}
	completeKey := base + ":conc-id-migration-complete"

	t.Run("completion read error", func(t *testing.T) {
		env, entities := newEnv(t)
		env.fake.commandError = func(args []string) *replyError {
			if strings.EqualFold(args[0], "GET") && args[1] == completeKey {
				return errReply("ERR injected completion read")
			}
			return nil
		}
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); err == nil || !strings.Contains(err.Error(), "injected completion read") {
			t.Fatalf("completion read err=%v, want injected error", err)
		}
	})

	t.Run("entity scan error", func(t *testing.T) {
		env, entities := newEnv(t)
		env.fake.commandError = func(args []string) *replyError {
			if strings.EqualFold(args[0], "ZRANGE") {
				return errReply("ERR injected entity scan")
			}
			return nil
		}
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); err == nil || !strings.Contains(err.Error(), "injected entity scan") {
			t.Fatalf("entity scan err=%v, want injected error", err)
		}
	})

	t.Run("initial occupancy scan error", func(t *testing.T) {
		env, entities := newEnv(t)
		env.fake.commandError = func(args []string) *replyError {
			if strings.EqualFold(args[0], "SCAN") {
				return errReply("ERR injected occupancy scan")
			}
			return nil
		}
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); err == nil || !strings.Contains(err.Error(), "injected occupancy scan") {
			t.Fatalf("occupancy scan err=%v, want injected error", err)
		}
	})

	t.Run("occupancy read error", func(t *testing.T) {
		env, entities := newEnv(t)
		repo, group := "GroepOnline/cloudflare", "fake occupancy read error"
		jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5F2D"
		seedFakeMigrationJob(t, entities, jobID, 1001, repo, group, "queued")
		seedFakeMigrationOccupancy(t, entities, fakeMigrationLegacyKey(repo, group), "holder", jobID)
		env.fake.commandError = func(args []string) *replyError {
			if strings.EqualFold(args[0], "HGETALL") {
				return errReply("ERR injected occupancy read")
			}
			return nil
		}
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); err == nil || !strings.Contains(err.Error(), "injected occupancy read") {
			t.Fatalf("occupancy read err=%v, want injected error", err)
		}
	})

	t.Run("post migration scan error", func(t *testing.T) {
		env, entities := newEnv(t)
		repo, group := "GroepOnline/cloudflare", "fake post migration scan error"
		jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5F2E"
		seedFakeMigrationJob(t, entities, jobID, 1001, repo, group, "queued")
		legacyKey := fakeMigrationLegacyKey(repo, group)
		seedFakeMigrationOccupancy(t, entities, legacyKey, "holder", jobID)
		scans := 0
		env.fake.commandError = func(args []string) *replyError {
			if strings.EqualFold(args[0], "SCAN") {
				scans++
				if scans == 2 {
					return errReply("ERR injected post migration scan")
				}
			}
			return nil
		}
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); err == nil || !strings.Contains(err.Error(), "injected post migration scan") {
			t.Fatalf("post migration scan err=%v, want injected error", err)
		}
	})

	t.Run("activation error", func(t *testing.T) {
		env, entities := newEnv(t)
		env.fake.commandError = func(args []string) *replyError {
			if strings.EqualFold(args[0], "EVALSHA") && len(args) > 1 && args[1] == ControlJobConcurrencyActivateMigration.SHA {
				return errReply("ERR injected activation")
			}
			return nil
		}
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); err == nil || !strings.Contains(err.Error(), "injected activation") {
			t.Fatalf("activation err=%v, want injected error", err)
		}
	})

	t.Run("malformed migration reply type", func(t *testing.T) {
		env, entities := newEnv(t)
		repo, group := "GroepOnline/cloudflare", "fake malformed reply type"
		jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5F2F"
		seedFakeMigrationJob(t, entities, jobID, 1001, repo, group, "queued")
		seedFakeMigrationOccupancy(t, entities, fakeMigrationLegacyKey(repo, group), "holder", jobID)
		env.fake.scripts[ControlJobConcurrencyMigrateLegacy.SHA] = func(_ *fakeServer, _, _ []string) (any, *replyError) {
			return int64(1), nil
		}
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); err == nil || !strings.Contains(err.Error(), "malformed workflow concurrency migration reply") {
			t.Fatalf("reply type err=%v, want malformed reply", err)
		}
	})

	t.Run("malformed migration reply json", func(t *testing.T) {
		env, entities := newEnv(t)
		repo, group := "GroepOnline/cloudflare", "fake malformed reply json"
		jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5F30"
		seedFakeMigrationJob(t, entities, jobID, 1001, repo, group, "queued")
		seedFakeMigrationOccupancy(t, entities, fakeMigrationLegacyKey(repo, group), "holder", jobID)
		env.fake.scripts[ControlJobConcurrencyMigrateLegacy.SHA] = func(_ *fakeServer, _, _ []string) (any, *replyError) {
			return "not-json", nil
		}
		if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); err == nil || !strings.Contains(err.Error(), "decode workflow concurrency migration reply") {
			t.Fatalf("reply json err=%v, want decode failure", err)
		}
	})
}

func TestMigrateLegacyJobConcurrencyFakeStoreMergesSortedPendingAcrossPages(t *testing.T) {
	env := newControlTestEnv(t, 16)
	entities := env.entities
	ctx := context.Background()
	group := "fake sorted pending pages"
	holderID := "job_01ARZ3NDEKTSV4RRFFQ69G5F20"
	oldPendingID := "job_01ARZ3NDEKTSV4RRFFQ69G5F21"
	newEarlyPendingID := "job_01ARZ3NDEKTSV4RRFFQ69G5F22"
	newLatePendingID := "job_01ARZ3NDEKTSV4RRFFQ69G5F23"
	for id, repo := range map[string]string{
		holderID:          "GroepOnline/old-name",
		oldPendingID:      "GroepOnline/old-name",
		newEarlyPendingID: "GroepOnline/new-name",
		newLatePendingID:  "GroepOnline/new-name",
	} {
		seedFakeMigrationJob(t, entities, id, 1001, repo, group, "queued")
	}
	seedFakeMigrationOccupancy(t, entities, fakeMigrationLegacyKey("GroepOnline/old-name", group), "holder", holderID, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":200}]`, oldPendingID))
	seedFakeMigrationOccupancy(t, entities, fakeMigrationLegacyKey("GroepOnline/new-name", group), "pending", fmt.Sprintf(`[{"id":%q,"since_ms":100},{"id":%q,"since_ms":300}]`, newEarlyPendingID, newLatePendingID))
	report, err := entities.MigrateLegacyJobConcurrency(ctx, 1)
	if err != nil {
		t.Fatalf("paged migration: %v", err)
	}
	if report.ScannedJobs != 4 || report.MigratedGroups != 1 || report.MigratedLegacyKeys != 2 {
		t.Fatalf("migration report=%+v, want four jobs/one group/two keys", report)
	}
	state, err := entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{newEarlyPendingID, oldPendingID, newLatePendingID}
	if state.Holder != holderID || len(state.Pending) != len(want) {
		t.Fatalf("merged occupancy=%+v, want holder %s pending %v", state, holderID, want)
	}
	for index, id := range want {
		if state.Pending[index].ID != id {
			t.Fatalf("merged pending[%d]=%s, want %v", index, state.Pending[index].ID, want)
		}
	}
}

func TestJobConcurrencyIdentityActivated(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	base, err := TenantKey("ctl-job")
	if err != nil {
		t.Fatal(err)
	}
	key := base + ":conc-id-activated"
	client, err := env.pin.Cmdable(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	activated, err := env.entities.JobConcurrencyIdentityActivated(ctx)
	if err != nil || activated {
		t.Fatalf("absent activation=%v err=%v, want inactive", activated, err)
	}
	if err := client.Set(ctx, key, "not-active", 0).Err(); err != nil {
		t.Fatal(err)
	}
	activated, err = env.entities.JobConcurrencyIdentityActivated(ctx)
	if err != nil || activated {
		t.Fatalf("malformed activation=%v err=%v, want inactive", activated, err)
	}
	if err := client.Set(ctx, key, "1", 0).Err(); err != nil {
		t.Fatal(err)
	}
	activated, err = env.entities.JobConcurrencyIdentityActivated(ctx)
	if err != nil || !activated {
		t.Fatalf("activation=%v err=%v, want active", activated, err)
	}
}

func TestJobConcurrencyKeyForExistingSelectsStoredOccupancyNamespace(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	for tcIndex, tc := range []struct {
		name       string
		exact      bool
		legacy     bool
		wantLegacy bool
		wantErr    error
	}{
		{name: "unoccupied chooses exact"},
		{name: "exact occupant chooses exact", exact: true},
		{name: "legacy occupant chooses legacy", legacy: true, wantLegacy: true},
		{name: "split occupant conflicts", exact: true, legacy: true, wantErr: ErrConcurrencyConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := fmt.Sprintf("job_01ARZ3NDEKTSV4RRFFQ69G5FE%d", tcIndex)
			group := "stored namespace " + tc.name
			payload := json.RawMessage(fmt.Sprintf(`{"id":%q,"impact":{"repository_id":1001,"repo":"GroepOnline/cloudflare","source_event":{"concurrency":{"group":%q,"cancel_in_progress":false}}}}`, id, group))
			if err := env.entities.Create(ctx, domain.KindJob, payload); err != nil {
				t.Fatal(err)
			}
			exactKey, err := jobConcurrencyKeyForIdentity(1001, group)
			if err != nil {
				t.Fatal(err)
			}
			legacyKey, err := legacyJobConcurrencyKeyForIdentity("GroepOnline/cloudflare", group)
			if err != nil {
				t.Fatal(err)
			}
			client, err := env.pin.Cmdable(ctx, exactKey)
			if err != nil {
				t.Fatal(err)
			}
			if tc.exact {
				if err := client.HSet(ctx, exactKey, "holder", id).Err(); err != nil {
					t.Fatal(err)
				}
			}
			if tc.legacy {
				if err := client.HSet(ctx, legacyKey, "holder", id).Err(); err != nil {
					t.Fatal(err)
				}
			}
			entKey, err := EntitySlotKey(domain.KindJob, id)
			if err != nil {
				t.Fatal(err)
			}
			got, enabled, _, err := env.entities.jobExistingConcurrencyAndIndexes(ctx, entKey)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("err=%v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil || !enabled {
				t.Fatalf("enabled=%v err=%v", enabled, err)
			}
			want := exactKey
			if tc.wantLegacy {
				want = legacyKey
			}
			if got != want {
				t.Fatalf("key=%q, want %q", got, want)
			}
		})
	}
}

func TestJobAdmissionScriptKeysExactShape(t *testing.T) {
	id := "job_01ARZ3NDEKTSV4RRFFQ69G5FD2"
	supersededID := "job_01ARZ3NDEKTSV4RRFFQ69G5FD3"
	payload := json.RawMessage(fmt.Sprintf(`{"id":%q,"impact":{"repository_id":1001,"repo":"GroepOnline/cloudflare","source_event":{"concurrency":{"group":"atomic","cancel_in_progress":true}}}}`, id))
	mutationPayload := fmt.Sprintf(`{"id":%q,"impact":{"repository_id":1001,"repo":"GroepOnline/cloudflare","source_event":{"concurrency":{"group":"atomic","cancel_in_progress":true}}}}`, supersededID)
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	if err := env.entities.Create(ctx, domain.KindJob, json.RawMessage(mutationPayload)); err != nil {
		t.Fatal(err)
	}
	keys, enabled, _, _, err := env.entities.jobAdmissionScriptInputs(ctx, id, payload, []JobSupersedeMutation{{ID: supersededID, IfMatch: 1, TenantID: "t1", Payload: mutationPayload}})
	if err != nil {
		t.Fatal(err)
	}
	if !enabled || len(keys) != 20 {
		t.Fatalf("keys len=%d enabled=%v", len(keys), enabled)
	}
	if err := AssertSameSlot(keys); err != nil {
		t.Fatalf("admission keys cross slots: %v", err)
	}
	if keys[0] == keys[14] {
		t.Fatalf("distinct job entity keys unexpectedly equal: %q", keys[0])
	}
	if _, _, _, _, err := env.entities.jobAdmissionScriptInputs(ctx, "", payload, nil); err == nil {
		t.Fatal("invalid admitted entity id accepted")
	}
	if _, _, _, _, err := env.entities.jobAdmissionScriptInputs(ctx, id, payload, []JobSupersedeMutation{{ID: "", Payload: mutationPayload}}); err == nil {
		t.Fatal("invalid superseded entity id accepted")
	}
}

func TestEntityStorePullRequestCancellationReportRecovery(t *testing.T) {
	f := newFakeServer(t)
	ctx := context.Background()
	cluster := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs: []string{f.addr},
		ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
			return []redis.ClusterSlot{{Start: 0, End: 16383, Nodes: []redis.ClusterNode{{ID: "n1", Addr: f.addr}}}}, nil
		},
	})
	t.Cleanup(func() { _ = cluster.Close() })
	entities, err := NewEntityStore(NewClusterPin(cluster), newTestClock(), Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	holder := "pull-request-cancel:job_01KE5Q8600YP1F1M7WM20HANKA"
	if _, err := entities.AcquirePullRequestAdmissionBarrier(ctx, 1001, 7, holder, time.Minute); err != nil {
		t.Fatal(err)
	}
	report := json.RawMessage(`{"scanned":2,"matched":1,"cancelled":1,"job_ids":["job_01KE5Q8600YP1F1M7WM20HANKA"]}`)
	released, err := entities.ReleasePullRequestAdmissionBarrierWithReport(ctx, 1001, 7, holder, report, time.Minute)
	if err != nil || !released {
		t.Fatalf("release=%v err=%v", released, err)
	}
	got, ok, err := entities.LoadPullRequestCancellationReport(ctx, 1001, 7, holder)
	if err != nil || !ok || string(got) != string(report) {
		t.Fatalf("report ok=%v err=%v body=%s", ok, err, got)
	}
	active, err := entities.PullRequestAdmissionBarrierActive(ctx, 1001, 7)
	if err != nil || active {
		t.Fatalf("barrier active=%v err=%v after release", active, err)
	}
	if _, ok, err := entities.LoadPullRequestCancellationReport(ctx, 1001, 7, holder+"x"); err != nil || ok {
		t.Fatalf("foreign holder report ok=%v err=%v", ok, err)
	}
	if released, err := entities.ReleasePullRequestAdmissionBarrier(ctx, 1001, 7, holder); err != nil || released {
		t.Fatalf("repeat plain release released=%v err=%v, want inactive false", released, err)
	}
}

func TestEntityStorePullRequestAdmissionBarrierValidation(t *testing.T) {
	f := newFakeServer(t)
	ctx := context.Background()
	cluster := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs: []string{f.addr},
		ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
			return []redis.ClusterSlot{{Start: 0, End: 16383, Nodes: []redis.ClusterNode{{ID: "n1", Addr: f.addr}}}}, nil
		},
	})
	t.Cleanup(func() { _ = cluster.Close() })
	entities, err := NewEntityStore(NewClusterPin(cluster), newTestClock(), Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := entities.AcquirePullRequestAdmissionBarrier(ctx, 0, 7, "holder", time.Minute); !errors.Is(err, ErrBadInput) {
		t.Fatalf("acquire invalid repository err=%v", err)
	}
	if _, err := entities.AcquirePullRequestAdmissionBarrier(ctx, 1001, 7, "", time.Minute); !errors.Is(err, ErrBadInput) {
		t.Fatalf("acquire empty holder err=%v", err)
	}
	if _, err := entities.ReleasePullRequestAdmissionBarrierWithReport(ctx, 1001, 7, "", nil, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("release empty holder err=%v", err)
	}
	if _, err := entities.ReleasePullRequestAdmissionBarrierWithReport(ctx, 1001, 7, "holder", json.RawMessage(`{}`), 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("release report without ttl err=%v", err)
	}
	if _, ok, err := entities.LoadPullRequestCancellationReport(ctx, 1001, 0, "holder"); !errors.Is(err, ErrBadInput) || ok {
		t.Fatalf("load invalid pull ok=%v err=%v", ok, err)
	}
	if _, err := entities.PullRequestAdmissionBarrierActive(ctx, 0, 7); !errors.Is(err, ErrBadInput) {
		t.Fatalf("active invalid repository err=%v", err)
	}
	if _, err := entities.AcquirePullRequestAdmissionBarrier(ctx, 1001, 7, "holder", time.Minute); err != nil {
		t.Fatal(err)
	}
	barrierKey, err := PullRequestAdmissionBarrierKey(1001, 7)
	if err != nil {
		t.Fatal(err)
	}
	if err := cluster.HSet(ctx, barrierKey, "expires_at_ms", "malformed").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.PullRequestAdmissionBarrierActive(ctx, 1001, 7); !errors.Is(err, ErrAdmissionBarrierHeld) {
		t.Fatalf("malformed barrier expiry err=%v, want fail-closed holder error", err)
	}
}

func TestPullRequestAdmissionBarrierScriptKeyBoundaries(t *testing.T) {
	noop := "{tenant:ctl-job}:pr-cancel:none"
	key, enabled, err := pullRequestAdmissionBarrierScriptKey(json.RawMessage(`{"id":"job_01ARZ3NDEKTSV4RRFFQ69G5FE1"}`))
	if err != nil || enabled || key != noop {
		t.Fatalf("non-pull key=%q enabled=%v err=%v, want noop", key, enabled, err)
	}
	if _, _, err := pullRequestAdmissionBarrierScriptKey(json.RawMessage(`{`)); !errors.Is(err, ErrBadInput) {
		t.Fatalf("malformed payload err=%v", err)
	}
	if _, _, err := pullRequestAdmissionBarrierScriptKey(json.RawMessage(`{"impact":{"repository_id":0,"source_event":{"event_type":"pull_request","pull_number":7}}}`)); !errors.Is(err, ErrBadInput) {
		t.Fatalf("missing repository identity err=%v", err)
	}
	key, enabled, err = pullRequestAdmissionBarrierScriptKey(json.RawMessage(`{"impact":{"repository_id":1001,"source_event":{"event_type":"pull_request","pull_number":7}}}`))
	if err != nil || !enabled || key == noop {
		t.Fatalf("pull key=%q enabled=%v err=%v, want exact barrier", key, enabled, err)
	}
	want, err := PullRequestAdmissionBarrierKey(1001, 7)
	if err != nil {
		t.Fatal(err)
	}
	if key != want {
		t.Fatalf("pull key=%q, want %q", key, want)
	}
}

func TestPullRequestCancellationKeyValidation(t *testing.T) {
	if _, err := PullRequestAdmissionBarrierKey(0, 7); !errors.Is(err, ErrKey) {
		t.Fatalf("barrier zero repository err=%v", err)
	}
	if _, err := PullRequestAdmissionBarrierKey(1001, 9007199254740992); !errors.Is(err, ErrKey) {
		t.Fatalf("barrier unsafe pull err=%v", err)
	}
	if _, err := PullRequestCancellationReportKey(1001, 7, ""); !errors.Is(err, ErrKey) {
		t.Fatalf("report empty holder err=%v", err)
	}
	first, err := PullRequestCancellationReportKey(1001, 7, "holder-a")
	if err != nil {
		t.Fatal(err)
	}
	second, err := PullRequestCancellationReportKey(1001, 7, "holder-b")
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Fatal("distinct cancellation holders share one report key")
	}
}

type scanRoundTripHook struct {
	roundTrips int64
	commands   int64
}

func (h *scanRoundTripHook) reset() {
	h.roundTrips = 0
	h.commands = 0
}

func (h *scanRoundTripHook) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

func (h *scanRoundTripHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.roundTrips++
		h.commands++
		return next(ctx, cmd)
	}
}

func (h *scanRoundTripHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.roundTrips++
		h.commands += int64(len(cmds))
		return next(ctx, cmds)
	}
}

func newScanBenchStore(tb testing.TB) (*fakeServer, *redis.Client, *EntityStore, *scanRoundTripHook) {
	tb.Helper()
	f := newFakeServerTB(tb)
	client := redis.NewClient(&redis.Options{Addr: f.addr})
	tb.Cleanup(func() { _ = client.Close() })
	hook := &scanRoundTripHook{}
	client.AddHook(hook)
	store, err := NewEntityStore(NewStandalonePin(client), newTestClock(), Pin{})
	if err != nil {
		tb.Fatal(err)
	}
	return f, client, store, hook
}

func seedRawEntitiesFast(tb testing.TB, client *redis.Client, kind domain.EntityKind, prefix string, count int, payloadFor func(id string, idx int) string) []string {
	tb.Helper()
	ctx := context.Background()
	idxKey, err := EntityIndexKey(kind)
	if err != nil {
		tb.Fatal(err)
	}
	ids := make([]string, 0, count)
	for start := 0; start < count; start += 256 {
		end := min(start+256, count)
		pipe := client.Pipeline()
		for i := start; i < end; i++ {
			id := fmt.Sprintf("%s_%06d", prefix, i)
			entKey, err := EntitySlotKey(kind, id)
			if err != nil {
				tb.Fatal(err)
			}
			pipe.HSet(ctx, entKey, "id", id, "rev", "1", "payload", payloadFor(id, i))
			pipe.ZAdd(ctx, idxKey, redis.Z{Score: 0, Member: id})
			ids = append(ids, id)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			tb.Fatal(err)
		}
	}
	return ids
}

func TestEntityStoreScanPipelinedParityErrorsAndRoundTrips(t *testing.T) {
	ctx := context.Background()
	f, client, store, hook := newScanBenchStore(t)

	// Seed 300 valid pools (> maxJobBatchLoadChunk), plus 2 stale index entries and 1 invalid key member.
	const totalValid = maxJobBatchLoadChunk + 44
	wantIDs := seedRawEntitiesFast(t, client, domain.KindPool, "polp", totalValid, func(id string, _ int) string {
		return fmt.Sprintf(`{"id":%q,"revision":1}`, id)
	})
	idxKey, err := EntityIndexKey(domain.KindPool)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.ZAdd(ctx, idxKey,
		redis.Z{Score: 0, Member: "polp_000010_stale"},
		redis.Z{Score: 0, Member: "polp_000270_stale"},
		redis.Z{Score: 0, Member: "polp_{bad}"},
	).Err(); err != nil {
		t.Fatal(err)
	}

	// Single large scan (> maxJobBatchLoadChunk) returns all 300 valid IDs in order and skips stale/invalid entries.
	hook.reset()
	gotAll, next, err := store.Scan(ctx, domain.KindPool, "", totalValid)
	if err != nil {
		t.Fatalf("Scan(all): %v", err)
	}
	if next != "" {
		t.Fatalf("Scan(all) next = %q, want empty", next)
	}
	if len(gotAll) != totalValid {
		t.Fatalf("Scan(all) len = %d, want %d", len(gotAll), totalValid)
	}
	for i, raw := range gotAll {
		id, err := extractPayloadID(raw)
		if err != nil || id != wantIDs[i] {
			t.Fatalf("Scan(all)[%d] id=%q err=%v, want %q", i, id, err, wantIDs[i])
		}
	}
	if hook.roundTrips > 10 {
		t.Fatalf("Scan(%d) used %d round-trips, want pipelined <= 10", totalValid, hook.roundTrips)
	}

	// Paginated scan with limit=100 matches exact ordering and cursor handoff.
	const pageLimit = 100
	var pagedIDs []string
	cursor := ""
	pages := 0
	for {
		raws, nextCur, err := store.Scan(ctx, domain.KindPool, cursor, pageLimit)
		if err != nil {
			t.Fatalf("paged Scan page %d: %v", pages, err)
		}
		pages++
		for _, raw := range raws {
			id, err := extractPayloadID(raw)
			if err != nil {
				t.Fatal(err)
			}
			pagedIDs = append(pagedIDs, id)
		}
		if nextCur == "" {
			break
		}
		cursor = nextCur
	}
	wantPages := (totalValid + pageLimit - 1) / pageLimit
	if pages != wantPages || len(pagedIDs) != totalValid {
		t.Fatalf("paged scan pages=%d len=%d, want %d and %d", pages, len(pagedIDs), wantPages, totalValid)
	}
	for i := range wantIDs {
		if pagedIDs[i] != wantIDs[i] {
			t.Fatalf("pagedIDs[%d] = %q, want %q", i, pagedIDs[i], wantIDs[i])
		}
	}

	// Scan inspects the limit+1 document to determine next cursor, and stops before inspecting later malformed records.
	fourthKey, err := EntitySlotKey(domain.KindPool, wantIDs[3])
	if err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, fourthKey, "rev", "not-a-number").Err(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Scan(ctx, domain.KindPool, "", 3); err == nil || !strings.Contains(err.Error(), "invalid revision") {
		t.Fatalf("Scan(limit=3) with malformed limit+1 doc = %v, want invalid revision", err)
	}
	if err := client.HSet(ctx, fourthKey, "rev", "1").Err(); err != nil {
		t.Fatal(err)
	}
	badLateID := wantIDs[5]
	badLateKey, err := EntitySlotKey(domain.KindPool, badLateID)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, badLateKey, "rev", "not-a-number").Err(); err != nil {
		t.Fatal(err)
	}
	earlyItems, earlyNext, err := store.Scan(ctx, domain.KindPool, "", 3)
	if err != nil {
		t.Fatalf("Scan(limit=3) before later malformed key failed: %v", err)
	}
	if len(earlyItems) != 3 || earlyNext != wantIDs[2] {
		t.Fatalf("Scan(limit=3) len=%d next=%q, want 3 and %q", len(earlyItems), earlyNext, wantIDs[2])
	}

	// Earlier malformed error in the chunk beats a later Redis read error in the same chunk.
	errReadKey, err := EntitySlotKey(domain.KindPool, wantIDs[7])
	if err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.commandError = func(args []string) *replyError {
		if len(args) >= 2 && strings.EqualFold(args[0], "HMGET") && args[1] == errReadKey {
			return errReply("ERR injected read failure")
		}
		return nil
	}
	f.mu.Unlock()
	if _, _, err := store.Scan(ctx, domain.KindPool, "", 10); err == nil || !strings.Contains(err.Error(), "invalid revision") {
		t.Fatalf("Scan with earlier malformed + later read error = %v, want invalid revision", err)
	}

	// Repair the malformed key so the injected Redis read error is now the first error in ID order.
	if err := client.HSet(ctx, badLateKey, "rev", "1").Err(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Scan(ctx, domain.KindPool, "", 10); err == nil || !strings.Contains(err.Error(), "injected read failure") {
		t.Fatalf("Scan with read error = %v, want injected read failure", err)
	}
	f.mu.Lock()
	f.commandError = nil
	f.mu.Unlock()
}

func TestEntityStoreScanChunkBoundsRemainingHMGet(t *testing.T) {
	ctx := context.Background()
	_, client, store, hook := newScanBenchStore(t)

	// Seed 50 valid pools plus 2 stale index entries inside the first 21 lexicographical members.
	seedRawEntitiesFast(t, client, domain.KindPool, "polb", 50, func(id string, _ int) string {
		return fmt.Sprintf(`{"id":%q,"revision":1}`, id)
	})
	idxKey, err := EntityIndexKey(domain.KindPool)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.ZAdd(ctx, idxKey,
		redis.Z{Score: 0, Member: "polb_000005_stale"},
		redis.Z{Score: 0, Member: "polb_000006_stale"},
	).Err(); err != nil {
		t.Fatal(err)
	}

	// Limit=1 only issues 1 ZRANGE + 2 HMGet commands (not a full maxJobBatchLoadChunk).
	hook.reset()
	gotOne, nextOne, err := store.Scan(ctx, domain.KindPool, "", 1)
	if err != nil || len(gotOne) != 1 || nextOne == "" {
		t.Fatalf("Scan(limit=1) = len=%d next=%q err=%v", len(gotOne), nextOne, err)
	}
	if hook.commands > 3 {
		t.Fatalf("Scan(limit=1) issued %d commands, want <= 3 (1 ZRANGE + 2 HMGet)", hook.commands)
	}

	// Limit=20: first ZRANGE(21) returns 19 valid + 2 stale (21 HMGet), leaving only 2 needed on batch 2.
	// Second ZRANGE(21) must only pipeline 2 HMGet commands instead of 21.
	hook.reset()
	gotPage, nextPage, err := store.Scan(ctx, domain.KindPool, "", 20)
	if err != nil || len(gotPage) != 20 || nextPage == "" {
		t.Fatalf("Scan(limit=20) = len=%d next=%q err=%v", len(gotPage), nextPage, err)
	}
	// Expected: 2 ZRANGE + 21 HMGet (batch 1) + 2 HMGet (batch 2) = 25 commands (vs 44 without remaining cap).
	if hook.commands > 26 {
		t.Fatalf("Scan(limit=20 with 2 stale) issued %d commands, want <= 26 (bounded to remaining needed HMGet)", hook.commands)
	}
}

func TestEntityStoreScanRoundTripReductionAt1000Jobs(t *testing.T) {
	ctx := context.Background()
	_, client, store, hook := newScanBenchStore(t)
	const totalJobs = 1024
	seedRawEntitiesFast(t, client, domain.KindJob, "job", totalJobs, func(id string, _ int) string {
		return fmt.Sprintf(`{"id":%q,"revision":1,"state":"succeeded"}`, id)
	})

	hook.reset()
	cursor := ""
	total := 0
	for {
		raws, next, err := store.Scan(ctx, domain.KindJob, cursor, 256)
		if err != nil {
			t.Fatalf("Scan: %v", err)
		}
		total += len(raws)
		if next == "" {
			break
		}
		cursor = next
	}
	if total != totalJobs {
		t.Fatalf("scanned %d jobs, want %d", total, totalJobs)
	}
	// Serial loadDoc would issue > 1024 round-trips; pipelined scan with limit=256 uses <= 16.
	if hook.roundTrips > 16 {
		t.Fatalf("pipelined Scan of %d jobs took %d round-trips, want <= 16", totalJobs, hook.roundTrips)
	}
}

func BenchmarkEntityStoreScan_1000Jobs(b *testing.B) {
	const (
		totalJobs     = 1000
		queuedJobs    = 5
		onlineSystems = 10
	)
	ctx := context.Background()
	_, client, store, hook := newScanBenchStore(b)
	seedRawEntitiesFast(b, client, domain.KindSystem, "sys", onlineSystems, func(id string, _ int) string {
		return fmt.Sprintf(`{"id":%q,"revision":1,"pool_id":"pool_1","status":"online"}`, id)
	})
	jobIDs := seedRawEntitiesFast(b, client, domain.KindJob, "job", totalJobs, func(id string, idx int) string {
		state := domain.JobSucceeded
		if idx < queuedJobs {
			state = domain.JobQueued
		}
		return fmt.Sprintf(`{"id":%q,"revision":1,"state":%q}`, id, state)
	})
	queuedIdxKey, err := JobStateIndexKey(domain.JobQueued)
	if err != nil {
		b.Fatal(err)
	}
	for _, id := range jobIDs[:queuedJobs] {
		if err := client.ZAdd(ctx, queuedIdxKey, redis.Z{Score: 0, Member: id}).Err(); err != nil {
			b.Fatal(err)
		}
	}

	b.Run("Before_SerialLoadDoc_Page20", func(b *testing.B) {
		jobIdxKey, err := EntityIndexKey(domain.KindJob)
		if err != nil {
			b.Fatal(err)
		}
		c, err := store.pin.Cmdable(ctx, jobIdxKey)
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		hook.reset()
		for range b.N {
			cur := ""
			count := 0
			for {
				start := "-"
				if cur != "" {
					start = "(" + cur
				}
				ids, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
					Key:   jobIdxKey,
					Start: start,
					Stop:  "+",
					ByLex: true,
					Count: 21,
				}).Result()
				if err != nil {
					b.Fatal(err)
				}
				if len(ids) == 0 {
					break
				}
				loaded := 0
				lastID := ""
				for _, id := range ids {
					cur = id
					entKey, err := EntitySlotKey(domain.KindJob, id)
					if err != nil {
						continue
					}
					raw, _, err := store.loadDoc(ctx, entKey)
					if err != nil {
						b.Fatal(err)
					}
					if loaded == 20 {
						cur = lastID
						break
					}
					var job domain.Job
					if json.Unmarshal(raw, &job) == nil && job.State == domain.JobQueued {
						count++
					}
					lastID = id
					loaded++
				}
				if len(ids) < 21 {
					break
				}
			}
			if count != queuedJobs {
				b.Fatalf("count = %d, want %d", count, queuedJobs)
			}
		}
		b.ReportMetric(float64(hook.roundTrips)/float64(b.N), "roundtrips/op")
		b.ReportMetric(float64(hook.commands)/float64(b.N), "cmds/op")
	})

	b.Run("After_PipelinedScan_1000Jobs_Limit256", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		hook.reset()
		for range b.N {
			cursor := ""
			seen := 0
			for {
				raws, next, err := store.Scan(ctx, domain.KindJob, cursor, 256)
				if err != nil {
					b.Fatal(err)
				}
				seen += len(raws)
				if next == "" {
					break
				}
				cursor = next
			}
			if seen != totalJobs {
				b.Fatalf("seen = %d, want %d", seen, totalJobs)
			}
		}
		b.ReportMetric(float64(hook.roundTrips)/float64(b.N), "roundtrips/op")
		b.ReportMetric(float64(hook.commands)/float64(b.N), "cmds/op")
	})

	b.Run("After_Overview_PipelinedSystems_And_ZCardQueued", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		hook.reset()
		for range b.N {
			raws, next, err := store.Scan(ctx, domain.KindSystem, "", 256)
			if err != nil || next != "" || len(raws) != onlineSystems {
				b.Fatalf("systems scan len=%d next=%q err=%v", len(raws), next, err)
			}
			counts, err := store.JobFilterIndexCardinalities(ctx, []JobFilterIndex{
				{Kind: JobFilterState, State: domain.JobQueued},
			})
			if err != nil || len(counts) != 1 || counts[0] != queuedJobs {
				b.Fatalf("queued cardinality counts=%v err=%v", counts, err)
			}
		}
		b.ReportMetric(float64(hook.roundTrips)/float64(b.N), "roundtrips/op")
		b.ReportMetric(float64(hook.commands)/float64(b.N), "cmds/op")
	})
}
