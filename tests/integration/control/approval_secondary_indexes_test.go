//go:build integration

package control

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

type approvalIntegrationEnv struct {
	entities *redisstore.EntityStore
	client   *redis.ClusterClient
	ids      *domain.ULIDGenerator
	now      time.Time
}

func newApprovalClusterEnv(t *testing.T) *approvalIntegrationEnv {
	t.Helper()
	cluster := harness.StartValkeyCluster(t)
	client := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:    cluster.Addrs(),
		Dialer:   cluster.Dial,
		Username: "acl_control",
		Password: cluster.Password(t, "acl_control"),
	})
	t.Cleanup(func() { _ = client.Close() })
	if err := client.Ping(t.Context()).Err(); err != nil {
		t.Fatalf("ping valkey cluster as acl_control: %v", err)
	}
	clock := jobConcurrencyClock{}
	pin := redisstore.Pin{Local: 1, Timeout: 2 * time.Second}
	entities, err := redisstore.NewEntityStore(redisstore.NewClusterPin(client), clock, pin)
	if err != nil {
		t.Fatalf("NewEntityStore: %v", err)
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatalf("NewULIDGenerator: %v", err)
	}
	return &approvalIntegrationEnv{
		entities: entities,
		client:   client,
		ids:      ids,
		now:      time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC),
	}
}

func (e *approvalIntegrationEnv) newApprovalID(t *testing.T) string {
	t.Helper()
	id, err := e.ids.NewEntityID(domain.KindApproval)
	if err != nil {
		t.Fatalf("NewEntityID: %v", err)
	}
	return id
}

func (e *approvalIntegrationEnv) approval(id string, action domain.ApprovalAction, resID string, status domain.ApprovalStatus, token string) domain.Approval {
	a := domain.Approval{
		Envelope: domain.Envelope{
			ID:            id,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     e.now,
			UpdatedAt:     e.now,
		},
		Action:     action,
		ResourceID: resID,
		Status:     status,
	}
	if status == domain.ApprovalApproved || status == domain.ApprovalRejected {
		reviewer := "reviewer-1"
		a.Reviewer = &reviewer
	}
	if token != "" {
		a.Consumption = &domain.ApprovalConsumption{
			Token:      token,
			ConsumedAt: e.now,
		}
	}
	return a
}

func marshalApproval(t *testing.T, a domain.Approval) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(a)
	if err != nil {
		t.Fatalf("marshal approval %s: %v", a.ID, err)
	}
	return raw
}

func seedLegacyApprovalHash(t *testing.T, client *redis.ClusterClient, a domain.Approval) {
	t.Helper()
	ctx := t.Context()
	entKey, err := redisstore.EntitySlotKey(domain.KindApproval, a.ID)
	if err != nil {
		t.Fatalf("EntitySlotKey: %v", err)
	}
	idxKey, err := redisstore.EntityIndexKey(domain.KindApproval)
	if err != nil {
		t.Fatalf("EntityIndexKey: %v", err)
	}
	raw := marshalApproval(t, a)
	if err := client.HSet(ctx, entKey, "payload", string(raw), "rev", a.Revision, "updated_ms", a.UpdatedAt.UnixMilli()).Err(); err != nil {
		t.Fatalf("seed legacy approval hash %s: %v", a.ID, err)
	}
	if err := client.ZAdd(ctx, idxKey, redis.Z{Score: 0, Member: a.ID}).Err(); err != nil {
		t.Fatalf("seed legacy approval primary idx %s: %v", a.ID, err)
	}
}

func TestValkeyClusterApprovalSecondaryIndexes(t *testing.T) {
	env := newApprovalClusterEnv(t)

	t.Run("lifecycle create approve consume collision and delete", func(t *testing.T) {
		verifyApprovalLifecycleOnCluster(t, env)
	})
	t.Run("idempotent backfill migration", func(t *testing.T) {
		verifyApprovalBackfillOnCluster(t, env)
	})
}

func verifyApprovalLifecycleOnCluster(t *testing.T, env *approvalIntegrationEnv) {
	t.Helper()
	ctx := t.Context()
	const (
		action       = domain.ApprovalDLQReplay
		resourceID   = "job_01ARZ3NDEKTSV4RRFFQ69G5FA1"
		consumeToken = "evt_valkey_cluster_consume_1"
	)
	journal := json.RawMessage(`{"op":"approval_integration"}`)

	id1 := env.newApprovalID(t)
	a1 := env.approval(id1, action, resourceID, domain.ApprovalPending, "")

	// 1. Create (control_approval_create_lifecycle.lua + WAITAOF).
	if err := env.entities.Create(ctx, domain.KindApproval, marshalApproval(t, a1)); err != nil {
		t.Fatalf("Create pending approval: %v", err)
	}
	requireActiveApprovalIDs(t, env.entities, action, resourceID, []string{id1})

	// 2. Approve (control_approval_save.lua + cjson.decode + WAITAOF).
	a1.Status = domain.ApprovalApproved
	reviewer := "reviewer-1"
	a1.Reviewer = &reviewer
	rev, err := env.entities.Save(ctx, domain.KindApproval, marshalApproval(t, a1), 1)
	if err != nil || rev != 2 {
		t.Fatalf("Save approve = (%d, %v), want (2, nil)", rev, err)
	}
	requireActiveApprovalIDs(t, env.entities, action, resourceID, []string{id1})

	// 3. Consume with journal (control_approval_save_journal.lua + cjson.decode + WAITAOF).
	a1.Consumption = &domain.ApprovalConsumption{Token: consumeToken, ConsumedAt: env.now}
	if _, err := env.entities.SaveWithJournal(ctx, domain.KindApproval, marshalApproval(t, a1), 1, "mut_bad_cas", journal, time.Minute, ""); !errors.Is(err, redisstore.ErrRevisionMismatch) {
		t.Fatalf("SaveWithJournal bad CAS err = %v, want ErrRevisionMismatch", err)
	}
	rev, err = env.entities.SaveWithJournal(ctx, domain.KindApproval, marshalApproval(t, a1), 2, "mut_consume_1", journal, time.Minute, "1")
	if err != nil || rev != 3 {
		t.Fatalf("SaveWithJournal consume = (%d, %v), want (3, nil)", rev, err)
	}
	requireActiveApprovalIDs(t, env.entities, action, resourceID, nil)
	requireConsumedApprovalID(t, env.entities, consumeToken, id1, true)

	// 4. Consumed-token collisions rejected across Create, Save, and SaveWithJournal.
	verifyConsumedTokenCollisionsOnCluster(t, env, action, resourceID, id1, consumeToken, journal)

	// 5. Delete consumed approval with journal (control_approval_remove_journal.lua + cjson.decode).
	if err := env.entities.RemoveWithJournal(ctx, domain.KindApproval, id1, 3, "mut_remove_1", journal, time.Minute, "1"); err != nil {
		t.Fatalf("RemoveWithJournal consumed approval: %v", err)
	}
	requireConsumedApprovalID(t, env.entities, consumeToken, "", false)

	// 6. Reject via SaveWithJournal and delete via Remove (control_approval_remove.lua).
	id2 := env.newApprovalID(t)
	a2 := env.approval(id2, action, resourceID, domain.ApprovalPending, "")
	if err := env.entities.Create(ctx, domain.KindApproval, marshalApproval(t, a2)); err != nil {
		t.Fatalf("Create second approval: %v", err)
	}
	a2.Status = domain.ApprovalRejected
	a2.Reviewer = &reviewer
	rev, err = env.entities.SaveWithJournal(ctx, domain.KindApproval, marshalApproval(t, a2), 1, "mut_reject_2", journal, time.Minute, "1")
	if err != nil || rev != 2 {
		t.Fatalf("SaveWithJournal reject = (%d, %v), want (2, nil)", rev, err)
	}
	requireActiveApprovalIDs(t, env.entities, action, resourceID, nil)
	if err := env.entities.Remove(ctx, domain.KindApproval, id2, 2); err != nil {
		t.Fatalf("Remove rejected approval: %v", err)
	}
	if _, _, err := env.entities.Load(ctx, domain.KindApproval, id2); !errors.Is(err, redisstore.ErrNotFound) {
		t.Fatalf("Load deleted approval err = %v, want ErrNotFound", err)
	}
}

func verifyConsumedTokenCollisionsOnCluster(
	t *testing.T,
	env *approvalIntegrationEnv,
	action domain.ApprovalAction,
	resourceID, ownerID, token string,
	journal json.RawMessage,
) {
	t.Helper()
	ctx := t.Context()
	// Create with another approval's consumed token must fail atomically.
	dupCreateID := env.newApprovalID(t)
	dupCreate := env.approval(dupCreateID, action, resourceID, domain.ApprovalApproved, token)
	if err := env.entities.Create(ctx, domain.KindApproval, marshalApproval(t, dupCreate)); !errors.Is(err, redisstore.ErrAlreadyExists) {
		t.Fatalf("Create colliding consumed token err = %v, want ErrAlreadyExists", err)
	}
	if _, _, err := env.entities.Load(ctx, domain.KindApproval, dupCreateID); !errors.Is(err, redisstore.ErrNotFound) {
		t.Fatalf("colliding Create persisted approval: err=%v, want ErrNotFound", err)
	}
	requireConsumedApprovalID(t, env.entities, token, ownerID, true)

	// Save and SaveWithJournal with another approval's consumed token must fail atomically.
	otherID := env.newApprovalID(t)
	other := env.approval(otherID, action, resourceID, domain.ApprovalApproved, "")
	if err := env.entities.Create(ctx, domain.KindApproval, marshalApproval(t, other)); err != nil {
		t.Fatalf("Create collision target: %v", err)
	}
	otherWithToken := other
	otherWithToken.Consumption = &domain.ApprovalConsumption{Token: token, ConsumedAt: env.now}
	if _, err := env.entities.Save(ctx, domain.KindApproval, marshalApproval(t, otherWithToken), 1); !errors.Is(err, redisstore.ErrAlreadyExists) {
		t.Fatalf("Save colliding consumed token err = %v, want ErrAlreadyExists", err)
	}
	if _, err := env.entities.SaveWithJournal(ctx, domain.KindApproval, marshalApproval(t, otherWithToken), 1, "mut_collide", journal, time.Minute, "1"); !errors.Is(err, redisstore.ErrAlreadyExists) {
		t.Fatalf("SaveWithJournal colliding consumed token err = %v, want ErrAlreadyExists", err)
	}
	requireConsumedApprovalID(t, env.entities, token, ownerID, true)
	requireActiveApprovalIDs(t, env.entities, action, resourceID, []string{otherID})

	// Clean up collision target so subsequent subtests start from a clean approval slot.
	if err := env.entities.Remove(ctx, domain.KindApproval, otherID, 1); err != nil {
		t.Fatalf("Remove collision target: %v", err)
	}
}

func verifyApprovalBackfillOnCluster(t *testing.T, env *approvalIntegrationEnv) {
	t.Helper()
	ctx := t.Context()
	const (
		action       = domain.ApprovalSystemsDelete
		resourceID   = "sys_01ARZ3NDEKTSV4RRFFQ69G5FA2"
		consumeToken = "evt_valkey_cluster_backfill_1"
	)

	pendingID := env.newApprovalID(t)
	approvedID := env.newApprovalID(t)
	consumedID := env.newApprovalID(t)
	rejectedID := env.newApprovalID(t)

	seedLegacyApprovalHash(t, env.client, env.approval(pendingID, action, resourceID, domain.ApprovalPending, ""))
	seedLegacyApprovalHash(t, env.client, env.approval(approvedID, action, resourceID, domain.ApprovalApproved, ""))
	seedLegacyApprovalHash(t, env.client, env.approval(consumedID, action, resourceID, domain.ApprovalApproved, consumeToken))
	seedLegacyApprovalHash(t, env.client, env.approval(rejectedID, action, resourceID, domain.ApprovalRejected, ""))

	// Run backfill with small scan batch size to exercise pagination,
	// control_approval_index_backfill_entry.lua, and control_approval_index_backfill_complete.lua.
	report, err := env.entities.BackfillApprovalSecondaryIndexes(ctx, 2)
	if err != nil {
		t.Fatalf("BackfillApprovalSecondaryIndexes: %v", err)
	}
	if report.AlreadyCompleted || report.ScannedApprovals != 4 || report.IndexedActiveApprovals != 2 || report.IndexedConsumedTokens != 1 {
		t.Fatalf("backfill report = %+v, want AlreadyCompleted=false ScannedApprovals=4 IndexedActiveApprovals=2 IndexedConsumedTokens=1", report)
	}

	requireActiveApprovalIDs(t, env.entities, action, resourceID, []string{pendingID, approvedID})
	requireConsumedApprovalID(t, env.entities, consumeToken, consumedID, true)

	loaded, err := env.entities.LoadApprovalsBatch(ctx, []string{pendingID, approvedID})
	if err != nil || len(loaded) != 2 {
		t.Fatalf("LoadApprovalsBatch = (%d items, %v), want (2, nil)", len(loaded), err)
	}

	marker, err := env.client.Get(ctx, redisstore.ApprovalSecondaryIndexBackfillCompleteKey()).Result()
	if err != nil || marker != "1" {
		t.Fatalf("backfill completion marker = (%q, %v), want (\"1\", nil)", marker, err)
	}

	// Second run must short-circuit via completion marker.
	second, err := env.entities.BackfillApprovalSecondaryIndexes(ctx, 2)
	if err != nil {
		t.Fatalf("second BackfillApprovalSecondaryIndexes: %v", err)
	}
	if !second.AlreadyCompleted || second.ScannedApprovals != 0 {
		t.Fatalf("second backfill report = %+v, want AlreadyCompleted=true ScannedApprovals=0", second)
	}
}

func requireActiveApprovalIDs(
	t *testing.T,
	entities *redisstore.EntityStore,
	action domain.ApprovalAction,
	resourceID string,
	want []string,
) {
	t.Helper()
	got, next, err := entities.ListActiveApprovalIDs(t.Context(), action, resourceID, "", 10)
	if err != nil || next != "" {
		t.Fatalf("ListActiveApprovalIDs = (%v, %q, %v), want (%v, \"\", nil)", got, next, err, want)
	}
	if len(got) != len(want) {
		t.Fatalf("ListActiveApprovalIDs = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("ListActiveApprovalIDs[%d] = %q, want %q (all=%v)", i, got[i], want[i], got)
		}
	}
}

func requireConsumedApprovalID(
	t *testing.T,
	entities *redisstore.EntityStore,
	token, wantID string,
	wantFound bool,
) {
	t.Helper()
	gotID, found, err := entities.LookupConsumedApprovalID(t.Context(), token)
	if err != nil || found != wantFound || gotID != wantID {
		t.Fatalf("LookupConsumedApprovalID(%q) = (%q, %v, %v), want (%q, %v, nil)", token, gotID, found, err, wantID, wantFound)
	}
}
