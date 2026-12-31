//go:build integration

package control

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/redis/go-redis/v9"
)

func activateJobConcurrencyIdentityCutover(t *testing.T, client *redis.Client) {
	t.Helper()
	if err := client.Set(context.Background(), "{tenant:ctl-job}:conc-id-activated", "1", 0).Err(); err != nil {
		t.Fatalf("activate workflow concurrency identity cutover: %v", err)
	}
}

func migrationJobPayload(id string, repositoryID int64, repo, group, state string) json.RawMessage {
	if repositoryID > 0 {
		return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":1,"tenant_id":"t1","state":%q,"impact":{"repository_id":%d,"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":false}}}}`, id, state, repositoryID, repo, group))
	}
	return json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":1,"tenant_id":"t1","state":%q,"impact":{"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":false}}}}`, id, state, repo, group))
}

func legacyMigrationKey(repo, group string) string {
	sum := sha256.Sum256([]byte(strings.ToLower(repo) + "\x00" + strings.ToLower(group)))
	return "{tenant:ctl-job}:conc:" + fmt.Sprintf("%x", sum[:])
}

func exactMigrationKey(repositoryID int64, group string) string {
	sum := sha256.Sum256([]byte("repository-id:" + strconv.FormatInt(repositoryID, 10) + "\x00" + strings.ToLower(group)))
	return "{tenant:ctl-job}:conc:" + fmt.Sprintf("%x", sum[:])
}

func migrationEntityStore(t *testing.T) (*redisstore.EntityStore, *redis.Client) {
	t.Helper()
	migrationStoreMu.Lock()
	t.Cleanup(migrationStoreMu.Unlock)
	valkeyAddr := sharedMigrationValkeyEndpoint(t)
	client := redis.NewClient(jobConcurrencyRedisOptions(valkeyAddr))
	t.Cleanup(func() { _ = client.Close() })
	if err := client.FlushAll(context.Background()).Err(); err != nil {
		t.Fatalf("reset shared migration valkey: %v", err)
	}
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), jobConcurrencyClock{}, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	return entities, client
}

func TestRedisLegacyWorkflowConcurrencyMigrationMergesRenameOccupancy(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	group := "legacy rename merge"
	holderID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE1"
	pendingID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE2"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(holderID, 1001, "GroepOnline/old-name", group, "queued")); err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(pendingID, 1001, "GroepOnline/new-name", group, "queued")); err != nil {
		t.Fatal(err)
	}
	oldKey := legacyMigrationKey("GroepOnline/old-name", group)
	newKey := legacyMigrationKey("GroepOnline/new-name", group)
	if err := client.HSet(ctx, oldKey, "holder", holderID).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, newKey, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":200}]`, pendingID)).Err(); err != nil {
		t.Fatal(err)
	}

	report, err := entities.MigrateLegacyJobConcurrency(ctx, 100)
	if err != nil {
		t.Fatalf("rename migration: %v", err)
	}
	if report.MigratedGroups != 1 || report.MigratedLegacyKeys != 2 {
		t.Fatalf("migration report=%+v, want one group/two legacy keys", report)
	}
	state, err := entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil {
		t.Fatal(err)
	}
	if state.Holder != holderID || len(state.Pending) != 1 || state.Pending[0].ID != pendingID {
		t.Fatalf("merged exact occupancy=%+v, want holder %s pending %s", state, holderID, pendingID)
	}
	for _, key := range []string{oldKey, newKey} {
		exists, err := client.Exists(ctx, key).Result()
		if err != nil {
			t.Fatal(err)
		}
		if exists != 0 {
			t.Fatalf("legacy key %q still exists", key)
		}
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsPreIdentityActiveJob(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	group := "legacy pre identity"
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE3"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(jobID, 0, "GroepOnline/cloudflare", group, "queued")); err != nil {
		t.Fatal(err)
	}
	legacyKey := legacyMigrationKey("GroepOnline/cloudflare", group)
	if err := client.HSet(ctx, legacyKey, "holder", jobID).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("pre-identity migration err=%v, want ErrConcurrencyConflict", err)
	}
	exists, err := client.Exists(ctx, legacyKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if exists != 1 {
		t.Fatal("ambiguous pre-identity legacy key was mutated")
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsContradictoryExactIDs(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "legacy contradictory ids"
	firstID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE4"
	secondID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE5"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(firstID, 1001, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(secondID, 2002, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	legacyKey := legacyMigrationKey(repo, group)
	if err := client.HSet(ctx, legacyKey, "holder", firstID).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("contradictory migration err=%v, want ErrConcurrencyConflict", err)
	}
	exists, err := client.Exists(ctx, legacyKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if exists != 1 {
		t.Fatal("contradictory legacy key was mutated")
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationValidatesExactOnlyOccupancy(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "exact only validation"
	holderID := "job_01ARZ3NDEKTSV4RRFFQ69G5FEE"
	pendingID := "job_01ARZ3NDEKTSV4RRFFQ69G5FEF"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(holderID, 1001, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(pendingID, 1001, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	exactKey := exactMigrationKey(1001, group)
	if err := client.HSet(ctx, exactKey, "holder", holderID, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":100}]`, pendingID)).Err(); err != nil {
		t.Fatal(err)
	}
	report, err := entities.MigrateLegacyJobConcurrency(ctx, 100)
	if err != nil {
		t.Fatalf("exact-only migration validation: %v", err)
	}
	if report.MigratedGroups != 0 || report.MigratedLegacyKeys != 0 || report.OccupancyKeys != 1 {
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

func TestRedisLegacyWorkflowConcurrencyMigrationPreservesExactPendingOrderForEqualTimestamps(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "exact only equal pending order"
	ids := make([]string, 0, 12)
	pendingJSON := strings.Builder{}
	pendingJSON.WriteByte('[')
	for i := range 12 {
		id := fmt.Sprintf("job_01ARZ3NDEKTSV4RRFFQ69G50%02d", i)
		ids = append(ids, id)
		if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(id, 1001, repo, group, "queued")); err != nil {
			t.Fatal(err)
		}
		if i != 0 {
			pendingJSON.WriteByte(',')
		}
		_, _ = fmt.Fprintf(&pendingJSON, `{"id":%q,"since_ms":100}`, id)
	}
	pendingJSON.WriteByte(']')
	exactKey := exactMigrationKey(1001, group)
	if err := client.HSet(ctx, exactKey, "pending", pendingJSON.String()).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); err != nil {
		t.Fatalf("exact-only migration validation: %v", err)
	}
	state, err := entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Pending) != len(ids) {
		t.Fatalf("exact-only pending len=%d, want %d", len(state.Pending), len(ids))
	}
	for i, id := range ids {
		if state.Pending[i].ID != id {
			t.Fatalf("exact-only pending order at %d=%s, want %s; full=%+v", i, state.Pending[i].ID, id, state.Pending)
		}
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsWrongExactOnlyOccupant(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "exact only wrong occupant"
	holderID := "job_01ARZ3NDEKTSV4RRFFQ69G5FF1"
	wrongID := "job_01ARZ3NDEKTSV4RRFFQ69G5FF2"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(holderID, 1001, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(wrongID, 2002, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	exactKey := exactMigrationKey(1001, group)
	if err := client.HSet(ctx, exactKey, "holder", holderID, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":100}]`, wrongID)).Err(); err != nil {
		t.Fatal(err)
	}
	before, err := client.HGetAll(ctx, exactKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("wrong exact-only occupant migration err=%v, want ErrConcurrencyConflict", err)
	}
	after, err := client.HGetAll(ctx, exactKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(after) != fmt.Sprint(before) {
		t.Fatalf("exact-only occupancy mutated on conflict: before=%v after=%v", before, after)
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsExactLegacySplitOccupancy(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "legacy split occupancy"
	holderID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE6"
	pendingID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE7"
	if err := entities.CreateJobAdmission(ctx, migrationJobPayload(holderID, 1001, repo, group, "queued"), "t1", "queued", 10, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(pendingID, 1001, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	legacyKey := legacyMigrationKey(repo, group)
	if err := client.HSet(ctx, legacyKey, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":300}]`, pendingID)).Err(); err != nil {
		t.Fatal(err)
	}
	before, err := client.HGetAll(ctx, legacyKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("split occupancy migration err=%v, want ErrConcurrencyConflict", err)
	}
	after, err := client.HGetAll(ctx, legacyKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(after) != fmt.Sprint(before) {
		t.Fatalf("legacy key mutated on conflict: before=%v after=%v", before, after)
	}
	state, err := entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil || state.Holder != holderID || len(state.Pending) != 0 {
		t.Fatalf("exact occupancy mutated on conflict: %+v err=%v", state, err)
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsUnknownKeyBeforePartialMigration(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "legacy unknown key isolation"
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE8"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(jobID, 1001, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	legacyKey := legacyMigrationKey(repo, group)
	if err := client.HSet(ctx, legacyKey, "holder", jobID).Err(); err != nil {
		t.Fatal(err)
	}
	unknownKey := legacyMigrationKey("GroepOnline/unowned", group)
	if err := client.HSet(ctx, unknownKey, "holder", "job_01ARZ3NDEKTSV4RRFFQ69G5FE9").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("unknown-key migration err=%v, want ErrConcurrencyConflict", err)
	}
	for _, key := range []string{legacyKey, unknownKey} {
		exists, err := client.Exists(ctx, key).Result()
		if err != nil {
			t.Fatal(err)
		}
		if exists != 1 {
			t.Fatalf("key %q mutated despite pre-migration ambiguity", key)
		}
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationSortsMergedPendingByObservedTime(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	group := "legacy rename ordering"
	holderID := "job_01ARZ3NDEKTSV4RRFFQ69G5FEA"
	oldPendingID := "job_01ARZ3NDEKTSV4RRFFQ69G5FEB"
	newEarlyPendingID := "job_01ARZ3NDEKTSV4RRFFQ69G5FEC"
	newLatePendingID := "job_01ARZ3NDEKTSV4RRFFQ69G5FED"
	for id, repo := range map[string]string{
		holderID:          "GroepOnline/old-name",
		oldPendingID:      "GroepOnline/old-name",
		newEarlyPendingID: "GroepOnline/new-name",
		newLatePendingID:  "GroepOnline/new-name",
	} {
		if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(id, 1001, repo, group, "queued")); err != nil {
			t.Fatal(err)
		}
	}
	oldKey := legacyMigrationKey("GroepOnline/old-name", group)
	newKey := legacyMigrationKey("GroepOnline/new-name", group)
	if err := client.HSet(ctx, oldKey, "holder", holderID, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":200}]`, oldPendingID)).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, newKey, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":100},{"id":%q,"since_ms":300}]`, newEarlyPendingID, newLatePendingID)).Err(); err != nil {
		t.Fatal(err)
	}

	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); err != nil {
		t.Fatalf("ordered migration: %v", err)
	}
	state, err := entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil {
		t.Fatal(err)
	}
	got := []string{state.Pending[0].ID, state.Pending[1].ID, state.Pending[2].ID}
	want := []string{newEarlyPendingID, oldPendingID, newLatePendingID}
	if state.Holder != holderID || len(state.Pending) != 3 || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Fatalf("merged occupancy=%+v, want holder %s pending %v", state, holderID, want)
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsDuplicateHoldersAtomically(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	group := "legacy duplicate holders"
	firstID := "job_01ARZ3NDEKTSV4RRFFQ69G5FEE"
	secondID := "job_01ARZ3NDEKTSV4RRFFQ69G5FEF"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(firstID, 1001, "GroepOnline/old-name", group, "queued")); err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(secondID, 1001, "GroepOnline/new-name", group, "queued")); err != nil {
		t.Fatal(err)
	}
	oldKey := legacyMigrationKey("GroepOnline/old-name", group)
	newKey := legacyMigrationKey("GroepOnline/new-name", group)
	if err := client.HSet(ctx, oldKey, "holder", firstID).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, newKey, "holder", secondID).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("duplicate-holder migration err=%v, want ErrConcurrencyConflict", err)
	}
	for _, key := range []string{oldKey, newKey} {
		exists, err := client.Exists(ctx, key).Result()
		if err != nil {
			t.Fatal(err)
		}
		if exists != 1 {
			t.Fatalf("legacy key %q mutated despite duplicate holders", key)
		}
	}
	exactKey := exactMigrationKey(1001, group)
	exists, err := client.Exists(ctx, exactKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if exists != 0 {
		t.Fatal("exact key was created despite duplicate-holder conflict")
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsInvalidJobState(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "legacy invalid state"
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FF0"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(jobID, 1001, repo, group, "bogus-terminal-ish")); err != nil {
		t.Fatal(err)
	}
	legacyKey := legacyMigrationKey(repo, group)
	if err := client.HSet(ctx, legacyKey, "holder", jobID).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("invalid-state migration err=%v, want ErrConcurrencyConflict", err)
	}
	exists, err := client.Exists(ctx, legacyKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if exists != 1 {
		t.Fatal("legacy key mutated despite invalid job state")
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsUnknownPendingFieldsAtomically(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "legacy unknown pending fields"
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FF1"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(jobID, 1001, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	legacyKey := legacyMigrationKey(repo, group)
	rawPending := fmt.Sprintf(`[{"id":%q,"since_ms":100,"unexpected":"evidence"}]`, jobID)
	if err := client.HSet(ctx, legacyKey, "pending", rawPending).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("unknown-pending-field migration err=%v, want ErrConcurrencyConflict", err)
	}
	got, err := client.HGet(ctx, legacyKey, "pending").Result()
	if err != nil {
		t.Fatal(err)
	}
	if got != rawPending {
		t.Fatalf("legacy pending mutated: got %q want %q", got, rawPending)
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsNoopOccupancyKey(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	noopKey := "{tenant:ctl-job}:conc:none"
	if err := client.HSet(ctx, noopKey, "holder", "job_01ARZ3NDEKTSV4RRFFQ69G5FF2").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("noop occupancy migration err=%v, want ErrConcurrencyConflict", err)
	}
	exists, err := client.Exists(ctx, noopKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if exists != 1 {
		t.Fatal("noop occupancy key was mutated")
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsMissingOccupantEntityAtomically(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "legacy missing occupant"
	ownerID := "job_01ARZ3NDEKTSV4RRFFQ69G5FF3"
	missingID := "job_01ARZ3NDEKTSV4RRFFQ69G5FF4"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(ownerID, 1001, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	legacyKey := legacyMigrationKey(repo, group)
	if err := client.HSet(ctx, legacyKey, "holder", missingID).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("missing-occupant migration err=%v, want ErrConcurrencyConflict", err)
	}
	exists, err := client.Exists(ctx, legacyKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if exists != 1 {
		t.Fatal("legacy key mutated despite missing occupant entity")
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsTerminalOccupantAtomically(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "legacy terminal occupant"
	ownerID := "job_01ARZ3NDEKTSV4RRFFQ69G5FF5"
	terminalID := "job_01ARZ3NDEKTSV4RRFFQ69G5FF6"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(ownerID, 1001, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(terminalID, 1001, repo, group, "succeeded")); err != nil {
		t.Fatal(err)
	}
	legacyKey := legacyMigrationKey(repo, group)
	if err := client.HSet(ctx, legacyKey, "holder", ownerID, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":100}]`, terminalID)).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("terminal-occupant migration err=%v, want ErrConcurrencyConflict", err)
	}
	exists, err := client.Exists(ctx, legacyKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if exists != 1 {
		t.Fatal("legacy key mutated despite terminal occupant")
	}
}

func TestRedisLegacyWorkflowConcurrencyMigrationRejectsWrongIdentityOccupantAtomically(t *testing.T) {
	entities, client := migrationEntityStore(t)
	ctx := context.Background()
	repo, group := "GroepOnline/cloudflare", "legacy wrong identity occupant"
	ownerID := "job_01ARZ3NDEKTSV4RRFFQ69G5FF7"
	wrongID := "job_01ARZ3NDEKTSV4RRFFQ69G5FF8"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(ownerID, 1001, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(wrongID, 1001, "GroepOnline/other-repository", group, "queued")); err != nil {
		t.Fatal(err)
	}
	legacyKey := legacyMigrationKey(repo, group)
	if err := client.HSet(ctx, legacyKey, "holder", ownerID, "pending", fmt.Sprintf(`[{"id":%q,"since_ms":100}]`, wrongID)).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := entities.MigrateLegacyJobConcurrency(ctx, 100); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("wrong-identity migration err=%v, want ErrConcurrencyConflict", err)
	}
	exists, err := client.Exists(ctx, legacyKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if exists != 1 {
		t.Fatal("legacy key mutated despite wrong-identity occupant")
	}
}
