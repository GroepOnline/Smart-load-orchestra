package redisstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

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
		env.fake.CommandError = func(args []string) *replyError {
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
		env.fake.CommandError = func(args []string) *replyError {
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
		env.fake.CommandError = func(args []string) *replyError {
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
		env.fake.CommandError = func(args []string) *replyError {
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
		env.fake.CommandError = func(args []string) *replyError {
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
		env.fake.CommandError = func(args []string) *replyError {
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
		env.fake.Scripts[ControlJobConcurrencyMigrateLegacy.SHA] = func(_ *fakeServer, _, _ []string) (any, *replyError) {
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
		env.fake.Scripts[ControlJobConcurrencyMigrateLegacy.SHA] = func(_ *fakeServer, _, _ []string) (any, *replyError) {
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
