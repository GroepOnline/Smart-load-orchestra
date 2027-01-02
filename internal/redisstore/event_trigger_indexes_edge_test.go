package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore/cachetelemetry"
)

type faultSlotProvider struct {
	SlotClientProvider
	runFn     func(ctx context.Context, script *Script, keys []string, args []any, pin Pin) (any, error)
	cmdableFn func(ctx context.Context, key string) (redis.Cmdable, error)
}

func (f *faultSlotProvider) Run(ctx context.Context, script *Script, keys []string, args []any, pin Pin) (any, error) {
	if f.runFn != nil {
		return f.runFn(ctx, script, keys, args, pin)
	}
	return f.SlotClientProvider.Run(ctx, script, keys, args, pin)
}

func (f *faultSlotProvider) Cmdable(ctx context.Context, key string) (redis.Cmdable, error) {
	if f.cmdableFn != nil {
		return f.cmdableFn(ctx, key)
	}
	return f.SlotClientProvider.Cmdable(ctx, key)
}

func newFaultEntityStore(t *testing.T, base *controlTestEnv, fp *faultSlotProvider) *EntityStore {
	t.Helper()
	store, err := NewEntityStore(fp, base.clock, base.entities.writePin)
	if err != nil {
		t.Fatalf("NewEntityStore: %v", err)
	}
	return store
}

func TestEventTriggerPayloadDecodeErrors(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := context.Background()
	id := "trg_01J00000000000000000000050"
	// Valid JSON object with valid "id" so extractPayloadID and stampPayloadRevision succeed,
	// while eventTriggerIndexSpecFromPayload fails on mismatched "enabled" type.
	badPayload := json.RawMessage(`{"id":"` + id + `","enabled":"not-a-bool"}`)
	journal := json.RawMessage(`{"ev":"mutate"}`)

	if err := env.entities.Create(ctx, domain.KindEventTrigger, badPayload); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Create bad payload err=%v, want ErrBadInput", err)
	}
	if _, err := env.entities.Save(ctx, domain.KindEventTrigger, badPayload, 1); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Save bad payload err=%v, want ErrBadInput", err)
	}
	if _, err := env.entities.SaveWithJournal(ctx, domain.KindEventTrigger, badPayload, 1, "mut_bad_et", journal, time.Minute, "1"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("SaveWithJournal bad payload err=%v, want ErrBadInput", err)
	}
}

func TestEventTriggerBackfillEntryFaultAndRetryPaths(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := context.Background()
	id := "trg_01J00000000000000000000051"
	raw := makeEventTriggerJSON(t, id, "tenant-a", domain.EventTriggerSourceWebhook, true)
	errBoom := errors.New("injected run error")

	t.Run("run error", func(t *testing.T) {
		store := newFaultEntityStore(t, env, &faultSlotProvider{
			SlotClientProvider: env.entities.pin,
			runFn: func(context.Context, *Script, []string, []any, Pin) (any, error) {
				return nil, errBoom
			},
		})
		if _, _, err := store.backfillOneEventTriggerIndexEntry(ctx, raw); !errors.Is(err, errBoom) {
			t.Fatalf("err=%v, want %v", err, errBoom)
		}
	})

	t.Run("malformed reply type", func(t *testing.T) {
		store := newFaultEntityStore(t, env, &faultSlotProvider{
			SlotClientProvider: env.entities.pin,
			runFn: func(context.Context, *Script, []string, []any, Pin) (any, error) {
				return "not-an-int64", nil
			},
		})
		if _, _, err := store.backfillOneEventTriggerIndexEntry(ctx, raw); err == nil || !strings.Contains(err.Error(), "malformed") {
			t.Fatalf("err=%v, want malformed reply error", err)
		}
	})

	t.Run("unexpected reply code", func(t *testing.T) {
		store := newFaultEntityStore(t, env, &faultSlotProvider{
			SlotClientProvider: env.entities.pin,
			runFn: func(context.Context, *Script, []string, []any, Pin) (any, error) {
				return int64(99), nil
			},
		})
		if _, _, err := store.backfillOneEventTriggerIndexEntry(ctx, raw); err == nil || !strings.Contains(err.Error(), "unexpected") {
			t.Fatalf("err=%v, want unexpected reply code error", err)
		}
	})

	t.Run("retry then deleted on reload", func(t *testing.T) {
		store := newFaultEntityStore(t, env, &faultSlotProvider{
			SlotClientProvider: env.entities.pin,
			runFn: func(context.Context, *Script, []string, []any, Pin) (any, error) {
				return eventTriggerBackfillRetry, nil
			},
		})
		indexed, skipped, err := store.backfillOneEventTriggerIndexEntry(ctx, raw)
		if err != nil || indexed || skipped {
			t.Fatalf("got (%v,%v,%v), want (false,false,nil)", indexed, skipped, err)
		}
	})

	t.Run("retry then reload error", func(t *testing.T) {
		errLoad := errors.New("reload cmdable failed")
		store := newFaultEntityStore(t, env, &faultSlotProvider{
			SlotClientProvider: env.entities.pin,
			runFn: func(context.Context, *Script, []string, []any, Pin) (any, error) {
				return eventTriggerBackfillRetry, nil
			},
			cmdableFn: func(context.Context, string) (redis.Cmdable, error) {
				return nil, errLoad
			},
		})
		if _, _, err := store.backfillOneEventTriggerIndexEntry(ctx, raw); !errors.Is(err, errLoad) {
			t.Fatalf("err=%v, want %v", err, errLoad)
		}
	})

	t.Run("retry exhaustion returns ErrRevisionMismatch", func(t *testing.T) {
		if err := env.entities.Create(ctx, domain.KindEventTrigger, raw); err != nil {
			t.Fatalf("Create: %v", err)
		}
		store := newFaultEntityStore(t, env, &faultSlotProvider{
			SlotClientProvider: env.entities.pin,
			runFn: func(context.Context, *Script, []string, []any, Pin) (any, error) {
				return eventTriggerBackfillRetry, nil
			},
		})
		if _, _, err := store.backfillOneEventTriggerIndexEntry(ctx, raw); !errors.Is(err, ErrRevisionMismatch) {
			t.Fatalf("err=%v, want ErrRevisionMismatch", err)
		}
	})
}

func TestEventTriggerBackfillAndPruneFaultPaths(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := context.Background()
	errBoom := errors.New("injected error")

	// EventTriggerEnabledIndexBackfillCompleted: Cmdable error.
	cmdErrStore := newFaultEntityStore(t, env, &faultSlotProvider{
		SlotClientProvider: env.entities.pin,
		cmdableFn: func(context.Context, string) (redis.Cmdable, error) {
			return nil, errBoom
		},
	})
	if _, err := cmdErrStore.EventTriggerEnabledIndexBackfillCompleted(ctx); !errors.Is(err, errBoom) {
		t.Fatalf("BackfillCompleted Cmdable err=%v, want %v", err, errBoom)
	}

	// PruneEnabledEventTriggerIDs: Run error.
	runErrStore := newFaultEntityStore(t, env, &faultSlotProvider{
		SlotClientProvider: env.entities.pin,
		runFn: func(context.Context, *Script, []string, []any, Pin) (any, error) {
			return nil, errBoom
		},
	})
	if err := runErrStore.PruneEnabledEventTriggerIDs(ctx, domain.EventTriggerSourceWebhook, "tenant-a", "trg_01J00000000000000000000052"); !errors.Is(err, errBoom) {
		t.Fatalf("PruneEnabledEventTriggerIDs Run err=%v, want %v", err, errBoom)
	}

	// BackfillEventTriggerIndexes: Scan error (Cmdable fails on idxKey after completion check).
	idxKey, err := EntityIndexKey(domain.KindEventTrigger)
	if err != nil {
		t.Fatal(err)
	}
	scanErrStore := newFaultEntityStore(t, env, &faultSlotProvider{
		SlotClientProvider: env.entities.pin,
		cmdableFn: func(c context.Context, key string) (redis.Cmdable, error) {
			if key == idxKey {
				return nil, errBoom
			}
			return env.entities.pin.Cmdable(c, key)
		},
	})
	if _, err := scanErrStore.BackfillEventTriggerIndexes(ctx, 10); !errors.Is(err, errBoom) {
		t.Fatalf("BackfillEventTriggerIndexes scan err=%v, want %v", err, errBoom)
	}

	// BackfillEventTriggerIndexes: complete script error on empty store.
	if _, err := runErrStore.BackfillEventTriggerIndexes(ctx, 10); !errors.Is(err, errBoom) {
		t.Fatalf("BackfillEventTriggerIndexes complete err=%v, want %v", err, errBoom)
	}

	// BackfillEventTriggerIndexes: entry error propagates.
	liveID := "trg_01J00000000000000000000053"
	if err := env.entities.Create(ctx, domain.KindEventTrigger, makeEventTriggerJSON(t, liveID, "tenant-a", domain.EventTriggerSourceWebhook, true)); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := runErrStore.BackfillEventTriggerIndexes(ctx, 10); !errors.Is(err, errBoom) {
		t.Fatalf("BackfillEventTriggerIndexes entry err=%v, want %v", err, errBoom)
	}

	// BackfillEventTriggerIndexes: corrupt payload increments report.Skipped.
	corruptKey, _ := EntitySlotKey(domain.KindEventTrigger, liveID)
	env.fake.Mu.Lock()
	env.fake.Hash(corruptKey)["payload"] = "{corrupt"
	env.fake.Mu.Unlock()
	report, err := env.entities.BackfillEventTriggerIndexes(ctx, 10)
	if err != nil || report.Skipped != 1 {
		t.Fatalf("BackfillEventTriggerIndexes corrupt report=%+v err=%v, want Skipped=1", report, err)
	}
}

func TestBackfillControlPlaneSecondaryIndexesErrors(t *testing.T) {
	markers := []struct {
		name string
		key  string
	}{
		{name: "job", key: JobSecondaryIndexBackfillCompleteKey()},
		{name: "registration", key: RegistrationStatusBackfillCompleteKey()},
		{name: "pool", key: SystemPoolIndexBackfillCompleteKey()},
		{name: "system_draining", key: SystemDrainingIndexBackfillCompleteKey()},
		{name: "approval", key: ApprovalSecondaryIndexBackfillCompleteKey()},
		{name: "tenant_quota", key: TenantQuotaTenantIndexBackfillCompleteKey()},
		{name: "event", key: EventSecondaryIndexBackfillCompleteKey()},
		{name: "event_trigger", key: EventTriggerEnabledIndexBackfillCompleteKey()},
		{name: "attempt_job", key: AttemptJobIndexBackfillCompleteKey()},
		{name: "attempt_active", key: AttemptActiveIndexBackfillCompleteKey()},
		{name: "attempt_cache_telemetry_rollup", key: cachetelemetry.BackfillCompleteKey()},
	}
	ctx := context.Background()
	for _, tc := range markers {
		t.Run(tc.name, func(t *testing.T) {
			env := newControlTestEnv(t, 4)
			env.fake.Mu.Lock()
			env.fake.Hash(tc.key)["__str__"] = "corrupt-marker"
			env.fake.Mu.Unlock()
			if err := env.entities.BackfillControlPlaneSecondaryIndexes(ctx, 10); !errors.Is(err, ErrBadInput) {
				t.Fatalf("BackfillControlPlaneSecondaryIndexes(%s) err=%v, want ErrBadInput", tc.name, err)
			}
		})
	}
}

func TestEntityStoreAndJournalEdgeErrors(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := context.Background()
	errBoom := errors.New("cmdable failed")
	badKind := domain.EntityKind("invalid_kind")
	journal := json.RawMessage(`{"ev":"m"}`)

	faultStore := newFaultEntityStore(t, env, &faultSlotProvider{
		SlotClientProvider: env.entities.pin,
		cmdableFn: func(context.Context, string) (redis.Cmdable, error) {
			return nil, errBoom
		},
		runFn: func(context.Context, *Script, []string, []any, Pin) (any, error) {
			return nil, errBoom
		},
	})

	// EntityStore lifecycle & doc helpers.
	if _, _, _, err := env.entities.LoadWithLifecycle(ctx, badKind, "id1"); err == nil {
		t.Fatal("LoadWithLifecycle badKind expected error")
	}
	if _, err := env.entities.LoadLifecycle(ctx, badKind, "id1"); err == nil {
		t.Fatal("LoadLifecycle badKind expected error")
	}
	if _, err := env.entities.LoadLifecycle(ctx, domain.KindEventTrigger, "trg_01J00000000000000000000099"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("LoadLifecycle missing err=%v, want ErrNotFound", err)
	}
	if _, err := faultStore.LoadLifecycle(ctx, domain.KindEventTrigger, "trg_01J00000000000000000000099"); !errors.Is(err, errBoom) {
		t.Fatalf("LoadLifecycle Cmdable err=%v, want %v", err, errBoom)
	}
	if _, _, _, err := env.entities.LoadWithLifecycle(ctx, domain.KindEventTrigger, "trg_01J00000000000000000000099"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("LoadWithLifecycle missing err=%v, want ErrNotFound", err)
	}
	if _, _, _, err := faultStore.LoadWithLifecycle(ctx, domain.KindEventTrigger, "trg_01J00000000000000000000099"); !errors.Is(err, errBoom) {
		t.Fatalf("LoadWithLifecycle Cmdable err=%v, want %v", err, errBoom)
	}
	if _, _, err := faultStore.Load(ctx, domain.KindEventTrigger, "trg_01J00000000000000000000099"); !errors.Is(err, errBoom) {
		t.Fatalf("Load Cmdable err=%v, want %v", err, errBoom)
	}

	// Corrupt revision on LoadWithLifecycle.
	entKey, _ := EntitySlotKey(domain.KindEventTrigger, "trg_01J00000000000000000000060")
	env.fake.Mu.Lock()
	env.fake.Hash(entKey)["payload"] = `{}`
	env.fake.Hash(entKey)["rev"] = "not-a-number"
	env.fake.Mu.Unlock()
	if _, _, _, err := env.entities.LoadWithLifecycle(ctx, domain.KindEventTrigger, "trg_01J00000000000000000000060"); err == nil {
		t.Fatal("LoadWithLifecycle invalid rev expected error")
	}

	// Helper edge branches.
	if _, err := extractPayloadID(json.RawMessage(`{"id":"bad{id}"}`)); err == nil {
		t.Fatal("extractPayloadID invalid id expected error")
	}
	if _, err := stampPayloadRevision(json.RawMessage(`null`), 2); !errors.Is(err, ErrBadInput) {
		t.Fatalf("stampPayloadRevision null err=%v, want ErrBadInput", err)
	}
	if got := itemsLastID(nil, "fb"); got != "fb" {
		t.Fatalf("itemsLastID empty = %q, want fb", got)
	}
	if got := itemsLastID([]json.RawMessage{json.RawMessage(`{bad`)}, "fb"); got != "fb" {
		t.Fatalf("itemsLastID invalid json = %q, want fb", got)
	}

	// Journal store validation & error paths.
	if _, err := env.entities.LoadEntityJournal(ctx, badKind, "m1"); err == nil {
		t.Fatal("LoadEntityJournal badKind expected error")
	}
	if _, err := faultStore.LoadEntityJournal(ctx, domain.KindEventTrigger, "m1"); !errors.Is(err, errBoom) {
		t.Fatalf("LoadEntityJournal Cmdable err=%v, want %v", err, errBoom)
	}
	if _, err := env.entities.EntityJournalPending(ctx, domain.KindEventTrigger, ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("EntityJournalPending empty err=%v, want ErrBadInput", err)
	}
	if _, err := env.entities.EntityJournalPending(ctx, badKind, "m1"); err == nil {
		t.Fatal("EntityJournalPending badKind expected error")
	}
	if _, err := faultStore.EntityJournalPending(ctx, domain.KindEventTrigger, "m1"); !errors.Is(err, errBoom) {
		t.Fatalf("EntityJournalPending Cmdable err=%v, want %v", err, errBoom)
	}
	if _, err := env.entities.PendingEntityJournals(ctx, badKind, 5); err == nil {
		t.Fatal("PendingEntityJournals badKind expected error")
	}
	if _, err := faultStore.PendingEntityJournals(ctx, domain.KindEventTrigger, 5); !errors.Is(err, errBoom) {
		t.Fatalf("PendingEntityJournals Cmdable err=%v, want %v", err, errBoom)
	}
	// Dangling pending ID with missing hash entry skips cleanly.
	pendingKey, _ := EntityOutboxPendingKey(domain.KindEventTrigger)
	env.fake.Mu.Lock()
	env.fake.ZSet(pendingKey)["mut_orphan"] = 1
	env.fake.Mu.Unlock()
	entries, err := env.entities.PendingEntityJournals(ctx, domain.KindEventTrigger, 5)
	if err != nil || len(entries) != 0 {
		t.Fatalf("PendingEntityJournals orphan = %v err=%v, want empty nil", entries, err)
	}
	if err := env.entities.QuarantineEntityJournal(ctx, badKind, "m1"); err == nil {
		t.Fatal("QuarantineEntityJournal badKind expected error")
	}
	if err := env.entities.CompleteEntityJournal(ctx, badKind, "m1"); err == nil {
		t.Fatal("CompleteEntityJournal badKind expected error")
	}
	if _, err := env.entities.ReapEntityJournals(ctx, badKind, 5); err == nil {
		t.Fatal("ReapEntityJournals badKind expected error")
	}
	if _, err := faultStore.ReapEntityJournals(ctx, domain.KindEventTrigger, 5); !errors.Is(err, errBoom) {
		t.Fatalf("ReapEntityJournals Run err=%v, want %v", err, errBoom)
	}
	if err := env.entities.RemoveWithJournal(ctx, domain.KindEventTrigger, "id1", 0, "m1", journal, time.Minute, "1"); !errors.Is(err, ErrPreconditionRequired) {
		t.Fatalf("RemoveWithJournal ifMatch=0 err=%v, want ErrPreconditionRequired", err)
	}
	if err := env.entities.RemoveWithJournal(ctx, domain.KindEventTrigger, "id1", 1, "", journal, time.Minute, "1"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("RemoveWithJournal empty mut err=%v, want ErrBadInput", err)
	}
}
