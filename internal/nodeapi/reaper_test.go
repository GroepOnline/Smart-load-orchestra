package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type stubReaperEntities struct {
	domain.EntityStore
	scanFn func(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error)
	loadFn func(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error)
}

func (s *stubReaperEntities) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	if s.scanFn != nil {
		return s.scanFn(ctx, kind, cursor, limit)
	}
	return s.EntityStore.Scan(ctx, kind, cursor, limit)
}

func (s *stubReaperEntities) Load(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	if s.loadFn != nil {
		return s.loadFn(ctx, kind, id)
	}
	return s.EntityStore.Load(ctx, kind, id)
}

func seedReaperOfferWithBudget(t *testing.T, env *nodeTestEnv, poolID, sysID, budgetID string) (string, string) {
	t.Helper()
	ctx := t.Context()
	attemptID := env.id(t, domain.KindAttempt)
	jobID := env.id(t, domain.KindJob)
	if budgetID != "" {
		if _, _, err := env.entities.ReserveBudget(ctx, budgetID, attemptID, 1, env.clock.Now().Add(time.Minute).UnixMilli()); err != nil {
			t.Fatalf("ReserveBudget(%s): %v", attemptID, err)
		}
	}
	if _, err := env.store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
		PoolID:         poolID,
		SystemID:       sysID,
		AttemptID:      attemptID,
		JobID:          jobID,
		BudgetID:       budgetID,
		HandoffMode:    domain.HandoffJITEphemeral,
		Isolation:      "moby-rootless",
		EstimatedUnits: 1,
		Resources:      domain.Resources{CPUMillis: 100, MemoryBytes: 100},
		AcceptTTL:      time.Second,
	}, redisstore.Pin{}); err != nil {
		t.Fatalf("OfferAttempt(%s): %v", attemptID, err)
	}
	offersKey, err := redisstore.PoolSystemOffersKey(poolID, sysID)
	if err != nil {
		t.Fatalf("PoolSystemOffersKey: %v", err)
	}
	env.fake.mu.Lock()
	env.fake.zset(offersKey)[attemptID] = env.clock.Now().UnixMilli()
	env.fake.mu.Unlock()
	return attemptID, jobID
}

func offerPresentInZSet(t *testing.T, env *nodeTestEnv, poolID, sysID, attemptID string) bool {
	t.Helper()
	offersKey, err := redisstore.PoolSystemOffersKey(poolID, sysID)
	if err != nil {
		t.Fatalf("PoolSystemOffersKey: %v", err)
	}
	env.fake.mu.Lock()
	defer env.fake.mu.Unlock()
	_, ok := env.fake.zsets[offersKey][attemptID]
	return ok
}

func TestReleaseReapedAttemptBudgetsContinuesAfterReadAttemptError(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	broker := &stubCredentialBroker{}
	env.svc.deps.Credentials = broker

	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	budgetID := env.id(t, domain.KindBudget)
	if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
		t.Fatalf("SyncBudgetLimit: %v", err)
	}

	attempt1, _ := seedReaperOfferWithBudget(t, env, poolID, sysID, budgetID)
	attempt2, _ := seedReaperOfferWithBudget(t, env, poolID, sysID, budgetID)

	// Corrupt attempt1's hash so readAttempt returns a decode error.
	att1Key, err := redisstore.PoolAttemptKey(poolID, attempt1)
	if err != nil {
		t.Fatalf("PoolAttemptKey: %v", err)
	}
	env.fake.mu.Lock()
	env.fake.hash(att1Key)["cancel_requested"] = "invalid"
	env.fake.mu.Unlock()

	err = env.svc.releaseReapedAttemptBudgets(ctx, poolID, []string{attempt1, attempt2})
	if err == nil {
		t.Fatal("releaseReapedAttemptBudgets returned nil, want error for attempt1 read failure")
	}
	if !strings.Contains(err.Error(), attempt1) {
		t.Fatalf("err=%q, want mention of %s", err.Error(), attempt1)
	}

	// Attempt 1 must still receive fallback credential revocation, and attempt 2
	// must run full offer pruning, credential revocation, and budget release.
	if !slices.Equal(broker.revoked, []string{attempt1, attempt2}) {
		t.Fatalf("revoked=%v, want [%s %s]", broker.revoked, attempt1, attempt2)
	}
	if offerPresentInZSet(t, env, poolID, sysID, attempt2) {
		t.Fatalf("attempt2 %s offer was not pruned from runner ZSET", attempt2)
	}
	budgetKey := "{bud:" + budgetID + "}"
	env.fake.mu.Lock()
	reserved := env.fake.db[budgetKey]["reserved"]
	env.fake.mu.Unlock()
	if reserved != "1" {
		t.Fatalf("budget reserved=%q, want 1 (attempt2 released, attempt1 unread)", reserved)
	}
}

func TestReleaseReapedAttemptBudgetsContinuesAfterBudgetReleaseError(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	broker := &stubCredentialBroker{}
	env.svc.deps.Credentials = broker

	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	budgetID := env.id(t, domain.KindBudget)
	if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
		t.Fatalf("SyncBudgetLimit: %v", err)
	}

	// Seed attempt1 without a budget_id snapshot so releaseAttemptBudget falls
	// back to Entities.Load(KindJob, job1), which we fail below.
	attempt1, job1 := seedReaperOfferWithBudget(t, env, poolID, sysID, "")
	att1Key, err := redisstore.PoolAttemptKey(poolID, attempt1)
	if err != nil {
		t.Fatalf("PoolAttemptKey: %v", err)
	}
	env.fake.mu.Lock()
	delete(env.fake.hash(att1Key), "budget_id")
	env.fake.mu.Unlock()

	attempt2, _ := seedReaperOfferWithBudget(t, env, poolID, sysID, budgetID)

	errBudgetLoad := errors.New("job store unavailable")
	env.svc.deps.Entities = &stubReaperEntities{
		EntityStore: env.entities,
		loadFn: func(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
			if kind == domain.KindJob && id == job1 {
				return nil, 0, errBudgetLoad
			}
			return env.entities.Load(ctx, kind, id)
		},
	}

	err = env.svc.releaseReapedAttemptBudgets(ctx, poolID, []string{attempt1, attempt2})
	if !errors.Is(err, errBudgetLoad) {
		t.Fatalf("err=%v, want wrapped %v", err, errBudgetLoad)
	}
	if offerPresentInZSet(t, env, poolID, sysID, attempt1) {
		t.Fatalf("attempt1 %s offer was not pruned", attempt1)
	}
	if offerPresentInZSet(t, env, poolID, sysID, attempt2) {
		t.Fatalf("attempt2 %s offer was not pruned", attempt2)
	}
	if !slices.Equal(broker.revoked, []string{attempt1, attempt2}) {
		t.Fatalf("revoked=%v, want [%s %s]", broker.revoked, attempt1, attempt2)
	}
	budgetKey := "{bud:" + budgetID + "}"
	env.fake.mu.Lock()
	reserved := env.fake.db[budgetKey]["reserved"]
	env.fake.mu.Unlock()
	if reserved != "0" {
		t.Fatalf("budget reserved=%q, want 0 after attempt2 budget release", reserved)
	}
}

func TestReapExpiredLeasesIsolatesPoolAndBudgetFailures(t *testing.T) {
	t.Run("isolated entity decode, store, and post-reap failures", func(t *testing.T) {
		env := newNodeTestEnv(t)
		ctx := t.Context()
		broker := &stubCredentialBroker{}
		env.svc.deps.Credentials = broker

		now := env.clock.Now().UTC()
		healthyPoolID, sysID := env.createSystem(t, domain.SystemOnline)
		healthyPool := domain.Pool{
			Envelope: domain.Envelope{ID: healthyPoolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Name:     "healthy-pool",
			Tiers:    []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
		}
		healthyPoolRaw, err := json.Marshal(healthyPool)
		if err != nil {
			t.Fatal(err)
		}
		// Pool with empty ID fails redisstore.PoolKey validation inside Store.ReapExpiredLeases.
		invalidPoolRaw, err := json.Marshal(domain.Pool{
			Envelope: domain.Envelope{ID: "", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Name:     "invalid-pool",
		})
		if err != nil {
			t.Fatal(err)
		}

		// Create two claimed attempts in healthyPool; corrupt attempt1's cancel_requested
		// so releaseReapedAttemptBudgets returns an error while attempt2 succeeds.
		attempt1 := env.id(t, domain.KindAttempt)
		job1 := env.id(t, domain.KindJob)
		offerTestAttempt(t, env.store, healthyPoolID, sysID, attempt1, job1)
		if _, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-1", []byte(`{"attempt_id":"`+attempt1+`"}`), attempt1); err != nil {
			t.Fatalf("ClaimLease attempt1: %v", err)
		}

		attempt2 := env.id(t, domain.KindAttempt)
		job2 := env.id(t, domain.KindJob)
		offerTestAttempt(t, env.store, healthyPoolID, sysID, attempt2, job2)
		if _, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-2", []byte(`{"attempt_id":"`+attempt2+`"}`), attempt2); err != nil {
			t.Fatalf("ClaimLease attempt2: %v", err)
		}

		att1Key, err := redisstore.PoolAttemptKey(healthyPoolID, attempt1)
		if err != nil {
			t.Fatal(err)
		}
		env.fake.mu.Lock()
		env.fake.hash(att1Key)["cancel_requested"] = "corrupt"
		env.fake.mu.Unlock()

		// Create a healthy budget with an expired reservation.
		healthyBudgetID := env.id(t, domain.KindBudget)
		if err := env.entities.SyncBudgetLimit(ctx, healthyBudgetID, 10, 1); err != nil {
			t.Fatalf("SyncBudgetLimit: %v", err)
		}
		if _, _, err := env.entities.ReserveBudget(ctx, healthyBudgetID, "stale-res-1", 2, env.clock.Now().Add(time.Second).UnixMilli()); err != nil {
			t.Fatalf("ReserveBudget: %v", err)
		}
		healthyBudgetRaw, err := json.Marshal(domain.Budget{
			Envelope: domain.Envelope{ID: healthyBudgetID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		})
		if err != nil {
			t.Fatal(err)
		}
		invalidBudgetRaw, err := json.Marshal(domain.Budget{
			Envelope: domain.Envelope{ID: "", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		})
		if err != nil {
			t.Fatal(err)
		}

		env.svc.deps.Entities = &stubReaperEntities{
			EntityStore: env.entities,
			scanFn: func(_ context.Context, kind domain.EntityKind, cursor string, _ int) ([]json.RawMessage, string, error) {
				switch kind {
				case domain.KindPool:
					if cursor == "" {
						return []json.RawMessage{json.RawMessage(`{"id":123}`), invalidPoolRaw}, "pool-page-2", nil
					}
					return []json.RawMessage{healthyPoolRaw}, "", nil
				case domain.KindBudget:
					if cursor == "" {
						return []json.RawMessage{json.RawMessage(`{"id":456}`), invalidBudgetRaw}, "budget-page-2", nil
					}
					return []json.RawMessage{healthyBudgetRaw}, "", nil
				default:
					return nil, "", nil
				}
			},
		}

		env.clock.Advance(env.svc.cfg.RunningLeaseTTL + 2*time.Minute)

		total, err := env.svc.ReapExpiredLeases(ctx)
		if err == nil {
			t.Fatal("ReapExpiredLeases returned nil, want joined error")
		}
		// total must include 2 reaped attempts (even though releaseReapedAttemptBudgets
		// errored on attempt1) + 1 reaped budget reservation = 3.
		if total != 3 {
			t.Fatalf("total=%d, want 3 (2 leases + 1 budget reservation)", total)
		}
		for _, wantSubstr := range []string{
			"decode pool for reaper",
			`reap pool ""`,
			"read reaped attempt",
			"decode budget for reaper",
			`reap budget ""`,
		} {
			if !strings.Contains(err.Error(), wantSubstr) {
				t.Errorf("joined error %q missing %q", err.Error(), wantSubstr)
			}
		}

		after2, err := env.svc.readAttempt(ctx, healthyPoolID, attempt2)
		if err != nil {
			t.Fatalf("readAttempt(attempt2): %v", err)
		}
		if after2.State != domain.AttemptReconciling {
			t.Fatalf("attempt2 state=%q, want %q", after2.State, domain.AttemptReconciling)
		}
		if !slices.Contains(broker.revoked, attempt1) || !slices.Contains(broker.revoked, attempt2) {
			t.Fatalf("revoked=%v, want both %s and %s", broker.revoked, attempt1, attempt2)
		}
		budgetKey := "{bud:" + healthyBudgetID + "}"
		env.fake.mu.Lock()
		reserved := env.fake.db[budgetKey]["reserved"]
		env.fake.mu.Unlock()
		if reserved != "0" {
			t.Fatalf("healthy budget reserved=%q, want 0", reserved)
		}
	})

	t.Run("pool scan failure still reaps expired budget reservations", func(t *testing.T) {
		env := newNodeTestEnv(t)
		ctx := t.Context()
		now := env.clock.Now().UTC()

		budgetID := env.id(t, domain.KindBudget)
		if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
			t.Fatalf("SyncBudgetLimit: %v", err)
		}
		if _, _, err := env.entities.ReserveBudget(ctx, budgetID, "stale-res-scan", 3, env.clock.Now().Add(time.Second).UnixMilli()); err != nil {
			t.Fatalf("ReserveBudget: %v", err)
		}
		budgetRaw, err := json.Marshal(domain.Budget{
			Envelope: domain.Envelope{ID: budgetID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		})
		if err != nil {
			t.Fatal(err)
		}

		errPoolScan := errors.New("pool index unavailable")
		env.svc.deps.Entities = &stubReaperEntities{
			EntityStore: env.entities,
			scanFn: func(_ context.Context, kind domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
				if kind == domain.KindPool {
					return nil, "", errPoolScan
				}
				if kind == domain.KindBudget {
					return []json.RawMessage{budgetRaw}, "", nil
				}
				return nil, "", nil
			},
		}

		env.clock.Advance(time.Minute)

		total, err := env.svc.ReapExpiredLeases(ctx)
		if !errors.Is(err, errPoolScan) {
			t.Fatalf("err=%v, want wrapped %v", err, errPoolScan)
		}
		if total != 1 {
			t.Fatalf("total=%d, want 1 reaped budget reservation", total)
		}
	})

	t.Run("budget scan failure preserves pool reap total and joins error", func(t *testing.T) {
		env := newNodeTestEnv(t)
		ctx := t.Context()
		now := env.clock.Now().UTC()

		poolID, sysID := env.createSystem(t, domain.SystemOnline)
		poolRaw, err := json.Marshal(domain.Pool{
			Envelope: domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Name:     "pool-before-budget-scan-err",
			Tiers:    []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
		})
		if err != nil {
			t.Fatal(err)
		}
		attemptID := env.id(t, domain.KindAttempt)
		jobID := env.id(t, domain.KindJob)
		offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
		if _, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-budget-scan", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID); err != nil {
			t.Fatalf("ClaimLease: %v", err)
		}

		errBudgetScan := errors.New("budget index unavailable")
		env.svc.deps.Entities = &stubReaperEntities{
			EntityStore: env.entities,
			scanFn: func(_ context.Context, kind domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
				if kind == domain.KindPool {
					return []json.RawMessage{poolRaw}, "", nil
				}
				if kind == domain.KindBudget {
					return nil, "", errBudgetScan
				}
				return nil, "", nil
			},
		}

		env.clock.Advance(env.svc.cfg.RunningLeaseTTL + 2*time.Minute)

		total, err := env.svc.ReapExpiredLeases(ctx)
		if !errors.Is(err, errBudgetScan) {
			t.Fatalf("err=%v, want wrapped %v", err, errBudgetScan)
		}
		if total != 1 {
			t.Fatalf("total=%d, want 1 reaped lease", total)
		}
	})
}
