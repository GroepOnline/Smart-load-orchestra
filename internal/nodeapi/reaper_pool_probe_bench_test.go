package nodeapi

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func seedIdleReaperPools(tb testing.TB, env *nodeTestEnv, count int) []json.RawMessage {
	tb.Helper()
	now := env.clock.Now().UTC()
	future := env.clock.Now().Add(time.Hour).UnixMilli()
	raws := make([]json.RawMessage, count)
	for i := range count {
		poolID := env.id(tb, domain.KindPool)
		leasesKey, err := redisstore.PoolLeasesKey(poolID)
		if err != nil {
			tb.Fatal(err)
		}
		env.fake.Mu.Lock()
		env.fake.ZSet(leasesKey)["att-active"] = future
		env.fake.Mu.Unlock()

		raw, err := json.Marshal(domain.Pool{
			ID:            poolID,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
			Name:          fmt.Sprintf("bench-pool-%04d", i),
			Tiers:         []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
		})
		if err != nil {
			tb.Fatal(err)
		}
		raws[i] = raw
	}
	return raws
}

func BenchmarkReapExpiredPoolLeasesIdle(b *testing.B) {
	ctx := b.Context()
	for _, count := range []int{10, 50, 200} {
		b.Run(fmt.Sprintf("pools=%d", count), func(b *testing.B) {
			env := newNodeTestEnv(b)
			poolRaws := seedIdleReaperPools(b, env, count)
			env.svc.deps.Entities = &stubReaperEntities{
				EntityStore: env.entities,
				scanFn: func(_ context.Context, kind domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
					if kind == domain.KindPool {
						return poolRaws, "", nil
					}
					return nil, "", nil
				},
			}

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				total, err := env.svc.ReapExpiredLeases(ctx)
				if err != nil || total != 0 {
					b.Fatalf("ReapExpiredLeases=(%d, %v), want (0, nil)", total, err)
				}
			}
		})
	}
}

func BenchmarkReleaseReapedAttemptBudgets(b *testing.B) {
	ctx := b.Context()
	for _, count := range []int{10, 50} {
		b.Run(fmt.Sprintf("attempts=%d", count), func(b *testing.B) {
			env := newNodeTestEnv(b)
			poolID, sysID := env.createSystem(b, domain.SystemOnline)
			sysID2 := env.createSystemInPool(b, domain.SystemOnline, poolID)
			systems := []string{sysID, sysID2}
			env.fake.Mu.Lock()
			for _, sid := range systems {
				sysKey, err := redisstore.PoolSystemKey(poolID, sid)
				if err != nil {
					env.fake.Mu.Unlock()
					b.Fatal(err)
				}
				env.fake.Hash(sysKey)["max_concurrency"] = fmt.Sprintf("%d", count)
			}
			env.fake.Mu.Unlock()

			reaped := make([]string, count)
			offersKeys := make([]string, len(systems))
			for i, sid := range systems {
				k, err := redisstore.PoolSystemOffersKey(poolID, sid)
				if err != nil {
					b.Fatal(err)
				}
				offersKeys[i] = k
			}

			for i := range count {
				sid := systems[i%len(systems)]
				attemptID := env.id(b, domain.KindAttempt)
				jobID := env.id(b, domain.KindJob)
				if _, err := env.store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
					PoolID:         poolID,
					SystemID:       sid,
					AttemptID:      attemptID,
					JobID:          jobID,
					HandoffMode:    domain.HandoffJITEphemeral,
					Isolation:      "moby-rootless",
					EstimatedUnits: 1,
					Resources:      domain.Resources{CPUMillis: 100, MemoryBytes: 100},
					AcceptTTL:      time.Second,
				}, redisstore.Pin{}); err != nil {
					b.Fatalf("OfferAttempt(%s): %v", attemptID, err)
				}
				reaped[i] = attemptID
			}

			nowMs := env.clock.Now().UnixMilli()
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				b.StopTimer()
				env.fake.Mu.Lock()
				for i, aid := range reaped {
					env.fake.ZSet(offersKeys[i%len(offersKeys)])[aid] = nowMs
				}
				env.fake.Mu.Unlock()
				b.StartTimer()

				if err := env.svc.releaseReapedAttemptBudgets(ctx, poolID, reaped); err != nil {
					b.Fatalf("releaseReapedAttemptBudgets: %v", err)
				}
			}
		})
	}
}
