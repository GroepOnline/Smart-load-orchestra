package nodeapi

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func isValkeyReadCommand(cmd string) bool {
	switch strings.ToUpper(cmd) {
	case "GET", "MGET", "HGET", "HMGET", "HGETALL", "ZRANGE", "ZRANGEBYSCORE", "ZRANGEBYLEX", "ZSCORE", "ZCARD", "ZSCAN", "SCAN":
		return true
	default:
		return false
	}
}

func attachValkeyReadCounter(env *nodeTestEnv) *atomic.Int64 {
	var count atomic.Int64
	env.fake.Mu.Lock()
	env.fake.OnCommand = func(args []string) {
		if len(args) > 0 && isValkeyReadCommand(args[0]) {
			count.Add(1)
		}
	}
	env.fake.Mu.Unlock()
	return &count
}

func seedOnlineSystemsForDrainBench(tb testing.TB, env *nodeTestEnv, poolID string, count int) {
	tb.Helper()
	ctx := tb.Context()
	now := env.clock.Now().UTC()
	for i := range count {
		sysID := env.id(tb, domain.KindSystem)
		sys := domain.System{
			ID:             sysID,
			SchemaVersion:  domain.SchemaV1,
			Revision:       1,
			CreatedAt:      now,
			UpdatedAt:      now,
			AdapterTypeID:  "adt_bench",
			PoolID:         poolID,
			Tier:           1,
			Status:         domain.SystemOnline,
			MaxConcurrency: 64,
			Resources:      domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
			HandoffModes:   []domain.HandoffMode{domain.HandoffJITEphemeral},
		}
		raw, err := json.Marshal(sys)
		if err != nil {
			tb.Fatalf("marshal system %d: %v", i, err)
		}
		if err := env.entities.Create(ctx, domain.KindSystem, raw); err != nil {
			tb.Fatalf("create system %d: %v", i, err)
		}
	}
}

func BenchmarkReapDrainingSystemLeasesIdle(b *testing.B) {
	ctx := b.Context()
	for _, systemCount := range []int{10, 100, 500} {
		b.Run(fmt.Sprintf("S=%d", systemCount), func(b *testing.B) {
			env := newNodeTestEnv(b)
			poolID := env.id(b, domain.KindPool)
			seedOnlineSystemsForDrainBench(b, env, poolID, systemCount)
			if err := env.entities.BackfillControlPlaneSecondaryIndexes(ctx, 256); err != nil {
				b.Fatalf("BackfillControlPlaneSecondaryIndexes: %v", err)
			}
			// Warm any one-time readiness checks outside the timed loop.
			if total, err := env.svc.reapDrainingSystemLeases(ctx); err != nil || total != 0 {
				b.Fatalf("warmup reapDrainingSystemLeases=(%d, %v), want (0, nil)", total, err)
			}

			reads := attachValkeyReadCounter(env)
			reads.Store(0)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				total, err := env.svc.reapDrainingSystemLeases(ctx)
				if err != nil || total != 0 {
					b.Fatalf("reapDrainingSystemLeases=(%d, %v), want (0, nil)", total, err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(reads.Load())/float64(b.N), "valkey-reads/op")
		})
	}
}

func seedBusyPoolLeasesForDrainBench(tb testing.TB, env *nodeTestEnv, poolID string, totalLeases int, drainingSystems []string, leasesPerDraining int) {
	tb.Helper()
	leasesKey, err := redisstore.PoolLeasesKey(poolID)
	if err != nil {
		tb.Fatal(err)
	}
	futureExp := env.clock.Now().Add(time.Hour).UnixMilli()
	healthySysID := env.id(tb, domain.KindSystem)

	env.fake.Mu.Lock()
	defer env.fake.Mu.Unlock()
	zLeases := env.fake.ZSet(leasesKey)
	for i := range totalLeases {
		aid := fmt.Sprintf("att_healthy_%05d", i)
		attKey, keyErr := redisstore.PoolAttemptKey(poolID, aid)
		if keyErr != nil {
			tb.Fatal(keyErr)
		}
		h := env.fake.Hash(attKey)
		h["state"] = string(domain.AttemptRunning)
		h["sys"] = healthySysID
		h["fence"] = "1"
		h["lease_exp"] = fmt.Sprintf("%d", futureExp)
		zLeases[aid] = futureExp
	}
	for dIdx, sid := range drainingSystems {
		sysKey, keyErr := redisstore.PoolSystemKey(poolID, sid)
		if keyErr != nil {
			tb.Fatal(keyErr)
		}
		env.fake.Hash(sysKey)["status"] = string(domain.SystemDraining)
		for lIdx := range leasesPerDraining {
			aid := fmt.Sprintf("att_drain_%02d_%03d", dIdx, lIdx)
			attKey, keyErr := redisstore.PoolAttemptKey(poolID, aid)
			if keyErr != nil {
				tb.Fatal(keyErr)
			}
			h := env.fake.Hash(attKey)
			h["state"] = string(domain.AttemptRunning)
			h["sys"] = sid
			h["job"] = fmt.Sprintf("job_drain_%02d_%03d", dIdx, lIdx)
			h["fence"] = "1"
			h["lease_exp"] = fmt.Sprintf("%d", futureExp)
			zLeases[aid] = futureExp
		}
	}
}

func resetDrainingLeasesForIter(tb testing.TB, env *nodeTestEnv, poolID string, drainingSystems []string, leasesPerDraining int) {
	tb.Helper()
	leasesKey, err := redisstore.PoolLeasesKey(poolID)
	if err != nil {
		tb.Fatal(err)
	}
	futureExp := env.clock.Now().Add(time.Hour).UnixMilli()
	env.fake.Mu.Lock()
	defer env.fake.Mu.Unlock()
	zLeases := env.fake.ZSet(leasesKey)
	for dIdx, sid := range drainingSystems {
		sysLeasesKey := fmt.Sprintf("{pool:%s}:sys:%s:leases", poolID, sid)
		zSysLeases := env.fake.ZSet(sysLeasesKey)
		for lIdx := range leasesPerDraining {
			aid := fmt.Sprintf("att_drain_%02d_%03d", dIdx, lIdx)
			attKey := fmt.Sprintf("{pool:%s}:att:%s", poolID, aid)
			h := env.fake.Hash(attKey)
			h["state"] = string(domain.AttemptRunning)
			h["sys"] = sid
			h["fence"] = "1"
			h["lease_exp"] = fmt.Sprintf("%d", futureExp)
			delete(h, "drain_reaped")
			zLeases[aid] = futureExp
			zSysLeases[aid] = futureExp
		}
	}
}

func BenchmarkReapDrainingSystemLeasesBusyPool(b *testing.B) {
	ctx := b.Context()
	for _, poolLeases := range []int{100, 1000, 5000} {
		for _, drainingCount := range []int{1, 5} {
			for _, heldLeases := range []int{0, 16} {
				name := fmt.Sprintf("M=%d/D=%d/held=%d", poolLeases, drainingCount, heldLeases)
				b.Run(name, func(b *testing.B) {
					env := newNodeTestEnv(b)
					env.svc.cfg.ReaperBatchSize = 32
					poolID := env.id(b, domain.KindPool)
					now := env.clock.Now().UTC()
					poolRaw, err := json.Marshal(domain.Pool{
						ID:            poolID,
						SchemaVersion: domain.SchemaV1,
						Revision:      1,
						CreatedAt:     now,
						UpdatedAt:     now,
						Name:          "bench-busy-pool",
						Tiers:         []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
					})
					if err != nil {
						b.Fatal(err)
					}
					if err := env.entities.Create(ctx, domain.KindPool, poolRaw); err != nil {
						b.Fatal(err)
					}

					pastDeadline := now.Add(-time.Second)
					drainingIDs := make([]string, drainingCount)
					for i := range drainingCount {
						sid := env.id(b, domain.KindSystem)
						drainingIDs[i] = sid
						sys := domain.System{
							ID:              sid,
							SchemaVersion:   domain.SchemaV1,
							Revision:        1,
							CreatedAt:       now,
							UpdatedAt:       now,
							AdapterTypeID:   "adt_bench",
							PoolID:          poolID,
							Tier:            1,
							Status:          domain.SystemDraining,
							DrainDeadlineAt: &pastDeadline,
							MaxConcurrency:  64,
							Resources:       domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
							HandoffModes:    []domain.HandoffMode{domain.HandoffJITEphemeral},
						}
						raw, mErr := json.Marshal(sys)
						if mErr != nil {
							b.Fatal(mErr)
						}
						if cErr := env.entities.Create(ctx, domain.KindSystem, raw); cErr != nil {
							b.Fatal(cErr)
						}
					}

					seedBusyPoolLeasesForDrainBench(b, env, poolID, poolLeases, drainingIDs, heldLeases)
					if err := env.entities.BackfillControlPlaneSecondaryIndexes(ctx, 256); err != nil {
						b.Fatalf("BackfillControlPlaneSecondaryIndexes: %v", err)
					}

					reads := attachValkeyReadCounter(env)
					b.ReportAllocs()
					b.ResetTimer()
					for b.Loop() {
						if heldLeases > 0 {
							b.StopTimer()
							resetDrainingLeasesForIter(b, env, poolID, drainingIDs, heldLeases)
							b.StartTimer()
						}
						for _, sid := range drainingIDs {
							reaped, rErr := env.store.ReapDrainingSystemLeases(ctx, poolID, sid, env.svc.cfg.ReaperBatchSize, env.svc.cfg.WritePin)
							if rErr != nil {
								b.Fatalf("ReapDrainingSystemLeases(%s): %v", sid, rErr)
							}
							if len(reaped) != heldLeases {
								b.Fatalf("reaped=%d, want %d", len(reaped), heldLeases)
							}
						}
					}
					b.StopTimer()
					b.ReportMetric(float64(reads.Load())/float64(b.N), "valkey-reads/op")
				})
			}
		}
	}
}
