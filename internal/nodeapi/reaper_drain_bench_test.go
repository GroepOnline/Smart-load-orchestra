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
	case "GET", "MGET", "HGET", "HMGET", "HGETALL", "EXISTS", "ZRANGE", "ZRANGEBYSCORE", "ZRANGEBYLEX", "ZSCORE", "ZCARD", "SCAN", "HSCAN", "ZSCAN":
		return true
	default:
		return false
	}
}

func seedBenchmarkOnlineSystems(tb testing.TB, env *nodeTestEnv, poolID string, count int) []string {
	tb.Helper()
	sysIDs := make([]string, count)
	for i := range count {
		sysIDs[i] = env.createSystemInPool(tb, domain.SystemOnline, poolID)
	}
	return sysIDs
}

func markBenchmarkSystemDraining(tb testing.TB, env *nodeTestEnv, poolID, sysID string, deadline time.Time) {
	tb.Helper()
	ctx := tb.Context()
	rawSys, rev, err := env.entities.Load(ctx, domain.KindSystem, sysID)
	if err != nil {
		tb.Fatalf("Load system %s: %v", sysID, err)
	}
	var sys domain.System
	if err := json.Unmarshal(rawSys, &sys); err != nil {
		tb.Fatalf("unmarshal system %s: %v", sysID, err)
	}
	sys.Status = domain.SystemDraining
	sys.DrainDeadlineAt = &deadline
	sys.Revision = rev + 1
	sys.UpdatedAt = env.clock.Now().UTC()
	updatedRaw, err := json.Marshal(sys)
	if err != nil {
		tb.Fatalf("marshal system %s: %v", sysID, err)
	}
	if _, err := env.entities.Save(ctx, domain.KindSystem, updatedRaw, rev); err != nil {
		tb.Fatalf("Save system %s: %v", sysID, err)
	}
	sysKey, err := redisstore.PoolSystemKey(poolID, sysID)
	if err != nil {
		tb.Fatalf("PoolSystemKey: %v", err)
	}
	env.fake.Mu.Lock()
	env.fake.Hash(sysKey)["status"] = string(domain.SystemDraining)
	env.fake.Mu.Unlock()
}

func BenchmarkReapDrainingSystemLeasesIdle(b *testing.B) {
	ctx := b.Context()
	for _, systemCount := range []int{10, 100, 500} {
		b.Run(fmt.Sprintf("systems=%d", systemCount), func(b *testing.B) {
			env := newNodeTestEnv(b)
			poolID := env.id(b, domain.KindPool)
			seedBenchmarkOnlineSystems(b, env, poolID, systemCount)
			if err := env.entities.BackfillControlPlaneSecondaryIndexes(ctx, 256); err != nil {
				b.Fatalf("BackfillControlPlaneSecondaryIndexes: %v", err)
			}

			var readCmds atomic.Int64
			env.fake.OnCommand = func(args []string) {
				if len(args) > 0 && isValkeyReadCommand(args[0]) {
					readCmds.Add(1)
				}
			}

			// Warm one tick before timing so any one-time readiness check is settled.
			if total, err := env.svc.reapDrainingSystemLeases(ctx); err != nil || total != 0 {
				b.Fatalf("warm reapDrainingSystemLeases=(%d, %v), want (0, nil)", total, err)
			}
			readCmds.Store(0)

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				total, err := env.svc.reapDrainingSystemLeases(ctx)
				if err != nil || total != 0 {
					b.Fatalf("reapDrainingSystemLeases=(%d, %v), want (0, nil)", total, err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(readCmds.Load())/float64(b.N), "read-cmds/op")
		})
	}
}

func seedBusyPoolActiveLeases(tb testing.TB, env *nodeTestEnv, poolID, healthySysID string, totalLeases int) {
	tb.Helper()
	leasesKey, err := redisstore.PoolLeasesKey(poolID)
	if err != nil {
		tb.Fatalf("PoolLeasesKey: %v", err)
	}
	futureExp := env.clock.Now().Add(time.Hour).UnixMilli()
	env.fake.Mu.Lock()
	defer env.fake.Mu.Unlock()
	z := env.fake.ZSet(leasesKey)
	for i := range totalLeases {
		aid := fmt.Sprintf("att_healthy_%06d", i)
		attKey, keyErr := redisstore.PoolAttemptKey(poolID, aid)
		if keyErr != nil {
			tb.Fatalf("PoolAttemptKey: %v", keyErr)
		}
		z[aid] = futureExp
		h := env.fake.Hash(attKey)
		h["state"] = "running"
		h["sys"] = healthySysID
		h["job"] = fmt.Sprintf("job_healthy_%06d", i)
		h["fence"] = "1"
		h["lease_exp"] = fmt.Sprintf("%d", futureExp)
	}
}

func seedDrainingSystemLeasesDirect(tb testing.TB, env *nodeTestEnv, poolID, sysID string, count int, futureExp int64) []string {
	tb.Helper()
	leasesKey, err := redisstore.PoolLeasesKey(poolID)
	if err != nil {
		tb.Fatalf("PoolLeasesKey: %v", err)
	}
	sysLeasesKey, err := redisstore.PoolSystemLeasesKey(poolID, sysID)
	if err != nil {
		tb.Fatalf("PoolSystemLeasesKey: %v", err)
	}
	aids := make([]string, count)
	env.fake.Mu.Lock()
	defer env.fake.Mu.Unlock()
	z := env.fake.ZSet(leasesKey)
	sz := env.fake.ZSet(sysLeasesKey)
	for i := range count {
		aid := fmt.Sprintf("att_drain_%s_%03d", sysID, i)
		attKey, keyErr := redisstore.PoolAttemptKey(poolID, aid)
		if keyErr != nil {
			tb.Fatalf("PoolAttemptKey: %v", keyErr)
		}
		z[aid] = futureExp
		sz[aid] = futureExp
		h := env.fake.Hash(attKey)
		h["state"] = "offered"
		h["sys"] = sysID
		h["job"] = fmt.Sprintf("job_drain_%s_%03d", sysID, i)
		h["fence"] = "1"
		h["lease_exp"] = fmt.Sprintf("%d", futureExp)
		h["revision"] = "1"
		h["capacity_reserved"] = "1"
		aids[i] = aid
	}
	return aids
}

func BenchmarkReapDrainingSystemLeasesBusyPool(b *testing.B) {
	ctx := b.Context()
	for _, poolLeases := range []int{100, 1000, 5000} {
		for _, drainingSystems := range []int{1, 5} {
			for _, heldLeases := range []int{0, 16} {
				name := fmt.Sprintf("pool_leases=%d/draining=%d/held=%d", poolLeases, drainingSystems, heldLeases)
				b.Run(name, func(b *testing.B) {
					env := newNodeTestEnv(b)
					env.svc.cfg.ReaperBatchSize = 32
					poolID, healthySys := env.createSystem(b, domain.SystemOnline)
					seedBusyPoolActiveLeases(b, env, poolID, healthySys, poolLeases)

					pastDeadline := env.clock.Now().Add(-time.Second)
					futureExp := env.clock.Now().Add(time.Hour).UnixMilli()
					drainingIDs := make([]string, drainingSystems)
					for i := range drainingSystems {
						sid := env.createSystemInPool(b, domain.SystemOnline, poolID)
						drainingIDs[i] = sid
						if heldLeases > 0 {
							seedDrainingSystemLeasesDirect(b, env, poolID, sid, heldLeases, futureExp)
						}
						markBenchmarkSystemDraining(b, env, poolID, sid, pastDeadline)
					}
					if err := env.entities.BackfillControlPlaneSecondaryIndexes(ctx, 256); err != nil {
						b.Fatalf("BackfillControlPlaneSecondaryIndexes: %v", err)
					}
					if _, err := env.entities.BackfillPoolSystemLeases(ctx, poolID, 256); err != nil {
						b.Fatalf("BackfillPoolSystemLeases: %v", err)
					}
					// Warm one tick so one-time readiness checks are settled before timing.
					if _, err := env.svc.reapDrainingSystemLeases(ctx); err != nil {
						b.Fatalf("warm reapDrainingSystemLeases: %v", err)
					}

					var readCmds atomic.Int64
					var counting atomic.Bool
					env.fake.OnCommand = func(args []string) {
						if counting.Load() && len(args) > 0 && isValkeyReadCommand(args[0]) {
							readCmds.Add(1)
						}
					}

					b.ReportAllocs()
					b.ResetTimer()
					for b.Loop() {
						if heldLeases > 0 {
							b.StopTimer()
							counting.Store(false)
							for _, sid := range drainingIDs {
								seedDrainingSystemLeasesDirect(b, env, poolID, sid, heldLeases, futureExp)
							}
							b.StartTimer()
						}
						counting.Store(true)
						total, err := env.svc.reapDrainingSystemLeases(ctx)
						counting.Store(false)
						if err != nil {
							b.Fatalf("reapDrainingSystemLeases: %v", err)
						}
						want := int64(drainingSystems * heldLeases)
						if total != want {
							b.Fatalf("reapDrainingSystemLeases total=%d, want %d", total, want)
						}
					}
					b.StopTimer()
					b.ReportMetric(float64(readCmds.Load())/float64(b.N), "read-cmds/op")
				})
			}
		}
	}
}
