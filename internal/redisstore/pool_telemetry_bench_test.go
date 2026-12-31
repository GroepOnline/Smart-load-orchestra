package redisstore

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

func (f *fakeServer) execExtraLocked(args []string) any {
	if strings.EqualFold(args[0], "ZCOUNT") {
		if len(args) != 4 {
			return errReply("ERR wrong number of arguments for 'zcount' command")
		}
		return f.zcount(args)
	}
	return errReply("ERR unknown command '" + args[0] + "'")
}

func (f *fakeServer) zcount(args []string) int64 {
	minVal, minExcl := parseScoreBound(args[2])
	maxVal, maxExcl := parseScoreBound(args[3])
	var count int64
	for _, s := range f.zsets[args[1]] {
		fs := float64(s)
		if (minExcl && fs <= minVal) || (!minExcl && fs < minVal) {
			continue
		}
		if (maxExcl && fs >= maxVal) || (!maxExcl && fs > maxVal) {
			continue
		}
		count++
	}
	return count
}

func seedPoolTelemetryBenchFixture(
	tb testing.TB,
	numSystems, burstStartsPerSystem int,
) (*EntityStore, string, []string, int64) {
	tb.Helper()
	ctx := context.Background()
	fake := newFakeServerTB(tb)
	clock := newTestClock()
	client := redis.NewClient(&redis.Options{Addr: fake.addr, MaxRetries: -1})
	tb.Cleanup(func() { _ = client.Close() })
	pin := NewStandalonePin(client)
	store, err := NewStore(pin, clock)
	if err != nil {
		tb.Fatal(err)
	}
	entities, err := NewEntityStore(pin, clock, Pin{})
	if err != nil {
		tb.Fatal(err)
	}

	const poolID = "pol_01JTELEMBENCHPOOL000000001"
	nowMs := clock.Now().UnixMilli()
	res := domain.Resources{CPUMillis: 4000, MemoryBytes: 4096}
	ctrKey, err := PoolCtrKey(poolID)
	if err != nil {
		tb.Fatal(err)
	}
	c, err := pin.Cmdable(ctx, ctrKey)
	if err != nil {
		tb.Fatal(err)
	}

	sysIDs := make([]string, numSystems)
	for i := range numSystems {
		sid := fmt.Sprintf("sys_01JTELEMBENCH%013d", i)
		sysIDs[i] = sid
		if err := store.ProjectHeartbeatWithPSI(ctx, poolID, sid, domain.SystemOnline, 4, res, &HeartbeatPSI{
			CPUAvg10Micro:    5_000_000 + int64(i)*10_000,
			MemoryAvg10Micro: 2_000_000,
			IOAvg10Micro:     500_000,
			AsOfMs:           nowMs,
		}, Pin{}); err != nil {
			tb.Fatalf("ProjectHeartbeatWithPSI(%s): %v", sid, err)
		}
		if err := c.HSet(ctx, ctrKey, "reserved:"+sid, strconv.Itoa(i%4)).Err(); err != nil {
			tb.Fatalf("HSet reserved(%s): %v", sid, err)
		}
		if burstStartsPerSystem > 0 {
			burstKey, keyErr := PoolSystemBurstStartsKey(poolID, sid)
			if keyErr != nil {
				tb.Fatal(keyErr)
			}
			members := make([]redis.Z, burstStartsPerSystem)
			for j := range burstStartsPerSystem {
				members[j] = redis.Z{
					Score:  float64(nowMs - int64((j%50)*1000) - 100),
					Member: fmt.Sprintf("att_01JBURST%06d%010d", i, j),
				}
			}
			if err := c.ZAdd(ctx, burstKey, members...).Err(); err != nil {
				tb.Fatalf("ZAdd burst starts(%s): %v", sid, err)
			}
		}
	}
	return entities, poolID, sysIDs, nowMs
}

func BenchmarkLoadPoolSystemsTelemetryBatch(b *testing.B) {
	cases := []struct {
		name        string
		systems     int
		burstPerSys int
	}{
		{name: "64Sys_0Burst", systems: 64, burstPerSys: 0},
		{name: "64Sys_50Burst", systems: 64, burstPerSys: 50},
		{name: "128Sys_100Burst", systems: 128, burstPerSys: 100},
	}
	ctx := context.Background()
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			entities, poolID, sysIDs, nowMs := seedPoolTelemetryBenchFixture(b, tc.systems, tc.burstPerSys)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				got, err := entities.LoadPoolSystemsTelemetryBatch(ctx, poolID, sysIDs, nowMs)
				if err != nil {
					b.Fatalf("LoadPoolSystemsTelemetryBatch: %v", err)
				}
				if len(got) != tc.systems || got[0].BurstStartsRecent != int64(tc.burstPerSys) {
					b.Fatalf("unexpected telemetry len=%d burst=%d", len(got), got[0].BurstStartsRecent)
				}
			}
		})
	}
}

func BenchmarkRecordPoolSystemAssignment(b *testing.B) {
	modes := []struct {
		name string
		mode domain.HandoffMode
	}{
		{name: "JIT", mode: domain.HandoffJITEphemeral},
		{name: "HTTPBurst", mode: domain.HandoffHTTPBurst},
	}
	ctx := context.Background()
	gamma := ilb.Quantize(0.25)
	peakGamma := ilb.Quantize(0.10)
	for _, tc := range modes {
		b.Run(tc.name, func(b *testing.B) {
			entities, poolID, sysIDs, nowMs := seedPoolTelemetryBenchFixture(b, 1, 0)
			sid := sysIDs[0]
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				attID := fmt.Sprintf("att_01JASSIGN%015d", i)
				if err := entities.RecordPoolSystemAssignment(ctx, poolID, sid, attID, tc.mode, gamma, peakGamma, nowMs+int64(i)); err != nil {
					b.Fatalf("RecordPoolSystemAssignment: %v", err)
				}
			}
		})
	}
}

func TestLoadPoolSystemsTelemetryBatchBurstWindowBoundariesAndMultiChunk(t *testing.T) {
	ctx := context.Background()
	const numSystems = maxJobBatchLoadChunk + 5
	entities, poolID, sysIDs, nowMs := seedPoolTelemetryBenchFixture(t, numSystems, 0)

	// Seed exact boundary scores on sysIDs[0]:
	// - cutoff - 1 (excluded)
	// - cutoff     (excluded because minBurstScore is exclusive "(" + cutoff)
	// - cutoff + 1 (included)
	// - nowMs      (included)
	burstKey, err := PoolSystemBurstStartsKey(poolID, sysIDs[0])
	if err != nil {
		t.Fatal(err)
	}
	c, err := entities.pin.Cmdable(ctx, burstKey)
	if err != nil {
		t.Fatal(err)
	}
	cutoff := nowMs - burstWindowMs
	if err := c.ZAdd(ctx, burstKey,
		redis.Z{Score: float64(cutoff - 1), Member: "att_before"},
		redis.Z{Score: float64(cutoff), Member: "att_exact_cutoff"},
		redis.Z{Score: float64(cutoff + 1), Member: "att_after_cutoff"},
		redis.Z{Score: float64(nowMs), Member: "att_now"},
	).Err(); err != nil {
		t.Fatal(err)
	}

	got, err := entities.LoadPoolSystemsTelemetryBatch(ctx, poolID, sysIDs, nowMs)
	if err != nil {
		t.Fatalf("LoadPoolSystemsTelemetryBatch multi-chunk: %v", err)
	}
	if len(got) != numSystems {
		t.Fatalf("len(got)=%d, want %d", len(got), numSystems)
	}
	if got[0].BurstStartsRecent != 2 {
		t.Fatalf("sys[0].BurstStartsRecent=%d, want 2 (exclusive cutoff)", got[0].BurstStartsRecent)
	}
	if got[numSystems-1].BurstStartsRecent != 0 {
		t.Fatalf("last sys BurstStartsRecent=%d, want 0", got[numSystems-1].BurstStartsRecent)
	}
	if got[numSystems-1].InFlight != int64((numSystems-1)%4) {
		t.Fatalf("last sys InFlight=%d, want %d", got[numSystems-1].InFlight, (numSystems-1)%4)
	}
}

func TestLoadPoolSystemsTelemetryBatchValidation(t *testing.T) {
	ctx := context.Background()
	entities, poolID, _, nowMs := seedPoolTelemetryBenchFixture(t, 1, 0)

	got, err := entities.LoadPoolSystemsTelemetryBatch(ctx, poolID, nil, nowMs)
	if err != nil || got != nil {
		t.Fatalf("empty systemIDs got=(%v, %v), want (nil, nil)", got, err)
	}
	if _, err := entities.LoadPoolSystemsTelemetryBatch(ctx, "bad{pool", []string{"sys_1"}, nowMs); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad poolID err=%v, want ErrBadInput", err)
	}
	if _, err := entities.LoadPoolSystemsTelemetryBatch(ctx, poolID, []string{"bad{sys"}, nowMs); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad sysID err=%v, want ErrBadInput", err)
	}
}

func TestRecordPoolSystemAssignmentPreservesOutcomeLearnFields(t *testing.T) {
	ctx := context.Background()
	entities, poolID, sysIDs, nowMs := seedPoolTelemetryBenchFixture(t, 1, 0)
	sid := sysIDs[0]
	gamma := ilb.Quantize(0.25)
	peakGamma := ilb.Quantize(0.10)

	if err := entities.RecordPoolSystemAssignment(ctx, poolID, sid, "att_1", domain.HandoffJITEphemeral, gamma, peakGamma, nowMs); err != nil {
		t.Fatalf("RecordPoolSystemAssignment(att_1): %v", err)
	}
	if err := RecordPoolSystemOutcome(ctx, entities.pin, poolID, sid, "att_1", 180, 1_500_000, true, 0, 0, nowMs+500); err != nil {
		t.Fatalf("RecordPoolSystemOutcome(att_1): %v", err)
	}
	// Second assignment must advance AssignmentsMicro without disturbing outcome EWMA/ErrStreak.
	if err := entities.RecordPoolSystemAssignment(ctx, poolID, sid, "att_2", domain.HandoffHTTPBurst, gamma, peakGamma, nowMs+1000); err != nil {
		t.Fatalf("RecordPoolSystemAssignment(att_2): %v", err)
	}
	tel, err := entities.LoadPoolSystemsTelemetryBatch(ctx, poolID, []string{sid}, nowMs+1500)
	if err != nil {
		t.Fatalf("LoadPoolSystemsTelemetryBatch: %v", err)
	}
	if tel[0].Learn.AssignmentsMicro != 2_000_000 {
		t.Fatalf("AssignmentsMicro=%d, want 2000000", tel[0].Learn.AssignmentsMicro)
	}
	if !tel[0].Learn.HasOutcome || tel[0].Learn.ErrStreak != 1 || tel[0].Learn.LatencyMicro <= 0 {
		t.Fatalf("outcome fields clobbered: %+v", tel[0].Learn)
	}
	if tel[0].BurstStartsRecent != 1 {
		t.Fatalf("BurstStartsRecent=%d, want 1", tel[0].BurstStartsRecent)
	}
}
