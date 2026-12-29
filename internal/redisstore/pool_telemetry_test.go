package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

func TestHeartbeatWithPSIAndBatchTelemetryHydration(t *testing.T) {
	ctx := context.Background()
	fake := newFakeServer(t)
	clock := newTestClock()
	pin := NewStandalonePin(newClient(t, fake.addr))
	store, err := NewStore(pin, clock)
	if err != nil {
		t.Fatal(err)
	}
	entities, err := NewEntityStore(pin, clock, Pin{})
	if err != nil {
		t.Fatal(err)
	}

	const poolID = "pol_01JTESTPOOLTELEM0000000001"
	const sysA = "sys_01JTESTSYSTELEM00000000A"
	const sysB = "sys_01JTESTSYSTELEM00000000B"
	res := domain.Resources{CPUMillis: 4000, MemoryBytes: 4096}

	// Register sysA with live PSI and sysB without PSI (legacy runner).
	nowMs := clock.Now().UnixMilli()
	err = store.ProjectHeartbeatWithPSI(ctx, poolID, sysA, domain.SystemOnline, 2, res, &HeartbeatPSI{
		CPUAvg10Micro:    12_500_000,
		MemoryAvg10Micro: 4_000_000,
		IOAvg10Micro:     750_000,
		AsOfMs:           nowMs,
	}, Pin{})
	if err != nil {
		t.Fatalf("ProjectHeartbeatWithPSI(sysA): %v", err)
	}
	if err := store.ProjectHeartbeat(ctx, poolID, sysB, domain.SystemOnline, 4, res, Pin{}); err != nil {
		t.Fatalf("ProjectHeartbeat(sysB): %v", err)
	}

	// Out-of-range PSI must fail closed with ErrBadInput.
	err = store.ProjectHeartbeatWithPSI(ctx, poolID, sysA, domain.SystemOnline, 2, res, &HeartbeatPSI{
		CPUAvg10Micro:    100_000_001,
		MemoryAvg10Micro: 0,
		IOAvg10Micro:     0,
		AsOfMs:           nowMs,
	}, Pin{})
	if !errors.Is(err, ErrBadInput) {
		t.Fatalf("out-of-range PSI error=%v, want ErrBadInput", err)
	}

	// Simulate reserved slot counter and learning + http-burst telemetry.
	ctrKey, err := PoolCtrKey(poolID)
	if err != nil {
		t.Fatal(err)
	}
	c, err := pin.Cmdable(ctx, ctrKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.HSet(ctx, ctrKey, "reserved:"+sysA, "3").Err(); err != nil {
		t.Fatal(err)
	}

	gamma := ilb.Quantize(0.25)
	peakGamma := ilb.Quantize(0.10)
	if err := entities.RecordPoolSystemAssignment(ctx, poolID, sysA, "att_1", domain.HandoffHTTPBurst, gamma, peakGamma, nowMs-5_000); err != nil {
		t.Fatalf("RecordPoolSystemAssignment(att_1): %v", err)
	}
	// Idempotent replay of att_1 must not double-count assignments or burst starts.
	if err := entities.RecordPoolSystemAssignment(ctx, poolID, sysA, "att_1", domain.HandoffHTTPBurst, gamma, peakGamma, nowMs-5_000); err != nil {
		t.Fatalf("RecordPoolSystemAssignment(att_1 replay): %v", err)
	}
	// Stale burst start outside the 60s window must be pruned/excluded.
	if err := entities.RecordPoolSystemAssignment(ctx, poolID, sysA, "att_old", domain.HandoffHTTPBurst, gamma, peakGamma, nowMs-70_000); err != nil {
		t.Fatalf("RecordPoolSystemAssignment(att_old): %v", err)
	}
	// Non-burst assignment updates LearnState without adding a burst start.
	if err := entities.RecordPoolSystemAssignment(ctx, poolID, sysB, "att_b1", domain.HandoffJITEphemeral, gamma, peakGamma, nowMs-1_000); err != nil {
		t.Fatalf("RecordPoolSystemAssignment(sysB): %v", err)
	}

	// Fold an outcome using stored decay rates (passing 0, 0).
	if err := RecordPoolSystemOutcome(ctx, pin, poolID, sysA, "att_1", 250, 2_000_000, false, 0, 0, nowMs); err != nil {
		t.Fatalf("RecordPoolSystemOutcome(att_1): %v", err)
	}
	// Idempotent replay of outcome must be a no-op.
	if err := RecordPoolSystemOutcome(ctx, pin, poolID, sysA, "att_1", 9999, 99_000_000, true, 0, 0, nowMs); err != nil {
		t.Fatalf("RecordPoolSystemOutcome(att_1 replay): %v", err)
	}

	tel, err := entities.LoadPoolSystemsTelemetryBatch(ctx, poolID, []string{sysA, sysB}, nowMs)
	if err != nil {
		t.Fatalf("LoadPoolSystemsTelemetryBatch: %v", err)
	}
	if len(tel) != 2 {
		t.Fatalf("len(tel)=%d, want 2", len(tel))
	}

	gotA := tel[0]
	if gotA.InFlight != 3 {
		t.Fatalf("sysA.InFlight=%d, want 3", gotA.InFlight)
	}
	if gotA.AvailableSlots == nil || *gotA.AvailableSlots != 2 {
		t.Fatalf("sysA.AvailableSlots=%v, want 2", gotA.AvailableSlots)
	}
	if gotA.PSI.CPUAvg10 != 12_500_000 || gotA.PSI.MemoryAvg10 != 4_000_000 || gotA.PSI.IOAvg10 != 750_000 || gotA.PSI.AsOfMs != nowMs {
		t.Fatalf("sysA.PSI=%+v, want cpu=12500000 mem=4000000 io=750000 as_of=%d", gotA.PSI, nowMs)
	}
	if gotA.BurstStartsRecent != 1 {
		t.Fatalf("sysA.BurstStartsRecent=%d, want 1 (att_1 only, att_old outside 60s window)", gotA.BurstStartsRecent)
	}
	if gotA.Learn.AssignmentsMicro != 2_000_000 {
		t.Fatalf("sysA.Learn.AssignmentsMicro=%d, want 2000000", gotA.Learn.AssignmentsMicro)
	}
	if gotA.Learn.LatencyMicro <= 0 || gotA.Learn.ErrStreak != 0 {
		t.Fatalf("sysA.Learn=%+v, want positive LatencyMicro and ErrStreak=0", gotA.Learn)
	}

	gotB := tel[1]
	if gotB.AvailableSlots == nil || *gotB.AvailableSlots != 4 {
		t.Fatalf("sysB.AvailableSlots=%v, want 4", gotB.AvailableSlots)
	}
	if gotB.PSI.AsOfMs != 0 {
		t.Fatalf("sysB.PSI.AsOfMs=%d, want 0 for legacy runner without PSI", gotB.PSI.AsOfMs)
	}
	if gotB.BurstStartsRecent != 0 {
		t.Fatalf("sysB.BurstStartsRecent=%d, want 0 for jit-ephemeral handoff", gotB.BurstStartsRecent)
	}
	if gotB.Learn.AssignmentsMicro != 1_000_000 {
		t.Fatalf("sysB.Learn.AssignmentsMicro=%d, want 1000000", gotB.Learn.AssignmentsMicro)
	}
}

func TestPoolTelemetryCommandsCoveredByCanonicalACLs(t *testing.T) {
	rawACL, err := os.ReadFile("../../configs/valkey-acl.json")
	if err != nil {
		t.Fatalf("read canonical valkey-acl.json: %v", err)
	}
	var doc struct {
		Roles []struct {
			Name     string `json:"name"`
			Commands string `json:"commands"`
		} `json:"roles"`
	}
	if err := json.Unmarshal(rawACL, &doc); err != nil {
		t.Fatalf("parse valkey-acl.json: %v", err)
	}
	roleCmds := map[string]map[string]bool{}
	for _, r := range doc.Roles {
		cmds := map[string]bool{}
		for _, tok := range strings.Fields(r.Commands) {
			cmds[strings.Trim(tok, `"`)] = true
		}
		roleCmds[r.Name] = cmds
	}
	controlCmds := roleCmds["acl_control"]
	if len(controlCmds) == 0 {
		t.Fatal("acl_control role missing from configs/valkey-acl.json")
	}

	src, err := os.ReadFile("pool_telemetry.go")
	if err != nil {
		t.Fatalf("read pool_telemetry.go: %v", err)
	}
	cmdRE := regexp.MustCompile(`\b(?:c|pipe)\.(HMGet|HSet|HGet|HGetAll|HIncrBy|HDel|ZAdd|ZRem|ZCount|ZRange|ZRangeByScore|ZRemRangeByScore|ZScore|PExpire|Expire|Get|Set|Del|Exists)\(`)
	matches := cmdRE.FindAllStringSubmatch(string(src), -1)
	if len(matches) == 0 {
		t.Fatal("expected Redis command calls in pool_telemetry.go")
	}
	for _, m := range matches {
		cmd := "+" + strings.ToLower(m[1])
		if !controlCmds[cmd] {
			t.Errorf("pool_telemetry.go calls %s but acl_control lacks %q in configs/valkey-acl.json", m[1], cmd)
		}
	}
}
