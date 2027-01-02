package ilbreplay_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbreplay"
	"github.com/GroepOnline/Smart-load-orchestra/internal/replayschema"
)

func testPolicy() ilb.PolicyConfig {
	return ilb.PolicyConfig{
		EWMADecay:               0.85,
		PeakDecay:               0.95,
		UCB1Mu:                  0.7,
		DiscountGamma:           0.97,
		Weights:                 ilb.Weights{Fit: 0.5, Load: 0.5, Pressure: 1.2, Latency: 0.5, Health: 0.5, Cost: 1.2},
		PSILimits:               ilb.PSILimits{CPUAvg10: 80_000_000, MemoryAvg10: 85_000_000, IOAvg10: 90_000_000},
		MaxErrorStreak:          3,
		ErrorStreakCooldownMs:   3_000,
		LatencySaturationMs:     500,
		CostSaturationUnits:     1000,
		FitSaturation:           2,
		TierHysteresis:          0.05,
		TopKPerBudget:           2,
		MaxBurstStartsPerMinute: 60,
		SourceClassCaps:         map[string]int64{"cron": 4},
		MinEstimatedUnits:       1,
	}
}

func marshalRecords(t *testing.T, recs []replayschema.ReplayRecord) []byte {
	t.Helper()
	var buf bytes.Buffer
	for _, r := range recs {
		raw, err := json.Marshal(r)
		if err != nil {
			t.Fatalf("marshal record: %v", err)
		}
		buf.Write(raw)
		buf.WriteByte('\n')
	}
	return buf.Bytes()
}

func TestLoadBundleFileSortingValidationAnd8MiBCap(t *testing.T) {
	padCap := strings.Repeat("x", 5<<20)
	recs := []replayschema.ReplayRecord{
		{
			SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindOutcome, Sequence: 2, TimestampMs: 2_000,
			Outcome: &replayschema.ReplayOutcome{SystemID: "sys_1", LatencyMs: 50, Cost: 100},
		},
		{
			SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindSnapshot, Sequence: 1, TimestampMs: 1_000,
			Snapshot: &replayschema.ReplaySnapshot{
				Systems: []replayschema.ReplaySystem{{ID: "sys_1", PoolID: "pool_1", Tier: 1, Status: ilb.StatusOnline, Capabilities: []string{padCap}}},
			},
		},
	}
	raw := marshalRecords(t, recs)
	if len(raw) <= 4<<20 {
		t.Fatalf("expected payload > 4 MiB, got %d", len(raw))
	}
	path := filepath.Join(t.TempDir(), "bundle.jsonl")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	bundle, err := ilbreplay.LoadBundleFile(path)
	if err != nil {
		t.Fatalf("LoadBundleFile: %v", err)
	}
	if len(bundle.Records) != 2 || bundle.Records[0].Kind != replayschema.ReplayKindSnapshot {
		t.Fatalf("expected sorted records starting with snapshot, got %+v", bundle.Records)
	}
	if _, err := ilbreplay.LoadBundleFile(filepath.Join(t.TempDir(), "missing.jsonl")); err == nil {
		t.Fatal("expected error for missing bundle file")
	}
	for _, bad := range []string{
		"",
		"{not-json}\n",
		`{"schema_version":"9.9","kind":"snapshot","snapshot":{}}`,
		`{"schema_version":"1.0","kind":"snapshot"}`,
		`{"schema_version":"1.0","kind":"psi"}`,
		`{"schema_version":"1.0","kind":"job_arrival"}`,
		`{"schema_version":"1.0","kind":"outcome"}`,
		`{"schema_version":"1.0","kind":"weird"}`,
	} {
		if _, err := ilbreplay.LoadBundle(strings.NewReader(bad)); err == nil {
			t.Fatalf("expected error for invalid bundle line %q", bad)
		}
	}
}

func TestRunUnifiedReplaySemanticsAndFloorPSI(t *testing.T) {
	recs := []replayschema.ReplayRecord{
		{
			SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindSnapshot, Sequence: 1, TimestampMs: 1_000,
			Snapshot: &replayschema.ReplaySnapshot{
				Pools: []replayschema.ReplayPool{{ID: "pool_1", Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}}}},
				Systems: []replayschema.ReplaySystem{
					{
						ID: "sys_a", PoolID: "pool_1", Tier: 1, Status: ilb.StatusOnline,
						Resources: ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30}, MaxConcurrency: 4,
						SupportedIsolation: []string{"container"}, HandoffModes: []string{ilb.HandoffJITEphemeral},
						PSI: ilb.PSI{CPUAvg10: 50_000_000, AsOfMs: 1_000},
					},
					{
						ID: "sys_b", PoolID: "pool_1", Tier: 1, Status: ilb.StatusOnline,
						Resources: ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30}, MaxConcurrency: 4,
						SupportedIsolation: []string{"container"}, HandoffModes: []string{ilb.HandoffJITEphemeral},
						PSI: ilb.PSI{CPUAvg10: 65_000_000, AsOfMs: 1_000},
					},
				},
			},
		},
		{
			SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindJobArrival, Sequence: 2, TimestampMs: 1_100,
			JobArrival: &replayschema.ReplayJobArrival{
				Job: ilb.JobInput{
					ID: "job_ok", PoolID: "pool_1", SourceClass: "webhook", HandoffMode: ilb.HandoffJITEphemeral,
					RequiredIsolation: "container", Resources: ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30}, EstimatedUnits: 100,
				},
				Rule: ilb.RuleInput{AllowedIsolation: []string{"container"}},
			},
		},
		{
			SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindOutcome, Sequence: 3, TimestampMs: 1_150,
			Outcome: &replayschema.ReplayOutcome{JobID: "job_ok", SystemID: "sys_b", LatencyMs: 100, Cost: 50, Failed: false},
		},
		{
			SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindJobArrival, Sequence: 4, TimestampMs: 1_200,
			JobArrival: &replayschema.ReplayJobArrival{
				Job: ilb.JobInput{
					ID: "job_missing_pool", PoolID: "pool_unknown", SourceClass: "webhook", HandoffMode: ilb.HandoffJITEphemeral,
					RequiredIsolation: "container", Resources: ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30}, EstimatedUnits: 100,
				},
				Rule: ilb.RuleInput{AllowedIsolation: []string{"container"}},
			},
		},
		// Future outcome for sys_a must not leak back to job_ok.
		{
			SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindOutcome, Sequence: 5, TimestampMs: 2_000,
			Outcome: &replayschema.ReplayOutcome{SystemID: "sys_a", LatencyMs: 900, Cost: 50, Failed: false},
		},
	}
	bundle, err := ilbreplay.LoadBundle(bytes.NewReader(marshalRecords(t, recs)))
	if err != nil {
		t.Fatalf("LoadBundle: %v", err)
	}
	pol := testPolicy()

	noDigest, err := ilbreplay.Run(pol, bundle, ilbreplay.RunOptions{})
	if err != nil {
		t.Fatalf("Run without digest: %v", err)
	}
	withDigest, err := ilbreplay.Run(pol, bundle, ilbreplay.RunOptions{ComputeDigest: true})
	if err != nil {
		t.Fatalf("Run with digest: %v", err)
	}
	if noDigest.Digest != "" || withDigest.Digest == "" {
		t.Fatalf("digest mismatch: noDigest=%q withDigest=%q", noDigest.Digest, withDigest.Digest)
	}
	if withDigest.Decisions != 1 || withDigest.DeadSelectors != 1 || withDigest.DegradedRatio != 0.5 {
		t.Fatalf("unexpected counts/degraded ratio: %+v", withDigest)
	}
	if withDigest.Outcomes.MeanLatencyMs != 500 || withDigest.OfflineAssigns != 0 || withDigest.PSIAssigns != 0 {
		t.Fatalf("unexpected outcomes/safety: %+v", withDigest)
	}

	// Optional floor PSI limit triggers PSI safety accounting even when policy allows 80M.
	floorRes, err := ilbreplay.Run(pol, bundle, ilbreplay.RunOptions{
		FloorPSILimits: ilb.PSILimits{CPUAvg10: 40_000_000},
	})
	if err != nil {
		t.Fatalf("Run with floor PSI: %v", err)
	}
	if floorRes.PSIAssigns != 1 || floorRes.OfflineAssigns != 0 || len(floorRes.Violations) != 1 {
		t.Fatalf("expected 1 floor PSI violation, got %+v", floorRes)
	}
}
