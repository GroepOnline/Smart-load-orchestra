package ilbsim

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

func buildSampleReplayBundle(t *testing.T) ReplayBundle {
	t.Helper()
	records := []ReplayRecord{
		{
			SchemaVersion: ReplaySchemaVersion,
			Type:          ReplayTypeFleetSnapshot,
			Step:          0,
			TimestampMs:   1_000,
			Fleet: &ReplayFleetSnapshot{
				Pools: []ilb.PoolInput{
					{ID: "polp_01", Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}}},
				},
				Systems: []ilb.SystemInput{
					{
						ID:                 "sys_02",
						PoolID:             "polp_01",
						Tier:               1,
						Status:             ilb.StatusOnline,
						Resources:          ilb.Resources{CPUMillis: 4000, MemoryBytes: 8 << 30, DiskBytes: 100 << 30},
						MaxConcurrency:     4,
						SupportedIsolation: []string{"container"},
						HandoffModes:       []string{ilb.HandoffJITEphemeral},
						Capabilities:       []string{"docker"},
						PSI:                ilb.PSI{CPUAvg10: 25_000_000, MemoryAvg10: 30_000_000, IOAvg10: 10_000_000, AsOfMs: 1_000},
					},
					{
						ID:                 "sys_01",
						PoolID:             "polp_01",
						Tier:               1,
						Status:             ilb.StatusOnline,
						Resources:          ilb.Resources{CPUMillis: 4000, MemoryBytes: 8 << 30, DiskBytes: 100 << 30},
						MaxConcurrency:     4,
						SupportedIsolation: []string{"container"},
						HandoffModes:       []string{ilb.HandoffJITEphemeral},
						Capabilities:       []string{"docker"},
						PSI:                ilb.PSI{CPUAvg10: 20_000_000, MemoryAvg10: 25_000_000, IOAvg10: 10_000_000, AsOfMs: 1_000},
					},
				},
			},
		},
		{
			SchemaVersion: ReplaySchemaVersion,
			Type:          ReplayTypeOutcome,
			Step:          1,
			TimestampMs:   1_050,
			Outcome:       &ReplayOutcome{JobID: "job_01", SystemID: "sys_01", LatencyMs: 42, CostMicro: 420_000, Failed: false},
		},
		{
			SchemaVersion: ReplaySchemaVersion,
			Type:          ReplayTypeOutcome,
			Step:          2,
			TimestampMs:   1_150,
			Outcome:       &ReplayOutcome{JobID: "job_02", SystemID: "sys_02", LatencyMs: 180, CostMicro: 1_800_000, Failed: true},
		},
		{
			SchemaVersion: ReplaySchemaVersion,
			Type:          ReplayTypeJobArrival,
			Step:          1,
			TimestampMs:   1_100,
			Job: &ReplayJobArrival{
				Job: ilb.JobInput{
					ID:                "job_01",
					PoolID:            "polp_01",
					SourceClass:       "webhook",
					HandoffMode:       ilb.HandoffJITEphemeral,
					RequiredIsolation: "container",
					Resources:         ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30},
					EstimatedUnits:    100,
				},
				Rule: ilb.RuleInput{AllowedIsolation: []string{"container"}},
			},
		},
		{
			SchemaVersion: ReplaySchemaVersion,
			Type:          ReplayTypePSIObservation,
			Step:          2,
			TimestampMs:   1_200,
			PSI: &ReplayPSIObservation{
				SystemID: "sys_01",
				Status:   ilb.StatusOnline,
				PSI:      ilb.PSI{CPUAvg10: 95_000_000, MemoryAvg10: 30_000_000, IOAvg10: 10_000_000, AsOfMs: 1_200},
			},
		},
		{
			SchemaVersion: ReplaySchemaVersion,
			Type:          ReplayTypeJobArrival,
			Step:          2,
			TimestampMs:   1_200,
			Job: &ReplayJobArrival{
				Job: ilb.JobInput{
					ID:                "job_02",
					PoolID:            "polp_01",
					SourceClass:       "webhook",
					HandoffMode:       ilb.HandoffJITEphemeral,
					RequiredIsolation: "container",
					Resources:         ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30},
					EstimatedUnits:    100,
				},
				Rule: ilb.RuleInput{AllowedIsolation: []string{"container"}},
			},
		},
	}
	var buf bytes.Buffer
	for _, r := range records {
		raw, err := json.Marshal(r)
		if err != nil {
			t.Fatalf("marshal record: %v", err)
		}
		buf.Write(raw)
		buf.WriteByte('\n')
	}
	bundle, err := LoadReplayBundle(&buf)
	if err != nil {
		t.Fatalf("LoadReplayBundle: %v", err)
	}
	return bundle
}

func TestRunReplayDeterministicAndSafetyChecked(t *testing.T) {
	t.Parallel()
	bundle := buildSampleReplayBundle(t)
	pol := DefaultPolicy()

	res1, err := RunReplay(bundle, pol)
	if err != nil {
		t.Fatalf("RunReplay 1: %v", err)
	}
	res2, err := RunReplay(bundle, pol)
	if err != nil {
		t.Fatalf("RunReplay 2: %v", err)
	}
	if res1.Digest == "" || res1.Digest != res2.Digest {
		t.Fatalf("expected deterministic non-empty digest, got %q vs %q", res1.Digest, res2.Digest)
	}
	if len(res1.Violations) != 0 {
		t.Fatalf("unexpected violations: %v", res1.Violations)
	}
	if res1.Stats.Decisions != 2 {
		t.Fatalf("decisions=%d, want 2", res1.Stats.Decisions)
	}
	if res1.Stats.SafetyViolations() != 0 {
		t.Fatalf("safety violations=%d, want 0", res1.Stats.SafetyViolations())
	}
	if res1.Stats.Assigns["replay"]["sys_02"] != 1 {
		t.Fatalf("expected high-PSI sys_01 to be skipped at step 2, assigns=%v", res1.Stats.Assigns["replay"])
	}
}

func TestLoadReplayBundleFileAndValidationErrors(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "bundle.jsonl")
	bundle := buildSampleReplayBundle(t)
	var buf bytes.Buffer
	for _, rec := range bundle.Records {
		b, err := json.Marshal(rec)
		if err != nil {
			t.Fatal(err)
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadReplayBundleFile(path)
	if err != nil {
		t.Fatalf("LoadReplayBundleFile: %v", err)
	}
	if loaded.Name != path || len(loaded.Records) != len(bundle.Records) {
		t.Fatalf("unexpected loaded bundle: name=%q len=%d", loaded.Name, len(loaded.Records))
	}

	badCases := []string{
		"",
		`{"schema_version":"2.0","type":"fleet_snapshot"}`,
		`{"schema_version":"1.0","type":"unknown"}`,
		`{"schema_version":"1.0","type":"fleet_snapshot"}`,
		`{"schema_version":"1.0","type":"psi_observation"}`,
		`{"schema_version":"1.0","type":"job_arrival"}`,
		`{"schema_version":"1.0","type":"outcome"}`,
	}
	for _, tc := range badCases {
		if _, err := LoadReplayBundle(strings.NewReader(tc)); err == nil {
			t.Errorf("expected error for input %q", tc)
		}
	}
}
