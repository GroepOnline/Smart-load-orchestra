package ilbsim

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbreplay"
)

func buildTestReplayJSONL(t *testing.T) string {
	t.Helper()
	records := []ReplayRecord{
		{
			SchemaVersion: ReplaySchemaVersion,
			Kind:          ReplayKindSnapshot,
			Sequence:      1,
			TimestampMs:   1_000,
			Snapshot: &ReplaySnapshot{
				Pools: []ReplayPool{
					{ID: "pool_alpha", Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}}},
				},
				Systems: []ReplaySystem{
					{
						ID:                 "sys_a",
						PoolID:             "pool_alpha",
						Tier:               1,
						Status:             ilb.StatusOnline,
						Resources:          ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30, DiskBytes: 100 << 30},
						MaxConcurrency:     4,
						SupportedIsolation: []string{"container"},
						HandoffModes:       []string{ilb.HandoffJITEphemeral},
						PSI:                ilb.PSI{CPUAvg10: 20_000_000, MemoryAvg10: 25_000_000, IOAvg10: 10_000_000, AsOfMs: 1_000},
					},
					{
						ID:                 "sys_b",
						PoolID:             "pool_alpha",
						Tier:               1,
						Status:             ilb.StatusOnline,
						Resources:          ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30, DiskBytes: 100 << 30},
						MaxConcurrency:     4,
						SupportedIsolation: []string{"container"},
						HandoffModes:       []string{ilb.HandoffJITEphemeral},
						PSI:                ilb.PSI{CPUAvg10: 25_000_000, MemoryAvg10: 30_000_000, IOAvg10: 10_000_000, AsOfMs: 1_000},
					},
				},
			},
		},
		{
			SchemaVersion: ReplaySchemaVersion,
			Kind:          ReplayKindJobArrival,
			Sequence:      2,
			TimestampMs:   1_100,
			JobArrival: &ReplayJobArrival{
				Job: ilb.JobInput{
					ID:                "job_1",
					PoolID:            "pool_alpha",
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
			Kind:          ReplayKindOutcome,
			Sequence:      3,
			TimestampMs:   1_200,
			Outcome: &ReplayOutcome{
				JobID:     "job_1",
				SystemID:  "sys_a",
				LatencyMs: 65,
				Cost:      650_000,
				Failed:    false,
			},
		},
		{
			SchemaVersion: ReplaySchemaVersion,
			Kind:          ReplayKindPSI,
			Sequence:      4,
			TimestampMs:   1_300,
			PSI: &ReplayPSIObservation{
				SystemID:    "sys_a",
				CPUAvg10:    95_000_000,
				MemoryAvg10: 40_000_000,
				IOAvg10:     10_000_000,
				AsOfMs:      1_300,
			},
		},
		{
			SchemaVersion: ReplaySchemaVersion,
			Kind:          ReplayKindJobArrival,
			Sequence:      5,
			TimestampMs:   1_400,
			JobArrival: &ReplayJobArrival{
				Job: ilb.JobInput{
					ID:                "job_2",
					PoolID:            "pool_alpha",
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
			Kind:          ReplayKindOutcome,
			Sequence:      6,
			TimestampMs:   1_500,
			Outcome: &ReplayOutcome{
				JobID:     "job_2",
				SystemID:  "sys_b",
				LatencyMs: 80,
				Cost:      800_000,
				Failed:    false,
			},
		},
	}
	var buf bytes.Buffer
	for _, rec := range records {
		line, err := json.Marshal(rec)
		if err != nil {
			t.Fatalf("marshal replay record: %v", err)
		}
		buf.Write(line)
		buf.WriteByte('\n')
	}
	return buf.String()
}

func TestRunReplayDeterministicAndSafetyChecked(t *testing.T) {
	raw := buildTestReplayJSONL(t)
	bundle, err := ilbreplay.LoadBundle(strings.NewReader(raw))
	if err != nil {
		t.Fatalf("ilbreplay.LoadBundle: %v", err)
	}
	pol := DefaultPolicy()
	res1, err := RunReplay(pol, bundle)
	if err != nil {
		t.Fatalf("RunReplay 1: %v", err)
	}
	res2, err := RunReplay(pol, bundle)
	if err != nil {
		t.Fatalf("RunReplay 2: %v", err)
	}
	if res1.Digest == "" || res1.Digest != res2.Digest {
		t.Fatalf("expected deterministic digest, got %q vs %q", res1.Digest, res2.Digest)
	}
	if res1.Decisions != 2 {
		t.Fatalf("Decisions=%d, want 2", res1.Decisions)
	}
	if res1.SafetyViolations() != 0 {
		t.Fatalf("SafetyViolations=%d, want 0 (violations=%v)", res1.SafetyViolations(), res1.Violations)
	}
	if res1.Outcomes.Count != 2 || res1.Outcomes.MeanLatencyMs <= 0 {
		t.Fatalf("unexpected outcomes: %+v", res1.Outcomes)
	}
}

func TestLoadReplayBundleFileAndValidationErrors(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bundle.jsonl")
	if err := os.WriteFile(path, []byte(buildTestReplayJSONL(t)), 0o600); err != nil {
		t.Fatalf("write bundle: %v", err)
	}
	bundle, err := LoadReplayBundleFile(path)
	if err != nil {
		t.Fatalf("LoadReplayBundleFile: %v", err)
	}
	if len(bundle.Records) != 6 {
		t.Fatalf("records=%d, want 6", len(bundle.Records))
	}

	badCases := []struct {
		name  string
		input string
	}{
		{"empty", "\n  \n"},
		{"bad_json", "{not-json}\n"},
		{"bad_version", `{"schema_version":"2.0","kind":"snapshot","snapshot":{}}` + "\n"},
		{"missing_snapshot", `{"schema_version":"1.0","kind":"snapshot"}` + "\n"},
		{"missing_psi_sys", `{"schema_version":"1.0","kind":"psi","psi":{}}` + "\n"},
		{"missing_job", `{"schema_version":"1.0","kind":"job_arrival","job_arrival":{}}` + "\n"},
		{"missing_outcome", `{"schema_version":"1.0","kind":"outcome","outcome":{}}` + "\n"},
		{"unknown_kind", `{"schema_version":"1.0","kind":"weird"}` + "\n"},
	}
	for _, tc := range badCases {
		if _, err := ilbreplay.LoadBundle(strings.NewReader(tc.input)); err == nil {
			t.Errorf("case %s: expected error, got nil", tc.name)
		}
	}
}
