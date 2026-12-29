package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

func TestSubmitShadowPolicyFetchesETagAndStages(t *testing.T) {
	t.Parallel()

	var gotMethod, gotPath, gotQuery, gotIfMatch, gotAuth string
	var gotReq controlsvc.StageShadowILBPolicyRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/policy/ilb":
			w.Header().Set("ETag", `"rev-7"`)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(controlsvc.ILBPolicyStatus{PolicyRevision: 7})
		case r.Method == http.MethodPut && r.URL.Path == "/v1/control/policy/ilb/shadow":
			gotMethod = r.Method
			gotPath = r.URL.Path
			gotQuery = r.URL.RawQuery
			gotIfMatch = r.Header.Get("If-Match")
			gotAuth = r.Header.Get("Authorization")
			if err := json.NewDecoder(r.Body).Decode(&gotReq); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.Header().Set("ETag", `"rev-8"`)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(controlsvc.ILBPolicyStatus{
				PolicyRevision: 8,
				HasShadow:      true,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	pol, _, err := loadPolicy("")
	if err != nil {
		t.Fatalf("loadPolicy default: %v", err)
	}
	status, etag, err := submitShadowPolicy(context.Background(), srv.Client(), shadowSubmitConfig{
		baseURL:               srv.URL,
		bearerToken:           "test-token",
		dryRun:                true,
		minObservations:       25,
		minObservationWindowS: 60,
	}, pol)
	if err != nil {
		t.Fatalf("submitShadowPolicy: %v", err)
	}
	if gotMethod != http.MethodPut || gotPath != "/v1/control/policy/ilb/shadow" || gotQuery != "dry_run=true" {
		t.Fatalf("unexpected request %s %s?%s", gotMethod, gotPath, gotQuery)
	}
	if gotIfMatch != `"rev-7"` {
		t.Fatalf("expected auto-fetched If-Match \"rev-7\", got %q", gotIfMatch)
	}
	if gotAuth != "Bearer test-token" {
		t.Fatalf("expected Bearer auth header, got %q", gotAuth)
	}
	if gotReq.MinObservations != 25 || gotReq.MinObservationWindowS != 60 {
		t.Fatalf("unexpected shadow thresholds: %+v", gotReq)
	}
	if status.PolicyRevision != 8 || !status.HasShadow || etag != `"rev-8"` {
		t.Fatalf("unexpected submit response status=%+v etag=%q", status, etag)
	}
}

func TestWriteBenchmarkDeltaReport(t *testing.T) {
	t.Parallel()
	base := []BenchmarkMetric{
		{Name: "ilb/BenchmarkSchedule", NsPerOp: 1000, BytesPerOp: 100, AllocsPerOp: 2},
		{Name: "auth/BenchmarkMissing", NsPerOp: 500, BytesPerOp: 64, AllocsPerOp: 1},
	}
	cand := []BenchmarkMetric{
		{Name: "ilb/BenchmarkSchedule", NsPerOp: 900, BytesPerOp: 100, AllocsPerOp: 2},
	}
	var buf bytes.Buffer
	writeBenchmarkDeltaReport(&buf, base, cand)
	out := buf.String()
	for _, want := range []string{"Per-benchmark delta report", "ilb/BenchmarkSchedule", "-10.00%", "MISSING"} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected %q in delta report:\n%s", want, out)
		}
	}
}

func TestRunOptimizeWithReplayBundleAndShadowSubmission(t *testing.T) {
	tmpDir := t.TempDir()
	bundlePath := filepath.Join(tmpDir, "replay.jsonl")
	outPath := filepath.Join(tmpDir, "winner.json")

	records := []ilbsim.ReplayRecord{
		{
			SchemaVersion: ilbsim.ReplaySchemaVersion,
			Kind:          ilbsim.ReplayKindSnapshot,
			Sequence:      1,
			TimestampMs:   1_000,
			Snapshot: &ilbsim.ReplaySnapshot{
				Pools: []ilbsim.ReplayPool{
					{ID: "pool_alpha", Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}}},
				},
				Systems: []ilbsim.ReplaySystem{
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
			SchemaVersion: ilbsim.ReplaySchemaVersion,
			Kind:          ilbsim.ReplayKindJobArrival,
			Sequence:      2,
			TimestampMs:   1_100,
			JobArrival: &ilbsim.ReplayJobArrival{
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
	}

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, rec := range records {
		if err := enc.Encode(rec); err != nil {
			t.Fatalf("encode replay record: %v", err)
		}
	}
	if err := os.WriteFile(bundlePath, buf.Bytes(), 0o600); err != nil {
		t.Fatalf("write replay bundle: %v", err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut && r.URL.Path == "/v1/control/policy/ilb/shadow":
			w.Header().Set("ETag", `"rev-2"`)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(controlsvc.ILBPolicyStatus{PolicyRevision: 2, HasShadow: true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := optimizeConfig{
		seed:             42,
		seedSet:          true,
		iterations:       2,
		iterationsSet:    true,
		stepScale:        0.15,
		stepScaleSet:     true,
		outputPath:       outPath,
		replayBundlePath: bundlePath,
		replayWeight:     0.3,
		thresholds: CompareThresholds{
			MaxLatencyRegressionPct: 25,
			MaxBytesRegressionPct:   10,
			MaxAllocsRegressionPct:  10,
		},
		submitShadow: shadowSubmitConfig{
			baseURL: srv.URL,
			ifMatch: `"rev-1"`,
			dryRun:  true,
		},
	}
	var stdout, stderr bytes.Buffer
	deps := runtimeDeps{
		now:    func() time.Time { return time.Unix(1_700_000_000, 0).UTC() },
		gitSHA: func() string { return "deadbeef" },
		runBench: func(_ ilb.PolicyConfig, _ string) ([]BenchmarkMetric, error) {
			return []BenchmarkMetric{
				{Name: "Schedule128", Iterations: 100, NsPerOp: 100_000, BytesPerOp: 20_000, AllocsPerOp: 2},
			}, nil
		},
	}
	if err := runOptimizeWithDeps(cfg, &stdout, &stderr, deps); err != nil {
		t.Fatalf("runOptimizeWithDeps: %v\nstderr=%s", err, stderr.String())
	}
	if _, err := os.Stat(outPath); err != nil {
		t.Fatalf("expected winner json at %s: %v", outPath, err)
	}
	if !strings.Contains(stderr.String(), "submitted shadow policy") {
		t.Fatalf("expected shadow submission log in stderr:\n%s", stderr.String())
	}
}
