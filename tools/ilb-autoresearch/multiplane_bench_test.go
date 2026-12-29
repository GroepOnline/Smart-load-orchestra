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
)

func TestParseGoBenchmarkOutputWithCustomMetrics(t *testing.T) {
	t.Parallel()
	sample := strings.Join([]string{
		"goos: linux",
		"goarch: amd64",
		"pkg: github.com/GroepOnline/Smart-load-orchestra/internal/control",
		"BenchmarkDispatchBatch-8   \t    1000\t   12345.6 ns/op\t   1.000 rpcs/op\t    4096 B/op\t      12 allocs/op",
		"pkg: github.com/GroepOnline/Smart-load-orchestra/internal/ilb",
		"BenchmarkSchedule128-8     \t   50000\t     987.2 ns/op\t     128 B/op\t       0 allocs/op",
		"PASS",
	}, "\n")

	metrics := ParseGoBenchmarkOutput(sample)
	if len(metrics) != 2 {
		t.Fatalf("metrics len=%d want 2: %+v", len(metrics), metrics)
	}
	if metrics[0].Name != "internal/control/BenchmarkDispatchBatch" || metrics[0].NsPerOp != 12346 || metrics[0].BytesPerOp != 4096 || metrics[0].AllocsPerOp != 12 {
		t.Fatalf("unexpected first metric: %+v", metrics[0])
	}
	if metrics[1].Name != "internal/ilb/BenchmarkSchedule128" || metrics[1].NsPerOp != 987 || metrics[1].BytesPerOp != 128 || metrics[1].AllocsPerOp != 0 {
		t.Fatalf("unexpected second metric: %+v", metrics[1])
	}
}

func TestRunMultiPlaneWithRunnerRollingAndRegression(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	rolling := filepath.Join(dir, "multiplane-linux-amd64.jsonl")
	deps := runtimeDeps{
		gitSHA: func() string { return "deadbeef" },
		now:    func() time.Time { return time.Date(2026, 4, 10, 0, 0, 0, 0, time.UTC) },
		goos:   "linux",
		goarch: "amd64",
	}

	// First run seeds rolling ledger.
	cfg, err := parseMultiPlaneFlags([]string{
		"--packages=./internal/ilb",
		"--rolling-ledger=" + rolling,
		"--max-latency-regression-pct=10",
	}, &bytes.Buffer{})
	if err != nil {
		t.Fatalf("parseMultiPlaneFlags: %v", err)
	}
	var stdout, stderr bytes.Buffer
	err = runMultiPlaneWithRunner(cfg, &stdout, &stderr, deps, func(_ []string, _, _ string) ([]BenchmarkMetric, error) {
		return []BenchmarkMetric{
			{Name: "internal/ilb/BenchmarkSchedule128", Iterations: 1000, NsPerOp: 1000, BytesPerOp: 128, AllocsPerOp: 1},
		}, nil
	})
	if err != nil {
		t.Fatalf("initial multiplane run failed: %v", err)
	}
	if !strings.Contains(stderr.String(), "internal/ilb/BenchmarkSchedule128") {
		t.Fatalf("expected delta report on stderr, got: %s", stderr.String())
	}

	// Second run with 50% regression must fail and NOT append to rolling ledger.
	stderr.Reset()
	err = runMultiPlaneWithRunner(cfg, &stdout, &stderr, deps, func(_ []string, _, _ string) ([]BenchmarkMetric, error) {
		return []BenchmarkMetric{
			{Name: "internal/ilb/BenchmarkSchedule128", Iterations: 1000, NsPerOp: 1500, BytesPerOp: 128, AllocsPerOp: 1},
		}, nil
	})
	if err == nil || !strings.Contains(err.Error(), "multiplane benchmark gate failed") {
		t.Fatalf("expected regression failure, got %v", err)
	}

	raw, err := os.ReadFile(rolling)
	if err != nil {
		t.Fatalf("read rolling ledger: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected 1 line in rolling ledger after failed run, got %d", len(lines))
	}
}

func TestSubmitShadowPolicySendsIfMatchAndDryRun(t *testing.T) {
	t.Parallel()
	var sawGet, sawPut bool
	var gotIfMatch, gotAuth, gotQuery string
	var gotBody map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/policy/ilb":
			sawGet = true
			w.Header().Set("ETag", `"7"`)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"revision":7}`))
		case r.Method == http.MethodPut && r.URL.Path == "/v1/control/policy/ilb/shadow":
			sawPut = true
			gotIfMatch = r.Header.Get("If-Match")
			gotAuth = r.Header.Get("Authorization")
			gotQuery = r.URL.RawQuery
			_ = json.NewDecoder(r.Body).Decode(&gotBody)
			w.Header().Set("ETag", `"8"`)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"revision":8}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	pol, _, err := loadPolicy("")
	if err != nil {
		t.Fatalf("loadPolicy: %v", err)
	}
	res, err := submitShadowPolicy(context.Background(), ShadowSubmitConfig{
		BaseURL:     srv.URL,
		BearerToken: "test-token",
		DryRun:      true,
		HTTPClient:  srv.Client(),
	}, pol)
	if err != nil {
		t.Fatalf("submitShadowPolicy: %v", err)
	}
	if !sawGet || !sawPut {
		t.Fatalf("expected GET and PUT, got get=%t put=%t", sawGet, sawPut)
	}
	if gotIfMatch != `"7"` {
		t.Fatalf("If-Match=%q want %q", gotIfMatch, `"7"`)
	}
	if gotAuth != "Bearer test-token" {
		t.Fatalf("Authorization=%q want Bearer test-token", gotAuth)
	}
	if gotQuery != "dry_run=true" {
		t.Fatalf("query=%q want dry_run=true", gotQuery)
	}
	if res.ETag != `"8"` || !res.DryRun {
		t.Fatalf("unexpected result: %+v", res)
	}
	if len(gotBody) == 0 {
		t.Fatal("expected non-empty JSON policy body")
	}
}
