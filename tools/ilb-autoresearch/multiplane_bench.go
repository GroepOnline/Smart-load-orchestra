package main

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
)

const multiPlaneLedgerSchemaVersion = "1.0"

// PlaneBenchmarkPackages lists every Orchestra plane package containing Go
// benchmarks so nightly CI tracks and gates all repository benchmarks.
var PlaneBenchmarkPackages = []string{
	"./internal/auth",
	"./internal/control",
	"./internal/ilb",
	"./internal/ilbsim",
	"./internal/nodeapi",
	"./internal/observability",
	"./internal/redisstore",
	"./internal/relay",
	"./internal/storage",
	"./internal/telemetryapi",
	"./internal/webhook",
}

// MultiPlaneBenchmarkRecord is one versioned JSONL record capturing all
// repository Go benchmarks across every Orchestra plane.
type MultiPlaneBenchmarkRecord struct {
	SchemaVersion string            `json:"schema_version"`
	TimestampUTC  string            `json:"timestamp_utc"`
	GitSHA        string            `json:"git_sha"`
	GOOS          string            `json:"goos"`
	GOARCH        string            `json:"goarch"`
	GoVersion     string            `json:"go_version"`
	BenchTime     string            `json:"bench_time"`
	Packages      []string          `json:"packages"`
	Benchmarks    []BenchmarkMetric `json:"benchmarks"`
}

type multiPlaneConfig struct {
	packages          []string
	benchFilter       string
	benchTime         string
	ledgerPath        string
	rollingLedgerPath string
	baselinePath      string
	thresholds        CompareThresholds
}

func parseMultiPlaneFlags(args []string, stderr io.Writer) (multiPlaneConfig, error) {
	fs := flag.NewFlagSet("ilb-autoresearch multiplane", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var cfg multiPlaneConfig
	var pkgList string
	fs.StringVar(&pkgList, "packages", "", "comma-separated Go package paths (defaults to all Orchestra plane packages)")
	fs.StringVar(&cfg.benchFilter, "bench-filter", ".", "regex passed to go test -bench")
	fs.StringVar(&cfg.benchTime, "benchtime", "50ms", "duration passed to go test -benchtime")
	fs.StringVar(&cfg.ledgerPath, "ledger", "", "append multi-plane JSONL record to file path instead of stdout")
	fs.StringVar(&cfg.rollingLedgerPath, "rolling-ledger", "", "compare against latest matching-arch record in this JSONL ledger (falling back to --baseline if absent) and append on pass")
	fs.StringVar(&cfg.baselinePath, "baseline", "", "path to multi-plane baseline JSONL ledger")
	registerThresholdFlags(fs, &cfg.thresholds, true)

	if err := fs.Parse(args); err != nil {
		return multiPlaneConfig{}, err
	}
	if fs.NArg() != 0 {
		return multiPlaneConfig{}, fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	if strings.TrimSpace(cfg.ledgerPath) != "" && strings.TrimSpace(cfg.rollingLedgerPath) != "" {
		return multiPlaneConfig{}, fmt.Errorf("--ledger and --rolling-ledger cannot be combined")
	}
	if err := validateThresholds(cfg.thresholds); err != nil {
		return multiPlaneConfig{}, err
	}
	if strings.TrimSpace(pkgList) == "" {
		cfg.packages = slices.Clone(PlaneBenchmarkPackages)
	} else {
		for _, p := range strings.Split(pkgList, ",") {
			if trimmed := strings.TrimSpace(p); trimmed != "" {
				cfg.packages = append(cfg.packages, trimmed)
			}
		}
	}
	if len(cfg.packages) == 0 {
		return multiPlaneConfig{}, fmt.Errorf("at least one benchmark package is required")
	}
	return cfg, nil
}

// ParseGoBenchmarkOutput extracts structured BenchmarkMetric rows from standard
// `go test -bench=. -benchmem` output across one or more packages.
func ParseGoBenchmarkOutput(output string) []BenchmarkMetric {
	var results []BenchmarkMetric
	currentPkg := ""
	scanner := bufio.NewScanner(strings.NewReader(output))
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if pkg, ok := strings.CutPrefix(line, "pkg:"); ok {
			currentPkg = strings.TrimSpace(pkg)
			continue
		}
		if !strings.HasPrefix(line, "Benchmark") {
			continue
		}
		metric, ok := parseBenchmarkLine(currentPkg, line)
		if ok {
			results = append(results, metric)
		}
	}
	slices.SortFunc(results, func(a, b BenchmarkMetric) int {
		return cmp.Compare(a.Name, b.Name)
	})
	return results
}

func parseBenchmarkLine(pkg, line string) (BenchmarkMetric, bool) {
	fields := strings.Fields(line)
	if len(fields) < 4 {
		return BenchmarkMetric{}, false
	}
	rawName := fields[0]
	if idx := strings.LastIndex(rawName, "-"); idx > 0 {
		if _, err := strconv.Atoi(rawName[idx+1:]); err == nil {
			rawName = rawName[:idx]
		}
	}
	iters, err := strconv.Atoi(fields[1])
	if err != nil || iters <= 0 {
		return BenchmarkMetric{}, false
	}
	var nsPerOp, bytesPerOp, allocsPerOp int64
	var sawNs bool
	for i := 2; i+1 < len(fields); i += 2 {
		val, pErr := strconv.ParseFloat(fields[i], 64)
		if pErr != nil {
			continue
		}
		switch fields[i+1] {
		case "ns/op":
			nsPerOp = int64(math.Round(val))
			sawNs = true
		case "B/op":
			bytesPerOp = int64(math.Round(val))
		case "allocs/op":
			allocsPerOp = int64(math.Round(val))
		}
	}
	if !sawNs {
		return BenchmarkMetric{}, false
	}
	name := rawName
	if pkg != "" {
		shortPkg := pkg
		if cutIdx := strings.Index(pkg, "/internal/"); cutIdx >= 0 {
			shortPkg = pkg[cutIdx+1:]
		}
		name = shortPkg + "/" + rawName
	}
	return BenchmarkMetric{
		Name:        name,
		Iterations:  iters,
		NsPerOp:     nsPerOp,
		BytesPerOp:  bytesPerOp,
		AllocsPerOp: allocsPerOp,
	}, true
}

func runMultiPlaneGoBench(packages []string, benchFilter, benchTime string) ([]BenchmarkMetric, error) {
	args := []string{"test", "-run=^$", "-bench=" + benchFilter, "-benchmem", "-benchtime=" + benchTime}
	args = append(args, packages...)
	cmd := exec.Command("go", args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("go %s failed: %w\n%s", strings.Join(args, " "), err, string(out))
	}
	metrics := ParseGoBenchmarkOutput(string(out))
	if len(metrics) == 0 {
		return nil, fmt.Errorf("multiplane benchmark run produced zero results")
	}
	return metrics, nil
}

func loadMultiPlaneBaseline(path, goos, goarch string) (*MultiPlaneBenchmarkRecord, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var matched MultiPlaneBenchmarkRecord
	found := false
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var rec MultiPlaneBenchmarkRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			return nil, fmt.Errorf("decode multiplane baseline %s: %w", path, err)
		}
		if rec.GOOS == goos && rec.GOARCH == goarch && len(rec.Benchmarks) > 0 {
			matched = rec
			found = true
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if !found {
		return nil, errNoMatchingPlatformBaseline
	}
	return &matched, nil
}

func resolveMultiPlaneBaseline(cfg multiPlaneConfig, goos, goarch string) (*MultiPlaneBenchmarkRecord, error) {
	if rolling := strings.TrimSpace(cfg.rollingLedgerPath); rolling != "" {
		if _, err := os.Stat(rolling); err == nil {
			base, lErr := loadMultiPlaneBaseline(rolling, goos, goarch)
			if lErr == nil {
				return base, nil
			}
			if !errors.Is(lErr, errNoMatchingPlatformBaseline) {
				return nil, lErr
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	if fb := strings.TrimSpace(cfg.baselinePath); fb != "" {
		base, lErr := loadMultiPlaneBaseline(fb, goos, goarch)
		if lErr != nil {
			if errors.Is(lErr, errNoMatchingPlatformBaseline) {
				return nil, nil
			}
			return nil, lErr
		}
		return base, nil
	}
	return nil, nil
}

func writeMultiPlaneRecord(path string, stdout io.Writer, rec MultiPlaneBenchmarkRecord) error {
	line, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("marshal multiplane record: %w", err)
	}
	line = append(line, '\n')
	if strings.TrimSpace(path) == "" {
		_, err = stdout.Write(line)
		return err
	}
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(line); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func writeMultiPlaneDeltaReport(w io.Writer, base *MultiPlaneBenchmarkRecord, cand MultiPlaneBenchmarkRecord) {
	baseByName := make(map[string]BenchmarkMetric)
	if base != nil {
		for _, b := range base.Benchmarks {
			baseByName[b.Name] = b
		}
	}
	_, _ = fmt.Fprintf(w, "ilb-autoresearch multiplane: arch=%s/%s packages=%d benchmarks=%d\n",
		cand.GOOS, cand.GOARCH, len(cand.Packages), len(cand.Benchmarks))
	for _, b := range cand.Benchmarks {
		if prev, ok := baseByName[b.Name]; ok {
			nsPct := regressionPct(prev.NsPerOp, b.NsPerOp)
			_, _ = fmt.Fprintf(w, "  %-72s %10d ns/op (%+6.2f%%) %8d B/op %6d allocs/op\n",
				b.Name, b.NsPerOp, nsPct, b.BytesPerOp, b.AllocsPerOp)
		} else {
			_, _ = fmt.Fprintf(w, "  %-72s %10d ns/op (   new ) %8d B/op %6d allocs/op\n",
				b.Name, b.NsPerOp, b.BytesPerOp, b.AllocsPerOp)
		}
	}
}

func runMultiPlaneWithRunner(
	cfg multiPlaneConfig,
	stdout, stderr io.Writer,
	deps runtimeDeps,
	runner func(packages []string, filter, benchTime string) ([]BenchmarkMetric, error),
) error {
	goos, goarch := effectivePlatform(deps)
	baseline, err := resolveMultiPlaneBaseline(cfg, goos, goarch)
	if err != nil {
		return err
	}
	metrics, err := runner(cfg.packages, cfg.benchFilter, cfg.benchTime)
	if err != nil {
		return err
	}
	rec := MultiPlaneBenchmarkRecord{
		SchemaVersion: multiPlaneLedgerSchemaVersion,
		TimestampUTC:  deps.now().UTC().Format(time.RFC3339),
		GitSHA:        deps.gitSHA(),
		GOOS:          goos,
		GOARCH:        goarch,
		GoVersion:     runtime.Version(),
		BenchTime:     cfg.benchTime,
		Packages:      cfg.packages,
		Benchmarks:    metrics,
	}
	rollingPath := strings.TrimSpace(cfg.rollingLedgerPath)
	if rollingPath == "" {
		if err := writeMultiPlaneRecord(cfg.ledgerPath, stdout, rec); err != nil {
			return err
		}
	}
	writeMultiPlaneDeltaReport(stderr, baseline, rec)
	if baseline != nil {
		if failures := compareBenchmarks(baseline.Benchmarks, rec.Benchmarks, cfg.thresholds); len(failures) > 0 {
			return fmt.Errorf("multiplane benchmark gate failed:\n- %s", strings.Join(failures, "\n- "))
		}
	}
	if rollingPath != "" {
		if err := writeMultiPlaneRecord(rollingPath, stdout, rec); err != nil {
			return err
		}
	}
	return nil
}
