package testperf

import (
	"bufio"
	"cmp"
	"fmt"
	"io"
	"math"
	"os/exec"
	"slices"
	"strconv"
	"strings"
)

// BenchmarkRow represents one parsed Go benchmark measurement.
type BenchmarkRow struct {
	Package     string
	Name        string
	Iterations  int
	NsPerOp     int64
	BytesPerOp  int64
	AllocsPerOp int64
}

// BenchConfig configures a pure-Go benchmark summary execution.
type BenchConfig struct {
	Packages  []string
	Bench     string
	BenchTime string
}

// ParseBenchmarkOutput parses standard `go test -bench=... -benchmem` output
// into deterministic BenchmarkRow entries containing ns/op, B/op, and allocs/op.
func ParseBenchmarkOutput(output string) []BenchmarkRow {
	var rows []BenchmarkRow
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
		row, ok := parseBenchLine(currentPkg, line)
		if ok {
			rows = append(rows, row)
		}
	}
	slices.SortFunc(rows, func(a, b BenchmarkRow) int {
		if c := cmp.Compare(a.Package, b.Package); c != 0 {
			return c
		}
		return cmp.Compare(a.Name, b.Name)
	})
	return rows
}

func parseBenchLine(pkg, line string) (BenchmarkRow, bool) {
	fields := strings.Fields(line)
	if len(fields) < 4 {
		return BenchmarkRow{}, false
	}
	name := fields[0]
	if idx := strings.LastIndex(name, "-"); idx > 0 {
		if _, err := strconv.Atoi(name[idx+1:]); err == nil {
			name = name[:idx]
		}
	}
	iters, err := strconv.Atoi(fields[1])
	if err != nil || iters <= 0 {
		return BenchmarkRow{}, false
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
		return BenchmarkRow{}, false
	}
	shortPkg := pkg
	if cutIdx := strings.Index(pkg, "/internal/"); cutIdx >= 0 {
		shortPkg = pkg[cutIdx+1:]
	}
	return BenchmarkRow{
		Package:     shortPkg,
		Name:        name,
		Iterations:  iters,
		NsPerOp:     nsPerOp,
		BytesPerOp:  bytesPerOp,
		AllocsPerOp: allocsPerOp,
	}, true
}

// WriteBenchmarkSummary renders a tabular ns/op, B/op, and allocs/op summary.
func WriteBenchmarkSummary(w io.Writer, rows []BenchmarkRow) {
	_, _ = fmt.Fprintf(w, "%-24s %-44s %12s %10s %10s %10s\n",
		"PACKAGE", "BENCHMARK", "NS/OP", "B/OP", "ALLOCS/OP", "ITERS")
	for _, r := range rows {
		_, _ = fmt.Fprintf(w, "%-24s %-44s %12d %10d %10d %10d\n",
			r.Package, r.Name, r.NsPerOp, r.BytesPerOp, r.AllocsPerOp, r.Iterations)
	}
	_, _ = fmt.Fprintf(w, "\nOK: summarized %d benchmarks (ns/op, B/op, allocs/op)\n", len(rows))
}

// RunBenchReport executes `go test -run=^$ -bench=<filter> -benchmem` (without
// -race) across the requested packages and prints a structured benchmark report.
func RunBenchReport(cfg BenchConfig, stdout, stderr io.Writer) int {
	benchFilter := strings.TrimSpace(cfg.Bench)
	if benchFilter == "" {
		benchFilter = "."
	}
	benchTime := strings.TrimSpace(cfg.BenchTime)
	if benchTime == "" {
		benchTime = "50ms"
	}
	pkgs := cfg.Packages
	if len(pkgs) == 0 {
		pkgs = []string{"./..."}
	}
	args := []string{"test", "-run=^$", "-bench=" + benchFilter, "-benchmem", "-benchtime=" + benchTime}
	args = append(args, pkgs...)
	cmd := exec.Command("go", args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "bench-report: go %s failed: %v\n%s\n", strings.Join(args, " "), err, string(out))
		return 1
	}
	rows := ParseBenchmarkOutput(string(out))
	if len(rows) == 0 {
		_, _ = fmt.Fprintln(stderr, "bench-report: no benchmarks matched")
		return 1
	}
	WriteBenchmarkSummary(stdout, rows)
	return 0
}
