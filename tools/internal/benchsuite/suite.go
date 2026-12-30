// Package benchsuite executes and parses Go benchmarks across all Smart Load
// Orchestra planes using standard-library Go without -race.
package benchsuite

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"math"
	"os/exec"
	"slices"
	"strconv"
	"strings"
)

// PlaneSpec binds a logical Orchestra plane name to its Go package path.
type PlaneSpec struct {
	Plane   string
	Package string
}

// DefaultPlanes lists every Orchestra package containing Go benchmarks.
func DefaultPlanes() []PlaneSpec {
	return []PlaneSpec{
		{Plane: "auth", Package: "./internal/auth"},
		{Plane: "auth", Package: "./internal/authstore"},
		{Plane: "auth", Package: "./pkg/auth"},
		{Plane: "control", Package: "./internal/control"},
		{Plane: "ilb", Package: "./internal/ilb"},
		{Plane: "ilbsim", Package: "./internal/ilbsim"},
		{Plane: "nodeapi", Package: "./internal/nodeapi"},
		{Plane: "observability", Package: "./internal/observability"},
		{Plane: "redisstore", Package: "./internal/redisstore"},
		{Plane: "relay", Package: "./internal/relay"},
		{Plane: "storage", Package: "./internal/storage"},
		{Plane: "telemetryapi", Package: "./internal/telemetryapi"},
		{Plane: "webhook", Package: "./internal/webhook"},
	}
}

// Metric holds one parsed Go benchmark measurement.
type Metric struct {
	Plane       string `json:"plane,omitempty"`
	Package     string `json:"package,omitempty"`
	Name        string `json:"name"`
	Iterations  int    `json:"iterations"`
	NsPerOp     int64  `json:"ns_per_op"`
	BytesPerOp  int64  `json:"bytes_per_op"`
	AllocsPerOp int64  `json:"allocs_per_op"`
}

// RunOptions configures multi-plane Go benchmark execution.
type RunOptions struct {
	Dir       string
	Planes    []PlaneSpec
	Filter    string
	BenchTime string
	Count     int
	ExtraArgs []string
}

// Run executes `go test -run=^$ -bench=<filter> -benchmem` across the selected
// planes (never enabling -race) and returns deterministically sorted metrics.
func Run(opts RunOptions) ([]Metric, error) {
	planes := opts.Planes
	if len(planes) == 0 {
		planes = DefaultPlanes()
	}
	filter := strings.TrimSpace(opts.Filter)
	if filter == "" {
		filter = "."
	}
	args := []string{"test", "-run=^$", "-bench=" + filter, "-benchmem"}
	if bt := strings.TrimSpace(opts.BenchTime); bt != "" {
		args = append(args, "-benchtime="+bt)
	}
	if opts.Count > 0 {
		args = append(args, "-count="+strconv.Itoa(opts.Count))
	}
	args = append(args, opts.ExtraArgs...)

	pkgToPlane := make(map[string]string, len(planes))
	for _, p := range planes {
		args = append(args, p.Package)
		pkgToPlane[strings.TrimPrefix(p.Package, "./")] = p.Plane
	}

	cmd := exec.CommandContext(context.Background(), "go", args...) //nolint:gosec // internal developer tool invokes controlled subprocess
	if opts.Dir != "" {
		cmd.Dir = opts.Dir
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("go %s failed: %w\n%s", strings.Join(args, " "), err, string(out))
	}
	metrics, parseErr := ParseOutput(bytes.NewReader(out), pkgToPlane)
	if parseErr != nil {
		return nil, parseErr
	}
	if len(metrics) == 0 {
		return nil, fmt.Errorf("benchmark run produced zero metrics for filter %q", filter)
	}
	return metrics, nil
}

// ParseOutput parses standard `go test -bench -benchmem` output lines into
// structured Metric entries. When multiple -count runs exist for the same
// benchmark, ParseOutput aggregates their median values.
func ParseOutput(r io.Reader, pkgToPlane map[string]string) ([]Metric, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	type key struct {
		pkg  string
		name string
	}
	grouped := make(map[key][]Metric)
	currentPkg := ""
	currentPlane := ""

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if pkg, ok := strings.CutPrefix(line, "pkg:"); ok {
			currentPkg = strings.TrimSpace(pkg)
			currentPlane = resolvePlane(currentPkg, pkgToPlane)
			continue
		}
		if !strings.HasPrefix(line, "Benchmark") {
			continue
		}
		m, ok := parseBenchmarkLine(line, currentPlane, currentPkg)
		if !ok {
			continue
		}
		k := key{pkg: m.Package, name: m.Name}
		grouped[k] = append(grouped[k], m)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan benchmark output: %w", err)
	}

	out := make([]Metric, 0, len(grouped))
	for _, samples := range grouped {
		out = append(out, medianMetric(samples))
	}
	slices.SortFunc(out, func(a, b Metric) int {
		return cmp.Or(
			cmp.Compare(a.Plane, b.Plane),
			cmp.Compare(a.Package, b.Package),
			cmp.Compare(a.Name, b.Name),
		)
	})
	return out, nil
}

func resolvePlane(pkg string, pkgToPlane map[string]string) string {
	for suffix, plane := range pkgToPlane {
		if pkg == suffix || strings.HasSuffix(pkg, "/"+suffix) {
			return plane
		}
	}
	parts := strings.Split(strings.Trim(pkg, "/"), "/")
	if len(parts) > 0 {
		return parts[len(parts)-1]
	}
	return ""
}

func stripGOMAXPROCSSuffix(name string) string {
	idx := strings.LastIndexByte(name, '-')
	if idx <= 0 || idx == len(name)-1 {
		return name
	}
	if _, err := strconv.Atoi(name[idx+1:]); err != nil {
		return name
	}
	return name[:idx]
}

func parseBenchmarkLine(line, plane, pkg string) (Metric, bool) {
	fields := strings.Fields(line)
	if len(fields) < 4 {
		return Metric{}, false
	}
	iters, err := strconv.Atoi(fields[1])
	if err != nil || iters <= 0 {
		return Metric{}, false
	}
	m := Metric{
		Plane:      plane,
		Package:    pkg,
		Name:       stripGOMAXPROCSSuffix(fields[0]),
		Iterations: iters,
	}
	sawNs := false
	for i := 2; i+1 < len(fields); i += 2 {
		val, pErr := strconv.ParseFloat(fields[i], 64)
		if pErr != nil {
			continue
		}
		switch fields[i+1] {
		case "ns/op":
			m.NsPerOp = int64(math.Round(val))
			sawNs = true
		case "B/op":
			m.BytesPerOp = int64(math.Round(val))
		case "allocs/op":
			m.AllocsPerOp = int64(math.Round(val))
		}
	}
	if !sawNs {
		return Metric{}, false
	}
	return m, true
}

func medianMetric(samples []Metric) Metric {
	if len(samples) == 1 {
		return samples[0]
	}
	out := samples[0]
	ns := make([]int64, len(samples))
	bytesVal := make([]int64, len(samples))
	allocs := make([]int64, len(samples))
	iters := make([]int, len(samples))
	for i, s := range samples {
		ns[i] = s.NsPerOp
		bytesVal[i] = s.BytesPerOp
		allocs[i] = s.AllocsPerOp
		iters[i] = s.Iterations
	}
	slices.Sort(ns)
	slices.Sort(bytesVal)
	slices.Sort(allocs)
	slices.Sort(iters)
	mid := len(samples) / 2
	out.NsPerOp = ns[mid]
	out.BytesPerOp = bytesVal[mid]
	out.AllocsPerOp = allocs[mid]
	out.Iterations = iters[mid]
	return out
}

// WriteSummaryTable prints a deterministic Go benchmark table with ns/op, B/op, and allocs/op.
func WriteSummaryTable(w io.Writer, metrics []Metric) {
	_, _ = fmt.Fprintln(w, "=== Go benchmark summary ===")
	_, _ = fmt.Fprintf(w, "%-14s %-64s %8s %12s %12s %10s\n", "plane", "benchmark", "iters", "ns/op", "B/op", "allocs/op")
	for _, m := range metrics {
		plane := m.Plane
		if plane == "" {
			plane = "-"
		}
		_, _ = fmt.Fprintf(w, "%-14s %-64s %8d %12d %12d %10d\n",
			plane, m.Name, m.Iterations, m.NsPerOp, m.BytesPerOp, m.AllocsPerOp)
	}
	_, _ = fmt.Fprintf(w, "total_benchmarks=%d\n", len(metrics))
}
