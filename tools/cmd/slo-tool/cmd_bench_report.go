package main

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/benchsuite"
)

func runBenchReport(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("bench-report", stderr)
	filter := fs.String("filter", ".", "Go benchmark regex passed to -bench")
	benchTime := fs.String("bench-time", "100ms", "Go benchmark -benchtime value (e.g. 100ms, 1x)")
	count := fs.Int("count", 1, "Number of benchmark iterations (-count)")
	planesArg := fs.String("planes", "", "Optional comma-separated plane names or package paths (defaults to all Orchestra planes)")
	jsonOut := fs.Bool("json", false, "Emit structured JSON instead of a human-readable table")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	if *count <= 0 {
		_, _ = fmt.Fprintln(stderr, "bench-report: --count must be >= 1")
		return 2
	}

	planes, err := selectBenchPlanes(*planesArg)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "bench-report: %v\n", err)
		return 2
	}

	metrics, err := benchsuite.Run(benchsuite.RunOptions{
		Planes:    planes,
		Filter:    *filter,
		BenchTime: *benchTime,
		Count:     *count,
		ExtraArgs: fs.Args(),
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "bench-report: %v\n", err)
		return 1
	}

	if *jsonOut {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(metrics); err != nil {
			_, _ = fmt.Fprintf(stderr, "bench-report: encode json: %v\n", err)
			return 1
		}
		return 0
	}

	benchsuite.WriteSummaryTable(stdout, metrics)
	return 0
}

func selectBenchPlanes(raw string) ([]benchsuite.PlaneSpec, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return benchsuite.DefaultPlanes(), nil
	}
	defaults := benchsuite.DefaultPlanes()
	byName := make(map[string][]benchsuite.PlaneSpec, len(defaults))
	for _, p := range defaults {
		byName[p.Plane] = append(byName[p.Plane], p)
	}
	var selected []benchsuite.PlaneSpec
	for part := range strings.SplitSeq(trimmed, ",") {
		item := strings.TrimSpace(part)
		if item == "" {
			continue
		}
		if specs, ok := byName[item]; ok {
			selected = append(selected, specs...)
			continue
		}
		if after, ok := strings.CutPrefix(item, "./"); ok {
			selected = append(selected, benchsuite.PlaneSpec{
				Plane:   after,
				Package: item,
			})
			continue
		}
		return nil, fmt.Errorf("unknown benchmark plane %q", item)
	}
	if len(selected) == 0 {
		return nil, fmt.Errorf("--planes resolved to zero planes")
	}
	return selected, nil
}
