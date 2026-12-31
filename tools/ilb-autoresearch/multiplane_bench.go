package main

import (
	"fmt"
	"io"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/benchsuite"
)

const defaultMultiPlaneBenchCount = 3

func runMultiPlaneBenchmarks(filter, benchTime string, count int) ([]BenchmarkMetric, error) {
	if strings.TrimSpace(filter) == "" || filter == "^Schedule128" {
		filter = "."
	}
	bt := strings.TrimSpace(benchTime)
	if bt == "" {
		bt = "100ms"
	}
	if count <= 0 {
		count = defaultMultiPlaneBenchCount
	}
	suiteMetrics, err := benchsuite.Run(benchsuite.RunOptions{
		Filter:    filter,
		BenchTime: bt,
		Count:     count,
	})
	if err != nil {
		return nil, err
	}
	out := make([]BenchmarkMetric, 0, len(suiteMetrics))
	for _, m := range suiteMetrics {
		name := m.Name
		if m.Plane != "" {
			name = m.Plane + "/" + m.Name
		}
		out = append(out, BenchmarkMetric{
			Plane:       m.Plane,
			Package:     m.Package,
			Name:        name,
			Iterations:  m.Iterations,
			NsPerOp:     m.NsPerOp,
			BytesPerOp:  m.BytesPerOp,
			AllocsPerOp: m.AllocsPerOp,
		})
	}
	return out, nil
}

func writeBenchmarkDeltaReport(w io.Writer, baseline, candidate []BenchmarkMetric) {
	if len(baseline) == 0 {
		return
	}
	candByName := make(map[string]BenchmarkMetric, len(candidate))
	for _, c := range candidate {
		candByName[c.Name] = c
	}
	_, _ = fmt.Fprintln(w, "=== Per-benchmark delta report ===")
	_, _ = fmt.Fprintf(w, "%-56s %12s %12s %9s %9s %9s\n", "benchmark", "base_ns", "cand_ns", "ns_pct", "B_pct", "alloc_pct")
	for _, b := range baseline {
		c, ok := candByName[b.Name]
		if !ok {
			_, _ = fmt.Fprintf(w, "%-56s %12d %12s %9s %9s %9s\n", b.Name, b.NsPerOp, "MISSING", "-", "-", "-")
			continue
		}
		_, _ = fmt.Fprintf(w, "%-56s %12d %12d %+8.2f%% %+8.2f%% %+8.2f%%\n",
			b.Name,
			b.NsPerOp,
			c.NsPerOp,
			regressionPct(b.NsPerOp, c.NsPerOp),
			regressionPct(b.BytesPerOp, c.BytesPerOp),
			regressionPct(b.AllocsPerOp, c.AllocsPerOp),
		)
	}
}
