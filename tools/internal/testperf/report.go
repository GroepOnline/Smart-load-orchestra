// Package testperf summarizes `go test -json` streams and replays diagnostics on failure.
package testperf

import (
	"bufio"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
)

type testEvent struct {
	Action     string  `json:"Action"`
	Package    string  `json:"Package"`
	ImportPath string  `json:"ImportPath"`
	Test       string  `json:"Test"`
	Elapsed    float64 `json:"Elapsed"`
	Output     string  `json:"Output"`
}

type pkgStats struct {
	total  float64
	failed bool
}

type testKey struct {
	pkg  string
	name string
}

type testStats struct {
	total  float64
	runs   int
	failed bool
}

// RunReport reads `go test -json` output from eventsPath, writes a per-package
// timing summary and slowest-10 tests table to stdout, and replays failure
// diagnostics to stderr when any test/package failed or goTestRC != 0.
// Returns 1 if any test/package failed or goTestRC != 0, 2 on I/O error, or 0 otherwise.
func RunReport(eventsPath string, goTestRC int, stdout, stderr io.Writer) int {
	packages, tests, err := parseEventsFile(eventsPath)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "test-perf-report: %v\n", err)
		return 2
	}

	failed := anyFailed(packages, tests)
	writeSummary(stdout, packages, tests)

	if failed || goTestRC != 0 {
		_, _ = fmt.Fprintln(stderr, "=== Go test diagnostics ===")
		if err := replayDiagnostics(eventsPath, stderr); err != nil {
			_, _ = fmt.Fprintf(stderr, "test-perf-report: replay failed: %v\n", err)
			return 2
		}
	} else if len(tests) == 0 {
		_, _ = fmt.Fprintln(stderr, "warning: no test events captured")
	}

	if failed || goTestRC != 0 {
		return 1
	}
	return 0
}

func parseEventsFile(path string) (map[string]*pkgStats, map[testKey]*testStats, error) {
	fh, err := os.Open(path) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = fh.Close() }()

	packages := map[string]*pkgStats{}
	tests := map[testKey]*testStats{}

	scanner := bufio.NewScanner(fh)
	scanner.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if !strings.HasPrefix(line, "{") {
			continue
		}
		var ev testEvent
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			continue
		}
		recordEvent(&ev, packages, tests)
	}
	if err := scanner.Err(); err != nil {
		return nil, nil, err
	}
	return packages, tests, nil
}

func recordEvent(ev *testEvent, packages map[string]*pkgStats, tests map[testKey]*testStats) {
	pkg := ev.Package
	if pkg == "" {
		pkg = ev.ImportPath
	}
	if pkg == "" {
		return
	}
	if ev.Test != "" {
		if ev.Action != "pass" && ev.Action != "fail" && ev.Action != "skip" {
			return
		}
		key := testKey{pkg: pkg, name: ev.Test}
		st, ok := tests[key]
		if !ok {
			st = &testStats{}
			tests[key] = st
		}
		st.total += ev.Elapsed
		st.runs++
		if ev.Action == "fail" {
			st.failed = true
		}
		return
	}
	ps, ok := packages[pkg]
	if !ok {
		ps = &pkgStats{}
		packages[pkg] = ps
	}
	if ev.Action == "pass" || ev.Action == "fail" || ev.Action == "build-fail" {
		ps.total += ev.Elapsed
		if ev.Action == "fail" || ev.Action == "build-fail" {
			ps.failed = true
		}
	}
}

func anyFailed(packages map[string]*pkgStats, tests map[testKey]*testStats) bool {
	for _, t := range tests {
		if t.failed {
			return true
		}
	}
	for _, p := range packages {
		if p.failed {
			return true
		}
	}
	return false
}

func writeSummary(stdout io.Writer, packages map[string]*pkgStats, tests map[testKey]*testStats) {
	_, _ = fmt.Fprintln(stdout, "=== Per-package test summary ===")
	_, _ = fmt.Fprintf(stdout, "%-64s %9s %6s  status\n", "package", "elapsed_s", "tests")

	pkgNames := make([]string, 0, len(packages))
	for name := range packages {
		pkgNames = append(pkgNames, name)
	}
	slices.Sort(pkgNames)

	testCounts := map[string]int{}
	for key := range tests {
		testCounts[key.pkg]++
	}
	for _, name := range pkgNames {
		p := packages[name]
		status := "ok"
		if p.failed {
			status = "FAIL"
		}
		_, _ = fmt.Fprintf(stdout, "%-64s %9.2f %6d  %s\n", name, p.total, testCounts[name], status)
	}

	_, _ = fmt.Fprintln(stdout)
	_, _ = fmt.Fprintln(stdout, "=== Slowest 10 tests ===")
	_, _ = fmt.Fprintf(stdout, "%-64s %-60s %9s %5s  status\n", "test", "package", "elapsed_s", "runs")

	type rankedTest struct {
		key   testKey
		stats *testStats
	}
	ranked := make([]rankedTest, 0, len(tests))
	for k, st := range tests {
		ranked = append(ranked, rankedTest{key: k, stats: st})
	}
	slices.SortFunc(ranked, func(a, b rankedTest) int {
		return cmp.Or(
			cmp.Compare(b.stats.total, a.stats.total),
			cmp.Compare(a.key.pkg, b.key.pkg),
			cmp.Compare(a.key.name, b.key.name),
		)
	})
	if len(ranked) > 10 {
		ranked = ranked[:10]
	}
	for _, item := range ranked {
		status := "ok"
		if item.stats.failed {
			status = "FAIL"
		}
		_, _ = fmt.Fprintf(
			stdout,
			"%-64s %-60s %9.3f %5d  %s\n",
			item.key.name,
			item.key.pkg,
			item.stats.total,
			item.stats.runs,
			status,
		)
	}
}

func replayDiagnostics(path string, stderr io.Writer) error {
	fh, err := os.Open(path) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return err
	}
	defer func() { _ = fh.Close() }()

	reader := bufio.NewReader(fh)
	for {
		line, readErr := reader.ReadString('\n')
		if len(line) > 0 {
			var ev testEvent
			if err := json.Unmarshal([]byte(line), &ev); err != nil {
				_, _ = io.WriteString(stderr, line)
			} else if ev.Action == "output" || ev.Action == "build-output" {
				_, _ = io.WriteString(stderr, ev.Output)
			}
		}
		if errors.Is(readErr, io.EOF) {
			return nil
		}
		if readErr != nil {
			return readErr
		}
	}
}
