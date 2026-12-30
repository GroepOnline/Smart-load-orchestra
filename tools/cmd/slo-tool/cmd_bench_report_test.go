package main

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/benchsuite"
)

func TestBenchReportTableAndJSON(t *testing.T) {
	root := repoRoot(t)
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	if err := os.Chdir(root); err != nil {
		t.Fatalf("chdir repo root: %v", err)
	}
	t.Cleanup(func() { _ = os.Chdir(origWD) })

	var out, errBuf bytes.Buffer
	rc := run([]string{"bench-report", "--planes", "ilb", "--filter", "^BenchmarkSchedule128$", "--bench-time", "1x"}, nil, &out, &errBuf)
	if rc != 0 {
		t.Fatalf("bench-report table rc=%d stderr=%s", rc, errBuf.String())
	}
	table := out.String()
	for _, want := range []string{"ns/op", "B/op", "allocs/op", "BenchmarkSchedule128", "total_benchmarks="} {
		if !strings.Contains(table, want) {
			t.Fatalf("expected %q in table output:\n%s", want, table)
		}
	}

	out.Reset()
	errBuf.Reset()
	rc = run([]string{"bench-report", "--planes", "ilb", "--filter", "^BenchmarkSchedule128$", "--bench-time", "1x", "--json"}, nil, &out, &errBuf)
	if rc != 0 {
		t.Fatalf("bench-report json rc=%d stderr=%s", rc, errBuf.String())
	}
	var parsed []benchsuite.Metric
	if err := json.Unmarshal(out.Bytes(), &parsed); err != nil {
		t.Fatalf("unmarshal json output: %v\nraw=%s", err, out.String())
	}
	if len(parsed) == 0 || parsed[0].Plane != "ilb" {
		t.Fatalf("unexpected json metrics: %+v", parsed)
	}
}

func TestBenchReportRejectsInvalidArgs(t *testing.T) {
	t.Parallel()
	var out, errBuf bytes.Buffer
	if rc := run([]string{"bench-report", "--planes", "nonexistent-plane"}, nil, &out, &errBuf); rc != 2 {
		t.Fatalf("expected rc=2 for invalid plane, got %d", rc)
	}
	errBuf.Reset()
	if rc := run([]string{"bench-report", "--count", "0"}, nil, &out, &errBuf); rc != 2 {
		t.Fatalf("expected rc=2 for --count=0, got %d", rc)
	}
}

func TestSelectBenchPlanesReturnsAllPackagesForMultiPackagePlane(t *testing.T) {
	t.Parallel()
	specs, err := selectBenchPlanes("auth")
	if err != nil {
		t.Fatalf("selectBenchPlanes(auth): %v", err)
	}
	pkgs := make(map[string]bool, len(specs))
	for _, s := range specs {
		if s.Plane != "auth" {
			t.Fatalf("expected plane=auth, got %+v", s)
		}
		pkgs[s.Package] = true
	}
	for _, want := range []string{"./internal/auth", "./internal/authstore", "./pkg/auth"} {
		if !pkgs[want] {
			t.Fatalf("selectBenchPlanes(auth) missing %q: %+v", want, specs)
		}
	}
}
