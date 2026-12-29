package testperf

import (
	"bytes"
	"strings"
	"testing"
)

func TestParseAndWriteBenchmarkSummary(t *testing.T) {
	t.Parallel()
	sample := strings.Join([]string{
		"goos: linux",
		"goarch: amd64",
		"pkg: github.com/GroepOnline/Smart-load-orchestra/internal/control",
		"BenchmarkDispatchBatch-8 \t 1000 \t 4567.8 ns/op \t 2.000 rpcs/op \t 2048 B/op \t 9 allocs/op",
		"pkg: github.com/GroepOnline/Smart-load-orchestra/internal/ilb",
		"BenchmarkSchedule128-8   \t 5000 \t  812.3 ns/op \t   64 B/op \t 0 allocs/op",
		"PASS",
	}, "\n")

	rows := ParseBenchmarkOutput(sample)
	if len(rows) != 2 {
		t.Fatalf("rows len=%d want 2: %+v", len(rows), rows)
	}
	if rows[0].Package != "internal/control" || rows[0].Name != "BenchmarkDispatchBatch" || rows[0].NsPerOp != 4568 || rows[0].BytesPerOp != 2048 || rows[0].AllocsPerOp != 9 {
		t.Fatalf("unexpected row[0]: %+v", rows[0])
	}
	if rows[1].Package != "internal/ilb" || rows[1].Name != "BenchmarkSchedule128" || rows[1].NsPerOp != 812 || rows[1].BytesPerOp != 64 || rows[1].AllocsPerOp != 0 {
		t.Fatalf("unexpected row[1]: %+v", rows[1])
	}

	var buf bytes.Buffer
	WriteBenchmarkSummary(&buf, rows)
	out := buf.String()
	for _, want := range []string{"NS/OP", "B/OP", "ALLOCS/OP", "BenchmarkDispatchBatch", "BenchmarkSchedule128", "summarized 2 benchmarks"} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected %q in summary output:\n%s", want, out)
		}
	}
}
