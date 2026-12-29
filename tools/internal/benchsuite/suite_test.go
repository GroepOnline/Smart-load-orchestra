package benchsuite

import (
	"bytes"
	"strings"
	"testing"
)

func TestParseOutputAndMedianAggregation(t *testing.T) {
	sample := `goos: linux
goarch: amd64
pkg: github.com/GroepOnline/Smart-load-orchestra/internal/relay
BenchmarkMixedBatchConsume/SerialBatch_1-4         	      10	  50000 ns/op	     52054 healthy_tail_us/op	   88664 B/op	     840 allocs/op
BenchmarkMixedBatchConsume/SerialBatch_1-4         	      12	  52000 ns/op	     52054 healthy_tail_us/op	   88664 B/op	     840 allocs/op
BenchmarkMixedBatchConsume/SerialBatch_1-4         	      11	  51000 ns/op	     52054 healthy_tail_us/op	   88664 B/op	     840 allocs/op
pkg: github.com/GroepOnline/Smart-load-orchestra/internal/ilb
BenchmarkSchedule128-4                             	    5000	  12345.6 ns/op	   21760 B/op	       2 allocs/op
`
	pkgMap := map[string]string{
		"internal/relay": "relay",
		"internal/ilb":   "ilb",
	}
	metrics, err := ParseOutput(strings.NewReader(sample), pkgMap)
	if err != nil {
		t.Fatalf("ParseOutput: %v", err)
	}
	if len(metrics) != 2 {
		t.Fatalf("metrics=%d, want 2: %+v", len(metrics), metrics)
	}
	if metrics[0].Plane != "ilb" || metrics[0].Name != "BenchmarkSchedule128" || metrics[0].NsPerOp != 12346 || metrics[0].BytesPerOp != 21760 || metrics[0].AllocsPerOp != 2 {
		t.Fatalf("unexpected metric[0]: %+v", metrics[0])
	}
	if metrics[1].Plane != "relay" || metrics[1].Name != "BenchmarkMixedBatchConsume/SerialBatch_1" || metrics[1].NsPerOp != 51000 {
		t.Fatalf("unexpected metric[1]: %+v", metrics[1])
	}

	var buf bytes.Buffer
	WriteSummaryTable(&buf, metrics)
	out := buf.String()
	for _, want := range []string{"ns/op", "B/op", "allocs/op", "BenchmarkSchedule128", "total_benchmarks=2"} {
		if !strings.Contains(out, want) {
			t.Fatalf("summary output missing %q:\n%s", want, out)
		}
	}
}

func TestDefaultPlanesCoversAllPlanes(t *testing.T) {
	planes := DefaultPlanes()
	if len(planes) < 10 {
		t.Fatalf("expected >= 10 Orchestra planes, got %d", len(planes))
	}
}

func TestRunSinglePlane(t *testing.T) {
	metrics, err := Run(RunOptions{
		Dir:       "../../..",
		Planes:    []PlaneSpec{{Plane: "ilb", Package: "./internal/ilb"}},
		Filter:    "^BenchmarkSchedule128$",
		BenchTime: "1x",
		Count:     1,
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(metrics) != 1 || metrics[0].Plane != "ilb" || metrics[0].Name != "BenchmarkSchedule128" {
		t.Fatalf("unexpected Run metrics: %+v", metrics)
	}
}
