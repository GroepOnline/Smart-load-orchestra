package control

import (
	"context"
	"fmt"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// seedFanoutDAG seeds a multi-hop fan-out DAG rooted at a single job:
// depth 0: 1 root, depth 1..depth: levelSizes[d] jobs per level with fan-out
// edges from the previous level (total nodes = 1 + sum(levelSizes)).
func seedFanoutDAG(tb testing.TB, h *testControlHarness, poolID, sourceID, profileID, prefix string, rootState, childState domain.JobState, levelSizes []int) (domain.Job, int) {
	tb.Helper()
	rootJob := makeDepJob(poolID, sourceID, profileID, "tenant-a", prefix+"-root", nil)
	rootJob.State = rootState
	root := seedGraphJob(tb, h, rootJob)
	prev := []string{root.ID}
	total := 1
	for d, count := range levelSizes {
		next := make([]string, 0, count)
		for i := range count {
			parentID := prev[i%len(prev)]
			j := makeDepJob(poolID, sourceID, profileID, "tenant-a", fmt.Sprintf("%s-d%d-%03d", prefix, d+1, i), []domain.JobDependency{{JobID: parentID}})
			j.State = childState
			seeded := seedGraphJob(tb, h, j)
			next = append(next, seeded.ID)
			total++
		}
		prev = next
	}
	return root, total
}

func BenchmarkJobGraphDownstream(b *testing.B) {
	ctx := context.Background()
	h := newTestControlHarness(b)
	poolID, sourceID, profileID := seedDepBenchInfra(b, h)
	counters := wrapCountingRetrySubgraphAux(h)
	// 1 + 4 + 16 + 32 + 32 = 85 nodes across 4 downstream hops.
	root, wantNodes := seedFanoutDAG(b, h, poolID, sourceID, profileID, "bench-graph", domain.JobSucceeded, domain.JobQueued, []int{4, 16, 32, 32})

	if graph, err := h.svc.GetJobGraph(ctx, root.ID, JobGraphOptions{Direction: JobGraphDirectionDownstream, MaxDepth: 4, MaxNodes: 100}); err != nil || len(graph.Nodes) != wantNodes {
		b.Fatalf("warmup GetJobGraph = (%d nodes, %v), want (%d, nil)", len(graph.Nodes), err, wantNodes)
	}

	counters.resetCounters()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		graph, err := h.svc.GetJobGraph(ctx, root.ID, JobGraphOptions{Direction: JobGraphDirectionDownstream, MaxDepth: 4, MaxNodes: 100})
		if err != nil || len(graph.Nodes) != wantNodes {
			b.Fatalf("GetJobGraph = (%d nodes, %v), want (%d, nil)", len(graph.Nodes), err, wantNodes)
		}
	}
	b.StopTimer()
	indexCalls := counters.indexBatchCalls
	if indexCalls == 0 {
		indexCalls = counters.lineagePages + counters.dependentCalls
	}
	b.ReportMetric(float64(indexCalls+counters.loadBatchCalls)/float64(b.N), "valkey_calls/op")
	b.ReportMetric(float64(indexCalls)/float64(b.N), "index_calls/op")
	b.ReportMetric(float64(counters.loadBatchCalls)/float64(b.N), "load_batch_calls/op")
}

func BenchmarkRetryJobSubgraph(b *testing.B) {
	ctx := context.Background()
	h := newTestControlHarness(b)
	poolID, sourceID, profileID := seedDepBenchInfra(b, h)
	counters := wrapCountingRetrySubgraphAux(h)
	// 1 + 3 + 12 + 24 + 24 = 64 jobs across 4 downstream hops.
	root, wantNodes := seedFanoutDAG(b, h, poolID, sourceID, profileID, "bench-retry", domain.JobFailed, domain.JobCancelled, []int{3, 12, 24, 24})

	if collected, err := h.svc.collectCancelledDownstreamSubgraph(ctx, root); err != nil || len(collected) != wantNodes {
		b.Fatalf("warmup collectCancelledDownstreamSubgraph = (%d, %v), want (%d, nil)", len(collected), err, wantNodes)
	}

	counters.resetCounters()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		collected, err := h.svc.collectCancelledDownstreamSubgraph(ctx, root)
		if err != nil || len(collected) != wantNodes {
			b.Fatalf("collectCancelledDownstreamSubgraph = (%d, %v), want (%d, nil)", len(collected), err, wantNodes)
		}
	}
	b.StopTimer()
	indexCalls := counters.indexBatchCalls
	if indexCalls == 0 {
		indexCalls = counters.lineagePages
	}
	b.ReportMetric(float64(indexCalls+counters.loadBatchCalls)/float64(b.N), "valkey_calls/op")
	b.ReportMetric(float64(indexCalls)/float64(b.N), "index_calls/op")
	b.ReportMetric(float64(counters.loadBatchCalls)/float64(b.N), "load_batch_calls/op")
}
