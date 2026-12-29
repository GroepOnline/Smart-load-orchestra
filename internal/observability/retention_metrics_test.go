package observability

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestRetentionMetricsWritePrometheus(t *testing.T) {
	m := NewRetentionMetrics()
	m.RecordEventsPruned(12)
	m.RecordDecisionTracesPruned(7)
	m.RecordDLQEvicted("put", 3)
	m.RecordDLQEvicted("sweeper", 5)
	m.RecordSweeperPass(250*time.Millisecond, false)
	m.RecordSweeperPass(100*time.Millisecond, true)

	var out strings.Builder
	m.WritePrometheus(context.Background(), &out)
	body := out.String()

	for _, want := range []string{
		"chef_orchestrator_retention_events_pruned_total 12\n",
		"chef_orchestrator_retention_decision_traces_pruned_total 7\n",
		`chef_orchestrator_retention_webhook_dlq_evicted_total{source="put"} 3` + "\n",
		`chef_orchestrator_retention_webhook_dlq_evicted_total{source="sweeper"} 5` + "\n",
		`chef_orchestrator_retention_sweeper_passes_total{result="ok"} 1` + "\n",
		`chef_orchestrator_retention_sweeper_passes_total{result="error"} 1` + "\n",
		"chef_orchestrator_retention_sweeper_duration_seconds_total 0.35\n",
		"chef_orchestrator_retention_sweeper_last_duration_seconds 0.1\n",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %q in metrics exposition:\n%s", want, body)
		}
	}

	// Nil receiver must not panic.
	var nilMetrics *RetentionMetrics
	nilMetrics.RecordEventsPruned(1)
	nilMetrics.RecordDecisionTracesPruned(1)
	nilMetrics.RecordDLQEvicted("put", 1)
	nilMetrics.RecordSweeperPass(time.Second, false)
	nilMetrics.WritePrometheus(context.Background(), &out)
}
