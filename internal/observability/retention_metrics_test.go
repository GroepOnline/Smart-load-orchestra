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
	m.RecordEventsPruned(0)
	m.RecordDecisionTracesPruned(5)
	m.RecordWebhookDLQEvicted(3)
	m.RecordSweeperPass(250*time.Millisecond, false)
	m.RecordSweeperPass(500*time.Millisecond, true)

	var out strings.Builder
	m.WritePrometheus(context.Background(), &out)
	body := out.String()

	for _, want := range []string{
		"chef_orchestrator_retention_events_pruned_total 12\n",
		"chef_orchestrator_retention_decision_traces_pruned_total 5\n",
		"chef_orchestrator_retention_webhook_dlq_evicted_total 3\n",
		"chef_orchestrator_retention_sweeper_passes_total 2\n",
		"chef_orchestrator_retention_sweeper_errors_total 1\n",
		"chef_orchestrator_retention_sweeper_duration_seconds_sum 0.750000\n",
		"chef_orchestrator_retention_sweeper_duration_seconds_count 2\n",
		"chef_orchestrator_retention_sweeper_last_duration_seconds 0.500000\n",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q in metrics output:\n%s", want, body)
		}
	}
}
