package observability

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestOrphanReconcileMetricsExposition(t *testing.T) {
	col := NewOrphanReconcileMetrics()
	col.RecordBoundary(OrphanBoundaryContainers, 2, 1)
	col.RecordBoundary(OrphanBoundaryCgroups, 3, 0)
	col.RecordBoundary(OrphanBoundarySecrets, 1, 0)
	col.RecordBoundary(OrphanBoundaryWorkspaces, 4, 2)
	col.RecordBoundary("unknown", 99, 99) // ignored safely
	col.RecordDuration(250 * time.Millisecond)

	metrics := NewMetrics(MetricsConfig{
		Version:         "test",
		Planes:          []string{"node"},
		OrphanReconcile: col,
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	metrics.Handler().ServeHTTP(rec, req)

	body := rec.Body.String()
	wantLines := []string{
		`# TYPE chef_runner_orphan_reconcile_reaped_total counter`,
		`chef_runner_orphan_reconcile_reaped_total{boundary="containers"} 2`,
		`chef_runner_orphan_reconcile_reaped_total{boundary="cgroups"} 3`,
		`chef_runner_orphan_reconcile_reaped_total{boundary="secrets"} 1`,
		`chef_runner_orphan_reconcile_reaped_total{boundary="workspaces"} 4`,
		`# TYPE chef_runner_orphan_reconcile_errors_total counter`,
		`chef_runner_orphan_reconcile_errors_total{boundary="containers"} 1`,
		`chef_runner_orphan_reconcile_errors_total{boundary="cgroups"} 0`,
		`chef_runner_orphan_reconcile_errors_total{boundary="secrets"} 0`,
		`chef_runner_orphan_reconcile_errors_total{boundary="workspaces"} 2`,
		`# TYPE chef_runner_orphan_reconcile_duration_seconds gauge`,
		`chef_runner_orphan_reconcile_duration_seconds 0.25`,
	}
	for _, want := range wantLines {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q\nfull output:\n%s", want, body)
		}
	}
}

func TestOrphanReconcileMetricsNilSafeAndZeroDuration(t *testing.T) {
	var nilCol *OrphanReconcileMetrics
	nilCol.RecordBoundary(OrphanBoundaryContainers, 1, 1)
	nilCol.RecordDuration(time.Second)
	var b strings.Builder
	nilCol.WritePrometheus(t.Context(), &b)
	if b.Len() != 0 {
		t.Fatalf("expected empty output for nil collector, got %q", b.String())
	}

	col := NewOrphanReconcileMetrics()
	col.RecordDuration(-time.Second)
	col.WritePrometheus(t.Context(), &b)
	if !strings.Contains(b.String(), "chef_runner_orphan_reconcile_duration_seconds 0\n") {
		t.Fatalf("expected zero duration gauge, got:\n%s", b.String())
	}
}
