package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
)

type orderedContainerSweeper struct {
	mu      *sync.Mutex
	order   *[]string
	report  BoundaryReport
	err     error
	blockCh <-chan struct{}
}

func (s *orderedContainerSweeper) SweepOrphanContainers(ctx context.Context) (BoundaryReport, error) {
	s.mu.Lock()
	*s.order = append(*s.order, observability.OrphanBoundaryContainers)
	s.mu.Unlock()
	if s.blockCh != nil {
		select {
		case <-s.blockCh:
		case <-ctx.Done():
			return BoundaryReport{Boundary: observability.OrphanBoundaryContainers, Failed: 1, Err: ctx.Err()}, ctx.Err()
		}
	}
	return s.report, s.err
}

type orderedCgroupSweeper struct {
	mu     *sync.Mutex
	order  *[]string
	report BoundaryReport
	err    error
}

func (s *orderedCgroupSweeper) SweepOrphanLeaves() (BoundaryReport, error) {
	s.mu.Lock()
	*s.order = append(*s.order, observability.OrphanBoundaryCgroups)
	s.mu.Unlock()
	return s.report, s.err
}

type orderedWorkspaceSweeper struct {
	mu     *sync.Mutex
	order  *[]string
	report BoundaryReport
	err    error
}

func (s *orderedWorkspaceSweeper) SweepOrphanWorkspacesReport() (BoundaryReport, error) {
	s.mu.Lock()
	*s.order = append(*s.order, observability.OrphanBoundaryWorkspaces)
	s.mu.Unlock()
	return s.report, s.err
}

func TestStartupReconcilerOrderPartialErrorsAndTelemetry(t *testing.T) {
	tmpfsRoot := filepath.Join(t.TempDir(), "shm")
	if err := os.MkdirAll(tmpfsRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	// Create one orphaned secret dir so phase 3 reaps 1.
	orphanSecretDir, err := os.MkdirTemp(tmpfsRoot, secretDirPrefix+"att_order-")
	if err != nil {
		t.Fatal(err)
	}
	lock, err := acquireDirLock(orphanSecretDir, secretLockFileName)
	if err != nil {
		t.Fatal(err)
	}
	_ = lock.Close()

	var mu sync.Mutex
	var order []string
	var logBuf bytes.Buffer
	logger := observability.NewLogger(slog.LevelInfo, &logBuf)
	metricsCol := observability.NewOrphanReconcileMetrics()

	reconciler := NewStartupReconciler(StartupReconcilerConfig{
		Containers: &orderedContainerSweeper{
			mu:     &mu,
			order:  &order,
			report: BoundaryReport{Boundary: observability.OrphanBoundaryContainers, Reaped: 2, Skipped: 1, Failed: 1},
			err:    errors.New("container remove failed"),
		},
		Cgroups: &orderedCgroupSweeper{
			mu:     &mu,
			order:  &order,
			report: BoundaryReport{Boundary: observability.OrphanBoundaryCgroups, Reaped: 3, Skipped: 2},
		},
		SweepSecrets:    true,
		SecretTmpfsRoot: tmpfsRoot,
		Workspaces: &orderedWorkspaceSweeper{
			mu:     &mu,
			order:  &order,
			report: BoundaryReport{Boundary: observability.OrphanBoundaryWorkspaces, Reaped: 4, Skipped: 1},
		},
		Logger:  logger,
		Metrics: metricsCol,
	})

	report := reconciler.Reconcile(context.Background())

	// Containers must run before cgroups, and both before workspaces.
	wantOrder := []string{
		observability.OrphanBoundaryContainers,
		observability.OrphanBoundaryCgroups,
		observability.OrphanBoundaryWorkspaces,
	}
	if !slices.Equal(order, wantOrder) {
		t.Fatalf("phase order=%v, want %v", order, wantOrder)
	}
	if report.TotalReaped() != 10 {
		t.Fatalf("TotalReaped=%d, want 10 (2+3+1+4)", report.TotalReaped())
	}
	if report.TotalSkipped() != 4 {
		t.Fatalf("TotalSkipped=%d, want 4 (1+2+0+1)", report.TotalSkipped())
	}
	if report.TotalFailed() != 1 || report.Err() == nil {
		t.Fatalf("TotalFailed=%d err=%v, want 1 with non-nil error", report.TotalFailed(), report.Err())
	}

	// Verify Prometheus exposition contains all three metrics.
	reg := observability.NewMetrics(observability.MetricsConfig{
		Version:         "test",
		Planes:          []string{"node"},
		OrphanReconcile: metricsCol,
	})
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	promBody := rec.Body.String()
	for _, want := range []string{
		`chef_runner_orphan_reconcile_reaped_total{boundary="containers"} 2`,
		`chef_runner_orphan_reconcile_reaped_total{boundary="cgroups"} 3`,
		`chef_runner_orphan_reconcile_reaped_total{boundary="secrets"} 1`,
		`chef_runner_orphan_reconcile_reaped_total{boundary="workspaces"} 4`,
		`chef_runner_orphan_reconcile_errors_total{boundary="containers"} 1`,
		`chef_runner_orphan_reconcile_duration_seconds `,
	} {
		if !strings.Contains(promBody, want) {
			t.Errorf("prometheus output missing %q\n%s", want, promBody)
		}
	}

	// Verify structured JSON log contains per-boundary counts and error.
	var logEntry map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(logBuf.Bytes()), &logEntry); err != nil {
		t.Fatalf("parse structured log %q: %v", logBuf.String(), err)
	}
	if logEntry["msg"] != "startup orphan reconciliation completed" {
		t.Fatalf("unexpected log msg: %v", logEntry["msg"])
	}
	if logEntry["level"] != "WARN" {
		t.Fatalf("expected WARN level on partial failure, got %v", logEntry["level"])
	}
	if logEntry["reaped_total"] != float64(10) || logEntry["failed_total"] != float64(1) {
		t.Fatalf("unexpected log totals: %+v", logEntry)
	}
}

func TestStartupReconcilerEnforcesBoundedTimeout(t *testing.T) {
	var mu sync.Mutex
	var order []string
	neverClosed := make(chan struct{})

	reconciler := NewStartupReconciler(StartupReconcilerConfig{
		Containers: &orderedContainerSweeper{
			mu:      &mu,
			order:   &order,
			blockCh: neverClosed,
		},
		Cgroups: &orderedCgroupSweeper{
			mu:    &mu,
			order: &order,
		},
		Timeout: 25 * time.Millisecond,
	})

	start := time.Now()
	report := reconciler.Reconcile(context.Background())
	elapsed := time.Since(start)
	if elapsed > 2*time.Second {
		t.Fatalf("reconcile hung for %v, expected bounded timeout", elapsed)
	}
	if !errors.Is(report.Containers.Err, context.DeadlineExceeded) {
		t.Fatalf("containers err=%v, want context.DeadlineExceeded", report.Containers.Err)
	}
	if !errors.Is(report.Cgroups.Err, context.DeadlineExceeded) {
		t.Fatalf("cgroups err=%v, want context.DeadlineExceeded", report.Cgroups.Err)
	}
	if report.TotalFailed() != 2 {
		t.Fatalf("TotalFailed=%d, want 2", report.TotalFailed())
	}
}

func TestStartupReconcilerWorkspacesIntegration(t *testing.T) {
	wsRoot := filepath.Join(t.TempDir(), "workspaces")
	if err := os.MkdirAll(wsRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	orphanWS, err := os.MkdirTemp(wsRoot, workspaceDirPrefix+"att_dead-")
	if err != nil {
		t.Fatal(err)
	}
	orphanLock, err := acquireWorkspaceLock(orphanWS)
	if err != nil {
		t.Fatal(err)
	}
	_ = orphanLock.Close()

	activeWS, err := os.MkdirTemp(wsRoot, workspaceDirPrefix+"att_live-")
	if err != nil {
		t.Fatal(err)
	}
	activeLock, err := acquireWorkspaceLock(activeWS)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = activeLock.Close() }()

	mat, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      wsRoot,
		RemoteBase:         "https://example.invalid/repos",
		MaterializeTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	report := NewStartupReconciler(StartupReconcilerConfig{
		Workspaces: mat,
	}).Reconcile(context.Background())

	if report.Workspaces.Reaped != 1 || report.Workspaces.Skipped != 1 || report.Workspaces.Failed != 0 {
		t.Fatalf("workspaces report=%+v, want Reaped=1 Skipped=1 Failed=0", report.Workspaces)
	}
	if _, err := os.Stat(orphanWS); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected orphan workspace removed, stat err=%v", err)
	}
	if _, err := os.Stat(activeWS); err != nil {
		t.Fatalf("expected active sibling workspace preserved, stat err=%v", err)
	}
}

func TestRunStartupReconcileWithSandboxRegistryAndObservability(t *testing.T) {
	var nilReconciler *StartupReconciler
	if got := nilReconciler.Reconcile(context.Background()); got.TotalReaped() != 0 || got.TotalFailed() != 0 {
		t.Fatalf("nil reconciler report=%+v", got)
	}

	var nilMat *ExactRepoMaterializer
	if rep, err := nilMat.SweepOrphanWorkspacesReport(); err != nil || rep.Reaped != 0 {
		t.Fatalf("nil materializer report=%+v err=%v", rep, err)
	}

	// Non-existent tmpfs root should cleanly return zero counts without error.
	missingRoot := filepath.Join(t.TempDir(), "does-not-exist")
	if rep, err := SweepOrphanSecretDirs(missingRoot); err != nil || rep.Reaped != 0 || rep.Failed != 0 {
		t.Fatalf("missing secret root report=%+v err=%v", rep, err)
	}

	// Verify RunStartupReconcile invokes traced observability worker and records metrics.
	var logBuf bytes.Buffer
	obs, err := observability.NewRuntime(observability.RuntimeConfig{
		Component: "runner",
		Version:   "test",
		LogWriter: &logBuf,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = obs.Shutdown(context.Background()) }()

	var nilReg *SandboxRegistry
	if nilReg.MobyDriver() != nil || nilReg.CgroupManager() != nil {
		t.Fatal("expected nil SandboxRegistry accessors to return nil")
	}

	report := RunStartupReconcile(context.Background(), nil, nil, true, missingRoot, nil, obs)
	if report.TotalFailed() != 0 {
		t.Fatalf("unexpected failures: %+v", report)
	}
	if !strings.Contains(logBuf.String(), "startup orphan reconciliation completed") {
		t.Fatalf("expected log entry from RunStartupReconcile, got %q", logBuf.String())
	}
}

func TestStartupReconcilerSkipsSecretsWhenSweepSecretsFalseEvenWithRootSet(t *testing.T) {
	tmpfsRoot := filepath.Join(t.TempDir(), "shm")
	if err := os.MkdirAll(tmpfsRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	orphanSecretDir, err := os.MkdirTemp(tmpfsRoot, secretDirPrefix+"att_disabled-")
	if err != nil {
		t.Fatal(err)
	}
	lock, err := acquireDirLock(orphanSecretDir, secretLockFileName)
	if err != nil {
		t.Fatal(err)
	}
	_ = lock.Close()

	report := NewStartupReconciler(StartupReconcilerConfig{
		SweepSecrets:    false,
		SecretTmpfsRoot: tmpfsRoot,
	}).Reconcile(context.Background())

	if report.Secrets.Reaped != 0 || report.Secrets.Skipped != 0 || report.Secrets.Failed != 0 {
		t.Fatalf("expected secrets phase skipped when SweepSecrets=false, got %+v", report.Secrets)
	}
	if _, err := os.Stat(orphanSecretDir); err != nil {
		t.Fatalf("expected orphan secret dir untouched when SweepSecrets=false, stat err=%v", err)
	}
}

func TestStartupReconcilerSkipsContainersPhaseWhenContextAlreadyCanceled(t *testing.T) {
	var mu sync.Mutex
	var order []string
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	report := NewStartupReconciler(StartupReconcilerConfig{
		Containers: &orderedContainerSweeper{
			mu:    &mu,
			order: &order,
		},
	}).Reconcile(ctx)

	if len(order) != 0 {
		t.Fatalf("expected container sweeper not invoked on canceled ctx, got order=%v", order)
	}
	if report.Containers.Failed != 1 || !errors.Is(report.Containers.Err, context.Canceled) {
		t.Fatalf("got containers report=%+v, want Failed=1 Err=context.Canceled", report.Containers)
	}
}
