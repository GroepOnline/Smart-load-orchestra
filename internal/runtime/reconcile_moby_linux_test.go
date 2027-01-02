//go:build linux

package runtime

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/mobysidecar"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

type reconcileFakeMobyAPI struct {
	*fakeMobyAPI
	mu         sync.Mutex
	containers []container.Summary
	listErr    error
	listOpts   []client.ContainerListOptions
	removeErr  map[string]error
	removed    []string
	listHook   func(ctx context.Context) error
}

func newReconcileFakeMobyAPI() *reconcileFakeMobyAPI {
	return &reconcileFakeMobyAPI{
		fakeMobyAPI: newHealthyRootlessFakeMoby(),
		removeErr:   make(map[string]error),
	}
}

func (f *reconcileFakeMobyAPI) ContainerList(ctx context.Context, opts client.ContainerListOptions) (client.ContainerListResult, error) {
	if f.listHook != nil {
		if err := f.listHook(ctx); err != nil {
			return client.ContainerListResult{}, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listOpts = append(f.listOpts, opts)
	if f.listErr != nil {
		return client.ContainerListResult{}, f.listErr
	}
	return client.ContainerListResult{Items: append([]container.Summary(nil), f.containers...)}, nil
}

func (f *reconcileFakeMobyAPI) ContainerRemove(_ context.Context, containerID string, _ client.ContainerRemoveOptions) (client.ContainerRemoveResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err, ok := f.removeErr[containerID]; ok {
		return client.ContainerRemoveResult{}, err
	}
	f.removed = append(f.removed, containerID)
	return client.ContainerRemoveResult{}, nil
}

func newReconcileMobyConfig(t *testing.T, api mobyAPI) MobyRootlessConfig {
	t.Helper()
	ca := newMobyTestSigstoreCA(t, time.Now().UTC())
	return MobyRootlessConfig{
		Host:            "unix:///run/user/1000/docker.sock",
		TrustedMaterial: ca.trusted,
		AttestationDir:  t.TempDir(),
		ExpectedIssuer:  "https://token.actions.githubusercontent.example",
		ExpectedRepo:    "GroepOnline/Smart-load-orchestra",
		api:             api,
	}
}

func TestMobySweepOrphanContainersReapsDeadAndSkipsLiveSiblings(t *testing.T) {
	api := newReconcileFakeMobyAPI()
	api.containers = []container.Summary{
		{
			ID: "ctr_orphan_dead",
			Labels: map[string]string{
				mobyLabelIsolation: string(domain.AdapterMobyRootless),
				mobyLabelAttemptID: "att_dead_1",
				mobyLabelSystemID:  "sys_runner_a",
				mobyLabelRunnerPID: "41001",
			},
		},
		{
			ID: "ctr_orphan_already_gone",
			Labels: map[string]string{
				mobyLabelIsolation: string(domain.AdapterMobyRootless),
				mobyLabelAttemptID: "att_dead_2",
				mobyLabelSystemID:  "sys_runner_a",
				mobyLabelRunnerPID: "41002",
			},
		},
		{
			ID: "ctr_live_sibling",
			Labels: map[string]string{
				mobyLabelIsolation: string(domain.AdapterMobyRootless),
				mobyLabelAttemptID: "att_live_1",
				mobyLabelSystemID:  "sys_runner_a",
				mobyLabelRunnerPID: "42000",
			},
		},
		{
			ID: "ctr_other_system",
			Labels: map[string]string{
				mobyLabelIsolation: string(domain.AdapterMobyRootless),
				mobyLabelAttemptID: "att_other_sys",
				mobyLabelSystemID:  "sys_runner_b",
				mobyLabelRunnerPID: "41003",
			},
		},
		{
			ID: "ctr_missing_pid",
			Labels: map[string]string{
				mobyLabelIsolation: string(domain.AdapterMobyRootless),
				mobyLabelAttemptID: "att_no_pid",
				mobyLabelSystemID:  "sys_runner_a",
			},
		},
		{
			ID: "ctr_unrelated_host",
			Labels: map[string]string{
				"com.example.app": "unrelated",
			},
		},
		{
			ID: "ctr_remove_error",
			Labels: map[string]string{
				mobyLabelIsolation: string(domain.AdapterMobyRootless),
				mobyLabelAttemptID: "att_fail_rm",
				mobyLabelSystemID:  "sys_runner_a",
				mobyLabelRunnerPID: "41004",
			},
		},
	}
	api.removeErr["ctr_orphan_already_gone"] = errdefs.ErrNotFound
	api.removeErr["ctr_remove_error"] = errors.New("daemon busy")

	cfg := newReconcileMobyConfig(t, api)
	cfg.SystemID = "sys_runner_a"
	cfg.pidAlive = func(pid int) bool { return pid == 42000 }
	drv, err := NewMobyRootlessDriver(cfg)
	if err != nil {
		t.Fatalf("NewMobyRootlessDriver: %v", err)
	}

	report, err := drv.SweepOrphanContainers(context.Background())
	if err == nil {
		t.Fatal("expected partial error from ctr_remove_error, got nil")
	}
	if report.Reaped != 2 {
		t.Fatalf("reaped=%d, want 2", report.Reaped)
	}
	if report.Skipped != 3 {
		t.Fatalf("skipped=%d, want 3 (live sibling + other system + missing pid)", report.Skipped)
	}
	if report.Failed != 1 {
		t.Fatalf("failed=%d, want 1", report.Failed)
	}
	if !slices.Equal(api.removed, []string{"ctr_orphan_dead"}) {
		t.Fatalf("removed=%v, want [ctr_orphan_dead]", api.removed)
	}
	if len(api.listOpts) != 1 || !api.listOpts[0].All {
		t.Fatalf("expected ContainerList(All=true), got %+v", api.listOpts)
	}
}

func TestMobyBuildContainerCreateOptionsIncludesOwnershipLabels(t *testing.T) {
	cfg := newReconcileMobyConfig(t, newReconcileFakeMobyAPI())
	cfg.SystemID = "sys_node_42"
	cfg.runnerPID = 7777
	cfg.pidStartID = func(pid int) (string, bool) {
		if pid == 7777 {
			return "boot-uuid-1:98765", true
		}
		return "", false
	}
	drv, err := NewMobyRootlessDriver(cfg)
	if err != nil {
		t.Fatalf("NewMobyRootlessDriver: %v", err)
	}
	opts := drv.buildPrimaryContainerCreateOptions(SandboxRequest{
		AttemptID: "att_label_check",
		Argv:      []string{"true"},
	}, "ghcr.io/groeponline/runner@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", nil, "")

	labels := opts.Config.Labels
	if labels[mobyLabelAttemptID] != "att_label_check" {
		t.Fatalf("attempt_id label=%q", labels[mobyLabelAttemptID])
	}
	if labels[mobyLabelIsolation] != string(domain.AdapterMobyRootless) {
		t.Fatalf("isolation label=%q", labels[mobyLabelIsolation])
	}
	if labels[mobyLabelSystemID] != "sys_node_42" {
		t.Fatalf("system_id label=%q, want sys_node_42", labels[mobyLabelSystemID])
	}
	if labels[mobyLabelRunnerPID] != strconv.Itoa(7777) {
		t.Fatalf("runner_pid label=%q, want 7777", labels[mobyLabelRunnerPID])
	}
	if labels[mobyLabelRunnerStartID] != "boot-uuid-1:98765" {
		t.Fatalf("runner_start_id label=%q, want boot-uuid-1:98765", labels[mobyLabelRunnerStartID])
	}
}

func TestMobySweepOrphanContainersSkipsOtherSystemWhenDriverSystemIDEmpty(t *testing.T) {
	api := newReconcileFakeMobyAPI()
	api.containers = []container.Summary{
		{
			ID: "ctr_other_sys_dead_pid",
			Labels: map[string]string{
				mobyLabelIsolation: string(domain.AdapterMobyRootless),
				mobyLabelAttemptID: "att_other",
				mobyLabelSystemID:  "sys_other_node",
				mobyLabelRunnerPID: "41099",
			},
		},
	}
	cfg := newReconcileMobyConfig(t, api)
	cfg.SystemID = ""
	cfg.pidAlive = func(int) bool { return false }
	drv, err := NewMobyRootlessDriver(cfg)
	if err != nil {
		t.Fatalf("NewMobyRootlessDriver: %v", err)
	}

	report, err := drv.SweepOrphanContainers(context.Background())
	if err != nil {
		t.Fatalf("SweepOrphanContainers unexpected error: %v", err)
	}
	if report.Reaped != 0 || report.Skipped != 1 || len(api.removed) != 0 {
		t.Fatalf("expected other-system container skipped when driver systemID is empty, got report=%+v removed=%v", report, api.removed)
	}
}

func TestMobySweepOrphanContainersReapsReusedPIDWithMismatchedStartID(t *testing.T) {
	api := newReconcileFakeMobyAPI()
	api.containers = []container.Summary{
		{
			ID: "ctr_reused_pid",
			Labels: map[string]string{
				mobyLabelIsolation:     string(domain.AdapterMobyRootless),
				mobyLabelAttemptID:     "att_reused",
				mobyLabelSystemID:      "sys_runner_a",
				mobyLabelRunnerPID:     "50001",
				mobyLabelRunnerStartID: "boot-old:1111",
			},
		},
		{
			ID: "ctr_live_matching_start",
			Labels: map[string]string{
				mobyLabelIsolation:     string(domain.AdapterMobyRootless),
				mobyLabelAttemptID:     "att_live_match",
				mobyLabelSystemID:      "sys_runner_a",
				mobyLabelRunnerPID:     "50002",
				mobyLabelRunnerStartID: "boot-new:2222",
			},
		},
	}
	cfg := newReconcileMobyConfig(t, api)
	cfg.SystemID = "sys_runner_a"
	cfg.pidAlive = func(int) bool { return true }
	cfg.pidStartID = func(pid int) (string, bool) {
		switch pid {
		case 50001:
			return "boot-new:9999", true
		case 50002:
			return "boot-new:2222", true
		default:
			return "", false
		}
	}
	drv, err := NewMobyRootlessDriver(cfg)
	if err != nil {
		t.Fatalf("NewMobyRootlessDriver: %v", err)
	}

	report, err := drv.SweepOrphanContainers(context.Background())
	if err != nil {
		t.Fatalf("SweepOrphanContainers unexpected error: %v", err)
	}
	if report.Reaped != 1 || report.Skipped != 1 || !slices.Equal(api.removed, []string{"ctr_reused_pid"}) {
		t.Fatalf("got report=%+v removed=%v, want Reaped=1 Skipped=1 removed=[ctr_reused_pid]", report, api.removed)
	}

	// Verify /proc/<pid>/stat parser handles spaces and nested parens in comm.
	statLine := "42 (chef (runner) v1) S 1 42 42 0 -1 4194304 10 0 0 0 1 2 0 0 20 0 4 0 123456789 100 20"
	if got, ok := parseProcStatStartTime(statLine); !ok || got != "123456789" {
		t.Fatalf("parseProcStatStartTime=%q ok=%v, want 123456789 true", got, ok)
	}
	if _, ok := parseProcStatStartTime("malformed"); ok {
		t.Fatal("expected malformed stat line to fail")
	}
	if id, ok := readProcessStartID(1); !ok && id != "" {
		t.Fatalf("unexpected non-empty id %q when ok=false", id)
	}
}

func TestMobySweepOrphanContainersReapsSidecarsAndAttemptNetworks(t *testing.T) {
	api := newReconcileFakeMobyAPI()
	deadLabels := map[string]string{
		mobyLabelIsolation:     string(domain.AdapterMobyRootless),
		mobyLabelAttemptID:     "att_dead_sidecar",
		mobyLabelSystemID:      "sys_runner_a",
		mobyLabelRunnerPID:     "61001",
		mobyLabelRunnerStartID: "boot-old:100",
	}
	liveLabels := map[string]string{
		mobyLabelIsolation:     string(domain.AdapterMobyRootless),
		mobyLabelAttemptID:     "att_live_sidecar",
		mobyLabelSystemID:      "sys_runner_a",
		mobyLabelRunnerPID:     "61002",
		mobyLabelRunnerStartID: "boot-cur:200",
	}
	sidecarLabels := map[string]string{
		mobyLabelIsolation:           string(domain.AdapterMobyRootless),
		mobyLabelAttemptID:           "att_dead_sidecar",
		mobyLabelSystemID:            "sys_runner_a",
		mobyLabelRunnerPID:           "61001",
		mobyLabelRunnerStartID:       "boot-old:100",
		mobysidecar.LabelRole:        "sidecar",
		mobysidecar.LabelServiceName: "postgres",
	}
	api.containers = []container.Summary{
		{ID: "ctr_primary_dead", Labels: deadLabels},
		{ID: "ctr_sidecar_dead", Labels: sidecarLabels},
	}
	api.networkList = []network.Summary{
		{ID: "net_dead_attempt", Name: "chefgroep-att-att_dead_sidecar", Labels: deadLabels},
		{ID: "net_live_attempt", Name: "chefgroep-att-att_live_sidecar", Labels: liveLabels},
	}
	cfg := newReconcileMobyConfig(t, api)
	cfg.SystemID = "sys_runner_a"
	cfg.pidAlive = func(pid int) bool { return pid == 61002 }
	cfg.pidStartID = func(pid int) (string, bool) {
		if pid == 61002 {
			return "boot-cur:200", true
		}
		return "", false
	}
	drv, err := NewMobyRootlessDriver(cfg)
	if err != nil {
		t.Fatalf("NewMobyRootlessDriver: %v", err)
	}

	report, err := drv.SweepOrphanContainers(context.Background())
	if err != nil {
		t.Fatalf("SweepOrphanContainers: %v", err)
	}
	if report.Reaped != 3 || report.Skipped != 1 || report.Failed != 0 {
		t.Fatalf("report=%+v, want Reaped=3 Skipped=1 Failed=0", report)
	}
	if !slices.Equal(api.removed, []string{"ctr_primary_dead", "ctr_sidecar_dead"}) {
		t.Fatalf("removed containers=%v, want [ctr_primary_dead ctr_sidecar_dead]", api.removed)
	}
	if !slices.Equal(api.removedNetIDs, []string{"net_dead_attempt"}) {
		t.Fatalf("removed networks=%v, want [net_dead_attempt]", api.removedNetIDs)
	}
}
