//go:build linux

package runtime

import (
	"bytes"
	"context"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	domainservices "github.com/GroepOnline/Smart-load-orchestra/internal/domain/services"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/mobysidecar"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/image"
	"github.com/moby/moby/api/types/network"
)

type sidecarTestFixture struct {
	drv        *MobyRootlessDriver
	fake       *fakeMobyAPI
	primaryRef string
	pgRef      string
	valkeyRef  string
	now        time.Time
}

func newSidecarTestFixture(t *testing.T, netIsolated bool, dialTCP func(context.Context, string) error) sidecarTestFixture {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	builtAt := now.Add(-1 * time.Hour)
	const (
		primaryDigest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
		pgDigest      = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
		valkeyDigest  = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
		issuer        = "https://token.actions.githubusercontent.example"
		repo          = "GroepOnline/Smart-load-orchestra"
		workflow      = "GroepOnline/Smart-load-orchestra/.github/workflows/build.yml"
	)
	primaryRef := "ghcr.io/groeponline/runner@" + primaryDigest
	pgRef := "ghcr.io/groeponline/postgres@" + pgDigest
	valkeyRef := "ghcr.io/groeponline/valkey@" + valkeyDigest

	ca := newMobyTestSigstoreCA(t, builtAt)
	attDir := t.TempDir()
	fake := newHealthyRootlessFakeMoby()
	for _, item := range []struct{ ref, digest string }{
		{primaryRef, primaryDigest},
		{pgRef, pgDigest},
		{valkeyRef, valkeyDigest},
	} {
		bundle := ca.signBundle(t, item.digest, issuer, repo, workflow, builtAt)
		path := filepath.Join(attDir, strings.TrimPrefix(item.digest, "sha256:")+".sigstore.json")
		if err := os.WriteFile(path, bundle, 0o600); err != nil {
			t.Fatalf("write bundle %s: %v", item.digest, err)
		}
		fake.images[item.ref] = image.InspectResponse{
			ID:          item.digest,
			Created:     builtAt.Format(time.RFC3339),
			RepoDigests: []string{item.ref},
		}
	}
	drv, err := NewMobyRootlessDriver(MobyRootlessConfig{
		Host:                   "/run/user/1000/docker.sock",
		TrustedMaterial:        ca.trusted,
		AttestationDir:         attDir,
		ExpectedIssuer:         issuer,
		ExpectedRepo:           repo,
		ExpectedSignerWorkflow: workflow,
		PidsMax:                256,
		NetworkIsolated:        netIsolated,
		SystemID:               "sys_runner_1",
		Clock:                  mobyTestClock{now: now},
		api:                    fake,
		dialTCP:                dialTCP,
		readinessPollInterval:  5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewMobyRootlessDriver: %v", err)
	}
	return sidecarTestFixture{drv: drv, fake: fake, primaryRef: primaryRef, pgRef: pgRef, valkeyRef: valkeyRef, now: now}
}

func TestMobyRootlessNoServicesUsesZeroExtraDaemonCallsFastPath(t *testing.T) {
	t.Parallel()
	fx := newSidecarTestFixture(t, true, nil)
	spec, err := fx.drv.Prepare(context.Background(), SandboxRequest{
		AttemptID:             "att_fast_path",
		IsolationClass:        string(domain.AdapterMobyRootless),
		IsolationSpec:         map[string]any{"image": fx.primaryRef},
		RunnerImageMaxAgeDays: 7,
		Argv:                  []string{"true"},
		Dir:                   "/tmp/ws/att_fast_path",
		Workspace:             "/tmp/ws/att_fast_path",
	})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	if len(fx.fake.createdNetworks) != 0 || len(fx.fake.createdOpts) != 1 {
		t.Fatalf("fast path created %d networks and %d containers, want 0 and 1", len(fx.fake.createdNetworks), len(fx.fake.createdOpts))
	}
	if fx.fake.createdOpts[0].HostConfig.NetworkMode != "none" || !fx.fake.createdOpts[0].Config.NetworkDisabled {
		t.Fatalf("fast path expected NetworkMode=none and NetworkDisabled=true")
	}
	if err := spec.Cleanup(); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	if len(fx.fake.removedNetworks) != 0 || len(fx.fake.inspectCalls) != 0 {
		t.Fatalf("fast path invoked extra daemon calls: removedNetworks=%d inspectCalls=%d", len(fx.fake.removedNetworks), len(fx.fake.inspectCalls))
	}
}

func TestMobyRootlessSidecarBridgeLifecycleHealthAndTCPReadiness(t *testing.T) {
	t.Parallel()
	var dialed []string
	var dialMu sync.Mutex
	fx := newSidecarTestFixture(t, true, func(_ context.Context, addr string) error {
		dialMu.Lock()
		dialed = append(dialed, addr)
		dialMu.Unlock()
		return nil
	})
	fx.fake.inspectHook = func(containerID string, call int) (container.InspectResponse, error) {
		if containerID == "ctr_a" {
			status := container.Starting
			if call >= 2 {
				status = container.Healthy
			}
			return container.InspectResponse{
				ID:    containerID,
				State: &container.State{Running: true, Status: container.StateRunning, Health: &container.Health{Status: status}},
			}, nil
		}
		return container.InspectResponse{
			ID:    containerID,
			State: &container.State{Running: true, Status: container.StateRunning},
			NetworkSettings: &container.NetworkSettings{
				Networks: map[string]*network.EndpointSettings{
					"net_1": {IPAddress: netip.MustParseAddr("172.28.0.3")},
				},
			},
		}, nil
	}

	req := SandboxRequest{
		AttemptID:             "att_sidecars_ok",
		IsolationClass:        string(domain.AdapterMobyRootless),
		IsolationSpec:         map[string]any{"image": fx.primaryRef},
		RunnerImageMaxAgeDays: 7,
		Argv:                  []string{"go", "test", "./..."},
		Dir:                   "/tmp/ws/att_sidecars_ok",
		Workspace:             "/tmp/ws/att_sidecars_ok",
		SecretDir:             "/dev/shm/chef-secrets/att_sidecars_ok",
		Resources:             &domain.Resources{CPUMillis: 2000, MemoryBytes: 2 << 30},
		Services: []domain.JobService{
			{
				Name:      "postgres",
				Image:     fx.pgRef,
				Env:       map[string]string{"POSTGRES_DB": "app"},
				Ports:     []int32{5432},
				Readiness: &domainservices.JobServiceReadiness{UseContainerHealth: true, TimeoutSeconds: 5},
			},
			{
				Name:  "valkey",
				Image: fx.valkeyRef,
				Ports: []int32{6379},
			},
		},
	}
	spec, err := fx.drv.Prepare(context.Background(), req)
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	if len(fx.fake.createdNetworks) != 1 {
		t.Fatalf("createdNetworks = %d, want 1", len(fx.fake.createdNetworks))
	}
	netCreated := fx.fake.createdNetworks[0]
	if netCreated.opts.Driver != "bridge" || !netCreated.opts.Internal {
		t.Fatalf("attempt network opts = %+v, want bridge + Internal=true", netCreated.opts)
	}
	if len(fx.fake.createdOpts) != 3 {
		t.Fatalf("created containers = %d, want 3 (2 sidecars + 1 primary)", len(fx.fake.createdOpts))
	}
	// Verify sidecar hardening, DNS aliases, and zero workspace/secret mounts.
	for i, wantAlias := range []string{"postgres", "valkey"} {
		sc := fx.fake.createdOpts[i]
		if !sc.HostConfig.ReadonlyRootfs || !slices.Equal(sc.HostConfig.CapDrop, []string{"ALL"}) || len(sc.HostConfig.Mounts) != 0 {
			t.Fatalf("sidecar %s hardening/mounts invalid: readonly=%v capDrop=%v mounts=%v", wantAlias, sc.HostConfig.ReadonlyRootfs, sc.HostConfig.CapDrop, sc.HostConfig.Mounts)
		}
		ep := sc.NetworkingConfig.EndpointsConfig[netCreated.id]
		if ep == nil || !slices.Equal(ep.Aliases, []string{wantAlias}) {
			t.Fatalf("sidecar %s aliases = %+v, want [%s]", wantAlias, ep, wantAlias)
		}
	}
	// Verify total PIDs across primary + sidecars stays within d.pidsMax (256).
	var totalPids int64
	for _, opt := range fx.fake.createdOpts {
		totalPids += *opt.HostConfig.Resources.PidsLimit
	}
	if totalPids > 256 {
		t.Fatalf("combined pids limit = %d, exceeds 256", totalPids)
	}
	var stdout, stderr bytes.Buffer
	code, err := spec.Execute(context.Background(), &stdout, &stderr)
	if err != nil || code != 0 {
		t.Fatalf("Execute = (%d, %v), want (0, nil)", code, err)
	}
	// Sidecars must start before primary container (ctr_c).
	if !slices.Equal(fx.fake.startedIDs, []string{"ctr_a", "ctr_b", "ctr_c"}) {
		t.Fatalf("start order = %v, want [ctr_a ctr_b ctr_c]", fx.fake.startedIDs)
	}
	if !slices.Equal(dialed, []string{"172.28.0.3:6379"}) {
		t.Fatalf("TCP readiness dialed = %v, want [172.28.0.3:6379]", dialed)
	}
	if err := spec.Cleanup(); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	if len(fx.fake.removedIDs) != 3 || !slices.Equal(fx.fake.removedNetworks, []string{netCreated.id}) {
		t.Fatalf("cleanup removed containers=%v networks=%v", fx.fake.removedIDs, fx.fake.removedNetworks)
	}
}

func TestMobyRootlessSidecarStartupFailureAbortsWithLogsAndCleansUp(t *testing.T) {
	t.Parallel()
	fx := newSidecarTestFixture(t, true, nil)
	fx.fake.containerLogs["ctr_a"] = "FATAL: password authentication failed\n"
	fx.fake.inspectHook = func(containerID string, _ int) (container.InspectResponse, error) {
		return container.InspectResponse{
			ID:    containerID,
			State: &container.State{Running: false, Status: container.StateExited, ExitCode: 1},
		}, nil
	}
	spec, err := fx.drv.Prepare(context.Background(), SandboxRequest{
		AttemptID:             "att_sidecar_crash",
		IsolationClass:        string(domain.AdapterMobyRootless),
		IsolationSpec:         map[string]any{"image": fx.primaryRef},
		RunnerImageMaxAgeDays: 7,
		Argv:                  []string{"go", "test"},
		Dir:                   "/tmp/ws/att_sidecar_crash",
		Workspace:             "/tmp/ws/att_sidecar_crash",
		Services:              []domain.JobService{{Name: "postgres", Image: fx.pgRef, Ports: []int32{5432}}},
	})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	var stdout, stderr bytes.Buffer
	code, err := spec.Execute(context.Background(), &stdout, &stderr)
	if err == nil || code == 0 {
		t.Fatalf("expected failure when sidecar exits prematurely, got (%d, %v)", code, err)
	}
	if !strings.Contains(err.Error(), "password authentication failed") || !strings.Contains(stderr.String(), "password authentication failed") {
		t.Fatalf("sidecar logs not surfaced: err=%v stderr=%q", err, stderr.String())
	}
	if slices.Contains(fx.fake.startedIDs, "ctr_b") {
		t.Fatalf("primary container ctr_b should not start after sidecar crash; started=%v", fx.fake.startedIDs)
	}
	if err := spec.Cleanup(); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	if len(fx.fake.removedIDs) != 2 || len(fx.fake.removedNetworks) != 1 {
		t.Fatalf("cleanup removed containers=%v networks=%v", fx.fake.removedIDs, fx.fake.removedNetworks)
	}
}

func TestMobyRootlessRejectsUnverifiedSidecarImageAndHostModeServices(t *testing.T) {
	t.Parallel()
	fx := newSidecarTestFixture(t, true, nil)
	const unknownDigest = "sha256:9999999999999999999999999999999999999999999999999999999999999999"
	_, err := fx.drv.Prepare(context.Background(), SandboxRequest{
		AttemptID:             "att_unverified_sidecar",
		IsolationClass:        string(domain.AdapterMobyRootless),
		IsolationSpec:         map[string]any{"image": fx.primaryRef},
		RunnerImageMaxAgeDays: 7,
		Argv:                  []string{"true"},
		Dir:                   "/tmp/ws/att_unverified_sidecar",
		Workspace:             "/tmp/ws/att_unverified_sidecar",
		Services:              []domain.JobService{{Name: "db", Image: "ghcr.io/groeponline/unverified@" + unknownDigest}},
	})
	if !errors.Is(err, ErrImageUnverified) {
		t.Fatalf("unverified sidecar err = %v, want ErrImageUnverified", err)
	}

	// Host-mode isolation classes must fail closed when services are declared.
	preparer := &jobImpactPreparer{}
	for _, class := range []string{"process", string(domain.AdapterNodeDaemon)} {
		_, hostErr := preparer.prepareSandboxSpec(
			context.Background(),
			Attempt{ID: "att_host", IsolationClass: class},
			AttemptJob{JobID: "job_host", Services: []domain.JobService{{Name: "db", Image: fx.pgRef}}},
			&ExactRepoCheckout{Dir: "/tmp/ws", Workspace: "/tmp/ws"},
			nil,
			[]string{"true"},
			nil,
			"",
		)
		if !errors.Is(hostErr, ErrUnsupportedIsolationClass) {
			t.Fatalf("host-mode %q with services err = %v, want ErrUnsupportedIsolationClass", class, hostErr)
		}
	}
}

func TestMobySweepOrphanContainersReapsSidecarsAndAttemptNetworks(t *testing.T) {
	t.Parallel()
	api := newReconcileFakeMobyAPI()
	api.containers = []container.Summary{
		{
			ID: "ctr_sidecar_dead",
			Labels: map[string]string{
				mobyLabelIsolation:           string(domain.AdapterMobyRootless),
				mobyLabelAttemptID:           "att_dead_1",
				mobyLabelSystemID:            "sys_runner_a",
				mobyLabelRunnerPID:           "41001",
				mobysidecar.LabelRole:        "sidecar",
				mobysidecar.LabelServiceName: "postgres",
			},
		},
	}
	api.networks = []network.Summary{
		{
			Network: network.Network{
				ID:   "net_dead_1",
				Name: "chefgroep-net-att_dead_1",
				Labels: map[string]string{
					mobyLabelIsolation:    string(domain.AdapterMobyRootless),
					mobyLabelAttemptID:    "att_dead_1",
					mobyLabelSystemID:     "sys_runner_a",
					mobyLabelRunnerPID:    "41001",
					mobysidecar.LabelRole: "attempt-network",
				},
			},
		},
		{
			Network: network.Network{
				ID:   "net_live_sibling",
				Name: "chefgroep-net-att_live_1",
				Labels: map[string]string{
					mobyLabelIsolation:    string(domain.AdapterMobyRootless),
					mobyLabelAttemptID:    "att_live_1",
					mobyLabelSystemID:     "sys_runner_a",
					mobyLabelRunnerPID:    "42000",
					mobysidecar.LabelRole: "attempt-network",
				},
			},
		},
	}
	cfg := newReconcileMobyConfig(t, api)
	cfg.SystemID = "sys_runner_a"
	cfg.pidAlive = func(pid int) bool { return pid == 42000 }
	drv, err := NewMobyRootlessDriver(cfg)
	if err != nil {
		t.Fatalf("NewMobyRootlessDriver: %v", err)
	}
	report, err := drv.SweepOrphanContainers(context.Background())
	if err != nil {
		t.Fatalf("SweepOrphanContainers: %v", err)
	}
	if report.Reaped != 2 || report.Skipped != 1 || report.Failed != 0 {
		t.Fatalf("report = %+v, want Reaped=2 Skipped=1 Failed=0", report)
	}
	if !slices.Equal(api.removed, []string{"ctr_sidecar_dead"}) || !slices.Equal(api.removedNetworks, []string{"net_dead_1"}) {
		t.Fatalf("removed containers=%v networks=%v", api.removed, api.removedNetworks)
	}
}

func TestMobyRootlessSidecarsKilledOnContextCancellation(t *testing.T) {
	t.Parallel()
	fx := newSidecarTestFixture(t, true, nil)
	fx.fake.waitBlockCh = make(chan struct{})
	fx.fake.inspectHook = func(containerID string, _ int) (container.InspectResponse, error) {
		return container.InspectResponse{
			ID:    containerID,
			State: &container.State{Running: true, Status: container.StateRunning, Health: &container.Health{Status: container.Healthy}},
		}, nil
	}
	spec, err := fx.drv.Prepare(context.Background(), SandboxRequest{
		AttemptID:             "att_cancel_sidecars",
		IsolationClass:        string(domain.AdapterMobyRootless),
		IsolationSpec:         map[string]any{"image": fx.primaryRef},
		RunnerImageMaxAgeDays: 7,
		Argv:                  []string{"sleep", "60"},
		Dir:                   "/tmp/ws/att_cancel_sidecars",
		Workspace:             "/tmp/ws/att_cancel_sidecars",
		Services:              []domain.JobService{{Name: "postgres", Image: fx.pgRef, Ports: []int32{5432}}},
	})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	execCtx, cancel := context.WithCancel(context.Background())
	go func() {
		for {
			fx.fake.mu.Lock()
			startedPrimary := slices.Contains(fx.fake.startedIDs, "ctr_b")
			fx.fake.mu.Unlock()
			if startedPrimary {
				cancel()
				return
			}
			goruntime.Gosched()
		}
	}()
	var stdout, stderr bytes.Buffer
	code, err := spec.Execute(execCtx, &stdout, &stderr)
	if !errors.Is(err, context.Canceled) || code != 137 {
		t.Fatalf("Execute on cancel = (%d, %v), want (137, context.Canceled)", code, err)
	}
	if !slices.Contains(fx.fake.killedIDs, "ctr_a") || !slices.Contains(fx.fake.killedIDs, "ctr_b") {
		t.Fatalf("expected both sidecar ctr_a and primary ctr_b to be killed; killed=%v", fx.fake.killedIDs)
	}
	if err := spec.Cleanup(); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	if len(fx.fake.removedIDs) != 2 || len(fx.fake.removedNetworks) != 1 {
		t.Fatalf("cleanup removed containers=%v networks=%v", fx.fake.removedIDs, fx.fake.removedNetworks)
	}
}
