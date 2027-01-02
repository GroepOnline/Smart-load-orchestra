//go:build linux

package runtime

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/mobypod"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/mobysidecar"
	"github.com/GroepOnline/Smart-load-orchestra/internal/sidecar"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/image"
	"github.com/moby/moby/api/types/network"
)

const (
	sidecarTestPrimaryDigest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	sidecarTestPrimaryImage  = "ghcr.io/groeponline/runner@" + sidecarTestPrimaryDigest
	sidecarTestPGDigest      = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
	sidecarTestPGImage       = "ghcr.io/groeponline/postgres@" + sidecarTestPGDigest
	sidecarTestValkeyDigest  = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	sidecarTestValkeyImage   = "ghcr.io/groeponline/valkey@" + sidecarTestValkeyDigest
	sidecarTestProbeDigest   = "sha256:3333333333333333333333333333333333333333333333333333333333333333"
	sidecarTestProbeImage    = "ghcr.io/groeponline/probe@" + sidecarTestProbeDigest
	sidecarTestIssuer        = "https://token.actions.githubusercontent.example"
	sidecarTestRepo          = "GroepOnline/Smart-load-orchestra"
	sidecarTestWorkflow      = "GroepOnline/Smart-load-orchestra/.github/workflows/build.yml"
)

func setupSidecarTestDriver(t *testing.T, fake *fakeMobyAPI, dialTCP func(context.Context, string) error, signSidecars bool) (*MobyRootlessDriver, time.Time) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	builtAt := now.Add(-2 * time.Hour)
	ca := newMobyTestSigstoreCA(t, builtAt)
	attDir := t.TempDir()

	writeBundle := func(digest, imgRef string) {
		bundle := ca.signBundle(t, digest, sidecarTestIssuer, sidecarTestRepo, sidecarTestWorkflow, builtAt)
		path := filepath.Join(attDir, strings.TrimPrefix(digest, "sha256:")+".sigstore.json")
		if err := os.WriteFile(path, bundle, 0o600); err != nil {
			t.Fatalf("write bundle: %v", err)
		}
		fake.images[imgRef] = image.InspectResponse{
			ID:          digest,
			Created:     builtAt.Format(time.RFC3339),
			RepoDigests: []string{imgRef},
		}
	}
	writeBundle(sidecarTestPrimaryDigest, sidecarTestPrimaryImage)
	if signSidecars {
		writeBundle(sidecarTestPGDigest, sidecarTestPGImage)
		writeBundle(sidecarTestValkeyDigest, sidecarTestValkeyImage)
		writeBundle(sidecarTestProbeDigest, sidecarTestProbeImage)
	}

	drv, err := NewMobyRootlessDriver(MobyRootlessConfig{
		Host:                   "/run/user/1000/docker.sock",
		TrustedMaterial:        ca.trusted,
		AttestationDir:         attDir,
		ExpectedIssuer:         sidecarTestIssuer,
		ExpectedRepo:           sidecarTestRepo,
		ExpectedSignerWorkflow: sidecarTestWorkflow,
		ProbeImage:             sidecarTestProbeImage,
		PidsMax:                256,
		NetworkIsolated:        true,
		SystemID:               "sys_test_1",
		Clock:                  mobyTestClock{now: now},
		api:                    fake,
		dialTCP:                dialTCP,
	})
	if err != nil {
		t.Fatalf("NewMobyRootlessDriver: %v", err)
	}
	return drv, now
}

func baseSidecarSandboxRequest(services []domain.ServiceContainer) SandboxRequest {
	return SandboxRequest{
		AttemptID:             "att_sidecar_1",
		IsolationClass:        string(domain.AdapterMobyRootless),
		IsolationSpec:         map[string]any{"image": sidecarTestPrimaryImage},
		RunnerImageMaxAgeDays: 7,
		Argv:                  []string{"go", "test", "./..."},
		Dir:                   "/tmp/ws/att_sidecar_1",
		Workspace:             "/tmp/ws/att_sidecar_1",
		SecretDir:             "/dev/shm/chef-secrets/att_sidecar_1",
		Env:                   []string{"PATH=/usr/bin:/bin"},
		Resources:             &domain.Resources{CPUMillis: 2000, MemoryBytes: 2 << 30},
		SidecarServices:       services,
	}
}

func TestMobySidecarFastPathSkipsBridgeNetworkWithoutServices(t *testing.T) {
	t.Parallel()
	fake := newHealthyRootlessFakeMoby()
	drv, _ := setupSidecarTestDriver(t, fake, nil, false)

	spec, err := drv.Prepare(context.Background(), baseSidecarSandboxRequest(nil))
	if err != nil {
		t.Fatalf("Prepare without services: %v", err)
	}
	if len(fake.createdNets) != 0 {
		t.Fatalf("createdNets=%d, want 0 on single-container fast path", len(fake.createdNets))
	}
	if fake.createdOpts[0].HostConfig.NetworkMode != "none" || !fake.createdOpts[0].Config.NetworkDisabled {
		t.Fatalf("fast path network mode=%q disabled=%v, want none/true", fake.createdOpts[0].HostConfig.NetworkMode, fake.createdOpts[0].Config.NetworkDisabled)
	}
	if err := spec.Cleanup(); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	if len(fake.removedNetIDs) != 0 {
		t.Fatalf("removedNetIDs=%v, want empty", fake.removedNetIDs)
	}
}

func TestMobySidecarBridgeNetworkHardeningReadinessAndCleanup(t *testing.T) {
	t.Parallel()
	fake := newHealthyRootlessFakeMoby()
	var inspectCalls atomic.Int32
	var dialedAddrs []string
	fake.inspectHook = func(containerID string) (container.InspectResponse, error) {
		if containerID == "ctr_a" {
			n := inspectCalls.Add(1)
			status := container.Starting
			if n >= 2 {
				status = container.Healthy
			}
			return container.InspectResponse{
				ID: containerID,
				State: &container.State{
					Status:  container.StateRunning,
					Running: true,
					Health:  &container.Health{Status: status},
				},
			}, nil
		}
		return container.InspectResponse{
			ID:    containerID,
			State: &container.State{Status: container.StateRunning, Running: true},
			NetworkSettings: &container.NetworkSettings{
				Networks: map[string]*network.EndpointSettings{
					"chefgroep-att-att_sidecar_1": {
						IPAddress: netip.MustParseAddr("172.20.0.3"),
					},
				},
			},
		}, nil
	}
	dialTCP := func(_ context.Context, addr string) error {
		dialedAddrs = append(dialedAddrs, addr)
		return nil
	}
	drv, _ := setupSidecarTestDriver(t, fake, dialTCP, true)

	services := []domain.ServiceContainer{
		{
			Name:  "postgres",
			Image: sidecarTestPGImage,
			Env:   map[string]string{"POSTGRES_DB": "testdb"},
			Readiness: &sidecar.ServiceReadinessCheck{
				TimeoutSec: 5,
				IntervalMs: 50,
			},
			Resources: &sidecar.ServiceResources{CPUMillis: 1000, MemoryBytes: 512 << 20},
		},
		{
			Name:  "valkey",
			Image: sidecarTestValkeyImage,
			Readiness: &sidecar.ServiceReadinessCheck{
				TCPPort:    6379,
				TimeoutSec: 5,
				IntervalMs: 50,
			},
		},
	}

	spec, err := drv.Prepare(context.Background(), baseSidecarSandboxRequest(services))
	if err != nil {
		t.Fatalf("Prepare with sidecars: %v", err)
	}
	if len(fake.createdNets) != 1 {
		t.Fatalf("createdNets=%d, want 1", len(fake.createdNets))
	}
	netSpec := fake.createdNets[0]
	if netSpec.opts.Driver != "bridge" || !netSpec.opts.Internal {
		t.Fatalf("bridge network opts=%+v, want Driver=bridge Internal=true", netSpec.opts)
	}
	if len(fake.createdOpts) != 3 {
		t.Fatalf("createdOpts=%d, want 3 (2 sidecars + 1 primary)", len(fake.createdOpts))
	}
	pgOpts := fake.createdOpts[0]
	if len(pgOpts.HostConfig.Mounts) != 0 {
		t.Fatalf("sidecar received mounts %+v, want none", pgOpts.HostConfig.Mounts)
	}
	if !pgOpts.HostConfig.ReadonlyRootfs || !slices.Equal(pgOpts.HostConfig.CapDrop, []string{"ALL"}) {
		t.Fatalf("sidecar missing rootless hardening: %+v", pgOpts.HostConfig)
	}
	pgEp := pgOpts.NetworkingConfig.EndpointsConfig[netSpec.name]
	if pgEp == nil || !slices.Equal(pgEp.Aliases, []string{"postgres"}) {
		t.Fatalf("sidecar missing DNS alias: %+v", pgEp)
	}
	primaryOpts := fake.createdOpts[2]
	if primaryOpts.Config.NetworkDisabled || string(primaryOpts.HostConfig.NetworkMode) != netSpec.name {
		t.Fatalf("primary container not attached to attempt network: mode=%q disabled=%v", primaryOpts.HostConfig.NetworkMode, primaryOpts.Config.NetworkDisabled)
	}
	totalPids := *fake.createdOpts[0].HostConfig.PidsLimit +
		*fake.createdOpts[1].HostConfig.PidsLimit +
		*fake.createdOpts[2].HostConfig.PidsLimit
	if totalPids > 256 {
		t.Fatalf("combined pids limit = %d, want <= 256", totalPids)
	}

	var stdout, stderr bytes.Buffer
	code, err := spec.Execute(context.Background(), &stdout, &stderr)
	if err != nil || code != 0 {
		t.Fatalf("Execute code=%d err=%v", code, err)
	}
	if !slices.Equal(fake.startedIDs, []string{"ctr_a", "ctr_b", "ctr_c"}) {
		t.Fatalf("start order=%v, want [ctr_a ctr_b ctr_c]", fake.startedIDs)
	}
	if !slices.Equal(dialedAddrs, []string{"172.20.0.3:6379"}) {
		t.Fatalf("dialedAddrs=%v, want [172.20.0.3:6379]", dialedAddrs)
	}
	if err := spec.Cleanup(); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	if !slices.Equal(fake.removedIDs, []string{"ctr_c", "ctr_a", "ctr_b"}) {
		t.Fatalf("removedIDs=%v, want [ctr_c ctr_a ctr_b]", fake.removedIDs)
	}
	if !slices.Equal(fake.removedNetIDs, []string{"net_1"}) {
		t.Fatalf("removedNetIDs=%v, want [net_1]", fake.removedNetIDs)
	}
}

func TestMobySidecarReadinessFailureAbortsBeforePrimaryWithLogs(t *testing.T) {
	t.Parallel()
	fake := newHealthyRootlessFakeMoby()
	fake.logsByContainer = map[string]string{
		"ctr_a": "FATAL: database initialization failed",
	}
	fake.inspectHook = func(containerID string) (container.InspectResponse, error) {
		return container.InspectResponse{
			ID: containerID,
			State: &container.State{
				Status:   container.StateExited,
				Running:  false,
				ExitCode: 2,
			},
		}, nil
	}
	drv, _ := setupSidecarTestDriver(t, fake, nil, true)

	spec, err := drv.Prepare(context.Background(), baseSidecarSandboxRequest([]domain.ServiceContainer{
		{Name: "postgres", Image: sidecarTestPGImage},
	}))
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	var stdout, stderr bytes.Buffer
	code, err := spec.Execute(context.Background(), &stdout, &stderr)
	if code != 126 || err == nil {
		t.Fatalf("Execute code=%d err=%v, want 126 and error", code, err)
	}
	if !strings.Contains(err.Error(), "FATAL: database initialization failed") {
		t.Fatalf("err=%q, want captured sidecar logs", err.Error())
	}
	if !strings.Contains(stderr.String(), "FATAL: database initialization failed") {
		t.Fatalf("stderr=%q, want captured sidecar logs", stderr.String())
	}
	if slices.Contains(fake.startedIDs, "ctr_b") {
		t.Fatalf("primary container ctr_b should not have started: startedIDs=%v", fake.startedIDs)
	}
	if err := spec.Cleanup(); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	if !slices.Equal(fake.removedNetIDs, []string{"net_1"}) {
		t.Fatalf("removedNetIDs=%v, want [net_1]", fake.removedNetIDs)
	}
}

func TestMobySidecarRejectsUnverifiedImageAndRollsBackOnCreateError(t *testing.T) {
	t.Parallel()
	t.Run("missing attestation fails closed", func(t *testing.T) {
		t.Parallel()
		fake := newHealthyRootlessFakeMoby()
		drv, _ := setupSidecarTestDriver(t, fake, nil, false)
		_, err := drv.Prepare(context.Background(), baseSidecarSandboxRequest([]domain.ServiceContainer{
			{Name: "postgres", Image: sidecarTestPGImage},
		}))
		if !errors.Is(err, ErrImageUnverified) {
			t.Fatalf("err=%v, want ErrImageUnverified", err)
		}
		if len(fake.createdNets) != 0 {
			t.Fatalf("createdNets=%d, want 0 when attestation fails", len(fake.createdNets))
		}
	})

	t.Run("partial container create rolls back network and sidecars", func(t *testing.T) {
		t.Parallel()
		fake := newHealthyRootlessFakeMoby()
		fake.createErrOnSeq = 2
		fake.createErr = errors.New("daemon create boom")
		drv, _ := setupSidecarTestDriver(t, fake, nil, true)
		_, err := drv.Prepare(context.Background(), baseSidecarSandboxRequest([]domain.ServiceContainer{
			{Name: "postgres", Image: sidecarTestPGImage},
		}))
		if err == nil || !strings.Contains(err.Error(), "daemon create boom") {
			t.Fatalf("err=%v, want daemon create boom", err)
		}
		if !slices.Equal(fake.removedIDs, []string{"ctr_a"}) || !slices.Equal(fake.removedNetIDs, []string{"net_1"}) {
			t.Fatalf("rollback removedIDs=%v removedNetIDs=%v, want [ctr_a] [net_1]", fake.removedIDs, fake.removedNetIDs)
		}
	})
}

func TestNonMobyIsolationClassesRejectSidecarServicesFailClosed(t *testing.T) {
	t.Parallel()
	services := []domain.ServiceContainer{{Name: "postgres", Image: sidecarTestPGImage}}
	p := &jobImpactPreparer{}
	for _, class := range []string{"process", string(domain.AdapterNodeDaemon)} {
		_, err := p.prepareSandboxSpec(
			context.Background(),
			Attempt{ID: "att_1", IsolationClass: class},
			AttemptJob{Services: services},
			&ExactRepoCheckout{Dir: "/tmp/ws", Workspace: "/tmp/ws"},
			nil,
			nil,
			[]string{"true"},
			nil,
			"",
		)
		if !errors.Is(err, ErrUnsupportedIsolationClass) {
			t.Fatalf("isolationClass=%q err=%v, want ErrUnsupportedIsolationClass", class, err)
		}
	}

	linuxDrv := &LinuxSandboxDriver{}
	_, err := linuxDrv.Prepare(context.Background(), SandboxRequest{
		AttemptID:       "att_2",
		IsolationClass:  string(domain.AdapterLinuxSandbox),
		Argv:            []string{"true"},
		SidecarServices: services,
	})
	if !errors.Is(err, ErrUnsupportedIsolationClass) {
		t.Fatalf("linux-sandbox err=%v, want ErrUnsupportedIsolationClass", err)
	}
}

func TestMobySidecarDefaultEphemeralProbeBridgeHardening(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	fake := newHealthyRootlessFakeMoby()
	fake.inspectHook = func(containerID string) (container.InspectResponse, error) {
		return container.InspectResponse{
			ID:    containerID,
			State: &container.State{Status: container.StateRunning, Running: true},
			NetworkSettings: &container.NetworkSettings{
				Networks: map[string]*network.EndpointSettings{
					"chefgroep-att-att_sidecar_1": {IPAddress: netip.MustParseAddr("172.20.0.4")},
				},
			},
		}, nil
	}
	drv, _ := setupSidecarTestDriver(t, fake, nil, true)

	spec, err := drv.Prepare(ctx, baseSidecarSandboxRequest([]domain.ServiceContainer{{
		Name:  "valkey",
		Image: sidecarTestValkeyImage,
		Readiness: &sidecar.ServiceReadinessCheck{
			TCPPort:    6379,
			TimeoutSec: 5,
			IntervalMs: 50,
		},
	}}))
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	var stdout, stderr bytes.Buffer
	code, err := spec.Execute(ctx, &stdout, &stderr)
	if err != nil || code != 0 {
		t.Fatalf("Execute = (%d, %v), want (0, nil)", code, err)
	}
	if len(fake.createdOpts) != 3 {
		t.Fatalf("createdOpts = %d, want 3", len(fake.createdOpts))
	}
	probeOpts := fake.createdOpts[2]
	if probeOpts.Config.Image != sidecarTestProbeImage {
		t.Fatalf("probe image = %q, want %q", probeOpts.Config.Image, sidecarTestProbeImage)
	}
	if probeOpts.HostConfig.NetworkMode != "chefgroep-att-att_sidecar_1" || probeOpts.Config.NetworkDisabled {
		t.Fatalf("probe network wrong: mode=%q disabled=%v", probeOpts.HostConfig.NetworkMode, probeOpts.Config.NetworkDisabled)
	}
	if probeOpts.NetworkingConfig == nil || probeOpts.NetworkingConfig.EndpointsConfig["chefgroep-att-att_sidecar_1"] == nil {
		t.Fatalf("probe missing attempt bridge endpoint config: %+v", probeOpts.NetworkingConfig)
	}
	if !probeOpts.HostConfig.ReadonlyRootfs || probeOpts.HostConfig.Privileged || !slices.Equal(probeOpts.HostConfig.CapDrop, []string{"ALL"}) {
		t.Fatalf("probe hardening wrong: %+v", probeOpts.HostConfig)
	}
	if probeOpts.HostConfig.PidsLimit == nil || *probeOpts.HostConfig.PidsLimit != mobypod.PausePidsLimit {
		t.Fatalf("probe PidsLimit = %v, want %d", probeOpts.HostConfig.PidsLimit, mobypod.PausePidsLimit)
	}
	if probeOpts.Config.Labels[mobysidecar.LabelRole] != mobysidecar.RoleProbe || probeOpts.Config.Labels[mobysidecar.LabelServiceName] != "valkey" {
		t.Fatalf("probe labels = %v", probeOpts.Config.Labels)
	}
	if !slices.Contains(probeOpts.Config.Cmd, "172.20.0.4:6379") {
		t.Fatalf("probe cmd = %v, want target 172.20.0.4:6379", probeOpts.Config.Cmd)
	}
	if !slices.Equal(fake.removedIDs, []string{"ctr_c"}) {
		t.Fatalf("ephemeral probe ctr_c not removed: removedIDs=%v", fake.removedIDs)
	}
}

func TestMobySidecarDefaultEphemeralProbeFailClosedAndEarlyExit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("open host port does not cause false positive when bridge probe container fails", func(t *testing.T) {
		t.Parallel()
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer func() { _ = ln.Close() }()
		hostPort := int32(ln.Addr().(*net.TCPAddr).Port)

		fake := newHealthyRootlessFakeMoby()
		fake.exitCode = 1
		fake.inspectHook = func(containerID string) (container.InspectResponse, error) {
			return container.InspectResponse{
				ID:    containerID,
				State: &container.State{Status: container.StateRunning, Running: true},
				NetworkSettings: &container.NetworkSettings{
					Networks: map[string]*network.EndpointSettings{
						"chefgroep-att-att_sidecar_1": {IPAddress: netip.MustParseAddr("172.20.0.4")},
					},
				},
			}, nil
		}
		drv, _ := setupSidecarTestDriver(t, fake, nil, true)

		spec, err := drv.Prepare(ctx, baseSidecarSandboxRequest([]domain.ServiceContainer{{
			Name:  "valkey",
			Image: sidecarTestValkeyImage,
			Readiness: &sidecar.ServiceReadinessCheck{
				TCPPort:    hostPort,
				TimeoutSec: 2,
				IntervalMs: 50,
			},
		}}))
		if err != nil {
			t.Fatalf("Prepare: %v", err)
		}
		var stdout, stderr bytes.Buffer
		code, err := spec.Execute(ctx, &stdout, &stderr)
		if code != 126 || err == nil {
			t.Fatalf("Execute = (%d, %v), want (126, err) despite open host port", code, err)
		}
		if !slices.Contains(fake.removedIDs, "ctr_c") {
			t.Fatalf("expected failed probe container ctr_c removed, got %v", fake.removedIDs)
		}
	})

	t.Run("early sidecar exit kills and removes active bridge probe container", func(t *testing.T) {
		t.Parallel()
		fake := newHealthyRootlessFakeMoby()
		fake.waitBlockCh = make(chan struct{})
		fake.logsByContainer = map[string]string{"ctr_a": "fatal: sidecar crashed"}
		var inspectCalls atomic.Int32
		fake.inspectHook = func(containerID string) (container.InspectResponse, error) {
			if inspectCalls.Add(1) <= 2 {
				return container.InspectResponse{
					ID:    containerID,
					State: &container.State{Status: container.StateRunning, Running: true},
					NetworkSettings: &container.NetworkSettings{
						Networks: map[string]*network.EndpointSettings{
							"chefgroep-att-att_sidecar_1": {IPAddress: netip.MustParseAddr("172.20.0.4")},
						},
					},
				}, nil
			}
			return container.InspectResponse{
				ID:    containerID,
				State: &container.State{Status: container.StateExited, Running: false, ExitCode: 137},
			}, nil
		}
		drv, _ := setupSidecarTestDriver(t, fake, nil, true)

		spec, err := drv.Prepare(ctx, baseSidecarSandboxRequest([]domain.ServiceContainer{{
			Name:  "valkey",
			Image: sidecarTestValkeyImage,
			Readiness: &sidecar.ServiceReadinessCheck{
				TCPPort:    6379,
				TimeoutSec: 5,
				IntervalMs: 50,
			},
		}}))
		if err != nil {
			t.Fatalf("Prepare: %v", err)
		}
		var stdout, stderr bytes.Buffer
		code, err := spec.Execute(ctx, &stdout, &stderr)
		if code != 126 || err == nil || !strings.Contains(err.Error(), "fatal: sidecar crashed") {
			t.Fatalf("Execute = (%d, %v), want (126, err with logs)", code, err)
		}
		if !slices.Contains(fake.killedIDs, "ctr_c") || !slices.Contains(fake.removedIDs, "ctr_c") {
			t.Fatalf("expected probe container ctr_c killed and removed, killed=%v removed=%v", fake.killedIDs, fake.removedIDs)
		}
	})
}
