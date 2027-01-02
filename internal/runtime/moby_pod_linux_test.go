//go:build linux

package runtime

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/mobypod"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/image"
	"github.com/moby/moby/client"
)

type podFakeMobyAPI struct {
	*fakeMobyAPI
	mu            sync.Mutex
	createFailAt  int
	startFailID   string
	onStart       func(containerID string)
	inspectStates map[string]*container.State
}

func (f *podFakeMobyAPI) ContainerCreate(ctx context.Context, opts client.ContainerCreateOptions) (client.ContainerCreateResult, error) {
	f.mu.Lock()
	failAt := f.createFailAt
	f.mu.Unlock()
	if failAt > 0 && len(f.createdOpts)+1 == failAt {
		return client.ContainerCreateResult{}, errors.New("simulated create failure")
	}
	return f.fakeMobyAPI.ContainerCreate(ctx, opts)
}

func (f *podFakeMobyAPI) ContainerStart(ctx context.Context, containerID string, opts client.ContainerStartOptions) (client.ContainerStartResult, error) {
	f.mu.Lock()
	failID := f.startFailID
	onStart := f.onStart
	f.mu.Unlock()
	if failID != "" && containerID == failID {
		return client.ContainerStartResult{}, errors.New("simulated start failure")
	}
	res, err := f.fakeMobyAPI.ContainerStart(ctx, containerID, opts)
	if err == nil && onStart != nil {
		onStart(containerID)
	}
	return res, err
}

func (f *podFakeMobyAPI) ContainerInspect(ctx context.Context, containerID string, opts client.ContainerInspectOptions) (client.ContainerInspectResult, error) {
	f.mu.Lock()
	st := f.inspectStates[containerID]
	f.mu.Unlock()
	if st != nil {
		return client.ContainerInspectResult{
			Container: container.InspectResponse{ID: containerID, State: st},
		}, nil
	}
	return f.fakeMobyAPI.ContainerInspect(ctx, containerID, opts)
}

type podTestFixture struct {
	now       time.Time
	primary   string
	pause     string
	postgres  string
	valkey    string
	fake      *podFakeMobyAPI
	drv       *MobyRootlessDriver
	ca        *mobyTestSigstoreCA
	attDir    string
	issuer    string
	repo      string
	workflow  string
	builtAt   time.Time
	probeHits []string
}

func newPodTestFixture(t *testing.T) *podTestFixture {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	builtAt := now.Add(-1 * time.Hour)
	const (
		issuer   = "https://token.actions.githubusercontent.example"
		repo     = "GroepOnline/Smart-load-orchestra"
		workflow = "GroepOnline/Smart-load-orchestra/.github/workflows/build.yml"
		dPrimary = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
		dPause   = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
		dPG      = "sha256:3333333333333333333333333333333333333333333333333333333333333333"
		dValkey  = "sha256:4444444444444444444444444444444444444444444444444444444444444444"
	)
	ca := newMobyTestSigstoreCA(t, builtAt)
	attDir := t.TempDir()
	fake := &podFakeMobyAPI{
		fakeMobyAPI:   newHealthyRootlessFakeMoby(),
		inspectStates: make(map[string]*container.State),
	}
	fake.stdoutData = "pod test ok\n"

	registerImg := func(name, dg string) string {
		ref := name + "@" + dg
		bundle := ca.signBundle(t, dg, issuer, repo, workflow, builtAt)
		path := filepath.Join(attDir, strings.TrimPrefix(dg, "sha256:")+".sigstore.json")
		if err := os.WriteFile(path, bundle, 0o600); err != nil {
			t.Fatalf("write bundle: %v", err)
		}
		fake.images[ref] = image.InspectResponse{
			ID:          dg,
			Created:     builtAt.Format(time.RFC3339),
			RepoDigests: []string{ref},
		}
		return ref
	}

	f := &podTestFixture{
		now:      now,
		builtAt:  builtAt,
		primary:  registerImg("ghcr.io/groeponline/runner", dPrimary),
		pause:    registerImg("ghcr.io/groeponline/pause", dPause),
		postgres: registerImg("ghcr.io/groeponline/postgres", dPG),
		valkey:   registerImg("ghcr.io/groeponline/valkey", dValkey),
		fake:     fake,
		ca:       ca,
		attDir:   attDir,
		issuer:   issuer,
		repo:     repo,
		workflow: workflow,
	}

	drv, err := NewMobyRootlessDriver(MobyRootlessConfig{
		Host:                   "/run/user/1000/docker.sock",
		TrustedMaterial:        ca.trusted,
		AttestationDir:         attDir,
		ExpectedIssuer:         issuer,
		ExpectedRepo:           repo,
		ExpectedSignerWorkflow: workflow,
		PauseImage:             f.pause,
		PidsMax:                256,
		NetworkIsolated:        true,
		SystemID:               "sys_pod_1",
		runnerPID:              9001,
		Clock:                  mobyTestClock{now: now},
		api:                    fake,
	})
	if err != nil {
		t.Fatalf("NewMobyRootlessDriver: %v", err)
	}
	drv.readinessProbe = func(_ context.Context, req mobypod.ReadinessProbeRequest) error {
		f.probeHits = append(f.probeHits, req.SidecarID)
		return nil
	}
	f.drv = drv
	return f
}

func (f *podTestFixture) podRequest() SandboxRequest {
	pgPids := int64(64)
	return SandboxRequest{
		AttemptID:             "att_pod_1",
		IsolationClass:        string(domain.AdapterMobyRootless),
		IsolationSpec:         map[string]any{"image": f.primary},
		RunnerImageMaxAgeDays: 7,
		Argv:                  []string{"go", "test", "./..."},
		Dir:                   "/tmp/ws/att_pod_1",
		Workspace:             "/tmp/ws/att_pod_1",
		SecretDir:             "/tmp/sec/att_pod_1",
		Env:                   []string{"CI=true"},
		Resources:             &domain.Resources{CPUMillis: 2000, MemoryBytes: 2 << 30},
		Services: []SandboxService{
			{
				Name: "postgres-16",
				Template: domain.ServiceTemplate{
					Image:     f.postgres,
					Env:       map[string]string{"POSTGRES_PASSWORD": "test"},
					Ports:     []int{5432},
					Readiness: &domain.ServiceReadinessProbe{Port: 5432, IntervalMs: 100, TimeoutMs: 5000},
					Resources: domain.Resources{CPUMillis: 1000, MemoryBytes: 512 << 20},
					PidsLimit: &pgPids,
				},
			},
			{
				Name: "valkey-8",
				Template: domain.ServiceTemplate{
					Image:     f.valkey,
					Ports:     []int{6379},
					Resources: domain.Resources{CPUMillis: 500, MemoryBytes: 256 << 20},
				},
			},
		},
	}
}

func TestMobyPodSharedNetNSReadinessAndReverseCleanup(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newPodTestFixture(t)

	spec, err := f.drv.Prepare(ctx, f.podRequest())
	if err != nil {
		t.Fatalf("Prepare pod: %v", err)
	}
	if len(f.fake.createdOpts) != 4 {
		t.Fatalf("createdOpts len = %d, want 4 (pause + 2 sidecars + primary)", len(f.fake.createdOpts))
	}

	pauseOpts := f.fake.createdOpts[0]
	if pauseOpts.HostConfig.NetworkMode != "none" || !pauseOpts.Config.NetworkDisabled {
		t.Fatalf("pause network isolation wrong: mode=%q disabled=%v", pauseOpts.HostConfig.NetworkMode, pauseOpts.Config.NetworkDisabled)
	}
	if !pauseOpts.HostConfig.ReadonlyRootfs || !slices.Equal(pauseOpts.HostConfig.CapDrop, []string{"ALL"}) {
		t.Fatalf("pause hardening wrong: %+v", pauseOpts.HostConfig)
	}
	if pauseOpts.HostConfig.PidsLimit == nil || *pauseOpts.HostConfig.PidsLimit != mobypod.PausePidsLimit {
		t.Fatalf("pause PidsLimit = %v, want %d", pauseOpts.HostConfig.PidsLimit, mobypod.PausePidsLimit)
	}
	if pauseOpts.Config.Labels[mobypod.LabelPodRole] != mobypod.RolePause {
		t.Fatalf("pause pod_role = %q", pauseOpts.Config.Labels[mobypod.LabelPodRole])
	}

	for idx, wantName := range []string{"postgres-16", "valkey-8"} {
		sc := f.fake.createdOpts[idx+1]
		if sc.HostConfig.NetworkMode != "container:ctr_a" || sc.Config.NetworkDisabled {
			t.Fatalf("sidecar %s network mode wrong: mode=%q disabled=%v", wantName, sc.HostConfig.NetworkMode, sc.Config.NetworkDisabled)
		}
		if len(sc.HostConfig.Mounts) != 0 {
			t.Fatalf("sidecar %s must not mount workspace or SecretDir, got %+v", wantName, sc.HostConfig.Mounts)
		}
		if !sc.HostConfig.ReadonlyRootfs || !slices.Equal(sc.HostConfig.CapDrop, []string{"ALL"}) {
			t.Fatalf("sidecar %s hardening wrong: %+v", wantName, sc.HostConfig)
		}
		if sc.Config.Labels[mobypod.LabelPodRole] != mobypod.RoleSidecar || sc.Config.Labels[mobypod.LabelServiceName] != wantName {
			t.Fatalf("sidecar %s labels = %v", wantName, sc.Config.Labels)
		}
	}

	primaryOpts := f.fake.createdOpts[3]
	if primaryOpts.HostConfig.NetworkMode != "container:ctr_a" || primaryOpts.Config.NetworkDisabled {
		t.Fatalf("primary network mode wrong: mode=%q disabled=%v", primaryOpts.HostConfig.NetworkMode, primaryOpts.Config.NetworkDisabled)
	}
	if primaryOpts.Config.Labels[mobypod.LabelPodRole] != mobypod.RolePrimary {
		t.Fatalf("primary pod_role = %q", primaryOpts.Config.Labels[mobypod.LabelPodRole])
	}

	var stdout, stderr bytes.Buffer
	code, err := spec.Execute(ctx, &stdout, &stderr)
	if err != nil || code != 0 {
		t.Fatalf("Execute = (%d, %v), want (0, nil)", code, err)
	}
	if !slices.Equal(f.fake.startedIDs, []string{"ctr_a", "ctr_b", "ctr_c", "ctr_d"}) {
		t.Fatalf("startedIDs = %v, want [ctr_a ctr_b ctr_c ctr_d]", f.fake.startedIDs)
	}
	if !slices.Equal(f.probeHits, []string{"ctr_b", "ctr_c"}) {
		t.Fatalf("probeHits = %v, want [ctr_b ctr_c]", f.probeHits)
	}
	if !slices.Equal(f.fake.killedIDs, []string{"ctr_c", "ctr_b", "ctr_a"}) {
		t.Fatalf("killedIDs = %v, want reverse support kill [ctr_c ctr_b ctr_a]", f.fake.killedIDs)
	}

	if err := spec.Cleanup(); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	if !slices.Equal(f.fake.removedIDs, []string{"ctr_d", "ctr_c", "ctr_b", "ctr_a"}) {
		t.Fatalf("removedIDs = %v, want reverse [ctr_d ctr_c ctr_b ctr_a]", f.fake.removedIDs)
	}
}

func TestMobyPodFailuresRollbackAndCancellation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("unverified sidecar fails before container create", func(t *testing.T) {
		f := newPodTestFixture(t)
		req := f.podRequest()
		req.Services[0].Template.Image = "ghcr.io/groeponline/evil@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		if _, err := f.drv.Prepare(ctx, req); !errors.Is(err, ErrImageUnverified) {
			t.Fatalf("err = %v, want ErrImageUnverified", err)
		}
		if len(f.fake.createdOpts) != 0 {
			t.Fatalf("expected 0 containers created, got %d", len(f.fake.createdOpts))
		}
	})

	t.Run("create failure rolls back earlier pod containers in reverse", func(t *testing.T) {
		f := newPodTestFixture(t)
		f.fake.createFailAt = 3
		if _, err := f.drv.Prepare(ctx, f.podRequest()); err == nil {
			t.Fatal("expected Prepare failure")
		}
		if !slices.Equal(f.fake.removedIDs, []string{"ctr_b", "ctr_a"}) {
			t.Fatalf("rollback removedIDs = %v, want [ctr_b ctr_a]", f.fake.removedIDs)
		}
	})

	t.Run("sidecar premature exit aborts before primary starts", func(t *testing.T) {
		f := newPodTestFixture(t)
		f.fake.inspectStates["ctr_b"] = &container.State{Running: false, Status: container.StateExited, ExitCode: 1}
		spec, err := f.drv.Prepare(ctx, f.podRequest())
		if err != nil {
			t.Fatalf("Prepare: %v", err)
		}
		code, err := spec.Execute(ctx, io.Discard, io.Discard)
		if err == nil || code != 126 {
			t.Fatalf("Execute = (%d, %v), want (126, err)", code, err)
		}
		if slices.Contains(f.fake.startedIDs, "ctr_d") {
			t.Fatalf("primary container should not start after sidecar exit: started=%v", f.fake.startedIDs)
		}
		if !slices.Equal(f.fake.killedIDs, []string{"ctr_b", "ctr_a"}) {
			t.Fatalf("killedIDs = %v, want [ctr_b ctr_a]", f.fake.killedIDs)
		}
	})

	t.Run("cancellation kills primary sidecars and pause", func(t *testing.T) {
		f := newPodTestFixture(t)
		f.fake.waitBlockCh = make(chan struct{})
		spec, err := f.drv.Prepare(ctx, f.podRequest())
		if err != nil {
			t.Fatalf("Prepare: %v", err)
		}
		runCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		f.fake.onStart = func(containerID string) {
			if containerID == "ctr_d" {
				cancel()
			}
		}
		code, err := spec.Execute(runCtx, io.Discard, io.Discard)
		if !errors.Is(err, context.Canceled) || code != 137 {
			t.Fatalf("Execute = (%d, %v), want (137, context.Canceled)", code, err)
		}
		if !slices.Equal(f.fake.killedIDs, []string{"ctr_d", "ctr_c", "ctr_b", "ctr_a"}) {
			t.Fatalf("killedIDs = %v, want [ctr_d ctr_c ctr_b ctr_a]", f.fake.killedIDs)
		}
	})
}

func TestMobyPodDefaultEphemeralProbeHardeningAndFailClosedHostPort(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("default driver launches one hardened ephemeral probe per sidecar and cleans it up", func(t *testing.T) {
		t.Parallel()
		f := newPodTestFixture(t)
		// Restore production default prober wired by NewMobyRootlessDriver.
		f.drv.readinessProbe = f.drv.runPodReadinessProbe

		spec, err := f.drv.Prepare(ctx, f.podRequest())
		if err != nil {
			t.Fatalf("Prepare: %v", err)
		}
		var stdout, stderr bytes.Buffer
		code, err := spec.Execute(ctx, &stdout, &stderr)
		if err != nil || code != 0 {
			t.Fatalf("Execute = (%d, %v), want (0, nil)", code, err)
		}
		// 4 pod containers (pause + 2 sidecars + primary) + 2 ephemeral probes (1 per sidecar).
		if len(f.fake.createdOpts) != 6 {
			t.Fatalf("createdOpts len = %d, want 6", len(f.fake.createdOpts))
		}
		for idx, wantSvc := range []string{"postgres-16", "valkey-8"} {
			probeOpts := f.fake.createdOpts[4+idx]
			if probeOpts.HostConfig.NetworkMode != "container:ctr_a" || probeOpts.Config.NetworkDisabled {
				t.Fatalf("probe %s network mode wrong: mode=%q disabled=%v", wantSvc, probeOpts.HostConfig.NetworkMode, probeOpts.Config.NetworkDisabled)
			}
			if !probeOpts.HostConfig.ReadonlyRootfs || probeOpts.HostConfig.Privileged || !slices.Equal(probeOpts.HostConfig.CapDrop, []string{"ALL"}) {
				t.Fatalf("probe %s hardening wrong: %+v", wantSvc, probeOpts.HostConfig)
			}
			if !slices.Contains(probeOpts.HostConfig.SecurityOpt, "no-new-privileges:true") {
				t.Fatalf("probe %s missing no-new-privileges: %v", wantSvc, probeOpts.HostConfig.SecurityOpt)
			}
			if probeOpts.HostConfig.PidsLimit == nil || *probeOpts.HostConfig.PidsLimit != mobypod.PausePidsLimit {
				t.Fatalf("probe %s PidsLimit = %v, want %d", wantSvc, probeOpts.HostConfig.PidsLimit, mobypod.PausePidsLimit)
			}
			if probeOpts.Config.Labels[mobypod.LabelPodRole] != mobypod.RoleProbe || probeOpts.Config.Labels[mobypod.LabelServiceName] != wantSvc {
				t.Fatalf("probe %s labels = %v", wantSvc, probeOpts.Config.Labels)
			}
		}
		if !slices.Equal(f.fake.removedIDs, []string{"ctr_e", "ctr_f"}) {
			t.Fatalf("ephemeral probe containers not removed before primary: removed=%v", f.fake.removedIDs)
		}
	})

	t.Run("open host loopback listener does not cause false positive when probe container fails", func(t *testing.T) {
		t.Parallel()
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer func() { _ = ln.Close() }()
		hostPort := ln.Addr().(*net.TCPAddr).Port

		f := newPodTestFixture(t)
		f.drv.readinessProbe = f.drv.runPodReadinessProbe
		f.fake.exitCode = 1

		req := f.podRequest()
		req.Services = req.Services[:1]
		req.Services[0].Template.Ports = []int{hostPort}
		req.Services[0].Template.Readiness = &domain.ServiceReadinessProbe{Port: hostPort, IntervalMs: 10, TimeoutMs: 100}

		spec, err := f.drv.Prepare(ctx, req)
		if err != nil {
			t.Fatalf("Prepare: %v", err)
		}
		code, err := spec.Execute(ctx, io.Discard, io.Discard)
		if err == nil || code != 126 {
			t.Fatalf("Execute = (%d, %v), want (126, err) despite open host port", code, err)
		}
		if !slices.Contains(f.fake.removedIDs, "ctr_d") {
			t.Fatalf("expected failed probe container ctr_d removed, got %v", f.fake.removedIDs)
		}
	})

	t.Run("cancellation kills and removes active probe container", func(t *testing.T) {
		t.Parallel()
		f := newPodTestFixture(t)
		f.drv.readinessProbe = f.drv.runPodReadinessProbe
		f.fake.waitBlockCh = make(chan struct{})

		req := f.podRequest()
		req.Services = req.Services[:1]
		spec, err := f.drv.Prepare(ctx, req)
		if err != nil {
			t.Fatalf("Prepare: %v", err)
		}
		runCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		f.fake.onStart = func(containerID string) {
			if containerID == "ctr_d" {
				cancel()
			}
		}
		code, err := spec.Execute(runCtx, io.Discard, io.Discard)
		if !errors.Is(err, context.Canceled) || code != 137 {
			t.Fatalf("Execute = (%d, %v), want (137, context.Canceled)", code, err)
		}
		if !slices.Contains(f.fake.killedIDs, "ctr_d") || !slices.Contains(f.fake.removedIDs, "ctr_d") {
			t.Fatalf("expected probe container ctr_d killed and removed, killed=%v removed=%v", f.fake.killedIDs, f.fake.removedIDs)
		}
	})
}

func TestMobySweepOrphanContainersRemovesPodInReverseOrder(t *testing.T) {
	t.Parallel()
	api := newReconcileFakeMobyAPI()
	// Deliberately list pause first, sidecar second, primary third to prove reverse-order sorting.
	api.containers = []container.Summary{
		{
			ID: "ctr_dead_pause",
			Labels: map[string]string{
				mobyLabelIsolation:   string(domain.AdapterMobyRootless),
				mobyLabelAttemptID:   "att_dead_pod",
				mobyLabelSystemID:    "sys_pod_a",
				mobyLabelRunnerPID:   "51001",
				mobypod.LabelPodRole: mobypod.RolePause,
			},
		},
		{
			ID: "ctr_dead_sidecar",
			Labels: map[string]string{
				mobyLabelIsolation:       string(domain.AdapterMobyRootless),
				mobyLabelAttemptID:       "att_dead_pod",
				mobyLabelSystemID:        "sys_pod_a",
				mobyLabelRunnerPID:       "51001",
				mobypod.LabelPodRole:     mobypod.RoleSidecar,
				mobypod.LabelServiceName: "postgres-16",
			},
		},
		{
			ID: "ctr_dead_primary",
			Labels: map[string]string{
				mobyLabelIsolation:   string(domain.AdapterMobyRootless),
				mobyLabelAttemptID:   "att_dead_pod",
				mobyLabelSystemID:    "sys_pod_a",
				mobyLabelRunnerPID:   "51001",
				mobypod.LabelPodRole: mobypod.RolePrimary,
			},
		},
		{
			ID: "ctr_live_pause",
			Labels: map[string]string{
				mobyLabelIsolation:   string(domain.AdapterMobyRootless),
				mobyLabelAttemptID:   "att_live_pod",
				mobyLabelSystemID:    "sys_pod_a",
				mobyLabelRunnerPID:   "52000",
				mobypod.LabelPodRole: mobypod.RolePause,
			},
		},
	}

	cfg := newReconcileMobyConfig(t, api)
	cfg.SystemID = "sys_pod_a"
	cfg.pidAlive = func(pid int) bool { return pid == 52000 }
	drv, err := NewMobyRootlessDriver(cfg)
	if err != nil {
		t.Fatalf("NewMobyRootlessDriver: %v", err)
	}

	report, err := drv.SweepOrphanContainers(context.Background())
	if err != nil {
		t.Fatalf("SweepOrphanContainers: %v", err)
	}
	if report.Reaped != 3 || report.Skipped != 1 {
		t.Fatalf("report = %+v, want reaped=3 skipped=1", report)
	}
	if !slices.Equal(api.removed, []string{"ctr_dead_primary", "ctr_dead_sidecar", "ctr_dead_pause"}) {
		t.Fatalf("removed = %v, want [ctr_dead_primary ctr_dead_sidecar ctr_dead_pause]", api.removed)
	}
}
