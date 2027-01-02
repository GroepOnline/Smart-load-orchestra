//go:build linux

package mobypod

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
)

type fakeMobyAPI struct {
	mu           sync.Mutex
	nextID       int
	createdOpts  []client.ContainerCreateOptions
	startedIDs   []string
	killedIDs    []string
	removedIDs   []string
	createFailAt int
	startFailID  string
	inspectFn    func(id string) (client.ContainerInspectResult, error)
	removeErr    map[string]error
	waitFn       func(ctx context.Context, id string) client.ContainerWaitResult
	logsFn       func(ctx context.Context, id string) (client.ContainerLogsResult, error)
}

func (f *fakeMobyAPI) ContainerCreate(_ context.Context, options client.ContainerCreateOptions) (client.ContainerCreateResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextID++
	if f.createFailAt > 0 && f.nextID == f.createFailAt {
		return client.ContainerCreateResult{}, errors.New("create boom")
	}
	f.createdOpts = append(f.createdOpts, options)
	return client.ContainerCreateResult{ID: "ctr-" + string(rune('0'+f.nextID))}, nil
}

func (f *fakeMobyAPI) ContainerInspect(_ context.Context, containerID string, _ client.ContainerInspectOptions) (client.ContainerInspectResult, error) {
	if f.inspectFn != nil {
		return f.inspectFn(containerID)
	}
	return client.ContainerInspectResult{
		Container: container.InspectResponse{
			State: &container.State{Running: true, Status: "running"},
		},
	}, nil
}

func (f *fakeMobyAPI) ContainerStart(_ context.Context, containerID string, _ client.ContainerStartOptions) (client.ContainerStartResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.startFailID != "" && containerID == f.startFailID {
		return client.ContainerStartResult{}, errors.New("start boom")
	}
	f.startedIDs = append(f.startedIDs, containerID)
	return client.ContainerStartResult{}, nil
}

func (f *fakeMobyAPI) ContainerWait(ctx context.Context, containerID string, _ client.ContainerWaitOptions) client.ContainerWaitResult {
	if f.waitFn != nil {
		return f.waitFn(ctx, containerID)
	}
	resCh := make(chan container.WaitResponse, 1)
	errCh := make(chan error, 1)
	resCh <- container.WaitResponse{StatusCode: 0}
	return client.ContainerWaitResult{Result: resCh, Error: errCh}
}

func (f *fakeMobyAPI) ContainerLogs(ctx context.Context, containerID string, _ client.ContainerLogsOptions) (client.ContainerLogsResult, error) {
	if f.logsFn != nil {
		return f.logsFn(ctx, containerID)
	}
	payload := []byte("hello\n")
	var buf bytes.Buffer
	buf.Write([]byte{byte(stdcopy.Stdout), 0, 0, 0, 0, 0, 0, byte(len(payload))})
	buf.Write(payload)
	return io.NopCloser(&buf), nil
}

func (f *fakeMobyAPI) ContainerKill(_ context.Context, containerID string, _ client.ContainerKillOptions) (client.ContainerKillResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.killedIDs = append(f.killedIDs, containerID)
	return client.ContainerKillResult{}, nil
}

func (f *fakeMobyAPI) ContainerRemove(_ context.Context, containerID string, _ client.ContainerRemoveOptions) (client.ContainerRemoveResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.removedIDs = append(f.removedIDs, containerID)
	if err, ok := f.removeErr[containerID]; ok {
		return client.ContainerRemoveResult{}, err
	}
	return client.ContainerRemoveResult{}, nil
}

func testPrepareConfig(api API) PrepareConfig {
	pids := int64(32)
	return PrepareConfig{
		API:                api,
		PauseImageRaw:      "pause@sha256:0000000000000000000000000000000000000000000000000000000000000001",
		VerifyImage:        func(_ context.Context, raw string) (string, error) { return raw, nil },
		NetworkIsolated:    true,
		PidsMax:            256,
		NanoCPUsPerMilli:   1_000_000,
		SeccompProfileJSON: "{}",
		TmpfsOptions:       "rw,noexec,nosuid,size=64m",
		CleanupTimeout:     time.Second,
		KillTimeout:        time.Second,
		BaseLabels:         func() map[string]string { return map[string]string{"attempt": "att_1"} },
		PrimaryOptions: func(pauseID string) client.ContainerCreateOptions {
			return BuildPrimaryOptions(PrimaryOptionsConfig{
				ImageRef:             "primary@sha256:0000000000000000000000000000000000000000000000000000000000000002",
				Argv:                 []string{"sh", "-c", "true"},
				Dir:                  "/work",
				Env:                  []string{"A=1"},
				Resources:            &domain.Resources{CPUMillis: 1000, MemoryBytes: 1024},
				NetworkIsolated:      true,
				PidsMax:              256,
				NanoCPUsPerMilli:     1_000_000,
				SeccompProfileJSON:   "{}",
				TmpfsOptions:         "rw,noexec",
				SharedNetContainerID: pauseID,
				Labels:               map[string]string{"attempt": "att_1"},
			})
		},
		Services: []Service{
			{
				Name: "db",
				Template: domain.ServiceTemplate{
					Image: "db@sha256:0000000000000000000000000000000000000000000000000000000000000003",
					Env:   map[string]string{"Z": "2", "A": "1"},
					Ports: []int{5432},
					Cmd:   []string{"db-server"},
					Readiness: &domain.ServiceReadinessProbe{
						Port:           5432,
						InitialDelayMs: 1,
						IntervalMs:     1,
						TimeoutMs:      200,
					},
					Resources: domain.Resources{CPUMillis: 500, MemoryBytes: 512},
					PidsLimit: &pids,
				},
			},
		},
	}
}

func TestRoleRemovalRankAndBuildPrimaryOptions(t *testing.T) {
	if RoleRemovalRank(RoleProbe) != 0 || RoleRemovalRank(RolePrimary) != 0 || RoleRemovalRank(RoleSidecar) != 1 || RoleRemovalRank(RolePause) != 2 {
		t.Fatal("unexpected RoleRemovalRank ordering")
	}

	isolated := BuildPrimaryOptions(PrimaryOptionsConfig{
		ImageRef:           "img",
		NetworkIsolated:    true,
		PidsMax:            64,
		NanoCPUsPerMilli:   1_000_000,
		SeccompProfileJSON: "{}",
		Labels:             map[string]string{},
	})
	if isolated.HostConfig.NetworkMode != "none" || !isolated.Config.NetworkDisabled {
		t.Fatalf("expected isolated standalone container, got %+v", isolated.HostConfig.NetworkMode)
	}

	shared := BuildPrimaryOptions(PrimaryOptionsConfig{
		ImageRef:             "img",
		SharedNetContainerID: "pause-1",
		PidsMax:              64,
		NanoCPUsPerMilli:     1_000_000,
		SeccompProfileJSON:   "{}",
		Labels:               map[string]string{},
	})
	if shared.HostConfig.NetworkMode != "container:pause-1" || shared.Config.Labels[LabelPodRole] != RolePrimary {
		t.Fatalf("expected shared-netns primary options, got %+v", shared.HostConfig.NetworkMode)
	}
}

func TestPrepareSuccessAndRollbackPaths(t *testing.T) {
	api := &fakeMobyAPI{}
	cfg := testPrepareConfig(api)

	pod, err := Prepare(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Prepare unexpected error: %v", err)
	}
	if pod.PauseID != "ctr-1" || len(pod.Sidecars) != 1 || pod.Sidecars[0].ID != "ctr-2" || pod.PrimaryID != "ctr-3" {
		t.Fatalf("unexpected pod IDs: %+v", pod)
	}
	if !slices.Equal(api.createdOpts[1].Config.Env, []string{"A=1", "Z=2"}) {
		t.Fatalf("sidecar env not sorted: %v", api.createdOpts[1].Config.Env)
	}
	if *api.createdOpts[1].HostConfig.PidsLimit != 32 {
		t.Fatalf("expected sidecar pids limit 32, got %d", *api.createdOpts[1].HostConfig.PidsLimit)
	}

	// Port collision error.
	dupCfg := testPrepareConfig(&fakeMobyAPI{})
	dupCfg.Services = append(dupCfg.Services, Service{Name: "db2", Template: dupCfg.Services[0].Template})
	if _, err := Prepare(context.Background(), dupCfg); err == nil {
		t.Fatal("expected port collision error")
	}

	// Pause verify error.
	pauseVerifyCfg := testPrepareConfig(&fakeMobyAPI{})
	pauseVerifyCfg.VerifyImage = func(_ context.Context, _ string) (string, error) { return "", errors.New("bad pause") }
	if _, err := Prepare(context.Background(), pauseVerifyCfg); err == nil {
		t.Fatal("expected pause verify error")
	}

	// Distinct probe image verify error.
	probeVerifyCfg := testPrepareConfig(&fakeMobyAPI{})
	probeVerifyCfg.ProbeImageRaw = "probe@sha256:0000000000000000000000000000000000000000000000000000000000000099"
	probeVerifyCfg.VerifyImage = func(_ context.Context, raw string) (string, error) {
		if raw == probeVerifyCfg.ProbeImageRaw {
			return "", errors.New("bad probe")
		}
		return raw, nil
	}
	if _, err := Prepare(context.Background(), probeVerifyCfg); err == nil {
		t.Fatal("expected probe verify error")
	}

	// Sidecar verify error.
	scVerifyCfg := testPrepareConfig(&fakeMobyAPI{})
	scVerifyCfg.VerifyImage = func(_ context.Context, raw string) (string, error) {
		if raw == scVerifyCfg.PauseImageRaw {
			return raw, nil
		}
		return "", errors.New("bad sidecar")
	}
	if _, err := Prepare(context.Background(), scVerifyCfg); err == nil {
		t.Fatal("expected sidecar verify error")
	}

	// Create failure at pause, sidecar, and primary with reverse rollback.
	for _, failAt := range []int{1, 2, 3} {
		failAPI := &fakeMobyAPI{createFailAt: failAt}
		if _, err := Prepare(context.Background(), testPrepareConfig(failAPI)); err == nil {
			t.Fatalf("failAt=%d: expected error", failAt)
		}
		if len(failAPI.removedIDs) != failAt-1 {
			t.Fatalf("failAt=%d: expected %d rollbacks, got %v", failAt, failAt-1, failAPI.removedIDs)
		}
	}
}

func TestExecuteAndCleanup(t *testing.T) {
	api := &fakeMobyAPI{}
	cfg := testPrepareConfig(api)
	var gotReq ReadinessProbeRequest
	probeCalls := 0
	cfg.ReadinessProbe = func(_ context.Context, req ReadinessProbeRequest) error {
		probeCalls++
		gotReq = req
		return nil
	}

	pod, err := Prepare(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Prepare error: %v", err)
	}
	code, err := pod.Execute(context.Background(), func(_ context.Context, primaryID string) (int, error) {
		if primaryID != pod.PrimaryID {
			t.Fatalf("unexpected primaryID %q", primaryID)
		}
		return 0, nil
	})
	if err != nil || code != 0 {
		t.Fatalf("Execute = (%d, %v), want (0, nil)", code, err)
	}
	if probeCalls != 1 || gotReq.PauseID != pod.PauseID || gotReq.SidecarID != pod.Sidecars[0].ID || gotReq.Port != 5432 {
		t.Fatalf("unexpected probe invocation: calls=%d req=%+v", probeCalls, gotReq)
	}
	if !slices.Equal(api.killedIDs, []string{pod.Sidecars[0].ID, pod.PauseID}) {
		t.Fatalf("expected reverse kill order, got %v", api.killedIDs)
	}

	// Cleanup ignores ErrNotFound and is idempotent.
	api.removeErr = map[string]error{pod.PrimaryID: errdefs.ErrNotFound}
	if err := pod.Cleanup(); err != nil {
		t.Fatalf("Cleanup unexpected error: %v", err)
	}
	if !slices.Equal(api.removedIDs, []string{pod.PrimaryID, pod.Sidecars[0].ID, pod.PauseID}) {
		t.Fatalf("expected reverse remove order, got %v", api.removedIDs)
	}
	if err := pod.Cleanup(); err != nil {
		t.Fatalf("second Cleanup unexpected error: %v", err)
	}
	if len(api.removedIDs) != 3 {
		t.Fatalf("expected idempotent Cleanup, got %v", api.removedIDs)
	}
}

func TestExecuteFailureModes(t *testing.T) {
	// Pause start failure.
	pauseFailAPI := &fakeMobyAPI{startFailID: "ctr-1"}
	pod, err := Prepare(context.Background(), testPrepareConfig(pauseFailAPI))
	if err != nil {
		t.Fatalf("Prepare error: %v", err)
	}
	if code, err := pod.Execute(context.Background(), nil); err == nil || code != 126 {
		t.Fatalf("expected pause start failure (126), got (%d, %v)", code, err)
	}

	// Sidecar start failure kills pause.
	scFailAPI := &fakeMobyAPI{startFailID: "ctr-2"}
	pod, err = Prepare(context.Background(), testPrepareConfig(scFailAPI))
	if err != nil {
		t.Fatalf("Prepare error: %v", err)
	}
	if code, err := pod.Execute(context.Background(), nil); err == nil || code != 126 {
		t.Fatalf("expected sidecar start failure (126), got (%d, %v)", code, err)
	}

	// Sidecar exited before ready.
	exitedAPI := &fakeMobyAPI{
		inspectFn: func(string) (client.ContainerInspectResult, error) {
			return client.ContainerInspectResult{
				Container: container.InspectResponse{
					State: &container.State{Running: false, Status: "exited", ExitCode: 1},
				},
			}, nil
		},
	}
	exitedCfg := testPrepareConfig(exitedAPI)
	exitedCfg.ReadinessProbe = func(_ context.Context, _ ReadinessProbeRequest) error { return nil }
	pod, err = Prepare(context.Background(), exitedCfg)
	if err != nil {
		t.Fatalf("Prepare error: %v", err)
	}
	if code, err := pod.Execute(context.Background(), nil); err == nil || code != 126 {
		t.Fatalf("expected sidecar exit failure (126), got (%d, %v)", code, err)
	}

	// Nil readiness prober fails closed even if host 127.0.0.1 listens on the port.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen error: %v", err)
	}
	defer func() { _ = ln.Close() }()
	hostPort := ln.Addr().(*net.TCPAddr).Port
	nilProbeCfg := testPrepareConfig(&fakeMobyAPI{})
	nilProbeCfg.Services[0].Template.Ports = []int{hostPort}
	nilProbeCfg.Services[0].Template.Readiness = &domain.ServiceReadinessProbe{Port: hostPort, IntervalMs: 5, TimeoutMs: 50}
	nilProbeCfg.ReadinessProbe = nil
	pod, err = Prepare(context.Background(), nilProbeCfg)
	if err != nil {
		t.Fatalf("Prepare error: %v", err)
	}
	if code, err := pod.Execute(context.Background(), nil); err == nil || code != 126 {
		t.Fatalf("expected fail-closed nil prober (126), got (%d, %v)", code, err)
	}

	// Readiness timeout.
	timeoutCfg := testPrepareConfig(&fakeMobyAPI{})
	timeoutCfg.Services[0].Template.Readiness = &domain.ServiceReadinessProbe{Port: 5432, IntervalMs: 5, TimeoutMs: 15}
	timeoutCfg.ReadinessProbe = func(_ context.Context, _ ReadinessProbeRequest) error { return errors.New("still down") }
	pod, err = Prepare(context.Background(), timeoutCfg)
	if err != nil {
		t.Fatalf("Prepare error: %v", err)
	}
	if code, err := pod.Execute(context.Background(), nil); err == nil || code != 126 {
		t.Fatalf("expected readiness timeout (126), got (%d, %v)", code, err)
	}

	// Cancelled context during readiness.
	cancelCfg := testPrepareConfig(&fakeMobyAPI{})
	cancelCfg.ReadinessProbe = func(ctx context.Context, _ ReadinessProbeRequest) error { return ctx.Err() }
	pod, err = Prepare(context.Background(), cancelCfg)
	if err != nil {
		t.Fatalf("Prepare error: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if code, err := pod.Execute(ctx, nil); !errors.Is(err, context.Canceled) || code != 137 {
		t.Fatalf("expected cancelled readiness (137, Canceled), got (%d, %v)", code, err)
	}
}

func TestExecuteContainerAndProbeLoopbackPort(t *testing.T) {
	// Normal execution streaming stdout.
	var stdout, stderr bytes.Buffer
	code, err := ExecuteContainer(context.Background(), &fakeMobyAPI{}, time.Second, "ctr-1", &stdout, &stderr)
	if err != nil || code != 0 || stdout.String() != "hello\n" {
		t.Fatalf("ExecuteContainer = (%d, %v, %q)", code, err, stdout.String())
	}

	// Start error.
	if code, err := ExecuteContainer(context.Background(), &fakeMobyAPI{startFailID: "ctr-1"}, time.Second, "ctr-1", &stdout, &stderr); err == nil || code != 126 {
		t.Fatalf("expected start error 126, got (%d, %v)", code, err)
	}

	// Wait status with error message + log error.
	errAPI := &fakeMobyAPI{
		waitFn: func(context.Context, string) client.ContainerWaitResult {
			resCh := make(chan container.WaitResponse, 1)
			errCh := make(chan error, 1)
			resCh <- container.WaitResponse{StatusCode: 2, Error: &container.WaitExitError{Message: "oom"}}
			return client.ContainerWaitResult{Result: resCh, Error: errCh}
		},
		logsFn: func(context.Context, string) (client.ContainerLogsResult, error) {
			return nil, errors.New("logs fail")
		},
	}
	if code, err := ExecuteContainer(context.Background(), errAPI, time.Second, "ctr-1", &stdout, &stderr); err == nil || code != 2 {
		t.Fatalf("expected exit 2 with error, got (%d, %v)", code, err)
	}

	// Context cancellation kills container.
	cancelAPI := &fakeMobyAPI{
		waitFn: func(context.Context, string) client.ContainerWaitResult {
			return client.ContainerWaitResult{
				Result: make(chan container.WaitResponse),
				Error:  make(chan error),
			}
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if code, err := ExecuteContainer(ctx, cancelAPI, time.Second, "ctr-1", &stdout, &stderr); !errors.Is(err, context.Canceled) || code != 137 {
		t.Fatalf("expected canceled 137, got (%d, %v)", code, err)
	}

	// RunPodReadinessProbe creates one hardened probe container attached to container:<pauseID> and removes it.
	probeAPI := &fakeMobyAPI{}
	if err := RunPodReadinessProbe(context.Background(), probeAPI, time.Second, time.Second, ReadinessProbeRequest{
		PauseID:            "pause-1",
		SidecarID:          "sc-1",
		ServiceName:        "db",
		Port:               5432,
		InitialDelay:       10 * time.Millisecond,
		Interval:           25 * time.Millisecond,
		DialTimeout:        50 * time.Millisecond,
		Timeout:            time.Second,
		ProbeImageRef:      "probe@sha256:0000000000000000000000000000000000000000000000000000000000000001",
		PidsMax:            256,
		SeccompProfileJSON: "{\"defaultAction\":\"SCMP_ACT_ERRNO\"}",
		Labels:             map[string]string{"chefgroep.attempt_id": "att_1"},
	}); err != nil {
		t.Fatalf("RunPodReadinessProbe unexpected error: %v", err)
	}
	if len(probeAPI.createdOpts) != 1 || len(probeAPI.removedIDs) != 1 {
		t.Fatalf("expected 1 probe container created and removed, got created=%d removed=%v", len(probeAPI.createdOpts), probeAPI.removedIDs)
	}
	po := probeAPI.createdOpts[0]
	if po.HostConfig.NetworkMode != "container:pause-1" || po.Config.NetworkDisabled {
		t.Fatalf("unexpected probe network mode=%q disabled=%v", po.HostConfig.NetworkMode, po.Config.NetworkDisabled)
	}
	if !po.HostConfig.ReadonlyRootfs || po.HostConfig.Privileged || !slices.Equal(po.HostConfig.CapDrop, []string{"ALL"}) {
		t.Fatalf("probe hardening wrong: %+v", po.HostConfig)
	}
	if po.HostConfig.PidsLimit == nil || *po.HostConfig.PidsLimit != PausePidsLimit {
		t.Fatalf("probe PidsLimit = %v, want %d", po.HostConfig.PidsLimit, PausePidsLimit)
	}
	if po.Config.Labels[LabelPodRole] != RoleProbe || po.Config.Labels[LabelServiceName] != "db" {
		t.Fatalf("probe labels = %v", po.Config.Labels)
	}

	// Early sidecar exit while probe container is waiting kills and removes the probe container.
	var inspectCount int
	earlyExitAPI := &fakeMobyAPI{
		inspectFn: func(string) (client.ContainerInspectResult, error) {
			inspectCount++
			if inspectCount == 1 {
				return client.ContainerInspectResult{Container: container.InspectResponse{State: &container.State{Running: true, Status: "running"}}}, nil
			}
			return client.ContainerInspectResult{Container: container.InspectResponse{State: &container.State{Running: false, Status: "exited", ExitCode: 1}}}, nil
		},
		waitFn: func(context.Context, string) client.ContainerWaitResult {
			return client.ContainerWaitResult{Result: make(chan container.WaitResponse), Error: make(chan error)}
		},
	}
	if err := RunPodReadinessProbe(context.Background(), earlyExitAPI, time.Second, time.Second, ReadinessProbeRequest{
		PauseID:       "pause-1",
		SidecarID:     "sc-1",
		ServiceName:   "db",
		Port:          5432,
		Interval:      5 * time.Millisecond,
		DialTimeout:   20 * time.Millisecond,
		Timeout:       time.Second,
		ProbeImageRef: "probe@sha256:0000000000000000000000000000000000000000000000000000000000000001",
	}); err == nil {
		t.Fatal("expected error when sidecar exits during probe")
	}
	if len(earlyExitAPI.killedIDs) != 1 || len(earlyExitAPI.removedIDs) != 1 {
		t.Fatalf("expected probe container killed and removed on early sidecar exit, got killed=%v removed=%v", earlyExitAPI.killedIDs, earlyExitAPI.removedIDs)
	}

	// RemoveContainersReverse propagates non-NotFound errors.
	rmAPI := &fakeMobyAPI{removeErr: map[string]error{"ctr-1": errors.New("perm denied")}}
	if err := RemoveContainersReverse(rmAPI, time.Second, []string{"ctr-1"}); err == nil {
		t.Fatal("expected RemoveContainersReverse error")
	}
}
