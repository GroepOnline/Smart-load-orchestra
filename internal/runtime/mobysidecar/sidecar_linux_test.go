//go:build linux

package mobysidecar

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/sidecar"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/image"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

type fakeSidecarAPI struct {
	netCreateErr  error
	createErrAt   int
	createCount   int
	startErrID    string
	inspectFn     func(id string) (client.ContainerInspectResult, error)
	logsPayload   map[string][]byte
	logsErr       error
	waitStatus    int64
	waitStatusErr string
	waitErr       error
	ctrRemoveErr  error
	netList       []network.Summary
	netListErr    error
	netRemoveErr  error
	removedCtrs   []string
	removedNets   []string
	killedCtrs    []string
	startedCtrs   []string
	createdOpts   []client.ContainerCreateOptions
}

func (f *fakeSidecarAPI) ContainerCreate(_ context.Context, opts client.ContainerCreateOptions) (client.ContainerCreateResult, error) {
	f.createCount++
	f.createdOpts = append(f.createdOpts, opts)
	if f.createErrAt > 0 && f.createCount == f.createErrAt {
		return client.ContainerCreateResult{}, errors.New("create failed")
	}
	return client.ContainerCreateResult{ID: "ctr_" + string(rune('a'+f.createCount-1))}, nil
}

func (f *fakeSidecarAPI) ContainerInspect(_ context.Context, id string, _ client.ContainerInspectOptions) (client.ContainerInspectResult, error) {
	if f.inspectFn != nil {
		return f.inspectFn(id)
	}
	return client.ContainerInspectResult{Container: container.InspectResponse{
		State: &container.State{Running: true, Status: container.StateRunning},
	}}, nil
}

func (f *fakeSidecarAPI) ContainerStart(_ context.Context, id string, _ client.ContainerStartOptions) (client.ContainerStartResult, error) {
	f.startedCtrs = append(f.startedCtrs, id)
	if f.startErrID == id {
		return client.ContainerStartResult{}, errors.New("start failed")
	}
	return client.ContainerStartResult{}, nil
}

func (f *fakeSidecarAPI) ContainerWait(_ context.Context, _ string, _ client.ContainerWaitOptions) client.ContainerWaitResult {
	resCh := make(chan container.WaitResponse, 1)
	errCh := make(chan error, 1)
	if f.waitErr != nil {
		errCh <- f.waitErr
	} else {
		resp := container.WaitResponse{StatusCode: f.waitStatus}
		if f.waitStatusErr != "" {
			resp.Error = &container.WaitExitError{Message: f.waitStatusErr}
		}
		resCh <- resp
	}
	return client.ContainerWaitResult{Result: resCh, Error: errCh}
}

func (f *fakeSidecarAPI) ContainerLogs(_ context.Context, id string, _ client.ContainerLogsOptions) (client.ContainerLogsResult, error) {
	if f.logsErr != nil {
		return nil, f.logsErr
	}
	return io.NopCloser(bytes.NewReader(f.logsPayload[id])), nil
}

func (f *fakeSidecarAPI) ContainerKill(_ context.Context, id string, _ client.ContainerKillOptions) (client.ContainerKillResult, error) {
	f.killedCtrs = append(f.killedCtrs, id)
	return client.ContainerKillResult{}, nil
}

func (f *fakeSidecarAPI) ContainerRemove(_ context.Context, id string, _ client.ContainerRemoveOptions) (client.ContainerRemoveResult, error) {
	if f.ctrRemoveErr != nil {
		return client.ContainerRemoveResult{}, f.ctrRemoveErr
	}
	f.removedCtrs = append(f.removedCtrs, id)
	return client.ContainerRemoveResult{}, nil
}

func (f *fakeSidecarAPI) NetworkCreate(_ context.Context, name string, _ client.NetworkCreateOptions) (client.NetworkCreateResult, error) {
	if f.netCreateErr != nil {
		return client.NetworkCreateResult{}, f.netCreateErr
	}
	return client.NetworkCreateResult{ID: "net_" + name}, nil
}

func (f *fakeSidecarAPI) NetworkRemove(_ context.Context, id string, _ client.NetworkRemoveOptions) (client.NetworkRemoveResult, error) {
	if f.netRemoveErr != nil {
		return client.NetworkRemoveResult{}, f.netRemoveErr
	}
	f.removedNets = append(f.removedNets, id)
	return client.NetworkRemoveResult{}, nil
}

func (f *fakeSidecarAPI) NetworkList(_ context.Context, _ client.NetworkListOptions) (client.NetworkListResult, error) {
	if f.netListErr != nil {
		return client.NetworkListResult{}, f.netListErr
	}
	return client.NetworkListResult{Items: f.netList}, nil
}

func dockerFrame(stream byte, msg string) []byte {
	hdr := make([]byte, 8)
	hdr[0] = stream
	binary.BigEndian.PutUint32(hdr[4:8], uint32(len(msg)))
	return append(hdr, []byte(msg)...)
}

func TestPrepareExecuteCleanupLifecycle(t *testing.T) {
	const img = "ghcr.io/org/valkey@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	api := &fakeSidecarAPI{
		logsPayload: map[string][]byte{"ctr_primary": dockerFrame(1, "primary-ok\n")},
		inspectFn: func(id string) (client.ContainerInspectResult, error) {
			return client.ContainerInspectResult{Container: container.InspectResponse{
				State: &container.State{Running: true, Status: container.StateRunning},
				NetworkSettings: &container.NetworkSettings{
					Networks: map[string]*network.EndpointSettings{
						"chefgroep-att-att_1": {IPAddress: netip.MustParseAddr("172.22.0.5")},
					},
				},
			}}, nil
		},
	}
	primaryID, attemptNet, sidecars, err := Prepare(context.Background(), api, PrepareConfig{
		AttemptID:          "att_1",
		NetIsolated:        true,
		PidsMax:            256,
		SeccompProfileJSON: "{}",
		TmpfsOptions:       "rw,noexec,nosuid,size=64m",
		CleanupTimeout:     time.Second,
		Labels:             map[string]string{"chefgroep.attempt_id": "att_1"},
		Services: []sidecar.ServiceContainer{{
			Name:      "valkey",
			Image:     img,
			Env:       map[string]string{"B": "2", "A": "1"},
			Readiness: &sidecar.ServiceReadinessCheck{TCPPort: 6379, TimeoutSec: 2, IntervalMs: 50},
			Resources: &sidecar.ServiceResources{CPUMillis: 500, MemoryBytes: 128 << 20},
		}},
		VerifyImage: func(_ context.Context, raw string) (string, error) { return raw, nil },
		CreatePrimary: func(_ context.Context, net *AttemptNetwork, _ int64) (string, error) {
			hostCfg := &container.HostConfig{}
			netDisabled, netCfg := ConfigurePrimaryNetwork(hostCfg, net, true)
			if netDisabled || netCfg == nil {
				t.Fatalf("ConfigurePrimaryNetwork unexpected: disabled=%v cfg=%v", netDisabled, netCfg)
			}
			return "ctr_primary", nil
		},
	})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	var dialAddr string
	var stdout, stderr bytes.Buffer
	code, err := Execute(context.Background(), api, func(_ context.Context, req TCPProbeRequest) error {
		dialAddr = req.TargetAddr
		return nil
	}, ProbeMeta{}, time.Second, primaryID, sidecars, attemptNet, &stdout, &stderr)
	if err != nil || code != 0 {
		t.Fatalf("Execute = (%d, %v), want (0, nil)", code, err)
	}
	if dialAddr != "172.22.0.5:6379" || stdout.String() != "primary-ok\n" {
		t.Fatalf("dialAddr=%q stdout=%q", dialAddr, stdout.String())
	}
	if err := Cleanup(api, time.Second, primaryID, sidecars, attemptNet); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	if len(api.removedCtrs) != 2 || len(api.removedNets) != 1 {
		t.Fatalf("removedCtrs=%v removedNets=%v", api.removedCtrs, api.removedNets)
	}
}

func TestExecuteSidecarUnhealthyCapturesLogsAndSkipsPrimary(t *testing.T) {
	api := &fakeSidecarAPI{
		logsPayload: map[string][]byte{"ctr_sc": dockerFrame(2, "fatal: db crash")},
		inspectFn: func(_ string) (client.ContainerInspectResult, error) {
			return client.ContainerInspectResult{Container: container.InspectResponse{
				State: &container.State{
					Running: true,
					Status:  container.StateRunning,
					Health:  &container.Health{Status: container.Unhealthy, FailingStreak: 3},
				},
			}}, nil
		},
	}
	var stdout, stderr bytes.Buffer
	code, err := Execute(context.Background(), api, nil, ProbeMeta{}, time.Second, "ctr_primary", []PreparedSidecar{{
		Name:        "postgres",
		ContainerID: "ctr_sc",
		Readiness:   &sidecar.ServiceReadinessCheck{TimeoutSec: 2, IntervalMs: 25},
	}}, &AttemptNetwork{ID: "net_1", Name: "chefgroep-att-att_2"}, &stdout, &stderr)
	if code != 126 || err == nil || !strings.Contains(err.Error(), "unhealthy") || !strings.Contains(stderr.String(), "fatal: db crash") {
		t.Fatalf("Execute = (%d, %v) stderr=%q", code, err, stderr.String())
	}
}

func TestPrepareRollbackAndSweepOrphanNetworks(t *testing.T) {
	const img = "ghcr.io/org/valkey@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	api := &fakeSidecarAPI{
		netList: []network.Summary{
			{ID: "net_dead", Labels: map[string]string{"owner": "dead"}},
			{ID: "net_live", Labels: map[string]string{"owner": "live"}},
		},
	}
	_, _, _, err := Prepare(context.Background(), api, PrepareConfig{
		AttemptID:      "att_rollback",
		PidsMax:        256,
		CleanupTimeout: time.Second,
		Labels:         map[string]string{"chefgroep.attempt_id": "att_rollback"},
		Services:       []sidecar.ServiceContainer{{Name: "valkey", Image: img}},
		VerifyImage:    func(_ context.Context, raw string) (string, error) { return raw, nil },
		CreatePrimary:  func(_ context.Context, _ *AttemptNetwork, _ int64) (string, error) { return "", errors.New("boom") },
	})
	if err == nil || len(api.removedCtrs) != 1 || len(api.removedNets) != 1 {
		t.Fatalf("rollback failed: err=%v removedCtrs=%v removedNets=%v", err, api.removedCtrs, api.removedNets)
	}
	reaped, skipped, failed, errs := SweepOrphanNetworks(context.Background(), api, client.Filters{},
		func(map[string]string) bool { return true },
		func(l map[string]string) bool { return l["owner"] == "dead" },
	)
	if reaped != 1 || skipped != 1 || failed != 0 || len(errs) != 0 {
		t.Fatalf("SweepOrphanNetworks = (%d,%d,%d,%v)", reaped, skipped, failed, errs)
	}
	netDisabled, netCfg := ConfigurePrimaryNetwork(&container.HostConfig{}, nil, true)
	if !netDisabled || netCfg != nil {
		t.Fatalf("ConfigurePrimaryNetwork(nil, true) = (%v, %v)", netDisabled, netCfg)
	}
}

func TestExecuteContainerAndSidecarErrorPaths(t *testing.T) {
	// Zero sidecars delegates to ExecuteContainer.
	api := &fakeSidecarAPI{waitStatus: 0}
	var out, errBuf bytes.Buffer
	if code, err := Execute(context.Background(), api, nil, ProbeMeta{}, time.Second, "ctr_p", nil, nil, &out, &errBuf); err != nil || code != 0 {
		t.Fatalf("Execute(no sidecars) = (%d, %v)", code, err)
	}
	// Context cancellation kills primary container with exit code 137.
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	apiCancel := &fakeSidecarAPI{waitErr: context.Canceled}
	if code, err := ExecuteContainer(cancelCtx, apiCancel, "ctr_p", time.Second, &out, &errBuf); code != 137 || !errors.Is(err, context.Canceled) {
		t.Fatalf("ExecuteContainer(cancelled) = (%d, %v)", code, err)
	}
	// Sidecar start error returns 126.
	apiStartErr := &fakeSidecarAPI{startErrID: "ctr_sc"}
	if code, err := Execute(context.Background(), apiStartErr, nil, ProbeMeta{}, time.Second, "ctr_p", []PreparedSidecar{{Name: "db", ContainerID: "ctr_sc"}}, &AttemptNetwork{ID: "n1", Name: "net"}, &out, &errBuf); code != 126 || err == nil {
		t.Fatalf("Execute(startErr) = (%d, %v)", code, err)
	}
	// Sidecar exited prematurely returns 126.
	apiExit := &fakeSidecarAPI{
		inspectFn: func(_ string) (client.ContainerInspectResult, error) {
			return client.ContainerInspectResult{Container: container.InspectResponse{
				State: &container.State{Running: false, Status: container.StateExited, ExitCode: 1},
			}}, nil
		},
	}
	if code, err := Execute(context.Background(), apiExit, nil, ProbeMeta{}, time.Second, "ctr_p", []PreparedSidecar{{Name: "db", ContainerID: "ctr_sc"}}, &AttemptNetwork{ID: "n1", Name: "net"}, &out, &errBuf); code != 126 || err == nil || !strings.Contains(err.Error(), "exited prematurely") {
		t.Fatalf("Execute(exited) = (%d, %v)", code, err)
	}
	// SweepOrphanNetworks handles list error and remove error.
	apiListErr := &fakeSidecarAPI{netListErr: errors.New("daemon down")}
	if _, _, failed, errs := SweepOrphanNetworks(context.Background(), apiListErr, client.Filters{}, nil, nil); failed != 1 || len(errs) != 1 {
		t.Fatalf("SweepOrphanNetworks(listErr) = failed=%d errs=%v", failed, errs)
	}
	apiRmErr := &fakeSidecarAPI{
		netList:      []network.Summary{{ID: "net_1", Labels: map[string]string{"k": "v"}}},
		netRemoveErr: errors.New("busy"),
	}
	if _, _, failed, errs := SweepOrphanNetworks(context.Background(), apiRmErr, client.Filters{}, func(map[string]string) bool { return true }, func(map[string]string) bool { return true }); failed != 1 || len(errs) != 1 {
		t.Fatalf("SweepOrphanNetworks(rmErr) = failed=%d errs=%v", failed, errs)
	}
}

func TestPrepareErrorPaths(t *testing.T) {
	const img = "ghcr.io/org/valkey@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	validSvc := []sidecar.ServiceContainer{{Name: "valkey", Image: img}}
	noopVerify := func(_ context.Context, raw string) (string, error) { return raw, nil }
	noopPrimary := func(_ context.Context, _ *AttemptNetwork, _ int64) (string, error) { return "ctr_p", nil }

	if _, _, _, err := Prepare(context.Background(), &fakeSidecarAPI{}, PrepareConfig{
		Services:    validSvc,
		VerifyImage: func(_ context.Context, _ string) (string, error) { return "", errors.New("sigstore failed") },
	}); err == nil {
		t.Fatal("expected VerifyImage error")
	}
	if _, _, _, err := Prepare(context.Background(), &fakeSidecarAPI{}, PrepareConfig{
		PidsMax:     1,
		Services:    validSvc,
		VerifyImage: noopVerify,
	}); err == nil {
		t.Fatal("expected pids.max too small error")
	}
	if _, _, _, err := Prepare(context.Background(), &fakeSidecarAPI{netCreateErr: errors.New("net fail")}, PrepareConfig{
		PidsMax:     64,
		Services:    validSvc,
		VerifyImage: noopVerify,
	}); err == nil {
		t.Fatal("expected NetworkCreate error")
	}
	if _, _, _, err := Prepare(context.Background(), &fakeSidecarAPI{}, PrepareConfig{
		PidsMax:           64,
		Services:          []sidecar.ServiceContainer{{Name: "valkey", Image: img, Readiness: &sidecar.ServiceReadinessCheck{TCPPort: 6379}}},
		RequireProbeImage: true,
		VerifyImage:       noopVerify,
	}); err == nil {
		t.Fatal("expected missing probe image error when RequireProbeImage is true")
	}
	if _, _, _, err := Prepare(context.Background(), &fakeSidecarAPI{}, PrepareConfig{
		PidsMax:       64,
		Services:      validSvc,
		ProbeImageRaw: "ghcr.io/org/probe@sha256:9999999999999999999999999999999999999999999999999999999999999999",
		VerifyImage: func(_ context.Context, raw string) (string, error) {
			if strings.Contains(raw, "probe") {
				return "", errors.New("probe sigstore failed")
			}
			return raw, nil
		},
	}); err == nil {
		t.Fatal("expected probe image verify error")
	}
	apiCreateErr := &fakeSidecarAPI{createErrAt: 1}
	if _, _, _, err := Prepare(context.Background(), apiCreateErr, PrepareConfig{
		PidsMax:        64,
		CleanupTimeout: time.Second,
		Labels:         map[string]string{},
		Services:       validSvc,
		VerifyImage:    noopVerify,
		CreatePrimary:  noopPrimary,
	}); err == nil || len(apiCreateErr.removedNets) != 1 {
		t.Fatalf("expected ContainerCreate rollback: err=%v removedNets=%v", err, apiCreateErr.removedNets)
	}
}

func TestCollectCachedImageDigests(t *testing.T) {
	const (
		d1 = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		d2 = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		d3 = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	)
	items := []image.Summary{
		{RepoDigests: []string{"no-at-sign", "repo@sha256:not-valid", "ghcr.io/o/b@" + strings.ToUpper(d2)}},
		{RepoDigests: []string{"ghcr.io/o/a@" + d1, "ghcr.io/o/a-dup@" + d1, "ghcr.io/o/c@" + d3}},
	}
	got := CollectCachedImageDigests(items, 2)
	want := []string{d1, d2}
	if !slices.Equal(got, want) {
		t.Fatalf("CollectCachedImageDigests = %v, want %v", got, want)
	}
}

func TestResolveVerifiedBuildTime(t *testing.T) {
	errExpired := errors.New("expired")
	tEarly := time.Date(2027, 1, 1, 10, 0, 0, 0, time.UTC)
	tLate := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

	if _, err := ResolveVerifiedBuildTime("not-a-time", time.Time{}, errExpired); !errors.Is(err, errExpired) {
		t.Fatalf("invalid timestamp err = %v, want %v", err, errExpired)
	}
	if _, err := ResolveVerifiedBuildTime("", time.Time{}, errExpired); !errors.Is(err, errExpired) {
		t.Fatalf("empty timestamps err = %v, want %v", err, errExpired)
	}
	if got, err := ResolveVerifiedBuildTime("", tLate, errExpired); err != nil || !got.Equal(tLate) {
		t.Fatalf("attested only = (%v, %v), want %v", got, err, tLate)
	}
	if got, err := ResolveVerifiedBuildTime(tEarly.Format(time.RFC3339Nano), tLate, errExpired); err != nil || !got.Equal(tEarly) {
		t.Fatalf("created earlier = (%v, %v), want %v", got, err, tEarly)
	}
	if got, err := ResolveVerifiedBuildTime(tLate.Format(time.RFC3339Nano), tEarly, errExpired); err != nil || !got.Equal(tEarly) {
		t.Fatalf("attested earlier = (%v, %v), want %v", got, err, tEarly)
	}
}

func TestApplyPrimaryNetwork(t *testing.T) {
	base := client.ContainerCreateOptions{
		Config:     &container.Config{},
		HostConfig: &container.HostConfig{},
	}
	attached := ApplyPrimaryNetwork(base, &AttemptNetwork{ID: "net_1", Name: "chefgroep-att-1"}, true)
	if attached.Config.NetworkDisabled || attached.NetworkingConfig == nil || attached.HostConfig.NetworkMode != "chefgroep-att-1" {
		t.Fatalf("attached opts unexpected: disabled=%v mode=%q cfg=%v", attached.Config.NetworkDisabled, attached.HostConfig.NetworkMode, attached.NetworkingConfig)
	}
	isolated := ApplyPrimaryNetwork(client.ContainerCreateOptions{
		Config:     &container.Config{},
		HostConfig: &container.HostConfig{},
	}, nil, true)
	if !isolated.Config.NetworkDisabled || isolated.NetworkingConfig != nil || isolated.HostConfig.NetworkMode != "none" {
		t.Fatalf("isolated opts unexpected: disabled=%v mode=%q cfg=%v", isolated.Config.NetworkDisabled, isolated.HostConfig.NetworkMode, isolated.NetworkingConfig)
	}
}

func TestNetworkIPAndDialSidecarTCP(t *testing.T) {
	if got := networkIP(nil, "att"); got != "" {
		t.Fatalf("networkIP(nil) = %q, want empty", got)
	}
	settings := &container.NetworkSettings{
		Networks: map[string]*network.EndpointSettings{
			"other": {IPAddress: netip.MustParseAddr("172.22.0.9")},
		},
	}
	if got := networkIP(settings, "att"); got != "172.22.0.9" {
		t.Fatalf("networkIP fallback = %q, want 172.22.0.9", got)
	}
	if got := networkIP(&container.NetworkSettings{
		Networks: map[string]*network.EndpointSettings{"att": {}},
	}, "att"); got != "" {
		t.Fatalf("networkIP invalid addr = %q, want empty", got)
	}
	// Nil TCPProber fails closed even if host 127.0.0.1 listens on the target port.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	hostPort := int32(ln.Addr().(*net.TCPAddr).Port)
	failClosedAPI := &fakeSidecarAPI{
		inspectFn: func(string) (client.ContainerInspectResult, error) {
			return client.ContainerInspectResult{Container: container.InspectResponse{
				State: &container.State{Running: true, Status: container.StateRunning},
				NetworkSettings: &container.NetworkSettings{
					Networks: map[string]*network.EndpointSettings{
						"net": {IPAddress: netip.MustParseAddr("127.0.0.1")},
					},
				},
			}}, nil
		},
	}
	var out, errBuf bytes.Buffer
	if code, err := Execute(context.Background(), failClosedAPI, nil, ProbeMeta{}, time.Second, "ctr_p", []PreparedSidecar{{
		Name:        "valkey",
		ContainerID: "ctr_sc",
		Readiness:   &sidecar.ServiceReadinessCheck{TCPPort: hostPort, TimeoutSec: 1, IntervalMs: 10},
	}}, &AttemptNetwork{ID: "n1", Name: "net"}, &out, &errBuf); code != 126 || err == nil {
		t.Fatalf("Execute(nil TCPProber) = (%d, %v), want fail-closed (126, err)", code, err)
	}
}

func TestInspectReadinessAndExecuteContainerEdges(t *testing.T) {
	sc := PreparedSidecar{Name: "db", ContainerID: "ctr_sc"}
	if _, _, err := inspectReadiness(context.Background(), &fakeSidecarAPI{
		inspectFn: func(string) (client.ContainerInspectResult, error) {
			return client.ContainerInspectResult{}, errors.New("inspect fail")
		},
	}, sc, "net", 0); err == nil {
		t.Fatal("expected inspect error")
	}
	if ready, addr, err := inspectReadiness(context.Background(), &fakeSidecarAPI{
		inspectFn: func(string) (client.ContainerInspectResult, error) { return client.ContainerInspectResult{}, nil },
	}, sc, "net", 0); err != nil || ready || addr != "" {
		t.Fatalf("nil state = (%v, %q, %v), want (false, '', nil)", ready, addr, err)
	}
	if ready, addr, err := inspectReadiness(context.Background(), &fakeSidecarAPI{
		inspectFn: func(string) (client.ContainerInspectResult, error) {
			return client.ContainerInspectResult{Container: container.InspectResponse{
				State: &container.State{Running: false, Status: container.StateCreated},
			}}, nil
		},
	}, sc, "net", 0); err != nil || ready || addr != "" {
		t.Fatalf("not running = (%v, %q, %v), want (false, '', nil)", ready, addr, err)
	}
	if ready, addr, err := inspectReadiness(context.Background(), &fakeSidecarAPI{
		inspectFn: func(string) (client.ContainerInspectResult, error) {
			return client.ContainerInspectResult{Container: container.InspectResponse{
				State: &container.State{Running: true, Health: &container.Health{Status: container.Starting}},
			}}, nil
		},
	}, sc, "net", 0); err != nil || ready || addr != "" {
		t.Fatalf("starting health = (%v, %q, %v), want (false, '', nil)", ready, addr, err)
	}
	if ready, addr, err := inspectReadiness(context.Background(), &fakeSidecarAPI{
		inspectFn: func(string) (client.ContainerInspectResult, error) {
			return client.ContainerInspectResult{Container: container.InspectResponse{
				State: &container.State{Running: true, Health: &container.Health{Status: container.Healthy}},
			}}, nil
		},
	}, sc, "net", 0); err != nil || !ready || addr != "" {
		t.Fatalf("healthy = (%v, %q, %v), want (true, '', nil)", ready, addr, err)
	}
	if ready, addr, err := inspectReadiness(context.Background(), &fakeSidecarAPI{}, sc, "net", 5432); err != nil || ready || addr != "" {
		t.Fatalf("tcp port without IP = (%v, %q, %v), want (false, '', nil)", ready, addr, err)
	}
	if err := CheckSidecarRunning(context.Background(), &fakeSidecarAPI{
		inspectFn: func(string) (client.ContainerInspectResult, error) {
			return client.ContainerInspectResult{Container: container.InspectResponse{
				State: &container.State{Running: false, Status: container.StateExited, ExitCode: 1},
			}}, nil
		},
	}, "ctr_sc"); err == nil {
		t.Fatal("expected CheckSidecarRunning error for exited container")
	}
	var out, errBuf bytes.Buffer
	if code, err := ExecuteContainer(context.Background(), &fakeSidecarAPI{startErrID: "ctr_p"}, "ctr_p", time.Second, &out, &errBuf); code != 126 || err == nil {
		t.Fatalf("start error = (%d, %v), want (126, err)", code, err)
	}
	if code, err := ExecuteContainer(context.Background(), &fakeSidecarAPI{waitStatus: 2, waitStatusErr: "boom"}, "ctr_p", time.Second, &out, &errBuf); code != 2 || err == nil {
		t.Fatalf("status error = (%d, %v), want (2, err)", code, err)
	}
	if code, err := ExecuteContainer(context.Background(), &fakeSidecarAPI{waitErr: errors.New("wait fail")}, "ctr_p", time.Second, &out, &errBuf); code != 1 || err == nil {
		t.Fatalf("wait error = (%d, %v), want (1, err)", code, err)
	}
	if code, err := ExecuteContainer(context.Background(), &fakeSidecarAPI{logsErr: errors.New("logs fail")}, "ctr_p", time.Second, &out, &errBuf); code != 0 || err == nil {
		t.Fatalf("logs error = (%d, %v), want (0, err)", code, err)
	}
	if got := captureLogs(&fakeSidecarAPI{logsErr: errors.New("logs fail")}, "ctr_sc"); got != "" {
		t.Fatalf("captureLogs error = %q, want empty", got)
	}
}

func TestCleanupAndSweepErrorEdges(t *testing.T) {
	errAPI := &fakeSidecarAPI{
		ctrRemoveErr: errors.New("rm ctr fail"),
		netRemoveErr: errors.New("rm net fail"),
	}
	if err := Cleanup(errAPI, time.Second, "ctr_p", []PreparedSidecar{{ContainerID: "ctr_sc"}}, &AttemptNetwork{ID: "net_1"}); err == nil {
		t.Fatal("expected Cleanup error")
	}
	notFoundAPI := &fakeSidecarAPI{
		ctrRemoveErr: errdefs.ErrNotFound,
		netRemoveErr: errdefs.ErrNotFound,
	}
	if err := Cleanup(notFoundAPI, time.Second, "ctr_p", []PreparedSidecar{{ContainerID: "ctr_sc"}}, &AttemptNetwork{ID: "net_1"}); err != nil {
		t.Fatalf("Cleanup(NotFound) = %v, want nil", err)
	}
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if reaped, skipped, failed, errs := SweepOrphanNetworks(cancelCtx, &fakeSidecarAPI{}, client.Filters{}, nil, nil); reaped != 0 || skipped != 0 || failed != 0 || len(errs) != 0 {
		t.Fatalf("SweepOrphanNetworks(cancelled) = (%d,%d,%d,%v)", reaped, skipped, failed, errs)
	}
	nonAttemptAPI := &fakeSidecarAPI{netList: []network.Summary{{ID: "net_other"}}}
	if reaped, skipped, failed, errs := SweepOrphanNetworks(context.Background(), nonAttemptAPI, client.Filters{}, func(map[string]string) bool { return false }, nil); reaped != 0 || skipped != 0 || failed != 0 || len(errs) != 0 {
		t.Fatalf("SweepOrphanNetworks(non-attempt) = (%d,%d,%d,%v)", reaped, skipped, failed, errs)
	}
}
