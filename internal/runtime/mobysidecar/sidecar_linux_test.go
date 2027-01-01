//go:build linux

package mobysidecar

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain/sidecar"
	"github.com/moby/moby/api/types/container"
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
	waitStatus    int64
	waitErr       error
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
		resCh <- container.WaitResponse{StatusCode: f.waitStatus}
	}
	return client.ContainerWaitResult{Result: resCh, Error: errCh}
}

func (f *fakeSidecarAPI) ContainerLogs(_ context.Context, id string, _ client.ContainerLogsOptions) (client.ContainerLogsResult, error) {
	return io.NopCloser(bytes.NewReader(f.logsPayload[id])), nil
}

func (f *fakeSidecarAPI) ContainerKill(_ context.Context, id string, _ client.ContainerKillOptions) (client.ContainerKillResult, error) {
	f.killedCtrs = append(f.killedCtrs, id)
	return client.ContainerKillResult{}, nil
}

func (f *fakeSidecarAPI) ContainerRemove(_ context.Context, id string, _ client.ContainerRemoveOptions) (client.ContainerRemoveResult, error) {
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
	code, err := Execute(context.Background(), api, func(_ context.Context, addr string) error {
		dialAddr = addr
		return nil
	}, time.Second, primaryID, sidecars, attemptNet, &stdout, &stderr)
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
	code, err := Execute(context.Background(), api, nil, time.Second, "ctr_primary", []PreparedSidecar{{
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
	if code, err := Execute(context.Background(), api, nil, time.Second, "ctr_p", nil, nil, &out, &errBuf); err != nil || code != 0 {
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
	if code, err := Execute(context.Background(), apiStartErr, nil, time.Second, "ctr_p", []PreparedSidecar{{Name: "db", ContainerID: "ctr_sc"}}, &AttemptNetwork{ID: "n1", Name: "net"}, &out, &errBuf); code != 126 || err == nil {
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
	if code, err := Execute(context.Background(), apiExit, nil, time.Second, "ctr_p", []PreparedSidecar{{Name: "db", ContainerID: "ctr_sc"}}, &AttemptNetwork{ID: "n1", Name: "net"}, &out, &errBuf); code != 126 || err == nil || !strings.Contains(err.Error(), "exited prematurely") {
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
