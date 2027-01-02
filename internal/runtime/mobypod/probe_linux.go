//go:build linux

package mobypod

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

// ReadinessProbeRequest carries all target, timing, and hardening inputs for a
// single in-namespace pod sidecar readiness probe.
type ReadinessProbeRequest struct {
	PauseID            string
	SidecarID          string
	ServiceName        string
	Port               int
	InitialDelay       time.Duration
	Interval           time.Duration
	DialTimeout        time.Duration
	Timeout            time.Duration
	ProbeImageRef      string
	PidsMax            int64
	SeccompProfileJSON string
	Labels             map[string]string
}

// EphemeralProbeSpec configures one hardened ephemeral probe container that
// runs a bounded TCP readiness loop inside a target Moby network namespace.
type EphemeralProbeSpec struct {
	ImageRef           string
	TargetAddr         string
	InitialDelay       time.Duration
	Interval           time.Duration
	DialTimeout        time.Duration
	Timeout            time.Duration
	NetworkMode        container.NetworkMode
	NetworkingConfig   *network.NetworkingConfig
	PidsMax            int64
	SeccompProfileJSON string
	Labels             map[string]string
	SidecarID          string
	CheckSidecar       func(ctx context.Context) error
	KillTimeout        time.Duration
	CleanupTimeout     time.Duration
}

// BuildProbeCmd returns the bounded retry-loop arguments passed to an ephemeral
// probe container.
func BuildProbeCmd(addr string, initialDelay, interval, dialTimeout, timeout time.Duration) []string {
	return []string{
		"probe",
		"--addr", addr,
		"--initial-delay", initialDelay.String(),
		"--interval", interval.String(),
		"--dial-timeout", dialTimeout.String(),
		"--timeout", timeout.String(),
	}
}

// BuildEphemeralProbeOptions constructs hardened ContainerCreateOptions for an
// ephemeral readiness probe container attached to the target network namespace.
func BuildEphemeralProbeOptions(spec EphemeralProbeSpec) client.ContainerCreateOptions {
	pidsLimit := PausePidsLimit
	if spec.PidsMax > 0 && spec.PidsMax < pidsLimit {
		pidsLimit = spec.PidsMax
	}
	labels := maps.Clone(spec.Labels)
	if labels == nil {
		labels = make(map[string]string)
	}
	return client.ContainerCreateOptions{
		Config: &container.Config{
			Image:           spec.ImageRef,
			Cmd:             BuildProbeCmd(spec.TargetAddr, spec.InitialDelay, spec.Interval, spec.DialTimeout, spec.Timeout),
			Tty:             false,
			OpenStdin:       false,
			NetworkDisabled: false,
			Labels:          labels,
		},
		HostConfig: &container.HostConfig{
			ReadonlyRootfs: true,
			Privileged:     false,
			CapDrop:        []string{"ALL"},
			SecurityOpt:    []string{"no-new-privileges:true", "seccomp=" + spec.SeccompProfileJSON},
			PidsLimit:      &pidsLimit,
			NetworkMode:    spec.NetworkMode,
		},
		NetworkingConfig: spec.NetworkingConfig,
	}
}

// ResolveProbeImage selects the pinned probe image from isolation spec,
// configured probe image, explicit fallback, or configured pause image.
func ResolveProbeImage(spec map[string]any, configuredProbe, fallback, configuredPause string) string {
	if raw, ok := spec["probe_image"].(string); ok && strings.TrimSpace(raw) != "" {
		return strings.TrimSpace(raw)
	}
	if trimmed := strings.TrimSpace(configuredProbe); trimmed != "" {
		return trimmed
	}
	if trimmed := strings.TrimSpace(fallback); trimmed != "" {
		return trimmed
	}
	return strings.TrimSpace(configuredPause)
}

// BridgeProbeRequest configures an ephemeral probe container attached to a
// per-attempt Docker bridge network.
type BridgeProbeRequest struct {
	NetworkID          string
	NetworkName        string
	SidecarID          string
	ServiceName        string
	TargetAddr         string
	Interval           time.Duration
	DialTimeout        time.Duration
	Timeout            time.Duration
	ProbeImageRef      string
	PidsMax            int64
	SeccompProfileJSON string
	Labels             map[string]string
	RoleLabelKey       string
	RoleLabelValue     string
	ServiceLabelKey    string
	CheckSidecar       func(ctx context.Context) error
}

// RunBridgeReadinessProbe runs one hardened ephemeral probe container attached
// to a per-attempt Docker bridge network to verify TargetAddr inside RootlessKit.
func RunBridgeReadinessProbe(ctx context.Context, api API, killTimeout, cleanupTimeout time.Duration, req BridgeProbeRequest) error {
	if strings.TrimSpace(req.NetworkName) == "" {
		return errors.New("runtime: attempt bridge network is required for sidecar TCP readiness probe")
	}
	labels := maps.Clone(req.Labels)
	if labels == nil {
		labels = make(map[string]string)
	}
	if req.RoleLabelKey != "" && req.RoleLabelValue != "" {
		labels[req.RoleLabelKey] = req.RoleLabelValue
	}
	if req.ServiceLabelKey != "" && req.ServiceName != "" {
		labels[req.ServiceLabelKey] = req.ServiceName
	}
	return RunEphemeralProbe(ctx, api, EphemeralProbeSpec{
		ImageRef:    req.ProbeImageRef,
		TargetAddr:  req.TargetAddr,
		Interval:    req.Interval,
		DialTimeout: req.DialTimeout,
		Timeout:     req.Timeout,
		NetworkMode: container.NetworkMode(req.NetworkName),
		NetworkingConfig: &network.NetworkingConfig{
			EndpointsConfig: map[string]*network.EndpointSettings{
				req.NetworkName: {NetworkID: req.NetworkID},
			},
		},
		PidsMax:            req.PidsMax,
		SeccompProfileJSON: req.SeccompProfileJSON,
		Labels:             labels,
		SidecarID:          req.SidecarID,
		CheckSidecar:       req.CheckSidecar,
		KillTimeout:        killTimeout,
		CleanupTimeout:     cleanupTimeout,
	})
}

// RunPodReadinessProbe runs a single hardened ephemeral probe container
// attached to container:<PauseID> to verify 127.0.0.1:<Port> inside the shared
// pause network namespace.
func RunPodReadinessProbe(ctx context.Context, api API, killTimeout, cleanupTimeout time.Duration, req ReadinessProbeRequest) error {
	labels := maps.Clone(req.Labels)
	if labels == nil {
		labels = make(map[string]string)
	}
	labels[LabelPodRole] = RoleProbe
	if req.ServiceName != "" {
		labels[LabelServiceName] = req.ServiceName
	}
	return RunEphemeralProbe(ctx, api, EphemeralProbeSpec{
		ImageRef:           req.ProbeImageRef,
		TargetAddr:         net.JoinHostPort("127.0.0.1", strconv.Itoa(req.Port)),
		InitialDelay:       req.InitialDelay,
		Interval:           req.Interval,
		DialTimeout:        req.DialTimeout,
		Timeout:            req.Timeout,
		NetworkMode:        container.NetworkMode("container:" + req.PauseID),
		PidsMax:            req.PidsMax,
		SeccompProfileJSON: req.SeccompProfileJSON,
		Labels:             labels,
		SidecarID:          req.SidecarID,
		CheckSidecar: func(checkCtx context.Context) error {
			return checkContainerRunning(checkCtx, api, req.SidecarID)
		},
		KillTimeout:    killTimeout,
		CleanupTimeout: cleanupTimeout,
	})
}

// RunEphemeralProbe creates, starts, monitors, and always force-removes one
// hardened ephemeral probe container. It aborts immediately if the sidecar
// container exits or ctx is canceled/timed out.
func RunEphemeralProbe(ctx context.Context, api API, spec EphemeralProbeSpec) error {
	if api == nil {
		return errors.New("runtime: moby api is required for ephemeral readiness probe")
	}
	if strings.TrimSpace(spec.ImageRef) == "" {
		return errors.New("runtime: verified probe image is required for ephemeral readiness probe")
	}
	if strings.TrimSpace(spec.TargetAddr) == "" {
		return errors.New("runtime: target address is required for ephemeral readiness probe")
	}
	spec = normalizeProbeSpecTimings(spec)
	probeCtx, cancel := context.WithTimeout(ctx, spec.Timeout)
	defer cancel()

	if spec.CheckSidecar != nil {
		if err := spec.CheckSidecar(probeCtx); err != nil {
			return err
		}
	}

	created, err := api.ContainerCreate(probeCtx, BuildEphemeralProbeOptions(spec))
	if err != nil {
		return fmt.Errorf("runtime: create moby readiness probe container: %w", err)
	}
	probeID := created.ID
	defer removeProbeContainerBounded(api, spec.CleanupTimeout, probeID)

	waitCtx, cancelWait := context.WithCancel(probeCtx)
	defer cancelWait()
	waitRes := api.ContainerWait(waitCtx, probeID, client.ContainerWaitOptions{
		Condition: container.WaitConditionNextExit,
	})
	if _, err := api.ContainerStart(probeCtx, probeID, client.ContainerStartOptions{}); err != nil {
		return fmt.Errorf("runtime: start moby readiness probe container %q: %w", probeID, err)
	}
	return waitForProbeContainer(probeCtx, api, probeID, spec, waitRes)
}

func normalizeProbeSpecTimings(spec EphemeralProbeSpec) EphemeralProbeSpec {
	if spec.Interval <= 0 {
		spec.Interval = DefaultReadinessInterval
	}
	if spec.DialTimeout <= 0 {
		spec.DialTimeout = DefaultReadinessDialTimeout
	}
	if spec.Timeout <= 0 {
		spec.Timeout = DefaultReadinessTimeout
	}
	if spec.KillTimeout <= 0 {
		spec.KillTimeout = DefaultReadinessDialTimeout
	}
	if spec.CleanupTimeout <= 0 {
		spec.CleanupTimeout = DefaultReadinessTimeout
	}
	return spec
}

func waitForProbeContainer(probeCtx context.Context, api API, probeID string, spec EphemeralProbeSpec, waitRes client.ContainerWaitResult) error {
	var tickCh <-chan time.Time
	if spec.CheckSidecar != nil {
		ticker := time.NewTicker(spec.Interval)
		defer ticker.Stop()
		tickCh = ticker.C
	}
	for {
		select {
		case status := <-waitRes.Result:
			if status.StatusCode == 0 && (status.Error == nil || status.Error.Message == "") {
				return nil
			}
			if status.Error != nil && status.Error.Message != "" {
				return fmt.Errorf("readiness probe for %s failed (exit_code=%d): %s", spec.TargetAddr, status.StatusCode, status.Error.Message)
			}
			return fmt.Errorf("readiness probe for %s failed (exit_code=%d)", spec.TargetAddr, status.StatusCode)
		case err := <-waitRes.Error:
			KillContainerBounded(api, spec.KillTimeout, probeID)
			if probeCtx.Err() != nil {
				return fmt.Errorf("readiness probe for %s aborted: %w", spec.TargetAddr, probeCtx.Err())
			}
			return fmt.Errorf("wait for readiness probe %q: %w", probeID, err)
		case <-probeCtx.Done():
			KillContainerBounded(api, spec.KillTimeout, probeID)
			return fmt.Errorf("readiness probe for %s not ready before timeout: %w", spec.TargetAddr, probeCtx.Err())
		case <-tickCh:
			if err := spec.CheckSidecar(probeCtx); err != nil {
				KillContainerBounded(api, spec.KillTimeout, probeID)
				return err
			}
		}
	}
}

func removeProbeContainerBounded(api API, timeout time.Duration, probeID string) {
	rmCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	_, err := api.ContainerRemove(rmCtx, probeID, client.ContainerRemoveOptions{
		Force:         true,
		RemoveVolumes: true,
	})
	if err != nil && !errdefs.IsNotFound(err) {
		return
	}
}

func checkContainerRunning(ctx context.Context, api API, containerID string) error {
	if strings.TrimSpace(containerID) == "" {
		return nil
	}
	res, err := api.ContainerInspect(ctx, containerID, client.ContainerInspectOptions{})
	if err != nil {
		return fmt.Errorf("inspect sidecar %q: %w", containerID, err)
	}
	if res.Container.State != nil && !res.Container.State.Running {
		return fmt.Errorf("sidecar %q exited before becoming ready (status=%q exit_code=%d)", containerID, res.Container.State.Status, res.Container.State.ExitCode)
	}
	return nil
}
