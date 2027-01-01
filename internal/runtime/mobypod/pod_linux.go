//go:build linux

package mobypod

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/svctpl"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
)

const (
	// Class A minimal PIDs limit for the rootless pod pause container holding the shared network namespace.
	// source: https://docs.kernel.org/admin-guide/cgroup-v2.html#pid
	// checked: 2027-01-01
	PausePidsLimit int64 = 16

	// Class A default polling interval for sidecar loopback TCP readiness probes.
	// source: https://docs.docker.com/reference/api/engine/
	// checked: 2027-01-01
	DefaultReadinessInterval = 250 * time.Millisecond

	// Class A default maximum wait duration for a sidecar loopback TCP readiness probe.
	// source: https://docs.docker.com/reference/api/engine/
	// checked: 2027-01-01
	DefaultReadinessTimeout = 30 * time.Second

	// Class A per-attempt TCP dial timeout when probing a sidecar loopback port.
	// source: https://pkg.go.dev/net#Dialer
	// checked: 2027-01-01
	DefaultReadinessDialTimeout = 500 * time.Millisecond
)

// Class A Moby container label keys and role values for pod-scoped reverse teardown and orphan sweeping.
// source: https://docs.docker.com/engine/manage-resources/labels/
// checked: 2027-01-01
const (
	LabelPodRole     = "chefgroep.pod_role"
	LabelServiceName = "chefgroep.service_name"
	RolePrimary      = "primary"
	RoleSidecar      = "sidecar"
	RolePause        = "pause"
)

// API is the minimal Moby client surface required to manage a pod's containers.
type API interface {
	ContainerCreate(ctx context.Context, options client.ContainerCreateOptions) (client.ContainerCreateResult, error)
	ContainerInspect(ctx context.Context, containerID string, options client.ContainerInspectOptions) (client.ContainerInspectResult, error)
	ContainerStart(ctx context.Context, containerID string, options client.ContainerStartOptions) (client.ContainerStartResult, error)
	ContainerWait(ctx context.Context, containerID string, options client.ContainerWaitOptions) client.ContainerWaitResult
	ContainerLogs(ctx context.Context, containerID string, options client.ContainerLogsOptions) (client.ContainerLogsResult, error)
	ContainerKill(ctx context.Context, containerID string, options client.ContainerKillOptions) (client.ContainerKillResult, error)
	ContainerRemove(ctx context.Context, containerID string, options client.ContainerRemoveOptions) (client.ContainerRemoveResult, error)
}

// Service describes one verified sidecar template to create inside the shared network namespace.
type Service struct {
	Name     string
	ImageRef string
	Template domain.ServiceTemplate
}

// PrepareConfig configures rootless pod creation and lifecycle execution.
type PrepareConfig struct {
	API                API
	PauseImageRaw      string
	VerifyImage        func(ctx context.Context, imageRaw string) (string, error)
	NetworkIsolated    bool
	PidsMax            int64
	NanoCPUsPerMilli   int64
	SeccompProfileJSON string
	TmpfsOptions       string
	CleanupTimeout     time.Duration
	KillTimeout        time.Duration
	BaseLabels         func() map[string]string
	PrimaryOptions     func(pauseID string) client.ContainerCreateOptions
	Services           []Service
	ReadinessProbe     func(ctx context.Context, containerID string, port int) error
}

// PreparedSidecar records a created sidecar container and its template.
type PreparedSidecar struct {
	Name     string
	ID       string
	Template domain.ServiceTemplate
}

// Pod represents a prepared rootless pause + sidecars + primary container group.
type Pod struct {
	api            API
	cleanupTimeout time.Duration
	killTimeout    time.Duration
	readinessProbe func(ctx context.Context, containerID string, port int) error
	PauseID        string
	Sidecars       []PreparedSidecar
	PrimaryID      string
	cleanupOnce    sync.Once
	cleanupErr     error
}

// RoleRemovalRank orders orphan container removal so primary containers are
// removed first, sidecars second, and the shared-netns pause container last.
func RoleRemovalRank(role string) int {
	switch role {
	case RoleSidecar:
		return 1
	case RolePause:
		return 2
	default:
		return 0
	}
}

// ValidatePorts rejects duplicate loopback ports across selected sidecar services.
func ValidatePorts(services []Service) error {
	portOwner := make(map[int]string)
	for _, svc := range services {
		for _, port := range svc.Template.Ports {
			if prev, exists := portOwner[port]; exists {
				return fmt.Errorf("runtime: loopback port %d collision between sidecars %q and %q", port, prev, svc.Name)
			}
			portOwner[port] = svc.Name
		}
	}
	return nil
}

// Prepare verifies pause and sidecar images, creates the hardened pause
// container, all sidecars attached to container:<pause_id>, and the primary
// container attached to container:<pause_id>. Any creation failure rolls back
// previously created containers in reverse order.
func Prepare(ctx context.Context, cfg PrepareConfig) (*Pod, error) {
	if err := ValidatePorts(cfg.Services); err != nil {
		return nil, err
	}
	pauseRef, err := cfg.VerifyImage(ctx, cfg.PauseImageRaw)
	if err != nil {
		return nil, fmt.Errorf("runtime: verify pause image: %w", err)
	}
	verified := make([]Service, len(cfg.Services))
	for i, svc := range cfg.Services {
		ref, verifyErr := cfg.VerifyImage(ctx, svc.Template.Image)
		if verifyErr != nil {
			return nil, fmt.Errorf("runtime: verify sidecar %q image: %w", svc.Name, verifyErr)
		}
		svc.ImageRef = ref
		verified[i] = svc
	}
	var createdIDs []string
	rollback := func(cause error) (*Pod, error) {
		_ = RemoveContainersReverse(cfg.API, cfg.CleanupTimeout, createdIDs)
		return nil, cause
	}

	pauseCreated, err := cfg.API.ContainerCreate(ctx, buildPauseOptions(cfg, pauseRef))
	if err != nil {
		return nil, fmt.Errorf("runtime: create moby-rootless pause container: %w", err)
	}
	createdIDs = append(createdIDs, pauseCreated.ID)

	sidecars := make([]PreparedSidecar, 0, len(verified))
	for _, svc := range verified {
		scCreated, scErr := cfg.API.ContainerCreate(ctx, buildSidecarOptions(cfg, svc, pauseCreated.ID))
		if scErr != nil {
			return rollback(fmt.Errorf("runtime: create moby-rootless sidecar %q: %w", svc.Name, scErr))
		}
		createdIDs = append(createdIDs, scCreated.ID)
		sidecars = append(sidecars, PreparedSidecar{
			Name:     svc.Name,
			ID:       scCreated.ID,
			Template: svctpl.Clone(svc.Template),
		})
	}

	primaryCreated, err := cfg.API.ContainerCreate(ctx, cfg.PrimaryOptions(pauseCreated.ID))
	if err != nil {
		return rollback(fmt.Errorf("runtime: create moby-rootless primary container: %w", err))
	}

	return &Pod{
		api:            cfg.API,
		cleanupTimeout: cfg.CleanupTimeout,
		killTimeout:    cfg.KillTimeout,
		readinessProbe: cfg.ReadinessProbe,
		PauseID:        pauseCreated.ID,
		Sidecars:       sidecars,
		PrimaryID:      primaryCreated.ID,
	}, nil
}

// Execute starts the pause container, starts each sidecar and waits for its
// readiness probe, then invokes runPrimary. Support containers are always
// killed in reverse order when Execute returns.
func (p *Pod) Execute(ctx context.Context, runPrimary func(ctx context.Context, primaryID string) (int, error)) (int, error) {
	startedSupport := make([]string, 0, len(p.Sidecars)+1)
	defer func() {
		for _, s := range slices.Backward(startedSupport) {
			KillContainerBounded(p.api, p.killTimeout, s)
		}
	}()

	if _, err := p.api.ContainerStart(ctx, p.PauseID, client.ContainerStartOptions{}); err != nil {
		return 126, fmt.Errorf("runtime: start moby pause container %q: %w", p.PauseID, err)
	}
	startedSupport = append(startedSupport, p.PauseID)

	for _, sc := range p.Sidecars {
		if _, err := p.api.ContainerStart(ctx, sc.ID, client.ContainerStartOptions{}); err != nil {
			return 126, fmt.Errorf("runtime: start moby sidecar %q (%q): %w", sc.Name, sc.ID, err)
		}
		startedSupport = append(startedSupport, sc.ID)
		if err := p.waitForSidecarReady(ctx, sc); err != nil {
			if ctx.Err() != nil {
				return 137, ctx.Err()
			}
			return 126, fmt.Errorf("runtime: sidecar %q readiness failed: %w", sc.Name, err)
		}
	}

	return runPrimary(ctx, p.PrimaryID)
}

// Cleanup force-removes the primary container, sidecars, and pause container
// in reverse creation order. It is idempotent via sync.Once.
func (p *Pod) Cleanup() error {
	p.cleanupOnce.Do(func() {
		orderedIDs := make([]string, 0, len(p.Sidecars)+2)
		orderedIDs = append(orderedIDs, p.PauseID)
		for _, sc := range p.Sidecars {
			orderedIDs = append(orderedIDs, sc.ID)
		}
		orderedIDs = append(orderedIDs, p.PrimaryID)
		p.cleanupErr = RemoveContainersReverse(p.api, p.cleanupTimeout, orderedIDs)
	})
	return p.cleanupErr
}

// ProbeLoopbackPort attempts a bounded TCP dial to 127.0.0.1:<port>.
func ProbeLoopbackPort(ctx context.Context, port int) error {
	dialCtx, cancel := context.WithTimeout(ctx, DefaultReadinessDialTimeout)
	defer cancel()
	var dialer net.Dialer
	conn, err := dialer.DialContext(dialCtx, "tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	if err != nil {
		return err
	}
	_ = conn.Close()
	return nil
}

func (p *Pod) waitForSidecarReady(ctx context.Context, sc PreparedSidecar) error {
	port, initialDelay, interval, timeout := resolveReadinessTiming(sc.Template)
	if port <= 0 {
		return nil
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if initialDelay > 0 {
		if err := sleepContext(probeCtx, initialDelay); err != nil {
			return err
		}
	}

	for {
		if err := p.checkSidecarRunning(probeCtx, sc.ID); err != nil {
			return err
		}
		if err := p.probeSidecarPort(probeCtx, sc.ID, port); err == nil {
			return nil
		}
		if err := sleepContext(probeCtx, interval); err != nil {
			return fmt.Errorf("port %d not ready before timeout: %w", port, err)
		}
	}
}

func resolveReadinessTiming(tpl domain.ServiceTemplate) (port int, initialDelay, interval, timeout time.Duration) {
	interval = DefaultReadinessInterval
	timeout = DefaultReadinessTimeout
	if r := (*domain.ServiceReadinessProbe)(tpl.Readiness); r != nil {
		port = r.Port
		if r.InitialDelayMs > 0 {
			initialDelay = time.Duration(r.InitialDelayMs) * time.Millisecond
		}
		if r.IntervalMs > 0 {
			interval = time.Duration(r.IntervalMs) * time.Millisecond
		}
		if r.TimeoutMs > 0 {
			timeout = time.Duration(r.TimeoutMs) * time.Millisecond
		}
		return port, initialDelay, interval, timeout
	}
	if len(tpl.Ports) > 0 {
		port = tpl.Ports[0]
	}
	return port, initialDelay, interval, timeout
}

func (p *Pod) checkSidecarRunning(ctx context.Context, containerID string) error {
	res, err := p.api.ContainerInspect(ctx, containerID, client.ContainerInspectOptions{})
	if err != nil {
		return fmt.Errorf("inspect sidecar %q: %w", containerID, err)
	}
	if res.Container.State != nil && !res.Container.State.Running {
		return fmt.Errorf("sidecar %q exited before becoming ready (status=%q exit_code=%d)", containerID, res.Container.State.Status, res.Container.State.ExitCode)
	}
	return nil
}

func (p *Pod) probeSidecarPort(ctx context.Context, containerID string, port int) error {
	if p.readinessProbe != nil {
		return p.readinessProbe(ctx, containerID, port)
	}
	return ProbeLoopbackPort(ctx, port)
}

func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// ExecuteContainer starts containerID, streams stdout/stderr, and waits for
// exit or context cancellation (killing the container with SIGKILL on cancel).
func ExecuteContainer(ctx context.Context, api API, killTimeout time.Duration, containerID string, stdout, stderr io.Writer) (int, error) {
	waitCtx, cancelWait := context.WithCancel(ctx)
	defer cancelWait()
	waitRes := api.ContainerWait(waitCtx, containerID, client.ContainerWaitOptions{
		Condition: container.WaitConditionNextExit,
	})
	if _, err := api.ContainerStart(ctx, containerID, client.ContainerStartOptions{}); err != nil {
		return 126, fmt.Errorf("runtime: start moby container %q: %w", containerID, err)
	}
	logsDone := make(chan error, 1)
	go func() {
		logs, err := api.ContainerLogs(ctx, containerID, client.ContainerLogsOptions{
			ShowStdout: true,
			ShowStderr: true,
			Follow:     true,
		})
		if err != nil {
			logsDone <- err
			return
		}
		defer func() { _ = logs.Close() }()
		_, copyErr := stdcopy.StdCopy(stdout, stderr, logs)
		logsDone <- copyErr
	}()

	var exitCode int
	var waitErr error
	select {
	case status := <-waitRes.Result:
		exitCode = int(status.StatusCode)
		if status.Error != nil && status.Error.Message != "" {
			waitErr = errors.New(status.Error.Message)
		}
	case err := <-waitRes.Error:
		if ctx.Err() != nil {
			KillContainerBounded(api, killTimeout, containerID)
			exitCode = 137
			waitErr = ctx.Err()
		} else {
			exitCode = 1
			waitErr = err
		}
	case <-ctx.Done():
		KillContainerBounded(api, killTimeout, containerID)
		exitCode = 137
		waitErr = ctx.Err()
	}
	logsErr := <-logsDone
	if waitErr == nil && logsErr != nil {
		waitErr = fmt.Errorf("runtime: stream moby container logs: %w", logsErr)
	}
	return exitCode, waitErr
}

// KillContainerBounded sends SIGKILL to containerID with a bounded timeout.
func KillContainerBounded(api API, timeout time.Duration, containerID string) {
	killCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	_, _ = api.ContainerKill(killCtx, containerID, client.ContainerKillOptions{Signal: "SIGKILL"})
}

// RemoveContainersReverse force-removes orderedIDs in reverse order.
func RemoveContainersReverse(api API, timeout time.Duration, orderedIDs []string) error {
	var errs []error
	for _, id := range slices.Backward(orderedIDs) {

		rmCtx, cancel := context.WithTimeout(context.Background(), timeout)
		_, err := api.ContainerRemove(rmCtx, id, client.ContainerRemoveOptions{
			Force:         true,
			RemoveVolumes: true,
		})
		cancel()
		if err != nil && !errdefs.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("runtime: remove moby container %q: %w", id, err))
		}
	}
	return errors.Join(errs...)
}
