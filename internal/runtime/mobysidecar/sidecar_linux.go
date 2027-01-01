//go:build linux

package mobysidecar

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	domainservices "github.com/GroepOnline/Smart-load-orchestra/internal/domain/services"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

const (
	// Class A default per-sidecar CPU allocation (500 millicores) when omitted in JobService.Resources.
	// source: https://docs.docker.com/engine/containers/resource_constraints/
	// checked: 2027-01-01
	defaultSidecarCPUMillis int64 = 500

	// Class A default per-sidecar memory cap (512 MiB) when omitted in JobService.Resources.
	// source: https://docs.docker.com/engine/containers/resource_constraints/
	// checked: 2027-01-01
	defaultSidecarMemoryBytes int64 = 512 << 20

	// Class A NanoCPUs per millicore conversion factor (1e6 nanocpus = 1 millicore).
	// source: https://docs.docker.com/reference/api/engine/
	// checked: 2027-01-01
	nanoCPUsPerMilli int64 = 1_000_000

	// Class A default container PIDs limit when operator does not set --sandbox-pids-max.
	// source: https://docs.kernel.org/admin-guide/cgroup-v2.html#pid
	// checked: 2027-01-01
	defaultPidsLimit int64 = 512

	// Class A container cleanup timeout bounding forced removal on exit or fence.
	// source: https://docs.docker.com/reference/api/engine/
	// checked: 2027-01-01
	cleanupTimeout = 15 * time.Second

	// Class A container kill timeout when cancelling an active sidecar container.
	// source: https://docs.docker.com/reference/api/engine/
	// checked: 2027-01-01
	killTimeout = 5 * time.Second

	// Class A default sidecar startup readiness timeout.
	// source: https://docs.docker.com/reference/api/engine/
	// checked: 2027-01-01
	defaultReadinessTimeout = 30 * time.Second

	// Class A default sidecar startup readiness poll interval.
	// source: https://docs.docker.com/reference/api/engine/
	// checked: 2027-01-01
	defaultReadinessInterval = 200 * time.Millisecond

	// Class A per-probe TCP dial timeout for sidecar readiness checks.
	// source: https://docs.docker.com/reference/api/engine/
	// checked: 2027-01-01
	readinessDialTimeout = 1 * time.Second

	// Class A maximum captured sidecar log bytes surfaced on startup failure.
	// source: https://docs.docker.com/reference/api/engine/
	// checked: 2027-01-01
	logCaptureBytes = 64 << 10

	// Class A Moby label key marking container or network role (sidecar, attempt-network).
	// source: https://docs.docker.com/engine/manage-resources/labels/
	// checked: 2027-01-01
	LabelRole = "chefgroep.role"

	// Class A Moby label key recording the DNS alias of a sidecar container.
	// source: https://docs.docker.com/engine/manage-resources/labels/
	// checked: 2027-01-01
	LabelServiceName = "chefgroep.service_name"

	// Class A Moby label key identifying chef-runner attempt containers and networks.
	// source: https://docs.docker.com/engine/manage-resources/labels/
	// checked: 2027-01-01
	labelAttemptID = "chefgroep.attempt_id"

	// Class A Moby label key identifying chef-runner isolation adapter.
	// source: https://docs.docker.com/engine/manage-resources/labels/
	// checked: 2027-01-01
	labelIsolation = "chefgroep.isolation"
)

// API is the Moby daemon subset required for per-attempt bridge networks and sidecars.
type API interface {
	ContainerCreate(ctx context.Context, options client.ContainerCreateOptions) (client.ContainerCreateResult, error)
	ContainerInspect(ctx context.Context, containerID string, options client.ContainerInspectOptions) (client.ContainerInspectResult, error)
	ContainerStart(ctx context.Context, containerID string, options client.ContainerStartOptions) (client.ContainerStartResult, error)
	ContainerLogs(ctx context.Context, containerID string, options client.ContainerLogsOptions) (client.ContainerLogsResult, error)
	ContainerKill(ctx context.Context, containerID string, options client.ContainerKillOptions) (client.ContainerKillResult, error)
	ContainerRemove(ctx context.Context, containerID string, options client.ContainerRemoveOptions) (client.ContainerRemoveResult, error)
	NetworkCreate(ctx context.Context, name string, options client.NetworkCreateOptions) (client.NetworkCreateResult, error)
	NetworkRemove(ctx context.Context, networkID string, options client.NetworkRemoveOptions) (client.NetworkRemoveResult, error)
	NetworkList(ctx context.Context, options client.NetworkListOptions) (client.NetworkListResult, error)
}

// PrepareConfig carries validated inputs needed to verify, create, and wire sidecars.
type PrepareConfig struct {
	API                   API
	AttemptID             string
	PidsMax               int64
	PrimaryResources      *domain.Resources
	Services              []domain.JobService
	VerifyImage           func(ctx context.Context, svc domain.JobService) (string, error)
	NetworkIsolated       bool
	SeccompProfileJSON    string
	TmpfsOptions          string
	AttemptLabels         map[string]string
	DialTCP               func(ctx context.Context, addr string) error
	ReadinessPollInterval time.Duration
}

type preparedContainer struct {
	id   string
	name string
	svc  domain.JobService
}

// Set manages the prepared per-attempt bridge network and sidecar containers.
type Set struct {
	api                   API
	NetworkID             string
	networkName           string
	containers            []preparedContainer
	dialTCP               func(ctx context.Context, addr string) error
	readinessPollInterval time.Duration
}

// Prepare validates sidecar services, verifies every image, enforces combined resource
// and PID ceilings, creates an isolated per-attempt bridge network, and creates hardened
// sidecar containers attached by service alias.
func Prepare(ctx context.Context, cfg PrepareConfig) (*Set, int64, error) {
	if err := domain.ValidateJobServices(cfg.Services); err != nil {
		return nil, 0, fmt.Errorf("runtime: invalid sidecar services: %w", err)
	}
	primaryPids, sidecarPids, err := allocatePidsBudget(cfg.PidsMax, len(cfg.Services))
	if err != nil {
		return nil, 0, err
	}
	effective := make([]domain.JobService, len(cfg.Services))
	refs := make([]string, len(cfg.Services))
	for i, svc := range cfg.Services {
		ref, verifyErr := cfg.VerifyImage(ctx, svc)
		if verifyErr != nil {
			return nil, 0, verifyErr
		}
		effective[i] = applyDefaultResources(svc)
		refs[i] = ref
	}
	var primaryCPU, primaryMem int64
	if cfg.PrimaryResources != nil {
		primaryCPU, primaryMem = cfg.PrimaryResources.CPUMillis, cfg.PrimaryResources.MemoryBytes
	}
	if field, msg := domainservices.ValidateCombinedResources(primaryCPU, primaryMem, effective, domainservices.MaxJobTotalCPUMillis, domainservices.MaxJobTotalMemoryBytes); field != "" {
		return nil, 0, fmt.Errorf("runtime: combined attempt resources exceed host ceiling: %s: %s", field, msg)
	}
	netName := attemptNetworkName(cfg.AttemptID)
	netLabels := maps.Clone(cfg.AttemptLabels)
	netLabels[LabelRole] = "attempt-network"
	netRes, err := cfg.API.NetworkCreate(ctx, netName, client.NetworkCreateOptions{
		Driver:   "bridge",
		Internal: cfg.NetworkIsolated,
		Labels:   netLabels,
	})
	if err != nil {
		return nil, 0, fmt.Errorf("runtime: create moby attempt network %q: %w", netName, err)
	}
	set := &Set{
		api:                   cfg.API,
		NetworkID:             netRes.ID,
		networkName:           netName,
		containers:            make([]preparedContainer, 0, len(effective)),
		dialTCP:               cfg.DialTCP,
		readinessPollInterval: cfg.ReadinessPollInterval,
	}
	for i, svc := range effective {
		opts := buildSidecarCreateOptions(cfg, svc, refs[i], netRes.ID, sidecarPids)
		created, createErr := cfg.API.ContainerCreate(ctx, opts)
		if createErr != nil {
			_ = set.Cleanup("")
			return nil, 0, fmt.Errorf("runtime: create moby sidecar %q: %w", svc.Name, createErr)
		}
		set.containers = append(set.containers, preparedContainer{id: created.ID, name: svc.Name, svc: svc})
	}
	return set, primaryPids, nil
}

// AttachPrimaryOptions configures a primary container's create options to join
// the per-attempt bridge network with its allocated PIDs ceiling.
func AttachPrimaryOptions(opts *client.ContainerCreateOptions, networkID string, pidsLimit int64) {
	opts.HostConfig.NetworkMode = container.NetworkMode(networkID)
	opts.HostConfig.Resources.PidsLimit = &pidsLimit
	opts.Config.NetworkDisabled = false
	opts.NetworkingConfig = &network.NetworkingConfig{
		EndpointsConfig: map[string]*network.EndpointSettings{
			networkID: {Aliases: []string{"job"}},
		},
	}
}

// StartAndWait starts each sidecar before the primary container and waits for
// healthcheck or TCP port readiness, failing fast with captured logs on error.
func (s *Set) StartAndWait(ctx context.Context, stderr io.Writer) error {
	for _, sc := range s.containers {
		if _, err := s.api.ContainerStart(ctx, sc.id, client.ContainerStartOptions{}); err != nil {
			return fmt.Errorf("runtime: start moby sidecar %q (%s): %w", sc.name, sc.id, err)
		}
		if err := s.waitReady(ctx, sc); err != nil {
			logs := s.captureLogs(sc.id)
			if stderr != nil && logs != "" {
				_, _ = fmt.Fprintf(stderr, "sidecar %q (%s) startup failed:\n%s\n", sc.name, sc.id, logs)
			}
			if logs != "" {
				return fmt.Errorf("runtime: sidecar %q readiness failed: %w (logs: %s)", sc.name, err, logs)
			}
			return fmt.Errorf("runtime: sidecar %q readiness failed: %w", sc.name, err)
		}
	}
	return nil
}

// KillBounded forcefully kills all sidecar containers with a bounded timeout.
func (s *Set) KillBounded() {
	if s == nil {
		return
	}
	for _, sc := range s.containers {
		killCtx, cancel := context.WithTimeout(context.Background(), killTimeout)
		_, _ = s.api.ContainerKill(killCtx, sc.id, client.ContainerKillOptions{Signal: "SIGKILL"})
		cancel()
	}
}

// Cleanup removes the optional primary container, all sidecar containers, and the bridge network.
func (s *Set) Cleanup(primaryID string) error {
	rmCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	var errs []error
	if primaryID != "" {
		if _, err := s.api.ContainerRemove(rmCtx, primaryID, client.ContainerRemoveOptions{Force: true, RemoveVolumes: true}); err != nil && !errdefs.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("runtime: remove moby container %q: %w", primaryID, err))
		}
	}
	if s != nil {
		for _, sc := range s.containers {
			if _, err := s.api.ContainerRemove(rmCtx, sc.id, client.ContainerRemoveOptions{Force: true, RemoveVolumes: true}); err != nil && !errdefs.IsNotFound(err) {
				errs = append(errs, fmt.Errorf("runtime: remove moby sidecar %q (%s): %w", sc.name, sc.id, err))
			}
		}
		if s.NetworkID != "" {
			if _, err := s.api.NetworkRemove(rmCtx, s.NetworkID, client.NetworkRemoveOptions{}); err != nil && !errdefs.IsNotFound(err) {
				errs = append(errs, fmt.Errorf("runtime: remove moby attempt network %q: %w", s.NetworkID, err))
			}
		}
	}
	return errors.Join(errs...)
}

// SweepOrphanNetworks lists and removes orphaned per-attempt bridge networks whose owner PID is dead.
func SweepOrphanNetworks(ctx context.Context, api API, isAttempt, isOwnerDead func(map[string]string) bool) (reaped, skipped, failed int, errs []error) {
	if err := ctx.Err(); err != nil {
		return 0, 0, 1, []error{fmt.Errorf("runtime: sweep orphan moby networks aborted: %w", err)}
	}
	filters := make(client.Filters)
	filters.Add("label", labelIsolation+"="+string(domain.AdapterMobyRootless))
	filters.Add("label", labelAttemptID)
	res, err := api.NetworkList(ctx, client.NetworkListOptions{Filters: filters})
	if err != nil {
		return 0, 0, 1, []error{fmt.Errorf("runtime: list orphan moby networks: %w", err)}
	}
	for _, netItem := range res.Items {
		if err := ctx.Err(); err != nil {
			failed++
			errs = append(errs, fmt.Errorf("runtime: sweep orphan moby networks aborted: %w", err))
			break
		}
		if !isAttempt(netItem.Labels) {
			continue
		}
		if !isOwnerDead(netItem.Labels) {
			skipped++
			continue
		}
		_, rmErr := api.NetworkRemove(ctx, netItem.ID, client.NetworkRemoveOptions{})
		if rmErr != nil && !errdefs.IsNotFound(rmErr) {
			failed++
			errs = append(errs, fmt.Errorf("runtime: remove orphan moby network %q: %w", netItem.ID, rmErr))
			continue
		}
		reaped++
	}
	return reaped, skipped, failed, errs
}

func allocatePidsBudget(pidsMax int64, serviceCount int) (int64, int64, error) {
	total := pidsMax
	if total <= 0 {
		total = defaultPidsLimit
	}
	if total < int64(serviceCount+1) {
		return 0, 0, fmt.Errorf("runtime: pids.max (%d) is too small for primary container plus %d sidecar(s)", total, serviceCount)
	}
	sidecarShare := max(int64(1), (total/2)/int64(serviceCount))
	primaryShare := total - sidecarShare*int64(serviceCount)
	if primaryShare < 1 {
		primaryShare = 1
		sidecarShare = (total - 1) / int64(serviceCount)
	}
	return primaryShare, sidecarShare, nil
}

func applyDefaultResources(svc domain.JobService) domain.JobService {
	res := domain.JobServiceResources{CPUMillis: defaultSidecarCPUMillis, MemoryBytes: defaultSidecarMemoryBytes}
	if svc.Resources != nil {
		if svc.Resources.CPUMillis > 0 {
			res.CPUMillis = svc.Resources.CPUMillis
		}
		if svc.Resources.MemoryBytes > 0 {
			res.MemoryBytes = svc.Resources.MemoryBytes
		}
	}
	svc.Resources = &res
	return svc
}

func attemptNetworkName(attemptID string) string {
	sanitized := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			return r
		}
		return '-'
	}, strings.TrimSpace(attemptID))
	if sanitized == "" {
		sanitized = "attempt"
	}
	return "chefgroep-net-" + sanitized
}

func buildSidecarCreateOptions(cfg PrepareConfig, svc domain.JobService, imageRef, networkID string, pidsLimit int64) client.ContainerCreateOptions {
	resources := container.Resources{PidsLimit: &pidsLimit}
	if svc.Resources != nil {
		if svc.Resources.CPUMillis > 0 {
			resources.NanoCPUs = svc.Resources.CPUMillis * nanoCPUsPerMilli
		}
		if svc.Resources.MemoryBytes > 0 {
			resources.Memory = svc.Resources.MemoryBytes
			resources.MemorySwap = svc.Resources.MemoryBytes
		}
	}
	labels := maps.Clone(cfg.AttemptLabels)
	labels[LabelRole] = "sidecar"
	labels[LabelServiceName] = svc.Name
	return client.ContainerCreateOptions{
		Config: &container.Config{
			Image:           imageRef,
			Env:             sortedEnv(svc.Env),
			ExposedPorts:    buildExposedPorts(svc.Ports),
			NetworkDisabled: false,
			Labels:          labels,
		},
		HostConfig: &container.HostConfig{
			ReadonlyRootfs: true,
			Privileged:     false,
			CapDrop:        []string{"ALL"},
			SecurityOpt:    []string{"no-new-privileges:true", "seccomp=" + cfg.SeccompProfileJSON},
			Resources:      resources,
			NetworkMode:    container.NetworkMode(networkID),
			Tmpfs:          map[string]string{"/tmp": cfg.TmpfsOptions},
		},
		NetworkingConfig: &network.NetworkingConfig{
			EndpointsConfig: map[string]*network.EndpointSettings{
				networkID: {Aliases: []string{svc.Name}},
			},
		},
	}
}

func sortedEnv(env map[string]string) []string {
	if len(env) == 0 {
		return nil
	}
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+env[k])
	}
	return out
}

func buildExposedPorts(ports []int32) network.PortSet {
	if len(ports) == 0 {
		return nil
	}
	out := make(network.PortSet, len(ports))
	for _, p := range ports {
		if p >= 1 && p <= 65535 {
			if port, ok := network.PortFrom(uint16(p), network.TCP); ok {
				out[port] = struct{}{}
			}
		}
	}
	return out
}
