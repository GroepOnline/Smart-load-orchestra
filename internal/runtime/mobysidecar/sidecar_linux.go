//go:build linux

package mobysidecar

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/sidecar"
	"github.com/GroepOnline/Smart-load-orchestra/internal/sigstoreverify"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/image"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

// CollectCachedImageDigests extracts, deduplicates, sorts, and bounds valid
// sha256 image digests from Moby ImageList results.
func CollectCachedImageDigests(items []image.Summary, maxCached int) []string {
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, min(len(items), maxCached))
	for _, img := range items {
		for _, rd := range img.RepoDigests {
			_, dg, ok := strings.Cut(rd, "@")
			if !ok {
				continue
			}
			dg = strings.ToLower(strings.TrimSpace(dg))
			if !sigstoreverify.IsValidSHA256Digest(dg) {
				continue
			}
			if _, dup := seen[dg]; dup {
				continue
			}
			seen[dg] = struct{}{}
			out = append(out, dg)
		}
	}
	slices.Sort(out)
	if len(out) > maxCached {
		out = out[:maxCached]
	}
	return out
}

// ResolveVerifiedBuildTime chooses the earliest verified build timestamp from
// the inspected image Created header and the offline Sigstore attestation time.
func ResolveVerifiedBuildTime(imageCreated string, attestedTime time.Time, errExpired error) (time.Time, error) {
	var createdTime time.Time
	if trimmed := strings.TrimSpace(imageCreated); trimmed != "" {
		parsed, err := time.Parse(time.RFC3339Nano, trimmed)
		if err != nil {
			return time.Time{}, fmt.Errorf("%w: invalid image created timestamp %q", errExpired, trimmed)
		}
		createdTime = parsed.UTC()
	}
	if createdTime.IsZero() && attestedTime.IsZero() {
		return time.Time{}, fmt.Errorf("%w: image build timestamp is unavailable", errExpired)
	}
	if createdTime.IsZero() {
		return attestedTime.UTC(), nil
	}
	if attestedTime.IsZero() || createdTime.Before(attestedTime) {
		return createdTime, nil
	}
	return attestedTime.UTC(), nil
}

// ApplyPrimaryNetwork attaches a primary container create options struct to
// attemptNet (or keeps isolated none mode when attemptNet is nil).
func ApplyPrimaryNetwork(opts client.ContainerCreateOptions, attemptNet *AttemptNetwork, netIsolated bool) client.ContainerCreateOptions {
	networkDisabled, netCfg := ConfigurePrimaryNetwork(opts.HostConfig, attemptNet, netIsolated)
	opts.Config.NetworkDisabled = networkDisabled
	opts.NetworkingConfig = netCfg
	return opts
}

const (
	// Class A default sidecar readiness timeout when not specified on the service definition.
	// source: https://docs.docker.com/reference/dockerfile/#healthcheck
	// checked: 2027-01-01
	defaultReadinessTimeout = 30 * time.Second

	// Class A default sidecar readiness poll interval when not specified on the service definition.
	// source: https://docs.docker.com/reference/dockerfile/#healthcheck
	// checked: 2027-01-01
	defaultReadinessInterval = 250 * time.Millisecond

	// Class A bounded TCP dial timeout per sidecar readiness probe attempt.
	// source: https://docs.docker.com/reference/api/engine/
	// checked: 2027-01-01
	tcpDialTimeout = 2 * time.Second

	// Class A bounded timeout for capturing sidecar logs on startup failure.
	// source: https://docs.docker.com/reference/api/engine/
	// checked: 2027-01-01
	logCaptureTimeout = 5 * time.Second

	// Class A maximum bytes of sidecar startup logs captured on failure.
	// source: https://docs.docker.com/reference/api/engine/
	// checked: 2027-01-01
	maxCapturedLogBytes int64 = 16 << 10

	// Class A default per-sidecar CPU limit in millicores when omitted by the job.
	// source: https://docs.docker.com/engine/containers/resource_constraints/
	// checked: 2027-01-01
	defaultCPUMillis int64 = 500

	// Class A default per-sidecar memory limit in bytes (256 MiB) when omitted by the job.
	// source: https://docs.docker.com/engine/containers/resource_constraints/
	// checked: 2027-01-01
	defaultMemoryBytes int64 = 256 << 20

	// Class A default per-sidecar PIDs limit ceiling within the per-attempt PIDs budget.
	// source: https://docs.kernel.org/admin-guide/cgroup-v2.html#pid
	// checked: 2027-01-01
	defaultPidsLimit int64 = 128

	// Class A NanoCPUs per millicore conversion factor (1e6 nanocpus = 1 millicore).
	// source: https://docs.docker.com/reference/api/engine/
	// checked: 2027-01-01
	nanoCPUsPerMilli int64 = 1_000_000

	// Class A Moby label key identifying sidecar container role metadata.
	// source: https://docs.docker.com/engine/manage-resources/labels/
	// checked: 2027-01-01
	LabelRole = "chefgroep.role"

	// Class A Moby label value identifying an inline sidecar container role.
	// source: https://docs.docker.com/engine/manage-resources/labels/
	// checked: 2027-01-01
	RoleSidecar = "sidecar"

	// Class A Moby label value identifying an ephemeral readiness probe container role.
	// source: https://docs.docker.com/engine/manage-resources/labels/
	// checked: 2027-01-01
	RoleProbe = "probe"

	// Class A Moby label key identifying sidecar service DNS alias metadata.
	// source: https://docs.docker.com/engine/manage-resources/labels/
	// checked: 2027-01-01
	LabelServiceName = "chefgroep.service_name"
)

// API is the subset of the Moby client used for per-attempt bridge networks
// and sidecar lifecycle management.
type API interface {
	ContainerCreate(ctx context.Context, options client.ContainerCreateOptions) (client.ContainerCreateResult, error)
	ContainerInspect(ctx context.Context, containerID string, options client.ContainerInspectOptions) (client.ContainerInspectResult, error)
	ContainerStart(ctx context.Context, containerID string, options client.ContainerStartOptions) (client.ContainerStartResult, error)
	ContainerWait(ctx context.Context, containerID string, options client.ContainerWaitOptions) client.ContainerWaitResult
	ContainerLogs(ctx context.Context, containerID string, options client.ContainerLogsOptions) (client.ContainerLogsResult, error)
	ContainerKill(ctx context.Context, containerID string, options client.ContainerKillOptions) (client.ContainerKillResult, error)
	ContainerRemove(ctx context.Context, containerID string, options client.ContainerRemoveOptions) (client.ContainerRemoveResult, error)
	NetworkCreate(ctx context.Context, name string, options client.NetworkCreateOptions) (client.NetworkCreateResult, error)
	NetworkRemove(ctx context.Context, networkID string, options client.NetworkRemoveOptions) (client.NetworkRemoveResult, error)
	NetworkList(ctx context.Context, options client.NetworkListOptions) (client.NetworkListResult, error)
}

// AttemptNetwork identifies one per-attempt Docker bridge network.
type AttemptNetwork struct {
	ID   string
	Name string
}

// PreparedSidecar tracks one created sidecar container and its readiness policy.
type PreparedSidecar struct {
	Name          string
	ContainerID   string
	Readiness     *sidecar.ServiceReadinessCheck
	ProbeImageRef string
}

// VerifiedImage binds a validated service definition to its verified OCI ref.
type VerifiedImage struct {
	Service  sidecar.ServiceContainer
	ImageRef string
}

// PrepareConfig carries the inputs needed to validate services, verify their
// images, and create the per-attempt bridge network, sidecars, and primary container.
type PrepareConfig struct {
	AttemptID          string
	NetIsolated        bool
	PidsMax            int64
	SeccompProfileJSON string
	TmpfsOptions       string
	CleanupTimeout     time.Duration
	Labels             map[string]string
	Services           []sidecar.ServiceContainer
	PrimaryCPU         int64
	PrimaryMem         int64
	ProbeImageRaw      string
	RequireProbeImage  bool
	VerifyImage        func(ctx context.Context, rawRef string) (string, error)
	CreatePrimary      func(ctx context.Context, attemptNet *AttemptNetwork, primaryPids int64) (string, error)
}

// ConfigurePrimaryNetwork wires the primary container onto attemptNet (or
// network-isolated "none" mode when attemptNet is nil).
func ConfigurePrimaryNetwork(hostCfg *container.HostConfig, attemptNet *AttemptNetwork, netIsolated bool) (bool, *network.NetworkingConfig) {
	if attemptNet != nil {
		hostCfg.NetworkMode = container.NetworkMode(attemptNet.Name)
		return false, &network.NetworkingConfig{
			EndpointsConfig: map[string]*network.EndpointSettings{attemptNet.Name: {NetworkID: attemptNet.ID}},
		}
	}
	if netIsolated {
		hostCfg.NetworkMode = "none"
	}
	return netIsolated, nil
}

func verifyPreparedImages(ctx context.Context, cfg PrepareConfig) ([]VerifiedImage, string, error) {
	verified := make([]VerifiedImage, 0, len(cfg.Services))
	needsTCPProbe := false
	for _, svc := range cfg.Services {
		ref, err := cfg.VerifyImage(ctx, svc.Image)
		if err != nil {
			return nil, "", fmt.Errorf("runtime: sidecar %q: %w", svc.Name, err)
		}
		if svc.Readiness != nil && svc.Readiness.TCPPort > 0 {
			needsTCPProbe = true
		}
		verified = append(verified, VerifiedImage{Service: svc, ImageRef: ref})
	}
	var probeImageRef string
	if rawProbe := strings.TrimSpace(cfg.ProbeImageRaw); rawProbe != "" {
		var err error
		probeImageRef, err = cfg.VerifyImage(ctx, rawProbe)
		if err != nil {
			return nil, "", fmt.Errorf("runtime: verify sidecar probe image: %w", err)
		}
	} else if needsTCPProbe && cfg.RequireProbeImage {
		return nil, "", errors.New("runtime: verified probe image is required for sidecar TCP readiness probe")
	}
	return verified, probeImageRef, nil
}

// Prepare validates sidecars, verifies every sidecar image, and creates the
// per-attempt bridge network, hardened sidecar containers, and primary
// container, rolling back created resources on any failure.
func Prepare(ctx context.Context, api API, cfg PrepareConfig) (string, *AttemptNetwork, []PreparedSidecar, error) {
	if err := sidecar.ValidateServiceContainers(cfg.Services, cfg.PrimaryCPU, cfg.PrimaryMem); err != nil {
		return "", nil, nil, fmt.Errorf("runtime: invalid sidecar services: %w", err)
	}
	verified, probeImageRef, err := verifyPreparedImages(ctx, cfg)
	if err != nil {
		return "", nil, nil, err
	}
	primaryPids, sidecarPids, err := computePidsLimits(cfg.PidsMax, len(verified))
	if err != nil {
		return "", nil, nil, err
	}
	netName := attemptNetworkName(cfg.AttemptID)
	netRes, err := api.NetworkCreate(ctx, netName, client.NetworkCreateOptions{
		Driver:   "bridge",
		Internal: cfg.NetIsolated,
		Labels:   maps.Clone(cfg.Labels),
	})
	if err != nil {
		return "", nil, nil, fmt.Errorf("runtime: create moby attempt bridge network %q: %w", netName, err)
	}
	attemptNet := &AttemptNetwork{ID: netRes.ID, Name: netName}
	sidecars := make([]PreparedSidecar, 0, len(verified))
	rollback := func() {
		_ = Cleanup(api, cfg.CleanupTimeout, "", sidecars, attemptNet)
	}
	for _, vs := range verified {
		scOpts := buildSidecarCreateOptions(cfg, vs, attemptNet, sidecarPids)
		created, err := api.ContainerCreate(ctx, scOpts)
		if err != nil {
			rollback()
			return "", nil, nil, fmt.Errorf("runtime: create moby sidecar %q: %w", vs.Service.Name, err)
		}
		var readinessCopy *sidecar.ServiceReadinessCheck
		if vs.Service.Readiness != nil {
			r := *vs.Service.Readiness
			readinessCopy = &r
		}
		sidecars = append(sidecars, PreparedSidecar{
			Name:          vs.Service.Name,
			ContainerID:   created.ID,
			Readiness:     readinessCopy,
			ProbeImageRef: probeImageRef,
		})
	}
	primaryID, err := cfg.CreatePrimary(ctx, attemptNet, primaryPids)
	if err != nil {
		rollback()
		return "", nil, nil, fmt.Errorf("runtime: create moby-rootless primary container: %w", err)
	}
	return primaryID, attemptNet, sidecars, nil
}

// Cleanup force-removes the primary container, all sidecar containers, and the
// per-attempt bridge network within timeout, ignoring NotFound errors.
func Cleanup(api API, timeout time.Duration, primaryID string, sidecars []PreparedSidecar, attemptNet *AttemptNetwork) error {
	rmCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var errs []error
	if primaryID != "" {
		if err := removeContainer(rmCtx, api, primaryID); err != nil {
			errs = append(errs, err)
		}
	}
	for _, sc := range sidecars {
		if err := removeContainer(rmCtx, api, sc.ContainerID); err != nil {
			errs = append(errs, err)
		}
	}
	if attemptNet != nil && attemptNet.ID != "" {
		if _, err := api.NetworkRemove(rmCtx, attemptNet.ID, client.NetworkRemoveOptions{}); err != nil && !errdefs.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("runtime: remove moby network %q: %w", attemptNet.ID, err))
		}
	}
	return errors.Join(errs...)
}

func removeContainer(ctx context.Context, api API, containerID string) error {
	_, err := api.ContainerRemove(ctx, containerID, client.ContainerRemoveOptions{
		Force:         true,
		RemoveVolumes: true,
	})
	if err != nil && !errdefs.IsNotFound(err) {
		return fmt.Errorf("runtime: remove moby container %q: %w", containerID, err)
	}
	return nil
}

// SweepOrphanNetworks removes orphaned per-attempt bridge networks matching
// filters whose owner runner process is dead.
func SweepOrphanNetworks(ctx context.Context, api API, filters client.Filters, isAttempt, isOwnerDead func(map[string]string) bool) (reaped, skipped, failed int, errs []error) {
	if ctx.Err() != nil {
		return 0, 0, 0, nil
	}
	netRes, err := api.NetworkList(ctx, client.NetworkListOptions{Filters: filters})
	if err != nil {
		return 0, 0, 1, []error{fmt.Errorf("runtime: list orphan moby networks: %w", err)}
	}
	for _, netItem := range netRes.Items {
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
		if _, rmErr := api.NetworkRemove(ctx, netItem.ID, client.NetworkRemoveOptions{}); rmErr != nil && !errdefs.IsNotFound(rmErr) {
			failed++
			errs = append(errs, fmt.Errorf("runtime: remove orphan moby network %q: %w", netItem.ID, rmErr))
			continue
		}
		reaped++
	}
	return reaped, skipped, failed, errs
}

func attemptNetworkName(attemptID string) string {
	if trimmed := strings.TrimSpace(attemptID); trimmed != "" {
		return "chefgroep-att-" + trimmed
	}
	return "chefgroep-att-unknown"
}

func computePidsLimits(totalPidsMax int64, sidecarCount int) (int64, int64, error) {
	totalContainers := int64(1 + sidecarCount)
	if totalPidsMax < totalContainers {
		return 0, 0, fmt.Errorf("runtime: pids.max %d is too small for primary plus %d sidecar containers", totalPidsMax, sidecarCount)
	}
	sidecarPids := max(1, min(defaultPidsLimit, totalPidsMax/totalContainers))
	return totalPidsMax - sidecarPids*int64(sidecarCount), sidecarPids, nil
}

func buildSidecarCreateOptions(cfg PrepareConfig, vs VerifiedImage, attemptNet *AttemptNetwork, pidsLimit int64) client.ContainerCreateOptions {
	cpuMillis, memBytes := defaultCPUMillis, defaultMemoryBytes
	if vs.Service.Resources != nil {
		if vs.Service.Resources.CPUMillis > 0 {
			cpuMillis = vs.Service.Resources.CPUMillis
		}
		if vs.Service.Resources.MemoryBytes > 0 {
			memBytes = vs.Service.Resources.MemoryBytes
		}
	}
	labels := maps.Clone(cfg.Labels)
	labels[LabelRole] = RoleSidecar
	labels[LabelServiceName] = vs.Service.Name
	return client.ContainerCreateOptions{
		Config: &container.Config{
			Image:           vs.ImageRef,
			Env:             formatSortedEnv(vs.Service.Env),
			Tty:             false,
			OpenStdin:       false,
			NetworkDisabled: false,
			Labels:          labels,
		},
		HostConfig: &container.HostConfig{
			ReadonlyRootfs: true,
			Privileged:     false,
			CapDrop:        []string{"ALL"},
			SecurityOpt:    []string{"no-new-privileges:true", "seccomp=" + cfg.SeccompProfileJSON},
			PidsLimit:      &pidsLimit,
			NanoCPUs:       cpuMillis * nanoCPUsPerMilli,
			Memory:         memBytes,
			MemorySwap:     memBytes,
			NetworkMode:    container.NetworkMode(attemptNet.Name),
			Tmpfs:          map[string]string{"/tmp": cfg.TmpfsOptions},
		},
		NetworkingConfig: &network.NetworkingConfig{
			EndpointsConfig: map[string]*network.EndpointSettings{
				attemptNet.Name: {NetworkID: attemptNet.ID, Aliases: []string{vs.Service.Name}},
			},
		},
	}
}

func formatSortedEnv(env map[string]string) []string {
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
