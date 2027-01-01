//go:build linux

package runtime

import (
	"context"
	"io"
	"os"
	"strconv"
	"sync"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/mobysidecar"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
)

func (d *MobyRootlessDriver) attemptLabels(attemptID string) map[string]string {
	ownerPID := d.ownerPID()
	labels := map[string]string{
		mobyLabelAttemptID: attemptID,
		mobyLabelIsolation: string(domain.AdapterMobyRootless),
		mobyLabelRunnerPID: strconv.Itoa(ownerPID),
	}
	if startID, ok := d.processStartID(ownerPID); ok && startID != "" {
		labels[mobyLabelRunnerStartID] = startID
	}
	if d.systemID != "" {
		labels[mobyLabelSystemID] = d.systemID
	}
	return labels
}

func (d *MobyRootlessDriver) buildContainerCreateOptions(req SandboxRequest, imageRef string, mounts []mount.Mount, attemptNet *mobysidecar.AttemptNetwork, pidsLimit int64) client.ContainerCreateOptions {
	netIsolated := d.networkIsolated || req.NetworkIsolated
	if pidsLimit <= 0 {
		pidsLimit = d.pidsMax
	}
	resources := container.Resources{PidsLimit: &pidsLimit}
	if req.Resources != nil {
		if req.Resources.CPUMillis > 0 {
			resources.NanoCPUs = req.Resources.CPUMillis * mobyNanoCPUsPerMilli
		}
		if req.Resources.MemoryBytes > 0 {
			resources.Memory = req.Resources.MemoryBytes
			resources.MemorySwap = req.Resources.MemoryBytes
		}
	}
	hostCfg := &container.HostConfig{
		ReadonlyRootfs: true,
		Privileged:     false,
		CapDrop:        []string{"ALL"},
		SecurityOpt:    []string{"no-new-privileges:true", "seccomp=" + d.seccompProfileJSON},
		Resources:      resources,
		Mounts:         mounts,
		Tmpfs:          map[string]string{"/tmp": mobyTmpfsOptions},
	}
	networkDisabled, netCfg := mobysidecar.ConfigurePrimaryNetwork(hostCfg, attemptNet, netIsolated)
	cfg := &container.Config{
		Image:           imageRef,
		Cmd:             append([]string(nil), req.Argv...),
		WorkingDir:      req.Dir,
		Env:             append([]string(nil), req.Env...),
		AttachStdout:    true,
		AttachStderr:    true,
		Tty:             false,
		OpenStdin:       false,
		NetworkDisabled: networkDisabled,
		Labels:          d.attemptLabels(req.AttemptID),
	}
	return client.ContainerCreateOptions{Config: cfg, HostConfig: hostCfg, NetworkingConfig: netCfg}
}

func (d *MobyRootlessDriver) newContainerSandboxSpec(containerID, imageDigest string, req SandboxRequest, attemptNet *mobysidecar.AttemptNetwork, sidecars []mobysidecar.PreparedSidecar) *SandboxSpec {
	digestCopy := imageDigest
	var cleanupOnce sync.Once
	var cleanupErr error
	cleanup := func() error {
		cleanupOnce.Do(func() {
			cleanupErr = mobysidecar.Cleanup(d.api, mobyCleanupTimeout, containerID, sidecars, attemptNet)
		})
		return cleanupErr
	}
	execute := func(ctx context.Context, stdout, stderr io.Writer) (int, error) {
		if len(sidecars) == 0 {
			return d.executeContainer(ctx, containerID, stdout, stderr)
		}
		return mobysidecar.Execute(ctx, d.api, d.dialTCP, mobyKillTimeout, containerID, sidecars, attemptNet, stdout, stderr)
	}
	return &SandboxSpec{
		Argv:           append([]string(nil), req.Argv...),
		Dir:            req.Dir,
		Env:            append([]string(nil), req.Env...),
		Execute:        execute,
		ExecutorDigest: &digestCopy,
		Cleanup:        cleanup,
	}
}

func (d *MobyRootlessDriver) executeContainer(ctx context.Context, containerID string, stdout, stderr io.Writer) (int, error) {
	return mobysidecar.ExecuteContainer(ctx, d.api, containerID, mobyKillTimeout, stdout, stderr)
}

func (d *MobyRootlessDriver) ownerPID() int {
	if d != nil && d.runnerPID > 0 {
		return d.runnerPID
	}
	return os.Getpid()
}
