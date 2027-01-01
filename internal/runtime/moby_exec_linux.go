//go:build linux

package runtime

import (
	"context"
	"io"
	"os"
	"strconv"
	"sync"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/mobypod"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/mobysidecar"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
)

func (d *MobyRootlessDriver) buildContainerCreateOptions(req SandboxRequest, imageRef string, mounts []mount.Mount) client.ContainerCreateOptions {
	return d.buildPrimaryContainerCreateOptions(req, imageRef, mounts, "")
}

func (d *MobyRootlessDriver) buildPrimaryContainerCreateOptions(req SandboxRequest, imageRef string, mounts []mount.Mount, sharedNetContainerID string) client.ContainerCreateOptions {
	return mobypod.BuildPrimaryOptions(mobypod.PrimaryOptionsConfig{
		ImageRef: imageRef, Argv: req.Argv, Dir: req.Dir, Env: req.Env,
		Mounts: mounts, Resources: req.Resources, NetworkIsolated: d.networkIsolated || req.NetworkIsolated,
		PidsMax: d.pidsMax, NanoCPUsPerMilli: mobyNanoCPUsPerMilli, SeccompProfileJSON: d.seccompProfileJSON,
		TmpfsOptions: mobyTmpfsOptions, SharedNetContainerID: sharedNetContainerID,
		Labels: d.baseContainerLabels(req.AttemptID),
	})
}

func (d *MobyRootlessDriver) buildSidecarPrimaryContainerCreateOptions(req SandboxRequest, imageRef string, mounts []mount.Mount, attemptNet *mobysidecar.AttemptNetwork, pidsLimit int64) client.ContainerCreateOptions {
	opts := d.buildPrimaryContainerCreateOptions(req, imageRef, mounts, "")
	if pidsLimit > 0 {
		opts.HostConfig.PidsLimit = &pidsLimit
	}
	return mobysidecar.ApplyPrimaryNetwork(opts, attemptNet, d.networkIsolated || req.NetworkIsolated)
}

func (d *MobyRootlessDriver) baseContainerLabels(attemptID string) map[string]string {
	ownerPID := d.ownerPID()
	labels := map[string]string{mobyLabelAttemptID: attemptID, mobyLabelIsolation: string(domain.AdapterMobyRootless), mobyLabelRunnerPID: strconv.Itoa(ownerPID)}
	if startID, ok := d.processStartID(ownerPID); ok && startID != "" {
		labels[mobyLabelRunnerStartID] = startID
	}
	if d.systemID != "" {
		labels[mobyLabelSystemID] = d.systemID
	}
	return labels
}

func (d *MobyRootlessDriver) newContainerSandboxSpec(containerID, imageDigest string, req SandboxRequest, attemptNet *mobysidecar.AttemptNetwork, sidecars []mobysidecar.PreparedSidecar) *SandboxSpec {
	digestCopy := imageDigest
	var cleanupOnce sync.Once
	var cleanupErr error
	return &SandboxSpec{
		Argv: append([]string(nil), req.Argv...), Dir: req.Dir, Env: append([]string(nil), req.Env...), ExecutorDigest: &digestCopy,
		Execute: func(ctx context.Context, stdout, stderr io.Writer) (int, error) {
			if len(sidecars) == 0 {
				return d.executeContainer(ctx, containerID, stdout, stderr)
			}
			return mobysidecar.Execute(ctx, d.api, d.dialTCP, mobyKillTimeout, containerID, sidecars, attemptNet, stdout, stderr)
		},
		Cleanup: func() error {
			cleanupOnce.Do(func() {
				if len(sidecars) == 0 && attemptNet == nil {
					cleanupErr = mobypod.RemoveContainersReverse(d.api, mobyCleanupTimeout, []string{containerID})
					return
				}
				cleanupErr = mobysidecar.Cleanup(d.api, mobyCleanupTimeout, containerID, sidecars, attemptNet)
			})
			return cleanupErr
		},
	}
}

func (d *MobyRootlessDriver) executeContainer(ctx context.Context, containerID string, stdout, stderr io.Writer) (int, error) {
	return mobypod.ExecuteContainer(ctx, d.api, mobyKillTimeout, containerID, stdout, stderr)
}

func (d *MobyRootlessDriver) ownerPID() int {
	if d != nil && d.runnerPID > 0 {
		return d.runnerPID
	}
	return os.Getpid()
}
