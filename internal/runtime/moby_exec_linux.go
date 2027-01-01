//go:build linux

package runtime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"sync"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
)

func (d *MobyRootlessDriver) buildContainerCreateOptions(req SandboxRequest, imageRef string, mounts []mount.Mount) client.ContainerCreateOptions {
	netIsolated := d.networkIsolated || req.NetworkIsolated
	pidsLimit := d.pidsMax
	resources := container.Resources{
		PidsLimit: &pidsLimit,
	}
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
		SecurityOpt: []string{
			"no-new-privileges:true",
			"seccomp=" + d.seccompProfileJSON,
		},
		Resources: resources,
		Mounts:    mounts,
		Tmpfs: map[string]string{
			"/tmp": mobyTmpfsOptions,
		},
	}
	if netIsolated {
		hostCfg.NetworkMode = "none"
	}
	ownerPID := d.ownerPID()
	labels := map[string]string{
		mobyLabelAttemptID: req.AttemptID,
		mobyLabelIsolation: string(domain.AdapterMobyRootless),
		mobyLabelRunnerPID: strconv.Itoa(ownerPID),
	}
	if startID, ok := d.processStartID(ownerPID); ok && startID != "" {
		labels[mobyLabelRunnerStartID] = startID
	}
	if d.systemID != "" {
		labels[mobyLabelSystemID] = d.systemID
	}
	cfg := &container.Config{
		Image:           imageRef,
		Cmd:             append([]string(nil), req.Argv...),
		WorkingDir:      req.Dir,
		Env:             append([]string(nil), req.Env...),
		AttachStdout:    true,
		AttachStderr:    true,
		Tty:             false,
		OpenStdin:       false,
		NetworkDisabled: netIsolated,
		Labels:          labels,
	}
	return client.ContainerCreateOptions{
		Config:     cfg,
		HostConfig: hostCfg,
	}
}

func (d *MobyRootlessDriver) newContainerSandboxSpec(containerID, imageDigest string, req SandboxRequest) *SandboxSpec {
	digestCopy := imageDigest
	var cleanupOnce sync.Once
	var cleanupErr error
	cleanup := func() error {
		cleanupOnce.Do(func() {
			rmCtx, cancel := context.WithTimeout(context.Background(), mobyCleanupTimeout)
			defer cancel()
			_, err := d.api.ContainerRemove(rmCtx, containerID, client.ContainerRemoveOptions{
				Force:         true,
				RemoveVolumes: true,
			})
			if err != nil && !errdefs.IsNotFound(err) {
				cleanupErr = fmt.Errorf("runtime: remove moby container %q: %w", containerID, err)
			}
		})
		return cleanupErr
	}
	execute := func(ctx context.Context, stdout, stderr io.Writer) (int, error) {
		return d.executeContainer(ctx, containerID, stdout, stderr)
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
	waitCtx, cancelWait := context.WithCancel(ctx)
	defer cancelWait()
	waitRes := d.api.ContainerWait(waitCtx, containerID, client.ContainerWaitOptions{
		Condition: container.WaitConditionNextExit,
	})
	if _, err := d.api.ContainerStart(ctx, containerID, client.ContainerStartOptions{}); err != nil {
		return 126, fmt.Errorf("runtime: start moby container %q: %w", containerID, err)
	}
	logsDone := make(chan error, 1)
	go func() {
		logs, err := d.api.ContainerLogs(ctx, containerID, client.ContainerLogsOptions{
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
			d.killContainerBounded(containerID)
			exitCode = 137
			waitErr = ctx.Err()
		} else {
			exitCode = 1
			waitErr = err
		}
	case <-ctx.Done():
		d.killContainerBounded(containerID)
		exitCode = 137
		waitErr = ctx.Err()
	}
	logsErr := <-logsDone
	if waitErr == nil && logsErr != nil {
		waitErr = fmt.Errorf("runtime: stream moby container logs: %w", logsErr)
	}
	return exitCode, waitErr
}

func (d *MobyRootlessDriver) ownerPID() int {
	if d != nil && d.runnerPID > 0 {
		return d.runnerPID
	}
	return os.Getpid()
}

func (d *MobyRootlessDriver) killContainerBounded(containerID string) {
	killCtx, cancel := context.WithTimeout(context.Background(), mobyKillTimeout)
	defer cancel()
	_, _ = d.api.ContainerKill(killCtx, containerID, client.ContainerKillOptions{Signal: "SIGKILL"})
}
