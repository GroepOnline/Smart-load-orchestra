//go:build linux

package runtime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/mobysidecar"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
)

func (d *MobyRootlessDriver) buildContainerCreateOptions(req SandboxRequest, imageRef string, mounts []mount.Mount) client.ContainerCreateOptions {
	ownerPID := d.ownerPID()
	startID, _ := d.processStartID(ownerPID)
	labels := mobysidecar.BuildAttemptLabels(req.AttemptID, string(domain.AdapterMobyRootless), d.systemID, ownerPID, startID)
	return mobysidecar.BuildPrimaryContainerOptions(mobysidecar.PrimaryContainerConfig{
		ImageRef: imageRef, Argv: req.Argv, Dir: req.Dir, Env: req.Env, Mounts: mounts,
		Resources: req.Resources, PidsMax: d.pidsMax,
		NetworkIsolated:    d.networkIsolated || req.NetworkIsolated,
		SeccompProfileJSON: d.seccompProfileJSON, TmpfsOptions: mobyTmpfsOptions, Labels: labels,
	})
}

func (d *MobyRootlessDriver) newContainerSandboxSpec(containerID, imageDigest string, req SandboxRequest, sidecars *mobysidecar.Set) *SandboxSpec {
	digestCopy := imageDigest
	var cleanupOnce sync.Once
	var cleanupErr error
	cleanup := func() error {
		cleanupOnce.Do(func() { cleanupErr = mobysidecar.CleanupAttempt(d.api, sidecars, containerID) })
		return cleanupErr
	}
	execute := func(ctx context.Context, stdout, stderr io.Writer) (int, error) {
		if sidecars != nil {
			if err := sidecars.StartAndWait(ctx, stderr); err != nil {
				sidecars.KillBounded()
				return 126, err
			}
			defer sidecars.KillBounded()
		}
		return d.executeContainer(ctx, containerID, stdout, stderr)
	}
	return &SandboxSpec{
		Argv: append([]string(nil), req.Argv...), Dir: req.Dir, Env: append([]string(nil), req.Env...),
		Execute: execute, ExecutorDigest: &digestCopy, Cleanup: cleanup,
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
			ShowStdout: true, ShowStderr: true, Follow: true,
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
			exitCode, waitErr = 137, ctx.Err()
		} else {
			exitCode, waitErr = 1, err
		}
	case <-ctx.Done():
		d.killContainerBounded(containerID)
		exitCode, waitErr = 137, ctx.Err()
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
