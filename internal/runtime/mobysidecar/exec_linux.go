//go:build linux

package mobysidecar

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
)

// ExecuteContainer starts a single container, streams its stdout/stderr, waits
// for exit, and kills it with a bounded timeout if ctx is cancelled.
func ExecuteContainer(ctx context.Context, api API, containerID string, killTimeout time.Duration, stdout, stderr io.Writer) (int, error) {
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
	killBounded := func() {
		killCtx, cancel := context.WithTimeout(context.Background(), killTimeout)
		defer cancel()
		_, _ = api.ContainerKill(killCtx, containerID, client.ContainerKillOptions{Signal: "SIGKILL"})
	}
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
			killBounded()
			exitCode = 137
			waitErr = ctx.Err()
		} else {
			exitCode = 1
			waitErr = err
		}
	case <-ctx.Done():
		killBounded()
		exitCode = 137
		waitErr = ctx.Err()
	}
	logsErr := <-logsDone
	if waitErr == nil && logsErr != nil {
		waitErr = fmt.Errorf("runtime: stream moby container logs: %w", logsErr)
	}
	return exitCode, waitErr
}

// TCPProbeRequest carries target, network, timing, and hardening inputs for a
// single in-namespace inline sidecar TCP readiness probe.
type TCPProbeRequest struct {
	AttemptNet         *AttemptNetwork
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
}

// TCPProber executes an in-namespace TCP readiness probe for an inline sidecar.
type TCPProber func(ctx context.Context, req TCPProbeRequest) error

// WrapDialTCP adapts a single-attempt TCP dial function into a bounded TCPProber
// that monitors sidecar liveness while retrying until ctx expires.
func WrapDialTCP(api API, dialTCP func(context.Context, string) error) TCPProber {
	return func(ctx context.Context, req TCPProbeRequest) error {
		interval := req.Interval
		if interval <= 0 {
			interval = defaultReadinessInterval
		}
		dialTimeout := req.DialTimeout
		if dialTimeout <= 0 {
			dialTimeout = tcpDialTimeout
		}
		for {
			if err := CheckSidecarRunning(ctx, api, req.SidecarID); err != nil {
				return err
			}
			dialCtx, cancel := context.WithTimeout(ctx, dialTimeout)
			err := dialTCP(dialCtx, req.TargetAddr)
			cancel()
			if err == nil {
				return nil
			}
			timer := time.NewTimer(interval)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
}

// ProbeMeta carries driver-level hardening and labeling metadata for ephemeral
// sidecar readiness probe containers.
type ProbeMeta struct {
	PidsMax            int64
	SeccompProfileJSON string
	Labels             map[string]string
}

// Execute starts every prepared sidecar in declaration order, waits for each
// to become ready, runs the primary container, and stops all started sidecars
// when the primary container completes or on failure.
func Execute(ctx context.Context, api API, probeTCP TCPProber, probeMeta ProbeMeta, killTimeout time.Duration, primaryID string, sidecars []PreparedSidecar, attemptNet *AttemptNetwork, stdout, stderr io.Writer) (int, error) {
	if len(sidecars) == 0 {
		return ExecuteContainer(ctx, api, primaryID, killTimeout, stdout, stderr)
	}
	started := make([]string, 0, len(sidecars))
	defer func() {
		for _, s := range slices.Backward(started) {
			killCtx, cancel := context.WithTimeout(context.Background(), killTimeout)
			_, _ = api.ContainerKill(killCtx, s, client.ContainerKillOptions{Signal: "SIGKILL"})
			cancel()
		}
	}()
	for _, sc := range sidecars {
		if _, err := api.ContainerStart(ctx, sc.ContainerID, client.ContainerStartOptions{}); err != nil {
			if ctx.Err() != nil {
				return 137, ctx.Err()
			}
			return 126, fmt.Errorf("runtime: start moby sidecar %q: %w", sc.Name, err)
		}
		started = append(started, sc.ContainerID)
		if err := waitReady(ctx, api, probeTCP, probeMeta, sc, attemptNet); err != nil {
			logs := captureLogs(api, sc.ContainerID)
			if logs != "" && stderr != nil {
				_, _ = fmt.Fprintf(stderr, "[sidecar:%s] %s\n", sc.Name, logs)
			}
			if ctx.Err() != nil {
				return 137, ctx.Err()
			}
			if logs != "" {
				return 126, fmt.Errorf("runtime: sidecar %q failed readiness: %w (logs: %s)", sc.Name, err, logs)
			}
			return 126, fmt.Errorf("runtime: sidecar %q failed readiness: %w", sc.Name, err)
		}
	}
	return ExecuteContainer(ctx, api, primaryID, killTimeout, stdout, stderr)
}

func waitReady(ctx context.Context, api API, probeTCP TCPProber, probeMeta ProbeMeta, sc PreparedSidecar, attemptNet *AttemptNetwork) error {
	timeout, interval := defaultReadinessTimeout, defaultReadinessInterval
	var tcpPort int32
	if sc.Readiness != nil {
		if sc.Readiness.TimeoutSec > 0 {
			timeout = time.Duration(sc.Readiness.TimeoutSec) * time.Second
		}
		if sc.Readiness.IntervalMs > 0 {
			interval = time.Duration(sc.Readiness.IntervalMs) * time.Millisecond
		}
		tcpPort = sc.Readiness.TCPPort
	}
	networkName := ""
	if attemptNet != nil {
		networkName = attemptNet.Name
	}
	readyCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		ready, targetAddr, err := inspectReadiness(readyCtx, api, sc, networkName, tcpPort)
		if err != nil {
			return err
		}
		if ready {
			return nil
		}
		if targetAddr != "" {
			if probeTCP == nil {
				return errors.New("runtime: sidecar TCP readiness prober is not configured")
			}
			return probeTCP(readyCtx, TCPProbeRequest{
				AttemptNet:         attemptNet,
				SidecarID:          sc.ContainerID,
				ServiceName:        sc.Name,
				TargetAddr:         targetAddr,
				Interval:           interval,
				DialTimeout:        tcpDialTimeout,
				Timeout:            timeout,
				ProbeImageRef:      sc.ProbeImageRef,
				PidsMax:            probeMeta.PidsMax,
				SeccompProfileJSON: probeMeta.SeccompProfileJSON,
				Labels:             probeMeta.Labels,
			})
		}
		timer := time.NewTimer(interval)
		select {
		case <-readyCtx.Done():
			timer.Stop()
			return readyCtx.Err()
		case <-timer.C:
		}
	}
}

// CheckSidecarRunning inspects containerID and returns an error if the sidecar
// has exited, died, been OOM-killed, or stopped running.
func CheckSidecarRunning(ctx context.Context, api API, containerID string) error {
	insp, err := api.ContainerInspect(ctx, containerID, client.ContainerInspectOptions{})
	if err != nil {
		return fmt.Errorf("inspect container %q: %w", containerID, err)
	}
	state := insp.Container.State
	if state == nil {
		return nil
	}
	if state.OOMKilled || state.Dead || state.Status == container.StateExited || state.Status == container.StateDead {
		return fmt.Errorf("container exited prematurely (status=%q exit_code=%d oom=%v)", state.Status, state.ExitCode, state.OOMKilled)
	}
	if !state.Running {
		return fmt.Errorf("container exited prematurely (status=%q exit_code=%d oom=%v)", state.Status, state.ExitCode, state.OOMKilled)
	}
	return nil
}

func inspectReadiness(ctx context.Context, api API, sc PreparedSidecar, networkName string, tcpPort int32) (bool, string, error) {
	insp, err := api.ContainerInspect(ctx, sc.ContainerID, client.ContainerInspectOptions{})
	if err != nil {
		return false, "", fmt.Errorf("inspect container %q: %w", sc.ContainerID, err)
	}
	state := insp.Container.State
	if state == nil {
		return false, "", nil
	}
	if state.OOMKilled || state.Dead || state.Status == container.StateExited || state.Status == container.StateDead {
		return false, "", fmt.Errorf("container exited prematurely (status=%q exit_code=%d oom=%v)", state.Status, state.ExitCode, state.OOMKilled)
	}
	if !state.Running {
		return false, "", nil
	}
	if state.Health != nil {
		switch state.Health.Status {
		case container.Healthy:
			return true, "", nil
		case container.Unhealthy:
			return false, "", fmt.Errorf("container healthcheck reported unhealthy (failing_streak=%d)", state.Health.FailingStreak)
		default:
			return false, "", nil
		}
	}
	if tcpPort > 0 {
		ip := networkIP(insp.Container.NetworkSettings, networkName)
		if ip == "" {
			return false, "", nil
		}
		return false, net.JoinHostPort(ip, strconv.Itoa(int(tcpPort))), nil
	}
	return true, "", nil
}

func networkIP(settings *container.NetworkSettings, networkName string) string {
	if settings == nil || len(settings.Networks) == 0 {
		return ""
	}
	if ep, ok := settings.Networks[networkName]; ok && ep != nil && ep.IPAddress.IsValid() {
		return ep.IPAddress.String()
	}
	for _, ep := range settings.Networks {
		if ep != nil && ep.IPAddress.IsValid() {
			return ep.IPAddress.String()
		}
	}
	return ""
}

func captureLogs(api API, containerID string) string {
	logCtx, cancel := context.WithTimeout(context.Background(), logCaptureTimeout)
	defer cancel()
	logs, err := api.ContainerLogs(logCtx, containerID, client.ContainerLogsOptions{
		ShowStdout: true,
		ShowStderr: true,
		Follow:     false,
	})
	if err != nil {
		return ""
	}
	defer func() { _ = logs.Close() }()
	var out bytes.Buffer
	_, _ = stdcopy.StdCopy(&out, &out, io.LimitReader(logs, maxCapturedLogBytes))
	return strings.TrimSpace(out.String())
}
