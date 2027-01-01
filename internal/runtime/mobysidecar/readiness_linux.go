//go:build linux

package mobysidecar

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
)

// PrimaryContainerConfig holds the inputs needed to build hardened rootless
// create options for the primary attempt container.
type PrimaryContainerConfig struct {
	ImageRef           string
	Argv               []string
	Dir                string
	Env                []string
	Mounts             []mount.Mount
	Resources          *domain.Resources
	PidsMax            int64
	NetworkIsolated    bool
	SeccompProfileJSON string
	TmpfsOptions       string
	Labels             map[string]string
}

// BuildAttemptLabels returns the standard Moby attempt ownership labels.
func BuildAttemptLabels(attemptID, isolation, systemID string, ownerPID int, startID string) map[string]string {
	labels := map[string]string{
		"chefgroep.attempt_id": attemptID,
		"chefgroep.isolation":  isolation,
		"chefgroep.runner_pid": strconv.Itoa(ownerPID),
	}
	if startID != "" {
		labels["chefgroep.runner_start_id"] = startID
	}
	if systemID != "" {
		labels["chefgroep.system_id"] = systemID
	}
	return labels
}

// CleanupAttempt removes the primary container and any attached sidecars/network.
func CleanupAttempt(api API, sidecars *Set, containerID string) error {
	if sidecars != nil {
		return sidecars.Cleanup(containerID)
	}
	rmCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	if _, err := api.ContainerRemove(rmCtx, containerID, client.ContainerRemoveOptions{Force: true, RemoveVolumes: true}); err != nil && !errdefs.IsNotFound(err) {
		return fmt.Errorf("runtime: remove moby container %q: %w", containerID, err)
	}
	return nil
}

// BuildPrimaryContainerOptions builds hardened Moby container create options
// for a primary attempt container.
func BuildPrimaryContainerOptions(cfg PrimaryContainerConfig) client.ContainerCreateOptions {
	pidsLimit := cfg.PidsMax
	resources := container.Resources{PidsLimit: &pidsLimit}
	if cfg.Resources != nil {
		if cfg.Resources.CPUMillis > 0 {
			resources.NanoCPUs = cfg.Resources.CPUMillis * nanoCPUsPerMilli
		}
		if cfg.Resources.MemoryBytes > 0 {
			resources.Memory = cfg.Resources.MemoryBytes
			resources.MemorySwap = cfg.Resources.MemoryBytes
		}
	}
	hostCfg := &container.HostConfig{
		ReadonlyRootfs: true,
		Privileged:     false,
		CapDrop:        []string{"ALL"},
		SecurityOpt:    []string{"no-new-privileges:true", "seccomp=" + cfg.SeccompProfileJSON},
		Resources:      resources,
		Mounts:         cfg.Mounts,
		Tmpfs:          map[string]string{"/tmp": cfg.TmpfsOptions},
	}
	if cfg.NetworkIsolated {
		hostCfg.NetworkMode = "none"
	}
	return client.ContainerCreateOptions{
		Config: &container.Config{
			Image:           cfg.ImageRef,
			Cmd:             append([]string(nil), cfg.Argv...),
			WorkingDir:      cfg.Dir,
			Env:             append([]string(nil), cfg.Env...),
			AttachStdout:    true,
			AttachStderr:    true,
			NetworkDisabled: cfg.NetworkIsolated,
			Labels:          cfg.Labels,
		},
		HostConfig: hostCfg,
	}
}

func (s *Set) waitReady(ctx context.Context, sc preparedContainer) error {
	timeout, interval, tcpPort, useHealth := readinessPolicy(sc.svc, s.readinessPollInterval)
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		ready, err := s.checkReadyOnce(waitCtx, sc.id, tcpPort, useHealth)
		if err != nil {
			return err
		}
		if ready {
			return nil
		}
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("timed out after %s waiting for readiness: %w", timeout, waitCtx.Err())
		case <-ticker.C:
		}
	}
}

func readinessPolicy(svc domain.JobService, overrideInterval time.Duration) (timeout, interval time.Duration, tcpPort int32, useHealth bool) {
	timeout, interval = defaultReadinessTimeout, defaultReadinessInterval
	if svc.Readiness != nil {
		if svc.Readiness.TimeoutSeconds > 0 {
			timeout = time.Duration(svc.Readiness.TimeoutSeconds) * time.Second
		}
		if svc.Readiness.IntervalSeconds > 0 {
			interval = time.Duration(svc.Readiness.IntervalSeconds) * time.Second
		}
		tcpPort, useHealth = svc.Readiness.TCPPort, svc.Readiness.UseContainerHealth
	}
	if tcpPort == 0 && len(svc.Ports) > 0 {
		tcpPort = svc.Ports[0]
	}
	if overrideInterval > 0 {
		interval = overrideInterval
	}
	return timeout, interval, tcpPort, useHealth
}

func (s *Set) checkReadyOnce(ctx context.Context, containerID string, tcpPort int32, useHealth bool) (bool, error) {
	res, err := s.api.ContainerInspect(ctx, containerID, client.ContainerInspectOptions{})
	if err != nil {
		return false, fmt.Errorf("inspect container %q: %w", containerID, err)
	}
	state := res.Container.State
	if state == nil {
		return false, nil
	}
	if !state.Running {
		if state.Status == container.StateCreated {
			return false, nil
		}
		return false, fmt.Errorf("container exited prematurely with status %q (exit code %d)", state.Status, state.ExitCode)
	}
	if state.Health != nil {
		switch state.Health.Status {
		case container.Healthy:
			return true, nil
		case container.Unhealthy:
			return false, errors.New("container healthcheck reported unhealthy")
		default:
			return false, nil
		}
	}
	if useHealth {
		return false, nil
	}
	if tcpPort <= 0 {
		return true, nil
	}
	ip := resolveNetworkIP(res.Container.NetworkSettings, s.NetworkID, s.networkName)
	if ip == "" {
		return false, nil
	}
	dialCtx, cancel := context.WithTimeout(ctx, readinessDialTimeout)
	defer cancel()
	return s.probeTCP(dialCtx, net.JoinHostPort(ip, strconv.Itoa(int(tcpPort)))) == nil, nil
}

func resolveNetworkIP(ns *container.NetworkSettings, networkID, networkName string) string {
	if ns == nil || len(ns.Networks) == 0 {
		return ""
	}
	for _, key := range []string{networkID, networkName} {
		if ep := ns.Networks[key]; ep != nil && ep.IPAddress.IsValid() {
			return ep.IPAddress.String()
		}
	}
	for _, ep := range ns.Networks {
		if ep != nil && ep.IPAddress.IsValid() {
			return ep.IPAddress.String()
		}
	}
	return ""
}

func (s *Set) probeTCP(ctx context.Context, addr string) error {
	if s.dialTCP != nil {
		return s.dialTCP(ctx, addr)
	}
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	_ = conn.Close()
	return nil
}

func (s *Set) captureLogs(containerID string) string {
	logCtx, cancel := context.WithTimeout(context.Background(), killTimeout)
	defer cancel()
	logs, err := s.api.ContainerLogs(logCtx, containerID, client.ContainerLogsOptions{ShowStdout: true, ShowStderr: true, Tail: "100"})
	if err != nil {
		return ""
	}
	defer func() { _ = logs.Close() }()
	var out bytes.Buffer
	if _, err := stdcopy.StdCopy(&out, &out, io.LimitReader(logs, logCaptureBytes)); err != nil && out.Len() == 0 {
		return ""
	}
	return strings.TrimSpace(out.String())
}
