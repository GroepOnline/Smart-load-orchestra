//go:build linux

package mobypod

import (
	"maps"
	"slices"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
)

// PrimaryOptionsConfig configures creation options for a primary workload container.
type PrimaryOptionsConfig struct {
	ImageRef             string
	Argv                 []string
	Dir                  string
	Env                  []string
	Mounts               []mount.Mount
	Resources            *domain.Resources
	NetworkIsolated      bool
	PidsMax              int64
	NanoCPUsPerMilli     int64
	SeccompProfileJSON   string
	TmpfsOptions         string
	SharedNetContainerID string
	Labels               map[string]string
}

// BuildPrimaryOptions builds hardened ContainerCreateOptions for a primary
// container, either standalone or attached to a shared-netns pause container.
func BuildPrimaryOptions(cfg PrimaryOptionsConfig) client.ContainerCreateOptions {
	pidsLimit := cfg.PidsMax
	resources := container.Resources{PidsLimit: &pidsLimit}
	if cfg.Resources != nil {
		if cfg.Resources.CPUMillis > 0 {
			resources.NanoCPUs = cfg.Resources.CPUMillis * cfg.NanoCPUsPerMilli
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
	networkDisabled := false
	if cfg.SharedNetContainerID != "" {
		hostCfg.NetworkMode = container.NetworkMode("container:" + cfg.SharedNetContainerID)
		cfg.Labels[LabelPodRole] = RolePrimary
	} else if cfg.NetworkIsolated {
		hostCfg.NetworkMode = "none"
		networkDisabled = true
	}
	return client.ContainerCreateOptions{
		Config: &container.Config{
			Image:           cfg.ImageRef,
			Cmd:             append([]string(nil), cfg.Argv...),
			WorkingDir:      cfg.Dir,
			Env:             append([]string(nil), cfg.Env...),
			AttachStdout:    true,
			AttachStderr:    true,
			Tty:             false,
			OpenStdin:       false,
			NetworkDisabled: networkDisabled,
			Labels:          cfg.Labels,
		},
		HostConfig: hostCfg,
	}
}

func buildPauseOptions(cfg PrepareConfig, pauseRef string) client.ContainerCreateOptions {
	pidsLimit := min(PausePidsLimit, cfg.PidsMax)
	hostCfg := &container.HostConfig{
		ReadonlyRootfs: true,
		Privileged:     false,
		CapDrop:        []string{"ALL"},
		SecurityOpt:    []string{"no-new-privileges:true", "seccomp=" + cfg.SeccompProfileJSON},
		PidsLimit:      &pidsLimit,
	}
	if cfg.NetworkIsolated {
		hostCfg.NetworkMode = "none"
	}
	labels := cfg.BaseLabels()
	labels[LabelPodRole] = RolePause
	return client.ContainerCreateOptions{
		Config: &container.Config{
			Image:           pauseRef,
			Tty:             false,
			OpenStdin:       false,
			NetworkDisabled: cfg.NetworkIsolated,
			Labels:          labels,
		},
		HostConfig: hostCfg,
	}
}

func buildSidecarOptions(cfg PrepareConfig, svc Service, pauseID string) client.ContainerCreateOptions {
	pidsLimit := cfg.PidsMax
	if svc.Template.PidsLimit != nil && *svc.Template.PidsLimit > 0 && *svc.Template.PidsLimit < pidsLimit {
		pidsLimit = *svc.Template.PidsLimit
	}
	resources := container.Resources{PidsLimit: &pidsLimit}
	if svc.Template.Resources.CPUMillis > 0 {
		resources.NanoCPUs = svc.Template.Resources.CPUMillis * cfg.NanoCPUsPerMilli
	}
	if svc.Template.Resources.MemoryBytes > 0 {
		resources.Memory = svc.Template.Resources.MemoryBytes
		resources.MemorySwap = svc.Template.Resources.MemoryBytes
	}
	hostCfg := &container.HostConfig{
		ReadonlyRootfs: true,
		Privileged:     false,
		CapDrop:        []string{"ALL"},
		SecurityOpt:    []string{"no-new-privileges:true", "seccomp=" + cfg.SeccompProfileJSON},
		Resources:      resources,
		NetworkMode:    container.NetworkMode("container:" + pauseID),
		Tmpfs:          map[string]string{"/tmp": cfg.TmpfsOptions},
	}
	labels := cfg.BaseLabels()
	labels[LabelPodRole] = RoleSidecar
	labels[LabelServiceName] = svc.Name
	containerCfg := &container.Config{
		Image:           svc.ImageRef,
		Env:             sortedEnvList(svc.Template.Env),
		Tty:             false,
		OpenStdin:       false,
		NetworkDisabled: false,
		Labels:          labels,
	}
	if len(svc.Template.Cmd) > 0 {
		containerCfg.Cmd = slices.Clone(svc.Template.Cmd)
	}
	return client.ContainerCreateOptions{
		Config:     containerCfg,
		HostConfig: hostCfg,
	}
}

func sortedEnvList(env map[string]string) []string {
	if len(env) == 0 {
		return nil
	}
	keys := slices.Sorted(maps.Keys(env))
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+env[k])
	}
	return out
}
