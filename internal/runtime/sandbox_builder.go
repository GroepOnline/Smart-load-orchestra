package runtime

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// CollectHiddenHostPaths normalizes, deduplicates, and resolves non-empty host
// credential paths to absolute paths so sandboxes hide them from workloads.
func CollectHiddenHostPaths(candidates ...string) []string {
	seen := make(map[string]struct{}, len(candidates))
	out := make([]string, 0, len(candidates))
	for _, raw := range candidates {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		abs, err := filepath.Abs(trimmed)
		if err != nil {
			continue
		}
		if _, dup := seen[abs]; dup {
			continue
		}
		seen[abs] = struct{}{}
		out = append(out, abs)
	}
	return out
}

// SandboxRegistryConfig configures CLI/service construction of a SandboxRegistry
// across supported runner isolation classes (linux-sandbox, moby-rootless).
type SandboxRegistryConfig struct {
	Classes                []string
	CgroupRoot             string
	PidsMax                int64
	NetworkIsolated        bool
	HiddenHostPaths        []string
	ToolchainRoots         []string
	MobyHost               string
	MobyTrustedRootFile    string
	MobyAttestationDir     string
	MobySeccompProfileFile string
	MobyExpectedIssuer     string
	MobyExpectedRepo       string
	MobyExpectedWorkflow   string
	MobyPauseImage         string
	MobyProbeImage         string
	MobyMaxCachedImages    int
	SystemID               string
	Clock                  domain.Clock
}

// BuildSandboxRegistry constructs and registers every requested SandboxDriver.
// Unknown isolation classes fail closed with an explicit error.
func BuildSandboxRegistry(cfg SandboxRegistryConfig) (*SandboxRegistry, bool, error) {
	if len(cfg.Classes) == 0 {
		return nil, false, nil
	}
	var cgroups *CgroupV2Manager
	if strings.TrimSpace(cfg.CgroupRoot) != "" {
		var err error
		cgroups, err = NewCgroupV2Manager(CgroupV2Config{
			Root:           cfg.CgroupRoot,
			DefaultPidsMax: cfg.PidsMax,
		})
		if err != nil {
			return nil, false, fmt.Errorf("cgroup v2 manager: %w", err)
		}
	}
	drivers := make([]SandboxDriver, 0, len(cfg.Classes))
	for _, class := range cfg.Classes {
		switch class {
		case string(domain.AdapterLinuxSandbox):
			drv, err := NewLinuxSandboxDriver(LinuxSandboxConfig{
				Cgroups:           cgroups,
				RequireCgroups:    cgroups != nil,
				PidsMax:           cfg.PidsMax,
				NetworkIsolated:   cfg.NetworkIsolated,
				HiddenHostPaths:   cfg.HiddenHostPaths,
				ReadOnlyBindPaths: cfg.ToolchainRoots,
			})
			if err != nil {
				return nil, false, fmt.Errorf("linux-sandbox driver: %w", err)
			}
			drivers = append(drivers, drv)
		case string(domain.AdapterMobyRootless):
			drv, err := NewMobyRootlessDriver(MobyRootlessConfig{
				Host:                   cfg.MobyHost,
				TrustedRootFile:        cfg.MobyTrustedRootFile,
				AttestationDir:         cfg.MobyAttestationDir,
				SeccompProfileFile:     cfg.MobySeccompProfileFile,
				ExpectedIssuer:         cfg.MobyExpectedIssuer,
				ExpectedRepo:           cfg.MobyExpectedRepo,
				ExpectedSignerWorkflow: cfg.MobyExpectedWorkflow,
				PauseImage:             cfg.MobyPauseImage,
				ProbeImage:             cfg.MobyProbeImage,
				PidsMax:                cfg.PidsMax,
				NetworkIsolated:        cfg.NetworkIsolated,
				HiddenHostPaths:        cfg.HiddenHostPaths,
				ReadOnlyBindPaths:      cfg.ToolchainRoots,
				MaxCachedImages:        cfg.MobyMaxCachedImages,
				SystemID:               cfg.SystemID,
				Clock:                  cfg.Clock,
			})
			if err != nil {
				return nil, false, fmt.Errorf("moby-rootless driver: %w", err)
			}
			drivers = append(drivers, drv)
		default:
			return nil, false, fmt.Errorf("unsupported --sandbox-isolation class %q", class)
		}
	}
	reg, err := NewSandboxRegistry(drivers...)
	if err != nil {
		return nil, false, fmt.Errorf("sandbox registry: %w", err)
	}
	return reg, true, nil
}
