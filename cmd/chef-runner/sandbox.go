package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
)

func runnerCredentialPaths(in attemptCLIInput) []string {
	candidates := []string{
		in.tokenFile,
		in.oauth.clientSecretFile,
		in.oauth.privateKeyFile,
		in.oauth.dpopKeyFile,
		os.Getenv(auth.EnvAuthClientSecretFile),
		os.Getenv(auth.EnvAuthPrivateKeyFile),
		os.Getenv(auth.EnvAuthDPoPKeyFile),
	}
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

func buildSandboxRegistryFromCLI(in attemptCLIInput) (*runtime.SandboxRegistry, bool, error) {
	classes := csvValues(in.derivation.sandboxIsolation)
	if len(classes) == 0 {
		return nil, false, nil
	}
	var cgroups *runtime.CgroupV2Manager
	if strings.TrimSpace(in.derivation.cgroupRoot) != "" {
		var err error
		cgroups, err = runtime.NewCgroupV2Manager(runtime.CgroupV2Config{
			Root:           in.derivation.cgroupRoot,
			DefaultPidsMax: in.derivation.sandboxPidsMax,
		})
		if err != nil {
			return nil, false, fmt.Errorf("cgroup v2 manager: %w", err)
		}
	}
	drivers := make([]runtime.SandboxDriver, 0, len(classes))
	for _, class := range classes {
		switch class {
		case string(domain.AdapterLinuxSandbox):
			drv, err := runtime.NewLinuxSandboxDriver(runtime.LinuxSandboxConfig{
				Cgroups:           cgroups,
				RequireCgroups:    cgroups != nil,
				PidsMax:           in.derivation.sandboxPidsMax,
				NetworkIsolated:   in.derivation.sandboxNetworkIsolated,
				HiddenHostPaths:   runnerCredentialPaths(in),
				ReadOnlyBindPaths: csvValues(in.derivation.sandboxToolchainRoots),
			})
			if err != nil {
				return nil, false, fmt.Errorf("linux-sandbox driver: %w", err)
			}
			drivers = append(drivers, drv)
		default:
			return nil, false, fmt.Errorf("unsupported --sandbox-isolation class %q", class)
		}
	}
	reg, err := runtime.NewSandboxRegistry(drivers...)
	if err != nil {
		return nil, false, fmt.Errorf("sandbox registry: %w", err)
	}
	return reg, true, nil
}

func buildLocalCacheFromCLI(in derivationCLIInput) (*runtime.LocalCacheManager, error) {
	if strings.TrimSpace(in.localCacheRoot) == "" {
		return nil, nil
	}
	return runtime.NewLocalCacheManager(runtime.LocalCacheConfig{
		Root:              in.localCacheRoot,
		DefaultQuotaBytes: in.localCacheQuotaBytes,
		Clock:             runnerClock{},
	})
}

func jobImpactPrepareFromAttemptCLI(client *runtime.NodeClient, in attemptCLIInput) (runtime.PrepareCommand, error) {
	materializer, err := runtime.NewExactRepoMaterializer(runtime.ExactRepoMaterializerConfig{
		WorkspaceRoot:      in.derivation.workspaceRoot,
		RemoteBase:         in.derivation.gitBaseURL,
		MirrorRoot:         in.derivation.gitMirrorRoot,
		GitCAFile:          in.derivation.gitCAFile,
		MaterializeTimeout: time.Duration(in.derivation.repoMaterializeMS) * time.Millisecond,
	})
	if err != nil {
		return nil, fmt.Errorf("repository materializer: %w", err)
	}
	sandboxReg, requireSandbox, err := buildSandboxRegistryFromCLI(in)
	if err != nil {
		return nil, err
	}
	cacheMgr, err := buildLocalCacheFromCLI(in.derivation)
	if err != nil {
		return nil, fmt.Errorf("local cache manager: %w", err)
	}
	if !requireSandbox && cacheMgr == nil && len(csvValues(in.derivation.sandboxToolchainRoots)) == 0 {
		prepare, err := runtime.NewJobImpactPrepareCommand(client, materializer, csvValues(in.derivation.execEnvAllow), time.Duration(in.derivation.toolchainProbeMS)*time.Millisecond)
		if err != nil {
			return nil, fmt.Errorf("job impact execution: %w", err)
		}
		return prepare, nil
	}
	prepare, err := runtime.NewJobImpactPrepareCommandWithOptions(runtime.JobImpactPrepareOptions{
		Plane:           client,
		Materializer:    materializer,
		EnvAllow:        csvValues(in.derivation.execEnvAllow),
		ProbeTimeout:    time.Duration(in.derivation.toolchainProbeMS) * time.Millisecond,
		Sandbox:         sandboxReg,
		RequireSandbox:  requireSandbox,
		Cache:           cacheMgr,
		HiddenHostPaths: runnerCredentialPaths(in),
		ToolchainRoots:  csvValues(in.derivation.sandboxToolchainRoots),
		NetworkIsolated: in.derivation.sandboxNetworkIsolated,
	})
	if err != nil {
		return nil, fmt.Errorf("job impact execution: %w", err)
	}
	return prepare, nil
}
