package main

import (
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

func runnerCredentialPaths(in attemptCLIInput) []string {
	return runtime.CollectHiddenHostPaths(
		in.tokenFile,
		in.oauth.clientSecretFile,
		in.oauth.privateKeyFile,
		in.oauth.dpopKeyFile,
		os.Getenv(auth.EnvAuthClientSecretFile),
		os.Getenv(auth.EnvAuthPrivateKeyFile),
		os.Getenv(auth.EnvAuthDPoPKeyFile),
	)
}

func buildSandboxRegistryFromCLI(in attemptCLIInput) (*runtime.SandboxRegistry, bool, error) {
	return runtime.BuildSandboxRegistry(runtime.SandboxRegistryConfig{
		Classes:                csvValues(in.derivation.sandboxIsolation),
		CgroupRoot:             in.derivation.cgroupRoot,
		PidsMax:                in.derivation.sandboxPidsMax,
		NetworkIsolated:        in.derivation.sandboxNetworkIsolated,
		HiddenHostPaths:        runnerCredentialPaths(in),
		ToolchainRoots:         csvValues(in.derivation.sandboxToolchainRoots),
		MobyHost:               in.derivation.mobySocket,
		MobyTrustedRootFile:    in.derivation.mobyTrustedRootFile,
		MobyAttestationDir:     in.derivation.mobyAttestationDir,
		MobySeccompProfileFile: in.derivation.mobySeccompFile,
		MobyExpectedIssuer:     in.derivation.mobyExpectedIssuer,
		MobyExpectedRepo:       in.derivation.mobyExpectedRepo,
		MobyExpectedWorkflow:   in.derivation.mobyExpectedWorkflow,
		MobyMaxCachedImages:    in.derivation.mobyMaxCachedImages,
		SystemID:               in.systemID,
		Clock:                  runnerClock{},
	})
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

func jobImpactPrepareOptionsFromCLI(
	client runtime.AttemptJobPlane,
	materializer *runtime.ExactRepoMaterializer,
	sandboxReg *runtime.SandboxRegistry,
	requireSandbox bool,
	cacheMgr *runtime.LocalCacheManager,
	in attemptCLIInput,
) runtime.JobImpactPrepareOptions {
	return runtime.JobImpactPrepareOptions{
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
		SecretTmpfsRoot: strings.TrimSpace(in.derivation.secretTmpfsRoot),
		SecretDelivery:  strings.TrimSpace(in.derivation.secretDelivery),
	}
}

func newMaterializerFromCLI(in derivationCLIInput) (*runtime.ExactRepoMaterializer, error) {
	return runtime.NewExactRepoMaterializer(runtime.ExactRepoMaterializerConfig{
		WorkspaceRoot:      in.workspaceRoot,
		RemoteBase:         in.gitBaseURL,
		MirrorRoot:         in.gitMirrorRoot,
		GitCAFile:          in.gitCAFile,
		MaterializeTimeout: time.Duration(in.repoMaterializeMS) * time.Millisecond,
	})
}

func jobImpactPrepareFromAttemptCLI(client *runtime.NodeClient, in attemptCLIInput) (runtime.PrepareCommand, *runtime.SandboxRegistry, error) {
	materializer, err := newMaterializerFromCLI(in.derivation)
	if err != nil {
		return nil, nil, fmt.Errorf("repository materializer: %w", err)
	}
	sandboxReg, requireSandbox, err := buildSandboxRegistryFromCLI(in)
	if err != nil {
		return nil, nil, err
	}
	cacheMgr, err := buildLocalCacheFromCLI(in.derivation)
	if err != nil {
		return nil, nil, fmt.Errorf("local cache manager: %w", err)
	}
	opts := jobImpactPrepareOptionsFromCLI(client, materializer, sandboxReg, requireSandbox, cacheMgr, in)
	if !requireSandbox && cacheMgr == nil && len(opts.ToolchainRoots) == 0 && opts.SecretDelivery == "" && opts.SecretTmpfsRoot == "" {
		prepare, err := runtime.NewJobImpactPrepareCommand(client, materializer, opts.EnvAllow, opts.ProbeTimeout)
		if err != nil {
			return nil, nil, fmt.Errorf("job impact execution: %w", err)
		}
		return prepare, nil, nil
	}
	prepare, err := runtime.NewJobImpactPrepareCommandWithOptions(opts)
	if err != nil {
		return nil, nil, fmt.Errorf("job impact execution: %w", err)
	}
	return prepare, sandboxReg, nil
}
