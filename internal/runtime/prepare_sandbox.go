package runtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/cache"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/cacheprog"
	"github.com/GroepOnline/Smart-load-orchestra/internal/sidecar"
	"github.com/GroepOnline/Smart-load-orchestra/internal/svctpl"
)

// JobImpactPrepareOptions configures impact-derived execution with optional
// sandbox isolation, trust-tiered local caching, hidden host credential paths,
// and read-only toolchain bind roots.
type JobImpactPrepareOptions struct {
	Plane                  AttemptJobPlane
	Materializer           *ExactRepoMaterializer
	EnvAllow               []string
	ProbeTimeout           time.Duration
	Sandbox                *SandboxRegistry
	RequireSandbox         bool
	Cache                  *LocalCacheManager
	HiddenHostPaths        []string
	ToolchainRoots         []string
	NetworkIsolated        bool
	CacheProgBinary        string
	CacheRequestTimeout    time.Duration
	CacheUploadConcurrency int
	CacheLogger            *slog.Logger
	SecretTmpfsRoot        string
	SecretDelivery         string
}

// NewJobImpactPrepareCommandWithOptions validates opts and builds a
// PrepareCommand that enforces sandbox isolation and trust-tiered local
// caching alongside exact repository materialization and toolchain probes.
func NewJobImpactPrepareCommandWithOptions(opts JobImpactPrepareOptions) (PrepareCommand, error) {
	if opts.Plane == nil {
		return nil, errors.New("runtime: nil attempt job plane")
	}
	if opts.Materializer == nil {
		return nil, errors.New("runtime: nil exact repository materializer")
	}
	if err := validateEnvAllowlist(opts.EnvAllow); err != nil {
		return nil, err
	}
	if opts.ProbeTimeout <= 0 {
		return nil, errors.New("runtime: toolchain probe timeout must be positive")
	}
	if opts.RequireSandbox && opts.Sandbox == nil {
		return nil, errors.New("runtime: sandbox registry is required when RequireSandbox is enabled")
	}
	hidden, err := validateAbsolutePaths("hidden host path", opts.HiddenHostPaths)
	if err != nil {
		return nil, err
	}
	toolchainRoots, err := validateAbsolutePaths("toolchain root", opts.ToolchainRoots)
	if err != nil {
		return nil, err
	}
	secretDelivery := strings.TrimSpace(opts.SecretDelivery)
	if secretDelivery != "" && secretDelivery != "file" && secretDelivery != "env" {
		return nil, fmt.Errorf("runtime: unsupported secret delivery %q (must be \"file\" or \"env\")", opts.SecretDelivery)
	}
	return (&jobImpactPreparer{
		plane: opts.Plane, materializer: opts.Materializer, envAllow: append([]string(nil), opts.EnvAllow...),
		probeTimeout: opts.ProbeTimeout, sandbox: opts.Sandbox, requireSandbox: opts.RequireSandbox,
		cache: opts.Cache, hiddenHostPaths: hidden, toolchainRoots: toolchainRoots, networkIsolated: opts.NetworkIsolated,
		cacheProgBinary: strings.TrimSpace(opts.CacheProgBinary), cacheRequestTimeout: opts.CacheRequestTimeout,
		cacheUploadConcurrency: opts.CacheUploadConcurrency, cacheLogger: opts.CacheLogger,
		secretTmpfsRoot: strings.TrimSpace(opts.SecretTmpfsRoot), secretDelivery: secretDelivery,
	}).prepare, nil
}

func (p *jobImpactPreparer) prepareAttemptEnvAndCache(attempt Attempt, job AttemptJob, workspace string, lease *CacheLease) ([]string, *RemoteCacheBridge, []string, func() *domain.AttemptCacheTelemetry, error) {
	env, err := executableEnvWithCacheAndTrigger(workspace, p.envAllow, lease, job.TriggerContext)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("runtime: prepare execution environment: %w", err)
	}
	presignPlane, ok := p.plane.(AttemptCachePresignPlane)
	if !ok {
		return env, nil, nil, nil, nil
	}
	leaseDir := ""
	if lease != nil {
		leaseDir = lease.GoBuildDir
	}
	bridge, goCacheProg, cacheProgBin, finalize, err := cacheprog.PrepareAttemptBridge(cacheprog.AttemptBridgeStartParams{
		CacheConfig: job.Cache, CachePolicy: job.CachePolicy, Plane: presignPlane, CacheProgBinary: p.cacheProgBinary,
		Workspace: workspace, LeaseGoBuildDir: leaseDir, AttemptID: attempt.ID, FenceToken: attempt.FenceToken,
		RequestTimeout: p.cacheRequestTimeout, FallbackTimeout: p.probeTimeout, UploadConcurrency: p.cacheUploadConcurrency, Logger: p.cacheLogger,
	})
	if err != nil {
		return nil, nil, nil, nil, err
	}
	if goCacheProg != "" {
		env = append(env, cacheprog.GoCacheProgEnvVarName+"="+goCacheProg)
	}
	// Bind-mount only the cacheprog binary and host-managed per-attempt socket
	// file read-only into the sandbox so jobs cannot unlink or replace the
	// socket inside the writable workspace.
	extraRO := cacheprog.SandboxReadOnlyPaths(cacheProgBin, bridge)
	return env, bridge, extraRO, finalize, nil
}

func executableEnvWithCacheAndTrigger(workspace string, allow []string, lease *CacheLease, triggerCtx *domain.TriggerContext) ([]string, error) {
	env, err := cache.ExecutableEnv(workspace, allow, lease)
	if err != nil {
		return nil, err
	}
	triggerEnv, err := projectTriggerContextEnv(triggerCtx)
	if err != nil {
		return nil, err
	}
	return append(env, triggerEnv...), nil
}

func (p *jobImpactPreparer) acquireAttemptCache(job AttemptJob, workspace string) (*CacheLease, error) {
	if p.cache == nil {
		return nil, nil
	}
	lease, err := p.cache.Acquire(job.TrustTier, job.SourceID, job.CachePolicy, workspace)
	if err != nil {
		return nil, fmt.Errorf("runtime: acquire tiered cache: %w", err)
	}
	return lease, nil
}

func isHostModeIsolationClass(class string) bool {
	return class == "process" || class == string(domain.AdapterNodeDaemon)
}

func (p *jobImpactPreparer) checkIsolationBeforeMaterialize(attempt Attempt) error {
	if p.sandbox != nil || p.requireSandbox {
		if !p.sandbox.Supports(attempt.IsolationClass) {
			return fmt.Errorf("%w: %q", ErrUnsupportedIsolationClass, attempt.IsolationClass)
		}
		return nil
	}
	if !isHostModeIsolationClass(attempt.IsolationClass) {
		return fmt.Errorf("%w: %q (runner has no sandbox drivers configured)", ErrUnsupportedIsolationClass, attempt.IsolationClass)
	}
	return nil
}

func validateAttemptServices(attempt Attempt, job AttemptJob) error {
	if len(job.Services) == 0 {
		return nil
	}
	if len(job.ServiceRefs) > 0 {
		return errors.New("runtime: cannot combine profile service_refs and inline services in the same attempt")
	}
	var primaryCPU, primaryMem int64
	if job.Resources != nil {
		primaryCPU, primaryMem = job.Resources.CPUMillis, job.Resources.MemoryBytes
	}
	if err := sidecar.ValidateServiceContainers(job.Services, primaryCPU, primaryMem); err != nil {
		return fmt.Errorf("runtime: invalid attempt services: %w", err)
	}
	if isHostModeIsolationClass(attempt.IsolationClass) {
		return fmt.Errorf("%w: %q does not support sidecar services", ErrUnsupportedIsolationClass, attempt.IsolationClass)
	}
	return nil
}

func (p *jobImpactPreparer) prepareSandboxSpec(ctx context.Context, attempt Attempt, job AttemptJob, checkout *ExactRepoCheckout, lease *CacheLease, extraROPaths, argv, env []string, secretDir string) (*SandboxSpec, error) {
	if err := validateAttemptServices(attempt, job); err != nil {
		return nil, err
	}
	if p.sandbox == nil && !p.requireSandbox {
		return nil, p.checkIsolationBeforeMaterialize(attempt)
	}
	hidden, roPaths := append([]string(nil), p.hiddenHostPaths...), append([]string(nil), p.toolchainRoots...)
	for _, extra := range extraROPaths {
		if extra != "" {
			roPaths = append(roPaths, extra)
		}
	}
	extraHidden, maskedRoot, allowed := cache.SandboxMountPaths(lease)
	var maskedRoots []MaskedRootBind
	if maskedRoot != "" {
		maskedRoots = []MaskedRootBind{{Root: maskedRoot, AllowedPaths: allowed}}
	}
	services, err := resolveSandboxServices(job.ServiceRefs, job.ServiceTemplates)
	if err != nil {
		return nil, err
	}
	spec, err := p.sandbox.Prepare(ctx, SandboxRequest{
		AttemptID: attempt.ID, IsolationClass: attempt.IsolationClass, IsolationSpec: job.IsolationSpec,
		RunnerImageMaxAgeDays: job.RunnerImageMaxAgeDays, Argv: argv, Dir: checkout.Dir, Workspace: checkout.Workspace,
		Env: env, Resources: job.Resources, Services: services, HiddenHostPaths: append(hidden, extraHidden...),
		ReadOnlyBindPaths: roPaths, MaskedRoots: maskedRoots, SecretDir: secretDir, NetworkIsolated: p.networkIsolated,
		SidecarServices: sidecar.CloneServiceContainers(job.Services),
	})
	if err == nil && spec == nil && !isHostModeIsolationClass(attempt.IsolationClass) {
		return nil, fmt.Errorf("%w: %q (sandbox driver returned nil specification)", ErrUnsupportedIsolationClass, attempt.IsolationClass)
	}
	return spec, err
}

func resolveSandboxServices(refs []string, templates map[string]domain.ServiceTemplate) ([]SandboxService, error) {
	ordered, err := svctpl.OrderedSelected(refs, templates)
	if err != nil {
		return nil, fmt.Errorf("runtime: invalid attempt service_refs: %w", err)
	}
	out := make([]SandboxService, len(ordered))
	for i, item := range ordered {
		out[i] = SandboxService{Name: item.Name, Template: item.Template}
	}
	return out, nil
}

func composePreparedCleanup(secretCleanup func() error, sandbox *SandboxSpec, bridge *RemoteCacheBridge, lease *CacheLease, checkout *ExactRepoCheckout) func() error {
	fns := []func() error{secretCleanup}
	if bridge != nil {
		fns = append(fns, func() error { _ = bridge.Close(0); return nil })
	}
	if sandbox != nil {
		fns = append(fns, sandbox.Cleanup)
	}
	if lease != nil {
		fns = append(fns, lease.Release)
	}
	if checkout != nil {
		fns = append(fns, checkout.Cleanup)
	}
	return cacheprog.JoinCleanup(fns...)
}
