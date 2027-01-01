package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/svctpl"
)

// JobImpactPrepareOptions configures impact-derived execution with optional
// sandbox isolation, trust-tiered local caching, hidden host credential paths,
// and read-only toolchain bind roots.
type JobImpactPrepareOptions struct {
	Plane           AttemptJobPlane
	Materializer    *ExactRepoMaterializer
	EnvAllow        []string
	ProbeTimeout    time.Duration
	Sandbox         *SandboxRegistry
	RequireSandbox  bool
	Cache           *LocalCacheManager
	HiddenHostPaths []string
	ToolchainRoots  []string
	NetworkIsolated bool
	SecretTmpfsRoot string
	SecretDelivery  string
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
	p := &jobImpactPreparer{
		plane:           opts.Plane,
		materializer:    opts.Materializer,
		envAllow:        append([]string(nil), opts.EnvAllow...),
		probeTimeout:    opts.ProbeTimeout,
		sandbox:         opts.Sandbox,
		requireSandbox:  opts.RequireSandbox,
		cache:           opts.Cache,
		hiddenHostPaths: hidden,
		toolchainRoots:  toolchainRoots,
		networkIsolated: opts.NetworkIsolated,
		secretTmpfsRoot: strings.TrimSpace(opts.SecretTmpfsRoot),
		secretDelivery:  secretDelivery,
	}
	return p.prepare, nil
}

func executableEnvWithCacheAndTrigger(workspace string, allow []string, lease *CacheLease, triggerCtx *domain.TriggerContext) ([]string, error) {
	var (
		env []string
		err error
	)
	if lease == nil {
		env, err = executableEnv(workspace, allow)
	} else {
		env, err = executableEnvForLease(workspace, allow, lease)
	}
	if err != nil {
		return nil, err
	}
	triggerEnv, err := projectTriggerContextEnv(triggerCtx)
	if err != nil {
		return nil, err
	}
	return append(env, triggerEnv...), nil
}

func executableEnvForLease(workspace string, allow []string, lease *CacheLease) ([]string, error) {
	home := filepath.Join(workspace, "home")
	tmp := filepath.Join(workspace, "tmp")
	artifacts := filepath.Join(workspace, "artifacts")
	for _, dir := range []string{home, tmp, artifacts} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, err
		}
	}
	env := make([]string, 0, len(allow)+9)
	var goflags string
	for _, name := range allow {
		value, ok := os.LookupEnv(name)
		if !ok {
			continue
		}
		if name == "GOFLAGS" {
			goflags = value
			continue
		}
		env = append(env, name+"="+value)
	}
	env = append(env,
		"HOME="+home,
		"XDG_CACHE_HOME="+lease.XDGDir,
		"GOCACHE="+lease.GoBuildDir,
		"GOMODCACHE="+lease.GoModDir,
		"GOFLAGS="+appendModCacheRWFlag(goflags),
		"TMPDIR="+tmp,
		"CHEF_ARTIFACT_DIR="+artifacts,
		"GIT_TERMINAL_PROMPT=0",
	)
	return env, nil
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

func (p *jobImpactPreparer) prepareSandboxSpec(ctx context.Context, attempt Attempt, job AttemptJob, checkout *ExactRepoCheckout, lease *CacheLease, argv, env []string, secretDir string) (*SandboxSpec, error) {
	if p.sandbox == nil && !p.requireSandbox {
		if !isHostModeIsolationClass(attempt.IsolationClass) {
			return nil, fmt.Errorf("%w: %q (runner has no sandbox drivers configured)", ErrUnsupportedIsolationClass, attempt.IsolationClass)
		}
		return nil, nil
	}
	hidden := append([]string(nil), p.hiddenHostPaths...)
	var maskedRoots []MaskedRootBind
	if lease != nil {
		if len(lease.ForeignTierRoots) > 0 {
			hidden = append(hidden, lease.ForeignTierRoots...)
		}
		if lease.CacheRoot != "" {
			var allowed []string
			if lease.Persistent {
				for _, dir := range []string{lease.GoBuildDir, lease.GoModDir, lease.XDGDir} {
					if dir != "" {
						allowed = append(allowed, dir)
					}
				}
			}
			maskedRoots = append(maskedRoots, MaskedRootBind{
				Root:         lease.CacheRoot,
				AllowedPaths: allowed,
			})
		}
	}
	services, err := resolveSandboxServices(job.ServiceRefs, job.ServiceTemplates)
	if err != nil {
		return nil, err
	}
	spec, err := p.sandbox.Prepare(ctx, SandboxRequest{
		AttemptID:             attempt.ID,
		IsolationClass:        attempt.IsolationClass,
		IsolationSpec:         job.IsolationSpec,
		RunnerImageMaxAgeDays: job.RunnerImageMaxAgeDays,
		Argv:                  argv,
		Dir:                   checkout.Dir,
		Workspace:             checkout.Workspace,
		Env:                   env,
		Resources:             job.Resources,
		Services:              services,
		HiddenHostPaths:       hidden,
		ReadOnlyBindPaths:     p.toolchainRoots,
		MaskedRoots:           maskedRoots,
		SecretDir:             secretDir,
		NetworkIsolated:       p.networkIsolated,
	})
	if err != nil {
		return nil, err
	}
	if spec == nil && !isHostModeIsolationClass(attempt.IsolationClass) {
		return nil, fmt.Errorf("%w: %q (sandbox driver returned nil specification)", ErrUnsupportedIsolationClass, attempt.IsolationClass)
	}
	return spec, nil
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

func composePreparedCleanup(secretCleanup func() error, sandbox *SandboxSpec, lease *CacheLease, checkout *ExactRepoCheckout) func() error {
	return func() error {
		var errs []error
		run := func(fn func() error) {
			if err := fn(); err != nil {
				errs = append(errs, err)
			}
		}
		if secretCleanup != nil {
			run(secretCleanup)
		}
		if sandbox != nil && sandbox.Cleanup != nil {
			run(sandbox.Cleanup)
		}
		if lease != nil {
			run(lease.Release)
		}
		if checkout != nil {
			run(checkout.Cleanup)
		}
		return errors.Join(errs...)
	}
}
