package runtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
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
	SecretTmpfsRoot    string
	SecretDelivery     string
	GoCacheProgBinary  string
	CacheBridgeTimeout time.Duration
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
		secretTmpfsRoot:    opts.SecretTmpfsRoot,
		secretDelivery:     opts.SecretDelivery,
		goCacheProgBin:     strings.TrimSpace(opts.GoCacheProgBinary),
		cacheBridgeTimeout: opts.CacheBridgeTimeout,
	}
	return p.prepare, nil
}

func executableEnvWithCache(workspace string, allow []string, lease *CacheLease) ([]string, error) {
	if lease == nil {
		return executableEnv(workspace, allow)
	}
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

func (p *jobImpactPreparer) checkIsolationBeforeMaterialize(attempt Attempt) error {
	if p.sandbox != nil || p.requireSandbox {
		if !p.sandbox.Supports(attempt.IsolationClass) {
			return fmt.Errorf("%w: %q", ErrUnsupportedIsolationClass, attempt.IsolationClass)
		}
		return nil
	}
	if attempt.IsolationClass == string(domain.AdapterLinuxSandbox) {
		return fmt.Errorf("%w: %q (runner has no sandbox drivers configured)", ErrUnsupportedIsolationClass, attempt.IsolationClass)
	}
	return nil
}

func (p *jobImpactPreparer) prepareSandboxSpec(ctx context.Context, attempt Attempt, job AttemptJob, checkout *ExactRepoCheckout, lease *CacheLease, argv, env []string) (*SandboxSpec, error) {
	if p.sandbox == nil && !p.requireSandbox {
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
	return p.sandbox.Prepare(ctx, SandboxRequest{
		AttemptID:             attempt.ID,
		IsolationClass:        attempt.IsolationClass,
		IsolationSpec:         job.IsolationSpec,
		RunnerImageMaxAgeDays: job.RunnerImageMaxAgeDays,
		Argv:                  argv,
		Dir:                   checkout.Dir,
		Workspace:             checkout.Workspace,
		Env:                   env,
		Resources:             job.Resources,
		HiddenHostPaths:       hidden,
		ReadOnlyBindPaths:     p.toolchainRoots,
		MaskedRoots:           maskedRoots,
		NetworkIsolated:       p.networkIsolated,
	})
}

func closeCacheBridgeQuietly(bridge *GoCacheBridge) {
	if bridge != nil {
		_ = bridge.Close()
	}
}

func cacheBridgeStatsFunc(bridge *GoCacheBridge) func() *domain.CacheTelemetry {
	if bridge == nil {
		return nil
	}
	return func() *domain.CacheTelemetry {
		t := bridge.Stats()
		return &t
	}
}

func (p *jobImpactPreparer) startAttemptCacheBridge(attempt Attempt, job AttemptJob, lease *CacheLease, workspace string, env []string) (*GoCacheBridge, []string) {
	if p.goCacheProgBin == "" || job.RemoteCache == nil || cachePolicyDisablesReuse(job.CachePolicy) {
		return nil, env
	}
	presignPlane, ok := p.plane.(CachePresignPlane)
	if !ok {
		return nil, env
	}
	localDir := filepath.Join(workspace, "cache", "go-build")
	if lease != nil && lease.GoBuildDir != "" {
		localDir = lease.GoBuildDir
	}
	sockPath := filepath.Join(workspace, "gocacheprog.sock")
	if len(sockPath) > 96 {
		if shortDir, err := os.MkdirTemp("", "cgcp-*"); err == nil {
			sockPath = filepath.Join(shortDir, "s")
		}
	}
	bridge, err := StartGoCacheBridge(GoCacheBridgeConfig{
		Plane:          presignPlane,
		AttemptID:      attempt.ID,
		FenceToken:     attempt.FenceToken,
		LocalDir:       localDir,
		SocketPath:     sockPath,
		RequestTimeout: p.cacheBridgeTimeout,
	})
	if err != nil {
		slog.Default().Warn("failed to start remote GOCACHEPROG bridge; falling back to local cache", "attempt_id", attempt.ID, "error", err)
		return nil, env
	}
	env = setEnvVar(env, "GOCACHEPROG", p.goCacheProgBin+" --gocacheprog-socket "+bridge.SocketPath())
	return bridge, env
}

func composePreparedCleanup(secretCleanup func() error, sandbox *SandboxSpec, cacheBridge *GoCacheBridge, lease *CacheLease, checkout *ExactRepoCheckout) func() error {
	return func() error {
		var errs []error
		if secretCleanup != nil {
			if err := secretCleanup(); err != nil {
				errs = append(errs, err)
			}
		}
		if sandbox != nil && sandbox.Cleanup != nil {
			if err := sandbox.Cleanup(); err != nil {
				errs = append(errs, err)
			}
		}
		if cacheBridge != nil {
			sockDir := filepath.Dir(cacheBridge.SocketPath())
			if err := cacheBridge.Close(); err != nil {
				errs = append(errs, err)
			}
			if strings.HasPrefix(filepath.Base(sockDir), "cgcp-") {
				_ = os.RemoveAll(sockDir)
			}
		}
		if lease != nil {
			if err := lease.Release(); err != nil {
				errs = append(errs, err)
			}
		}
		if checkout != nil {
			if err := checkout.Cleanup(); err != nil {
				errs = append(errs, err)
			}
		}
		return errors.Join(errs...)
	}
}
