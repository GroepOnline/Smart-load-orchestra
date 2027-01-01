package runtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// source: https://pkg.go.dev/cmd/go#hdr-Build_and_test_caching
// checked: 2026-12-31
const (
	cacheBridgeWorkerCap  = 4
	cacheBridgeQueueCap   = 64
	goCacheProgEnvVarName = "GOCACHEPROG"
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
	p := &jobImpactPreparer{
		plane:                  opts.Plane,
		materializer:           opts.Materializer,
		envAllow:               append([]string(nil), opts.EnvAllow...),
		probeTimeout:           opts.ProbeTimeout,
		sandbox:                opts.Sandbox,
		requireSandbox:         opts.RequireSandbox,
		cache:                  opts.Cache,
		hiddenHostPaths:        hidden,
		toolchainRoots:         toolchainRoots,
		networkIsolated:        opts.NetworkIsolated,
		cacheProgBinary:        strings.TrimSpace(opts.CacheProgBinary),
		cacheRequestTimeout:    opts.CacheRequestTimeout,
		cacheUploadConcurrency: opts.CacheUploadConcurrency,
		cacheLogger:            opts.CacheLogger,
		secretTmpfsRoot:        strings.TrimSpace(opts.SecretTmpfsRoot),
		secretDelivery:         secretDelivery,
	}
	return p.prepare, nil
}

func cachePolicyDisablesRemoteCache(policy string) bool {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "none", "disabled", "ephemeral", "off":
		return true
	default:
		return false
	}
}

func (p *jobImpactPreparer) startAttemptCacheBridge(attempt Attempt, job AttemptJob, workspace string, lease *CacheLease) (*RemoteCacheBridge, string, string, error) {
	if job.Cache == nil || cachePolicyDisablesRemoteCache(job.CachePolicy) {
		return nil, "", "", nil
	}
	presignPlane, ok := p.plane.(AttemptCachePresignPlane)
	if !ok {
		return nil, "", "", nil
	}
	binPath := p.cacheProgBinary
	if binPath == "" {
		exe, err := os.Executable()
		if err != nil {
			return nil, "", "", fmt.Errorf("runtime: resolve cacheprog executable: %w", err)
		}
		binPath = exe
	}
	localDir := filepath.Join(workspace, "cache", "go-build")
	if lease != nil && lease.GoBuildDir != "" {
		localDir = lease.GoBuildDir
	}
	reqTimeout := p.cacheRequestTimeout
	if reqTimeout <= 0 {
		reqTimeout = p.probeTimeout
	}
	workers := p.cacheUploadConcurrency
	if workers < 1 {
		workers = min(max(goruntime.GOMAXPROCS(0), 1), cacheBridgeWorkerCap)
	}
	sockPath := filepath.Join(workspace, cacheBridgeSockName)
	bridge, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
		SocketPath:           sockPath,
		LocalDir:             localDir,
		AttemptID:            attempt.ID,
		FenceToken:           attempt.FenceToken,
		Plane:                presignPlane,
		RequestTimeout:       reqTimeout,
		MaxConcurrentUploads: workers,
		UploadQueueSize:      cacheBridgeQueueCap,
		Logger:               p.cacheLogger,
	})
	if err != nil {
		return nil, "", "", err
	}
	goCacheProg, err := formatGoCacheProg(binPath, bridge.SocketPath())
	if err != nil {
		_ = bridge.Close(0)
		return nil, "", "", err
	}
	return bridge, goCacheProg, binPath, nil
}

// formatGoCacheProg formats a GOCACHEPROG command line compatible with Go's
// cmd/internal/quoted.Split (no backslash unescaping inside quotes).
func formatGoCacheProg(binPath, sockPath string) (string, error) {
	args := []string{binPath, "cacheprog", "--socket", sockPath}
	var b strings.Builder
	for i, arg := range args {
		if i > 0 {
			b.WriteByte(' ')
		}
		quotedArg, err := quoteGoArg(arg)
		if err != nil {
			return "", fmt.Errorf("runtime: format GOCACHEPROG: %w", err)
		}
		b.WriteString(quotedArg)
	}
	return b.String(), nil
}

func quoteGoArg(arg string) (string, error) {
	var sawSpace, sawSingle, sawDouble bool
	for i := range len(arg) {
		switch arg[i] {
		case ' ', '\t', '\n', '\r':
			sawSpace = true
		case '\'':
			sawSingle = true
		case '"':
			sawDouble = true
		}
	}
	switch {
	case !sawSpace && !sawSingle && !sawDouble:
		return arg, nil
	case !sawSingle:
		return "'" + arg + "'", nil
	case !sawDouble:
		return `"` + arg + `"`, nil
	default:
		return "", fmt.Errorf("argument %q contains both single and double quotes", arg)
	}
}

func (p *jobImpactPreparer) prepareAttemptEnvAndCache(attempt Attempt, job AttemptJob, workspace string, lease *CacheLease) ([]string, *RemoteCacheBridge, []string, func() *domain.AttemptCacheTelemetry, error) {
	env, err := executableEnvWithCacheAndTrigger(workspace, p.envAllow, lease, job.TriggerContext)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("runtime: prepare execution environment: %w", err)
	}
	bridge, goCacheProg, cacheProgBin, err := p.startAttemptCacheBridge(attempt, job, workspace, lease)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	var extraRO []string
	var finalize func() *domain.AttemptCacheTelemetry
	if goCacheProg != "" {
		env = append(env, goCacheProgEnvVarName+"="+goCacheProg)
	}
	if cacheProgBin != "" {
		extraRO = append(extraRO, cacheProgBin)
	}
	if bridge != nil {
		drainTimeout := p.cacheRequestTimeout
		if drainTimeout <= 0 {
			drainTimeout = p.probeTimeout
		}
		finalize = func() *domain.AttemptCacheTelemetry {
			stats := bridge.Close(drainTimeout)
			return &stats
		}
	}
	return env, bridge, extraRO, finalize, nil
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

func (p *jobImpactPreparer) prepareSandboxSpec(ctx context.Context, attempt Attempt, job AttemptJob, checkout *ExactRepoCheckout, lease *CacheLease, extraROPaths, argv, env []string, secretDir string) (*SandboxSpec, error) {
	if p.sandbox == nil && !p.requireSandbox {
		if !isHostModeIsolationClass(attempt.IsolationClass) {
			return nil, fmt.Errorf("%w: %q (runner has no sandbox drivers configured)", ErrUnsupportedIsolationClass, attempt.IsolationClass)
		}
		return nil, nil
	}
	hidden := append([]string(nil), p.hiddenHostPaths...)
	roPaths := append([]string(nil), p.toolchainRoots...)
	for _, extra := range extraROPaths {
		if extra != "" {
			roPaths = append(roPaths, extra)
		}
	}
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
		HiddenHostPaths:       hidden,
		ReadOnlyBindPaths:     roPaths,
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

func composePreparedCleanup(secretCleanup func() error, sandbox *SandboxSpec, bridge *RemoteCacheBridge, lease *CacheLease, checkout *ExactRepoCheckout) func() error {
	return func() error {
		var errs []error
		if secretCleanup != nil {
			if err := secretCleanup(); err != nil {
				errs = append(errs, err)
			}
		}
		if bridge != nil {
			_ = bridge.Close(0)
		}
		if sandbox != nil && sandbox.Cleanup != nil {
			if err := sandbox.Cleanup(); err != nil {
				errs = append(errs, err)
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
