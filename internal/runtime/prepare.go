package runtime

import (
	"context"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"log/slog"
	"math"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/keyedcache"
	runtimeoutputs "github.com/GroepOnline/Smart-load-orchestra/internal/runtime/outputs"
)

// PreparedCommand is the exact local execution context for one attempt.
type PreparedCommand struct {
	Argv, Env                                       []string
	Dir                                             string
	Timeout                                         time.Duration
	TimeoutDeadline                                 time.Time
	WallClockUsageStartedAt                         time.Time
	ArtifactDir, Workspace, OutputFile, SummaryFile string
	ArtifactPaths                                   []string
	ArtifactFailurePolicy                           domain.ArtifactFailurePolicy
	StagedArtifacts                                 []StagedUpstreamArtifact
	Sandbox                                         *SandboxSpec
	FinalizeCache                                   func() *domain.AttemptCacheTelemetry
	SecretValues                                    [][]byte
	SecretCleanup                                   func() error
	Cleanup                                         func() error
}

func cleanupPreparedCommand(cleanup func() error, completed *bool, onError func(error), errRun *error) {
	if cleanup == nil {
		return
	}
	if err := cleanup(); err != nil {
		errCleanup := fmt.Errorf("runtime: cleanup execution workspace: %w", err)
		if onError != nil {
			onError(errCleanup)
		}
		if completed != nil && *completed {
			return
		}
		if errRun != nil && *errRun == nil {
			*errRun = errCleanup
		}
	}
}

// PrepareCommand derives execution input after the lease is claimed. The
// derivation receives the exact claimed Attempt so it can bind job identity to
// that lease instead of trusting channel or operator input.
type PrepareCommand func(ctx context.Context, attempt Attempt) (PreparedCommand, error)

// AttemptJobPlane is the narrow read surface needed for impact-derived
// execution. *NodeClient implements it in production.
type AttemptJobPlane interface {
	GetAttemptJob(ctx context.Context, attemptID string) (AttemptJob, error)
}

// AttemptCredentialPlane is the optional Plane 2 surface used to mint
// per-attempt repository credentials before HTTPS checkout. *NodeClient
// implements it in production.
type AttemptCredentialPlane interface {
	IssueAttemptCredentials(ctx context.Context, attemptID string, fenceToken int64) (Credentials, error)
}

type jobImpactPreparer struct {
	plane                  AttemptJobPlane
	artifactDownloader     ArtifactDownloader
	materializer           *ExactRepoMaterializer
	envAllow               []string
	probeTimeout           time.Duration
	sandbox                *SandboxRegistry
	requireSandbox         bool
	cache                  *LocalCacheManager
	hiddenHostPaths        []string
	toolchainRoots         []string
	networkIsolated        bool
	cacheProgBinary        string
	cacheRequestTimeout    time.Duration
	cacheUploadConcurrency int
	cacheLogger            *slog.Logger
	secretTmpfsRoot        string
	secretDelivery         string
}

func validateEnvAllowlist(allow []string) error {
	if len(allow) == 0 {
		return errors.New("runtime: execution environment allowlist is required")
	}
	seen := map[string]struct{}{}
	hasPath := false
	for _, name := range allow {
		if err := validateEnvAllowlistName(name); err != nil {
			return err
		}
		if _, ok := seen[name]; ok {
			return fmt.Errorf("runtime: duplicate execution environment variable %q", name)
		}
		seen[name] = struct{}{}
		if name == "PATH" {
			hasPath = true
		}
	}
	if !hasPath {
		return errors.New("runtime: execution environment allowlist must include PATH")
	}
	return nil
}

func validateEnvAllowlistName(name string) error {
	if name == "" {
		return errors.New("runtime: execution environment allowlist contains an empty name")
	}
	for i, r := range name {
		if !validEnvNameRune(r, i) {
			return fmt.Errorf("runtime: invalid execution environment variable %q", name)
		}
	}
	if forbiddenEnvOverride(name) {
		return fmt.Errorf("runtime: execution environment allowlist may not carry cache or home override %q", name)
	}
	return nil
}

func validEnvNameRune(r rune, index int) bool {
	return r == '_' || (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || (index > 0 && r >= '0' && r <= '9')
}

func forbiddenEnvOverride(name string) bool {
	upper := strings.ToUpper(name)
	return upper == "HOME" || upper == "TMPDIR" || upper == "TEMP" || upper == "TMP" ||
		upper == "CHEF_ARTIFACT_DIR" || upper == "CHEF_OUTPUT" || upper == "GITHUB_OUTPUT" ||
		strings.HasPrefix(upper, domain.TriggerEnvPrefix) ||
		strings.Contains(upper, "CACHE") || upper == "GOPATH" || upper == "GOMODCACHE" ||
		upper == "CARGO_HOME" || upper == "RUSTUP_HOME"
}

// NewJobImpactPrepareCommand derives execution from the canonical Job impact.
func NewJobImpactPrepareCommand(plane AttemptJobPlane, materializer *ExactRepoMaterializer, envAllow []string, probeTimeout time.Duration) (PrepareCommand, error) {
	if plane == nil {
		return nil, errors.New("runtime: nil attempt job plane")
	}
	if materializer == nil {
		return nil, errors.New("runtime: nil exact repository materializer")
	}
	if err := validateEnvAllowlist(envAllow); err != nil {
		return nil, err
	}
	if probeTimeout <= 0 {
		return nil, errors.New("runtime: toolchain probe timeout must be positive")
	}
	p := &jobImpactPreparer{plane: plane, materializer: materializer, envAllow: append([]string(nil), envAllow...), probeTimeout: probeTimeout}
	return p.prepare, nil
}

func validateImpactForLocalExecution(impact domain.JobImpact, deps []domain.JobDependency, trustTier string) error {
	if err := domain.ValidateJobImpactWithDependencies(&impact, deps, trustTier); err != nil {
		return fmt.Errorf("runtime: invalid job impact: %w", err)
	}
	if strings.ContainsRune(impact.Command, '\x00') {
		return errors.New("runtime: job impact command contains NUL")
	}
	wantPlatform := goruntime.GOOS + "/" + goruntime.GOARCH
	if impact.Platform != wantPlatform {
		return fmt.Errorf("runtime: job impact platform %q does not match runner platform %q", impact.Platform, wantPlatform)
	}
	return nil
}

func impactExecutionTimeout(seconds *int64) (time.Duration, error) {
	if seconds == nil {
		return 0, nil
	}
	if *seconds <= 0 {
		return 0, errors.New("runtime: job impact execution timeout must be positive")
	}
	if *seconds > math.MaxInt64/int64(time.Second) {
		return 0, errors.New("runtime: job impact execution timeout exceeds the monotonic timer range")
	}
	return time.Duration(*seconds) * time.Second, nil
}

var errImpactExecutionTimeout = errors.New("job impact execution timeout elapsed")
var errCancellationRequested = errors.New("canonical cancellation requested")

func runProbeCommand(ctx context.Context, timeout time.Duration, argv, env []string) ([]byte, error) {
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(probeCtx, argv[0], argv[1:]...) //nolint:gosec // executes configured toolchain probe command
	cmd.Env = append([]string(nil), env...)
	configureProcessGroup(cmd)
	cmd.Cancel = func() error { return killProcessGroup(cmd) }
	cmd.WaitDelay = timeout
	return cmd.Output()
}

func (p *jobImpactPreparer) probeToolchains(ctx context.Context, bindings []domain.ToolchainBinding, env []string) error {
	for _, binding := range bindings {
		argv, err := domain.ToolchainProbeCommand(binding.Toolchain)
		if err != nil {
			return err
		}
		out, err := runProbeCommand(ctx, p.probeTimeout, argv, env)
		if err != nil {
			return fmt.Errorf("runtime: %s toolchain version probe failed: %w", binding.Toolchain, err)
		}
		if domain.ExactToolchainProbeOutput(out) != binding.ProbeOutput {
			return fmt.Errorf("runtime: %s toolchain probe readback does not match the bound system capability", binding.Toolchain)
		}
		for _, componentProbe := range binding.ComponentProbes {
			argv, err := domain.ToolchainComponentProbeCommand(componentProbe.Component)
			if err != nil {
				return err
			}
			out, err := runProbeCommand(ctx, p.probeTimeout, argv, env)
			if err != nil {
				return fmt.Errorf("runtime: %s component probe failed: %w", componentProbe.Component, err)
			}
			if domain.ExactToolchainProbeOutput(out) != componentProbe.ProbeOutput {
				return fmt.Errorf("runtime: %s component probe readback does not match the bound system capability", componentProbe.Component)
			}
		}
	}
	return nil
}

type measuredPreparationError struct {
	startedAt time.Time
	err       error
}

func (e *measuredPreparationError) Error() string { return e.err.Error() }
func (e *measuredPreparationError) Unwrap() error { return e.err }

func wallClockUsageStartedAtFromError(err error) time.Time {
	if measured, ok := errors.AsType[*measuredPreparationError](err); ok {
		return measured.startedAt
	}
	return time.Time{}
}

func (p *jobImpactPreparer) validatedExecutionJob(ctx context.Context, attempt Attempt) (AttemptJob, time.Duration, error) {
	job, err := p.plane.GetAttemptJob(ctx, attempt.ID)
	if err != nil {
		return AttemptJob{}, 0, fmt.Errorf("runtime: read attempt job impact: %w", err)
	}
	if job.JobID != attempt.JobID {
		return AttemptJob{}, 0, fmt.Errorf("runtime: attempt job response %q does not match claimed job %q", job.JobID, attempt.JobID)
	}
	if job.CancelRequested {
		return AttemptJob{}, 0, errCancellationRequested
	}
	if err := validateImpactForLocalExecution(job.Impact, job.DependsOn, job.TrustTier); err != nil {
		return AttemptJob{}, 0, err
	}
	if err := runtimeoutputs.RejectNeedsExpr(job.Impact.Command); err != nil {
		return AttemptJob{}, 0, err
	}
	if err := domain.ToolchainBindingsMatchRequirements(job.Impact.ToolchainRequirements, job.ToolchainBindings); err != nil {
		return AttemptJob{}, 0, fmt.Errorf("runtime: invalid attempt toolchain bindings: %w", err)
	}
	timeout, err := impactExecutionTimeout(job.Impact.ExecutionTimeoutSec)
	if err != nil {
		return AttemptJob{}, 0, err
	}
	return job, timeout, nil
}

func executionTimeoutContext(ctx context.Context, started time.Time, timeout time.Duration) (context.Context, context.CancelFunc, time.Time) {
	if timeout <= 0 {
		return ctx, context.CancelFunc(func() {}), time.Time{}
	}
	deadline := started.Add(timeout)
	executionCtx, cancel := context.WithTimeoutCause(ctx, timeout, errImpactExecutionTimeout)
	return executionCtx, cancel, deadline
}

func remainingExecutionTime(timeout time.Duration, deadline time.Time) (time.Duration, error) {
	if timeout <= 0 {
		return timeout, nil
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return 0, fmt.Errorf("%w before command start", errImpactExecutionTimeout)
	}
	return remaining, nil
}

func (p *jobImpactPreparer) failIfCancellationRequested(ctx context.Context, attempt Attempt) error {
	cancelCheck, err := p.plane.GetAttemptJob(ctx, attempt.ID)
	if err != nil {
		if errors.Is(context.Cause(ctx), errImpactExecutionTimeout) {
			return fmt.Errorf("%w during cancellation check", errImpactExecutionTimeout)
		}
		return fmt.Errorf("runtime: reread attempt job cancellation state: %w", err)
	}
	if cancelCheck.JobID != attempt.JobID {
		return fmt.Errorf("runtime: cancellation check job response %q does not match claimed job %q", cancelCheck.JobID, attempt.JobID)
	}
	if cancelCheck.CancelRequested {
		return errCancellationRequested
	}
	return nil
}

func (p *jobImpactPreparer) resolveAttemptGitToken(ctx context.Context, attempt Attempt) (string, error) {
	if !p.materializer.RequiresHTTPSAuth() {
		return "", nil
	}
	credPlane, ok := p.plane.(AttemptCredentialPlane)
	if !ok {
		return "", nil
	}
	creds, err := credPlane.IssueAttemptCredentials(ctx, attempt.ID, attempt.FenceToken)
	if err != nil {
		if errors.Is(context.Cause(ctx), errImpactExecutionTimeout) {
			return "", fmt.Errorf("%w during attempt credential minting", errImpactExecutionTimeout)
		}
		return "", fmt.Errorf("runtime: issue attempt credentials: %w", err)
	}
	return creds.Token, nil
}

func (p *jobImpactPreparer) materializeAttemptCheckout(ctx context.Context, attempt Attempt, impact domain.JobImpact) (*ExactRepoCheckout, string, error) {
	gitToken, err := p.resolveAttemptGitToken(ctx, attempt)
	if err != nil {
		return nil, "", err
	}
	var checkout *ExactRepoCheckout
	if gitToken != "" {
		checkout, err = p.materializer.MaterializeWithToken(ctx, attempt.ID, impact, gitToken)
	} else {
		checkout, err = p.materializer.Materialize(ctx, attempt.ID, impact)
	}
	if err != nil {
		if errors.Is(context.Cause(ctx), errImpactExecutionTimeout) {
			return nil, "", fmt.Errorf("%w during repository materialization", errImpactExecutionTimeout)
		}
		return nil, "", err
	}
	return checkout, gitToken, nil
}

func (p *jobImpactPreparer) prepareRuntimeInputs(ctx context.Context, attempt Attempt, job AttemptJob, checkoutDir string, baseEnv []string, timeout time.Duration, deadline time.Time) (env []string, secrets preparedRuntimeSecrets, staged []StagedUpstreamArtifact, remaining time.Duration, err error) {
	if env, err = runtimeoutputs.InjectEnv(baseEnv, job.ResolvedOutputs, forbiddenEnvOverride, setEnvVar); err != nil {
		return nil, secrets, nil, 0, err
	}
	if err = p.probeToolchains(ctx, job.ToolchainBindings, env); err != nil {
		return nil, secrets, nil, 0, err
	}
	if secrets, err = p.resolveAttemptRuntimeSecrets(ctx, attempt, job); err != nil {
		return nil, secrets, nil, 0, err
	}
	env = append(env, secrets.envAdditions...)
	if staged, err = p.stageUpstreamArtifacts(ctx, attempt, job, checkoutDir); err != nil {
		return nil, secrets, nil, 0, err
	}
	if remaining, err = remainingExecutionTime(timeout, deadline); err != nil {
		return nil, secrets, nil, 0, err
	}
	if err = p.failIfCancellationRequested(ctx, attempt); err != nil {
		return nil, secrets, nil, 0, err
	}
	return env, secrets, staged, remaining, nil
}

func (p *jobImpactPreparer) prepare(ctx context.Context, attempt Attempt) (prepared PreparedCommand, err error) {
	prepareStarted := clock.Now()
	defer func() {
		if err != nil {
			err = &measuredPreparationError{startedAt: prepareStarted, err: err}
		}
	}()
	if err := p.checkIsolationBeforeMaterialize(attempt); err != nil {
		return PreparedCommand{}, err
	}
	job, timeout, err := p.validatedExecutionJob(ctx, attempt)
	if err != nil {
		return PreparedCommand{}, err
	}
	executionCtx, cancel, deadline := executionTimeoutContext(ctx, prepareStarted, timeout)
	defer cancel()
	checkout, gitToken, err := p.materializeAttemptCheckout(executionCtx, attempt, job.Impact)
	if err != nil {
		return PreparedCommand{}, err
	}
	lease, err := p.acquireAttemptCache(job, checkout.Workspace)
	if err != nil {
		_ = checkout.Cleanup()
		return PreparedCommand{}, err
	}
	baseEnv, cacheBridge, extraRO, finalizeCache, err := p.prepareAttemptEnvAndCache(attempt, job, checkout.Workspace, lease)
	if err != nil {
		cleanupPartialPrepared(nil, lease, checkout)
		return PreparedCommand{}, err
	}
	env, secrets, stagedArtifacts, remaining, err := p.prepareRuntimeInputs(executionCtx, attempt, job, checkout.Dir, baseEnv, timeout, deadline)
	if err == nil {
		var cacheMode string
		if job.Cache != nil {
			cacheMode = job.Cache.Mode
		}
		finalizeCache, err = keyedcache.RestoreAndCompose(executionCtx, keyedcache.Config{Plane: p.plane, AttemptID: attempt.ID, FenceToken: attempt.FenceToken, WorkspaceDir: checkout.Dir, CachePolicy: job.CachePolicy, CacheMode: cacheMode, TrustTier: job.TrustTier, HasCache: job.Cache != nil, Entries: job.Impact.CacheEntries, Timeout: max(p.cacheRequestTimeout, p.probeTimeout), Logger: p.cacheLogger}, finalizeCache)
	}
	if err != nil {
		_ = composePreparedCleanup(secrets.cleanup, nil, cacheBridge, lease, checkout)()
		return PreparedCommand{}, err
	}
	argv := []string{"sh", "-c", job.Impact.Command}
	sandboxSpec, err := p.prepareSandboxSpec(executionCtx, attempt, job, checkout, lease, extraRO, argv, env, secrets.secretDir)
	if err != nil {
		_ = composePreparedCleanup(secrets.cleanup, nil, cacheBridge, lease, checkout)()
		return PreparedCommand{}, err
	}
	return PreparedCommand{
		Argv: argv, Dir: checkout.Dir, Env: env, Timeout: remaining, TimeoutDeadline: deadline,
		WallClockUsageStartedAt: prepareStarted, ArtifactDir: filepath.Join(checkout.Workspace, "artifacts"),
		Workspace: checkout.Workspace, OutputFile: runtimeoutputs.FilePath(checkout.Workspace), SummaryFile: runtimeoutputs.SummaryFilePath(checkout.Workspace),
		ArtifactPaths: append([]string(nil), job.Impact.ArtifactPaths...), ArtifactFailurePolicy: job.Impact.ArtifactFailurePolicy,
		StagedArtifacts: stagedArtifacts, Sandbox: sandboxSpec, FinalizeCache: finalizeCache,
		SecretValues: collectPreparedSecretValues(secrets.values, gitToken), SecretCleanup: secrets.cleanup,
		Cleanup: composePreparedCleanup(secrets.cleanup, sandboxSpec, cacheBridge, lease, checkout),
	}, nil
}
