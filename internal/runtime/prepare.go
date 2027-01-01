package runtime

import (
	"context"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	runtimeoutputs "github.com/GroepOnline/Smart-load-orchestra/internal/runtime/outputs"
)

// PreparedCommand is the exact local execution context for one attempt.
// Cleanup releases the fresh per-attempt workspace after the process has
// finished; it must be idempotent enough for a single deferred call.
type PreparedCommand struct {
	Argv            []string
	Dir             string
	Env             []string
	Timeout         time.Duration
	TimeoutDeadline time.Time
	// WallClockUsageStartedAt is nonzero only for CI-03 impact-derived
	// execution, whose budget unit is wall-clock seconds. The runner measures
	// from runner-side job preparation through direct workload process exit.
	WallClockUsageStartedAt time.Time
	ArtifactDir             string
	Workspace               string
	OutputFile              string
	ArtifactPaths           []string
	ArtifactFailurePolicy   domain.ArtifactFailurePolicy
	StagedArtifacts         []StagedUpstreamArtifact
	Sandbox                 *SandboxSpec
	SecretValues            [][]byte
	SecretCleanup           func() error
	Cleanup                 func() error
}

func cleanupPreparedCommand(cleanup func() error, completed *bool, onError func(error), errRun *error) {
	if cleanup == nil {
		return
	}
	err := cleanup()
	if err == nil {
		return
	}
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
	plane              AttemptJobPlane
	artifactDownloader ArtifactDownloader
	materializer       *ExactRepoMaterializer
	envAllow           []string
	probeTimeout       time.Duration
	sandbox            *SandboxRegistry
	requireSandbox     bool
	cache              *LocalCacheManager
	hiddenHostPaths    []string
	toolchainRoots     []string
	networkIsolated    bool
	secretTmpfsRoot    string
	secretDelivery     string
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

// NewJobImpactPrepareCommand derives execution from the canonical Job impact
// exposed for the claimed attempt. The fixed shell shape is part of the
// evidence-scope contract: the opaque policy command is interpreted by POSIX
// sh, never split or expanded by the runner itself.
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

func appendModCacheRWFlag(existing string) string {
	tokens := strings.Fields(existing)
	for _, tok := range tokens {
		if tok == "-modcacherw" || tok == "--modcacherw" || tok == "-modcacherw=true" || tok == "--modcacherw=true" {
			return strings.TrimSpace(existing)
		}
	}
	if len(tokens) == 0 {
		return "-modcacherw"
	}
	return strings.TrimSpace(existing) + " -modcacherw"
}

func buildWorkspaceBaseEnv(workspace string, allow []string, xdg, goBuild, goMod string, extraDirs ...string) ([]string, error) {
	home, tmp, artifacts := filepath.Join(workspace, "home"), filepath.Join(workspace, "tmp"), filepath.Join(workspace, "artifacts")
	for _, dir := range append([]string{home, tmp, artifacts}, extraDirs...) {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, err
		}
	}
	outputFile, err := runtimeoutputs.PrepareFile(workspace)
	if err != nil {
		return nil, err
	}
	env := make([]string, 0, len(allow)+11)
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
	return append(env,
		"HOME="+home, "XDG_CACHE_HOME="+xdg, "GOCACHE="+goBuild, "GOMODCACHE="+goMod,
		"GOFLAGS="+appendModCacheRWFlag(goflags), "TMPDIR="+tmp, "CHEF_ARTIFACT_DIR="+artifacts,
		runtimeoutputs.ChefOutputEnvVar+"="+outputFile, runtimeoutputs.GitHubOutputEnvVar+"="+outputFile, "GIT_TERMINAL_PROMPT=0",
	), nil
}

func executableEnv(workspace string, allow []string) ([]string, error) {
	cache := filepath.Join(workspace, "cache")
	goBuild, goMod := filepath.Join(cache, "go-build"), filepath.Join(cache, "go-mod")
	return buildWorkspaceBaseEnv(workspace, allow, cache, goBuild, goMod, cache, goBuild, goMod)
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
	if err := domain.ValidateJobServices(job.Services); err != nil {
		return AttemptJob{}, 0, fmt.Errorf("runtime: invalid attempt services: %w", err)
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
	var runtimeSecrets preparedRuntimeSecrets
	cleanupPartial := func() {
		cleanupPartialPrepared(runtimeSecrets.cleanup, lease, checkout)
	}
	env, err := executableEnvWithCacheAndTrigger(checkout.Workspace, p.envAllow, lease, job.TriggerContext)
	if err == nil {
		env, err = runtimeoutputs.InjectEnv(env, job.ResolvedOutputs, forbiddenEnvOverride, setEnvVar)
	}
	if err != nil {
		cleanupPartial()
		return PreparedCommand{}, fmt.Errorf("runtime: prepare execution environment: %w", err)
	}
	if err := p.probeToolchains(executionCtx, job.ToolchainBindings, env); err != nil {
		cleanupPartial()
		return PreparedCommand{}, err
	}
	runtimeSecrets, err = p.resolveAttemptRuntimeSecrets(executionCtx, attempt, job)
	if err != nil {
		cleanupPartial()
		return PreparedCommand{}, err
	}
	env = append(env, runtimeSecrets.envAdditions...)
	secretValues := collectPreparedSecretValues(runtimeSecrets.values, gitToken)
	stagedArtifacts, err := p.stageUpstreamArtifacts(executionCtx, attempt, job, checkout.Dir)
	if err != nil {
		cleanupPartial()
		return PreparedCommand{}, err
	}
	remaining, err := remainingExecutionTime(timeout, deadline)
	if err != nil {
		cleanupPartial()
		return PreparedCommand{}, err
	}
	if err := p.failIfCancellationRequested(executionCtx, attempt); err != nil {
		cleanupPartial()
		return PreparedCommand{}, err
	}
	argv := []string{"sh", "-c", runtimeoutputs.ResolveNeedsExpr(job.Impact.Command, job.ResolvedOutputs)}
	sandboxSpec, err := p.prepareSandboxSpec(executionCtx, attempt, job, checkout, lease, argv, env, runtimeSecrets.secretDir)
	if err != nil {
		cleanupPartial()
		return PreparedCommand{}, err
	}
	return PreparedCommand{
		Argv:                    argv,
		Dir:                     checkout.Dir,
		Env:                     env,
		Timeout:                 remaining,
		TimeoutDeadline:         deadline,
		WallClockUsageStartedAt: prepareStarted,
		ArtifactDir:             filepath.Join(checkout.Workspace, "artifacts"),
		Workspace:               checkout.Workspace,
		OutputFile:              runtimeoutputs.FilePath(checkout.Workspace),
		ArtifactPaths:           append([]string(nil), job.Impact.ArtifactPaths...),
		ArtifactFailurePolicy:   job.Impact.ArtifactFailurePolicy,
		StagedArtifacts:         stagedArtifacts,
		Sandbox:                 sandboxSpec,
		SecretValues:            secretValues,
		SecretCleanup:           runtimeSecrets.cleanup,
		Cleanup:                 composePreparedCleanup(runtimeSecrets.cleanup, sandboxSpec, lease, checkout),
	}, nil
}
