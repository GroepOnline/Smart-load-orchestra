package runtime

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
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
	Cleanup                 func() error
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

type jobImpactPreparer struct {
	plane        AttemptJobPlane
	materializer *ExactRepoMaterializer
	envAllow     []string
	probeTimeout time.Duration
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

func validateImpactForLocalExecution(impact domain.JobImpact) error {
	if err := domain.ValidateJobImpact(&impact); err != nil {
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

func executableEnv(workspace string, allow []string) ([]string, error) {
	home := filepath.Join(workspace, "home")
	cache := filepath.Join(workspace, "cache")
	tmp := filepath.Join(workspace, "tmp")
	for _, dir := range []string{home, cache, filepath.Join(cache, "go-build"), filepath.Join(cache, "go-mod"), tmp} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, err
		}
	}
	env := make([]string, 0, len(allow)+8)
	for _, name := range allow {
		if value, ok := os.LookupEnv(name); ok {
			env = append(env, name+"="+value)
		}
	}
	env = append(env,
		"HOME="+home,
		"XDG_CACHE_HOME="+cache,
		"GOCACHE="+filepath.Join(cache, "go-build"),
		"GOMODCACHE="+filepath.Join(cache, "go-mod"),
		"TMPDIR="+tmp,
		"GIT_TERMINAL_PROMPT=0",
	)
	return env, nil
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

func (p *jobImpactPreparer) probeToolchains(ctx context.Context, bindings []domain.ToolchainBinding, env []string) error {
	for _, binding := range bindings {
		argv, err := domain.ToolchainProbeCommand(binding.Toolchain)
		if err != nil {
			return err
		}
		probeCtx, cancel := context.WithTimeout(ctx, p.probeTimeout)
		cmd := exec.CommandContext(probeCtx, argv[0], argv[1:]...)
		cmd.Env = append([]string(nil), env...)
		out, err := cmd.Output()
		cancel()
		if err != nil {
			return fmt.Errorf("runtime: %s toolchain version probe failed: %w", binding.Toolchain, err)
		}
		if domain.ExactToolchainProbeOutput(out) != binding.ProbeOutput {
			return fmt.Errorf("runtime: %s toolchain probe readback does not match the bound system capability", binding.Toolchain)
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
	var measured *measuredPreparationError
	if errors.As(err, &measured) {
		return measured.startedAt
	}
	return time.Time{}
}

func (p *jobImpactPreparer) prepare(ctx context.Context, attempt Attempt) (prepared PreparedCommand, err error) {
	prepareStarted := time.Now()
	defer func() {
		if err != nil {
			err = &measuredPreparationError{startedAt: prepareStarted, err: err}
		}
	}()
	job, err := p.plane.GetAttemptJob(ctx, attempt.ID)
	if err != nil {
		return PreparedCommand{}, fmt.Errorf("runtime: read attempt job impact: %w", err)
	}
	if job.JobID != attempt.JobID {
		return PreparedCommand{}, fmt.Errorf("runtime: attempt job response %q does not match claimed job %q", job.JobID, attempt.JobID)
	}
	if job.CancelRequested {
		return PreparedCommand{}, errCancellationRequested
	}
	if err := validateImpactForLocalExecution(job.Impact); err != nil {
		return PreparedCommand{}, err
	}
	if err := domain.ToolchainBindingsMatchRequirements(job.Impact.ToolchainRequirements, job.ToolchainBindings); err != nil {
		return PreparedCommand{}, fmt.Errorf("runtime: invalid attempt toolchain bindings: %w", err)
	}
	timeout, err := impactExecutionTimeout(job.Impact.ExecutionTimeoutSec)
	if err != nil {
		return PreparedCommand{}, err
	}
	executionCtx := ctx
	cancel := context.CancelFunc(func() {})
	deadline := time.Time{}
	if timeout > 0 {
		deadline = prepareStarted.Add(timeout)
		executionCtx, cancel = context.WithTimeoutCause(ctx, timeout, errImpactExecutionTimeout)
	}
	defer cancel()
	checkout, err := p.materializer.Materialize(executionCtx, attempt.ID, job.Impact)
	if err != nil {
		if errors.Is(context.Cause(executionCtx), errImpactExecutionTimeout) {
			return PreparedCommand{}, fmt.Errorf("%w during repository materialization", errImpactExecutionTimeout)
		}
		return PreparedCommand{}, err
	}
	env, err := executableEnv(checkout.Workspace, p.envAllow)
	if err != nil {
		_ = checkout.Cleanup()
		return PreparedCommand{}, fmt.Errorf("runtime: prepare execution environment: %w", err)
	}
	if err := p.probeToolchains(executionCtx, job.ToolchainBindings, env); err != nil {
		_ = checkout.Cleanup()
		return PreparedCommand{}, err
	}
	remaining := timeout
	if timeout > 0 {
		remaining = time.Until(deadline)
		if remaining <= 0 {
			_ = checkout.Cleanup()
			return PreparedCommand{}, fmt.Errorf("%w before command start", errImpactExecutionTimeout)
		}
	}
	cancelCheck, err := p.plane.GetAttemptJob(executionCtx, attempt.ID)
	if err != nil {
		_ = checkout.Cleanup()
		if errors.Is(context.Cause(executionCtx), errImpactExecutionTimeout) {
			return PreparedCommand{}, fmt.Errorf("%w during cancellation check", errImpactExecutionTimeout)
		}
		return PreparedCommand{}, fmt.Errorf("runtime: reread attempt job cancellation state: %w", err)
	}
	if cancelCheck.JobID != attempt.JobID {
		_ = checkout.Cleanup()
		return PreparedCommand{}, fmt.Errorf("runtime: cancellation check job response %q does not match claimed job %q", cancelCheck.JobID, attempt.JobID)
	}
	if cancelCheck.CancelRequested {
		_ = checkout.Cleanup()
		return PreparedCommand{}, errCancellationRequested
	}
	return PreparedCommand{
		Argv:                    []string{"sh", "-c", job.Impact.Command},
		Dir:                     checkout.Dir,
		Env:                     env,
		Timeout:                 remaining,
		TimeoutDeadline:         deadline,
		WallClockUsageStartedAt: prepareStarted,
		Cleanup:                 checkout.Cleanup,
	}, nil
}
