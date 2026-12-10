package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// PreparedCommand is the exact local execution context for one attempt.
// Cleanup releases the fresh per-attempt workspace after the process has
// finished; it must be idempotent enough for a single deferred call.
type PreparedCommand struct {
	Argv    []string
	Dir     string
	Env     []string
	Cleanup func() error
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
func NewJobImpactPrepareCommand(plane AttemptJobPlane, materializer *ExactRepoMaterializer, envAllow []string) (PrepareCommand, error) {
	if plane == nil {
		return nil, errors.New("runtime: nil attempt job plane")
	}
	if materializer == nil {
		return nil, errors.New("runtime: nil exact repository materializer")
	}
	if err := validateEnvAllowlist(envAllow); err != nil {
		return nil, err
	}
	p := &jobImpactPreparer{plane: plane, materializer: materializer, envAllow: append([]string(nil), envAllow...)}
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

func (p *jobImpactPreparer) prepare(ctx context.Context, attempt Attempt) (PreparedCommand, error) {
	job, err := p.plane.GetAttemptJob(ctx, attempt.ID)
	if err != nil {
		return PreparedCommand{}, fmt.Errorf("runtime: read attempt job impact: %w", err)
	}
	if job.JobID != attempt.JobID {
		return PreparedCommand{}, fmt.Errorf("runtime: attempt job response %q does not match claimed job %q", job.JobID, attempt.JobID)
	}
	if err := validateImpactForLocalExecution(job.Impact); err != nil {
		return PreparedCommand{}, err
	}
	checkout, err := p.materializer.Materialize(ctx, attempt.ID, job.Impact)
	if err != nil {
		return PreparedCommand{}, err
	}
	env, err := executableEnv(checkout.Workspace, p.envAllow)
	if err != nil {
		_ = checkout.Cleanup()
		return PreparedCommand{}, fmt.Errorf("runtime: prepare execution environment: %w", err)
	}
	return PreparedCommand{
		Argv:    []string{"sh", "-c", job.Impact.Command},
		Dir:     checkout.Dir,
		Env:     env,
		Cleanup: checkout.Cleanup,
	}, nil
}
