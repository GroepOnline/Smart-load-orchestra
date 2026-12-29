package runtime

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// ArtifactDirEnvVar is the workload environment variable carrying the absolute
// path of the fresh per-attempt artifact staging directory.
var ArtifactDirEnvVar = "CHEF_ARTIFACT_DIR"

// ArtifactUploader is the optional Plane 2 surface used to upload attempt
// artifacts via presigned PUT URLs. *NodeClient implements it in production.
type ArtifactUploader interface {
	UploadArtifact(ctx context.Context, attemptID string, fenceToken int64, artifactPath string, body io.Reader) error
}

// ArtifactConfig controls optional per-attempt artifact collection on the
// runner. When Dir is empty, explicit staging-dir creation is disabled, while
// derived jobs can still collect from workspace CHEF_ARTIFACT_DIR and
// declarative job.artifact_paths.
type ArtifactConfig struct {
	Dir            string
	MaxFiles       int
	MaxFileBytes   int64
	MaxBytes       int64
	MaxWalkEntries int
	UploadTimeout  time.Duration
}

func (c ArtifactConfig) enabled() bool {
	return c.Dir != ""
}

func (c ArtifactConfig) validate() error {
	return c.validateForMode(false)
}

func (c ArtifactConfig) hasLimits() bool {
	return c.MaxFiles > 0 || c.MaxFileBytes > 0 || c.MaxBytes > 0 || c.MaxWalkEntries > 0 || c.UploadTimeout > 0
}

func validateArtifactDirPath(dir string) error {
	for _, r := range dir {
		if r < 0x20 || r == 0x7f {
			return errors.New("runtime: artifact dir contains a control character")
		}
	}
	if !filepath.IsAbs(dir) {
		return errors.New("runtime: artifact dir must be an absolute path")
	}
	return nil
}

func (c ArtifactConfig) validateForMode(allowLimitsWithoutDir bool) error {
	if c.MaxFiles < 0 {
		return fmt.Errorf("runtime: artifact max files must be >= 0 (got %d)", c.MaxFiles)
	}
	if c.MaxFileBytes < 0 {
		return fmt.Errorf("runtime: artifact max file bytes must be >= 0 (got %d)", c.MaxFileBytes)
	}
	if c.MaxBytes < 0 {
		return fmt.Errorf("runtime: artifact max bytes must be >= 0 (got %d)", c.MaxBytes)
	}
	if c.MaxWalkEntries < 0 {
		return fmt.Errorf("runtime: artifact max walk entries must be >= 0 (got %d)", c.MaxWalkEntries)
	}
	if c.UploadTimeout < 0 {
		return fmt.Errorf("runtime: artifact upload timeout must be >= 0 (got %s)", c.UploadTimeout)
	}
	if !c.enabled() {
		if !allowLimitsWithoutDir && c.hasLimits() {
			return errors.New("runtime: artifact limits require artifact dir")
		}
		return nil
	}
	return validateArtifactDirPath(c.Dir)
}

func (r *AttemptRunner) prepareAttemptArtifacts(prepared *PreparedCommand) error {
	if !r.cfg.Artifacts.enabled() {
		return nil
	}
	if err := os.MkdirAll(r.cfg.Artifacts.Dir, 0o700); err != nil {
		_ = callCleanup(prepared.Cleanup)
		return fmt.Errorf("runtime: create artifact staging root: %w", err)
	}
	artifactDir, err := os.MkdirTemp(r.cfg.Artifacts.Dir, "attempt-*")
	if err != nil {
		_ = callCleanup(prepared.Cleanup)
		return fmt.Errorf("runtime: create per-attempt artifact dir: %w", err)
	}
	absDir, err := filepath.Abs(artifactDir)
	if err != nil {
		_ = removeAllWritable(artifactDir)
		_ = callCleanup(prepared.Cleanup)
		return fmt.Errorf("runtime: resolve per-attempt artifact dir: %w", err)
	}
	prepared.ArtifactDir = absDir
	prepared.Env = setEnvVar(prepared.Env, ArtifactDirEnvVar, absDir)
	prevCleanup := prepared.Cleanup
	prepared.Cleanup = func() error {
		return errors.Join(removeAllWritable(absDir), callCleanup(prevCleanup))
	}
	return nil
}

func callCleanup(fn func() error) error {
	if fn == nil {
		return nil
	}
	return fn()
}

func setEnvVar(env []string, key, value string) []string {
	base := env
	if base == nil {
		base = os.Environ()
	} else {
		base = append([]string(nil), base...)
	}
	prefix := key + "="
	entry := prefix + value
	for i, existing := range base {
		if strings.HasPrefix(existing, prefix) {
			base[i] = entry
			return base
		}
	}
	return append(base, entry)
}

type artifactUploadOutcome struct {
	uploaded    int
	skipped     int
	failed      int
	totalBytes  int64
	fenced      bool
	timedOut    bool
	cancelled   bool
	failAttempt bool
}

var errArtifactLimitExceeded = errors.New("runtime: artifact limit exceeded")

func isArtifactNotImplemented(err error) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && apiErr.Status == http.StatusNotImplemented
}

func (r *AttemptRunner) logArtifactLine(format string, args ...any) {
	r.logbuf.Append([]byte(fmt.Sprintf(format, args...)))
}

func (r *AttemptRunner) appendArtifactLogs(lines []string) {
	for _, line := range lines {
		r.logbuf.Append([]byte(line))
	}
}

// artifactUploadTimeout resolves the post-exit artifact collection and upload
// bound in priority order:
//  1. Explicit ArtifactConfig.UploadTimeout (CLI --artifact-upload-timeout-ms)
//  2. Class-C RuntimePolicy.ArtifactUploadTimeoutMs (configs/bootstrap/platform-policy.json)
//  3. Derived fallback bound: 4 * RunningLeaseTTLMs (overflow-guarded) when
//     neither explicit config nor policy limit was supplied.
func (r *AttemptRunner) artifactUploadTimeout() time.Duration {
	if r.cfg.Artifacts.UploadTimeout > 0 {
		return r.cfg.Artifacts.UploadTimeout
	}
	if r.cfg.Policy.ArtifactUploadTimeoutMs > 0 {
		return msDuration(r.cfg.Policy.ArtifactUploadTimeoutMs)
	}
	leaseTTL := msDuration(r.cfg.Policy.RunningLeaseTTLMs)
	if leaseTTL <= 0 || leaseTTL > math.MaxInt64/4 {
		return math.MaxInt64
	}
	return leaseTTL * 4
}

func (r *AttemptRunner) finishSupervisedExecution(ctx context.Context, attemptID string, fenceToken int64, prepared PreparedCommand, process *preparedProcess, supervisor *attemptLeaseSupervisor, result attemptWaitResult) (int, bool, error) {
	process.stdout.Flush()
	process.stderr.Flush()
	if result.cancelledByFence || supervisor.LeaseLost() {
		supervisor.Stop()
		return 125, false, nil
	}
	artifactOutcome := r.runArtifactUploadPhase(ctx, attemptID, fenceToken, prepared, supervisor)
	result = finalizeSupervisedWait(supervisor, result)
	if artifactOutcome.fenced || result.cancelledByFence || fenceFired(result.fenceEpoch) {
		return 125, false, nil
	}
	result.artifactFailed = artifactOutcome.failAttempt
	return r.completeCommandResult(ctx, attemptID, fenceToken, result, process.executorDigest, prepared.WallClockUsageStartedAt)
}

func (r *AttemptRunner) uploadAttemptArtifacts(ctx context.Context, attemptID string, fenceToken int64, artifactDir string, supervisor *attemptLeaseSupervisor) bool {
	if artifactDir == "" {
		return false
	}
	if supervisor.LeaseLost() {
		return true
	}
	outcome := r.runArtifactUploadPhase(ctx, attemptID, fenceToken, PreparedCommand{ArtifactDir: artifactDir}, supervisor)
	return outcome.fenced || supervisor.LeaseLost()
}

func (r *AttemptRunner) runArtifactUploadPhase(ctx context.Context, attemptID string, fenceToken int64, prepared PreparedCommand, supervisor *attemptLeaseSupervisor) artifactUploadOutcome {
	if prepared.ArtifactDir == "" && len(prepared.ArtifactPaths) == 0 {
		return artifactUploadOutcome{}
	}
	if supervisor.LeaseLost() {
		return artifactUploadOutcome{fenced: true}
	}

	leaseCtx, leaseCancel := supervisor.LeaseContext(ctx)
	defer leaseCancel()
	uploadTimeout := r.artifactUploadTimeout()
	uploadCtx, timeoutCancel := context.WithTimeout(leaseCtx, uploadTimeout)
	defer timeoutCancel()

	collector := newArtifactCollector(r.cfg.Artifacts.MaxWalkEntries)
	collector.collectConventionDir(uploadCtx, prepared.ArtifactDir)
	collector.collectDeclarativePaths(uploadCtx, prepared.Dir, prepared.ArtifactPaths)
	slices.SortFunc(collector.candidates, func(a, b artifactCandidate) int {
		return cmp.Compare(a.relPath, b.relPath)
	})

	outcome := artifactUploadOutcome{skipped: collector.skipped, timedOut: collector.timedOut}
	r.appendArtifactLogs(collector.logs)
	if supervisor.LeaseLost() {
		outcome.fenced = true
		return outcome
	}
	if outcome.timedOut || collector.aborted {
		if collector.aborted {
			outcome.failed++
			r.logArtifactLine("artifacts: collection aborted: %v", collector.abortErr)
		}
		r.finalizeArtifactUploadOutcome(&outcome, uploadTimeout, prepared.ArtifactFailurePolicy)
		return outcome
	}

	if len(collector.candidates) == 0 {
		r.handleEmptyArtifactCollection(&outcome, prepared.ArtifactFailurePolicy)
		return outcome
	}

	uploader, ok := r.node.(ArtifactUploader)
	if !ok {
		r.logArtifactLine("artifacts: node client does not support artifact uploads; skipping")
		outcome.failed = len(collector.candidates)
		outcome.failAttempt = prepared.ArtifactFailurePolicy == domain.ArtifactFailurePolicyFail
		r.logArtifactLine("artifacts: uploaded 0 file(s) (0 bytes), skipped %d, failed %d", outcome.skipped, outcome.failed)
		return outcome
	}

	r.uploadArtifactCandidates(uploadCtx, uploader, attemptID, fenceToken, collector.candidates, supervisor, &outcome)
	if outcome.fenced || supervisor.LeaseLost() {
		outcome.fenced = true
		return outcome
	}
	r.finalizeArtifactUploadOutcome(&outcome, uploadTimeout, prepared.ArtifactFailurePolicy)
	return outcome
}

func (r *AttemptRunner) handleEmptyArtifactCollection(outcome *artifactUploadOutcome, failurePolicy domain.ArtifactFailurePolicy) {
	if outcome.skipped > 0 {
		r.logArtifactLine("artifacts: uploaded 0 file(s) (0 bytes), skipped %d, failed 0", outcome.skipped)
		outcome.failAttempt = failurePolicy == domain.ArtifactFailurePolicyFail
		return
	}
	if failurePolicy == domain.ArtifactFailurePolicyFail {
		r.logArtifactLine("artifacts: collection found 0 matching files under artifact_failure_policy=fail")
		r.logArtifactLine("artifacts: uploaded 0 file(s) (0 bytes), skipped 0, failed 0")
		outcome.failAttempt = true
	}
}

func (r *AttemptRunner) finalizeArtifactUploadOutcome(outcome *artifactUploadOutcome, uploadTimeout time.Duration, failurePolicy domain.ArtifactFailurePolicy) {
	if outcome.timedOut {
		r.logArtifactLine("artifacts: upload timed out after %s; uploaded %d file(s) (%d bytes), skipped %d, failed %d",
			uploadTimeout, outcome.uploaded, outcome.totalBytes, outcome.skipped, outcome.failed)
	} else if outcome.uploaded > 0 || outcome.skipped > 0 || outcome.failed > 0 {
		r.logArtifactLine("artifacts: uploaded %d file(s) (%d bytes), skipped %d, failed %d",
			outcome.uploaded, outcome.totalBytes, outcome.skipped, outcome.failed)
	}
	if failurePolicy == domain.ArtifactFailurePolicyFail && (outcome.failed > 0 || outcome.skipped > 0 || outcome.timedOut) {
		outcome.failAttempt = true
	}
}

func (r *AttemptRunner) checkCandidateLimits(cand artifactCandidate, outcome *artifactUploadOutcome) (string, bool) {
	limits := r.cfg.Artifacts
	if limits.MaxFiles > 0 && outcome.uploaded >= limits.MaxFiles {
		return fmt.Sprintf("max files limit %d reached", limits.MaxFiles), false
	}
	if limits.MaxFileBytes > 0 && cand.size > limits.MaxFileBytes {
		return fmt.Sprintf("max single-file bytes limit %d exceeded (%d bytes)", limits.MaxFileBytes, cand.size), false
	}
	if limits.MaxBytes > 0 && outcome.totalBytes+cand.size > limits.MaxBytes {
		return fmt.Sprintf("max bytes limit %d exceeded (%d bytes)", limits.MaxBytes, cand.size), false
	}
	return "", true
}

func (r *AttemptRunner) uploadOneArtifact(ctx context.Context, uploader ArtifactUploader, attemptID string, fenceToken int64, cand artifactCandidate, currentTotalBytes int64) (int64, error) {
	root, err := os.OpenRoot(cand.rootDir)
	if err != nil {
		return 0, err
	}
	defer func() { _ = root.Close() }()

	f, err := root.Open(cand.relOS)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if !info.Mode().IsRegular() {
		return 0, errors.New("not a regular file")
	}
	size := info.Size()
	if r.cfg.Artifacts.MaxFileBytes > 0 && size > r.cfg.Artifacts.MaxFileBytes {
		return 0, fmt.Errorf("%w: file size %d exceeds max single-file bytes (%d)", errArtifactLimitExceeded, size, r.cfg.Artifacts.MaxFileBytes)
	}
	if r.cfg.Artifacts.MaxBytes > 0 && currentTotalBytes+size > r.cfg.Artifacts.MaxBytes {
		return 0, fmt.Errorf("%w: total upload size %d exceeds max bytes (%d)", errArtifactLimitExceeded, currentTotalBytes+size, r.cfg.Artifacts.MaxBytes)
	}
	var reader io.Reader = f
	if size >= 0 {
		reader = io.LimitReader(f, size)
	}
	if digestUploader, ok := uploader.(interface {
		UploadArtifactWithDigest(ctx context.Context, attemptID string, fenceToken int64, artifactPath, sha256Digest string, body io.Reader) error
	}); ok {
		h := sha256.New()
		if _, err := io.Copy(h, reader); err != nil {
			return 0, fmt.Errorf("hash artifact: %w", err)
		}
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return 0, fmt.Errorf("rewind artifact: %w", err)
		}
		reader = f
		if size >= 0 {
			reader = io.LimitReader(f, size)
		}
		if err := digestUploader.UploadArtifactWithDigest(ctx, attemptID, fenceToken, cand.relPath, hex.EncodeToString(h.Sum(nil)), reader); err != nil {
			return 0, err
		}
		return size, nil
	}
	if err := uploader.UploadArtifact(ctx, attemptID, fenceToken, cand.relPath, reader); err != nil {
		return 0, err
	}
	return size, nil
}

func (r *AttemptRunner) uploadArtifactCandidates(ctx context.Context, uploader ArtifactUploader, attemptID string, fenceToken int64, candidates []artifactCandidate, supervisor *attemptLeaseSupervisor, outcome *artifactUploadOutcome) {
	for i, cand := range candidates {
		if supervisor.LeaseLost() {
			outcome.fenced = true
			return
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			outcome.timedOut = true
			return
		}
		if ctx.Err() != nil {
			remaining := len(candidates) - i
			outcome.failed += remaining
			r.logArtifactLine("artifacts: aborted %q and %d remaining upload(s): %v", cand.relPath, remaining-1, ctx.Err())
			return
		}
		if supervisor.CancelRequested() {
			outcome.cancelled = true
			r.logArtifactLine("artifacts: cancellation requested; stopping remaining uploads")
			return
		}
		if reason, ok := r.checkCandidateLimits(cand, outcome); !ok {
			outcome.skipped++
			r.logArtifactLine("artifacts: skipped (%s): %s", reason, cand.relPath)
			continue
		}
		uploadedBytes, err := r.uploadOneArtifact(ctx, uploader, attemptID, fenceToken, cand, outcome.totalBytes)
		if err != nil {
			if r.handleCandidateUploadError(ctx, cand.relPath, len(candidates)-i-1, err, supervisor, outcome) {
				return
			}
			continue
		}
		outcome.uploaded++
		outcome.totalBytes += uploadedBytes
	}
}

func (r *AttemptRunner) handleCandidateUploadError(ctx context.Context, relPath string, remaining int, err error, supervisor *attemptLeaseSupervisor, outcome *artifactUploadOutcome) bool {
	if supervisor.LeaseLost() || leaseConflict(err) {
		outcome.fenced = true
		return true
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		outcome.failed++
		outcome.timedOut = true
		r.logArtifactLine("artifacts: upload timed out for %s: %v", relPath, err)
		return true
	}
	if ctx.Err() != nil {
		outcome.failed++
		r.logArtifactLine("artifacts: upload aborted for %s: %v", relPath, err)
		return true
	}
	if errors.Is(err, errArtifactLimitExceeded) {
		outcome.skipped++
		r.logArtifactLine("artifacts: skipped %q: %v", relPath, err)
		return false
	}
	if isArtifactNotImplemented(err) {
		outcome.failed++
		if remaining > 0 {
			outcome.skipped += remaining
		}
		r.logArtifactLine("artifacts: presign disabled on server (HTTP 501); skipping remaining uploads")
		return true
	}
	outcome.failed++
	r.logArtifactLine("artifacts: upload failed for %s: %v", relPath, err)
	return false
}
