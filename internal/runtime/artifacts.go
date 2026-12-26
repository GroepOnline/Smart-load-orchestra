package runtime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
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
// runner. When Dir is empty, artifact collection is disabled with zero extra
// filesystem or network overhead.
type ArtifactConfig struct {
	Dir           string
	MaxFiles      int
	MaxBytes      int64
	UploadTimeout time.Duration
}

func (c ArtifactConfig) enabled() bool {
	return c.Dir != ""
}

func (c ArtifactConfig) validate() error {
	if c.MaxFiles < 0 {
		return fmt.Errorf("runtime: artifact max files must be >= 0 (got %d)", c.MaxFiles)
	}
	if c.MaxBytes < 0 {
		return fmt.Errorf("runtime: artifact max bytes must be >= 0 (got %d)", c.MaxBytes)
	}
	if c.UploadTimeout < 0 {
		return fmt.Errorf("runtime: artifact upload timeout must be >= 0 (got %s)", c.UploadTimeout)
	}
	if !c.enabled() {
		if c.MaxFiles > 0 || c.MaxBytes > 0 || c.UploadTimeout > 0 {
			return errors.New("runtime: artifact limits require artifact dir")
		}
		return nil
	}
	for _, r := range c.Dir {
		if r < 0x20 || r == 0x7f {
			return errors.New("runtime: artifact dir contains a control character")
		}
	}
	if !filepath.IsAbs(c.Dir) {
		return errors.New("runtime: artifact dir must be an absolute path")
	}
	return nil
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
		_ = os.RemoveAll(artifactDir)
		_ = callCleanup(prepared.Cleanup)
		return fmt.Errorf("runtime: resolve per-attempt artifact dir: %w", err)
	}
	prepared.ArtifactDir = absDir
	prepared.Env = setEnvVar(prepared.Env, ArtifactDirEnvVar, absDir)
	prevCleanup := prepared.Cleanup
	prepared.Cleanup = func() error {
		return errors.Join(os.RemoveAll(absDir), callCleanup(prevCleanup))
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

var (
	errArtifactUploadFenced    = errors.New("runtime: artifact upload fenced")
	errArtifactUploadDisabled  = errors.New("runtime: artifact upload disabled")
	errArtifactUploadTimedOut  = errors.New("runtime: artifact upload timed out")
	errArtifactUploadCancelled = errors.New("runtime: artifact upload cancelled")
)

type artifactUploadState struct {
	runner        *AttemptRunner
	uploader      ArtifactUploader
	root          *os.Root
	dir           string
	attemptID     string
	fenceToken    int64
	supervisor    *attemptLeaseSupervisor
	uploadCtx     context.Context
	uploadTimeout time.Duration
	uploaded      int
	bytes         int64
	skipped       int
	failed        int
	timedOut      bool
	cancelled     bool
}

func (r *AttemptRunner) logArtifactLine(format string, args ...any) {
	r.logbuf.Append([]byte(fmt.Sprintf(format, args...)))
}

func (r *AttemptRunner) artifactUploadTimeout() time.Duration {
	if r.cfg.Artifacts.UploadTimeout > 0 {
		return r.cfg.Artifacts.UploadTimeout
	}
	ttl := msDuration(r.cfg.Policy.RunningLeaseTTLMs)
	if ttl > math.MaxInt64/4 {
		return math.MaxInt64
	}
	return ttl * 4
}

func (r *AttemptRunner) finishSupervisedExecution(ctx context.Context, attemptID string, fenceToken int64, prepared PreparedCommand, process *preparedProcess, supervisor *attemptLeaseSupervisor, result attemptWaitResult) (int, error) {
	process.stdout.Flush()
	process.stderr.Flush()
	if result.cancelledByFence || supervisor.LeaseLost() {
		supervisor.Stop()
		return 125, nil
	}
	fencedDuringUpload := false
	if prepared.ArtifactDir != "" {
		fencedDuringUpload = r.uploadAttemptArtifactsSupervised(ctx, attemptID, fenceToken, prepared.ArtifactDir, supervisor)
	}
	result = finalizeSupervisedWait(supervisor, result)
	if fencedDuringUpload || result.cancelledByFence || fenceFired(result.fenceEpoch) {
		return 125, nil
	}
	return r.completeCommandResult(ctx, attemptID, fenceToken, result, process.executorDigest, prepared.WallClockUsageStartedAt)
}

func (r *AttemptRunner) uploadAttemptArtifacts(ctx context.Context, attemptID string, fenceToken int64, artifactDir string, fenceEpoch <-chan struct{}) bool {
	if artifactDir == "" {
		return false
	}
	if fenceFired(fenceEpoch) {
		return true
	}
	supervisor := &attemptLeaseSupervisor{
		leaseLostCh:       make(chan struct{}),
		cancelRequestedCh: make(chan struct{}),
		state:             leaseSupervisorState{fenceEpoch: fenceEpoch},
	}
	return r.uploadAttemptArtifactsSupervised(ctx, attemptID, fenceToken, artifactDir, supervisor)
}

func (r *AttemptRunner) uploadAttemptArtifactsSupervised(ctx context.Context, attemptID string, fenceToken int64, artifactDir string, supervisor *attemptLeaseSupervisor) bool {
	if artifactDir == "" {
		return false
	}
	if supervisor.LeaseLost() {
		return true
	}
	uploader, ok := r.node.(ArtifactUploader)
	if !ok {
		r.logArtifactLine("artifacts: node client does not support artifact uploads; skipping")
		return false
	}
	root, err := os.OpenRoot(artifactDir)
	if err != nil {
		r.logArtifactLine("artifacts: open artifact dir failed: %v", err)
		return false
	}
	defer func() { _ = root.Close() }()

	leaseCtx, leaseCancel := supervisor.LeaseContext(ctx)
	defer leaseCancel()
	uploadTimeout := r.artifactUploadTimeout()
	uploadCtx, timeoutCancel := context.WithTimeout(leaseCtx, uploadTimeout)
	defer timeoutCancel()

	state := &artifactUploadState{
		runner:        r,
		uploader:      uploader,
		root:          root,
		dir:           artifactDir,
		attemptID:     attemptID,
		fenceToken:    fenceToken,
		supervisor:    supervisor,
		uploadCtx:     uploadCtx,
		uploadTimeout: uploadTimeout,
	}
	walkErr := filepath.WalkDir(artifactDir, state.visitEntry)
	if errors.Is(walkErr, errArtifactUploadFenced) || supervisor.LeaseLost() {
		return true
	}
	state.logOutcome(walkErr)
	return false
}

func (s *artifactUploadState) logOutcome(walkErr error) {
	if errors.Is(walkErr, errArtifactUploadTimedOut) || s.timedOut {
		s.runner.logArtifactLine("artifacts: upload timeout (%s) reached; uploaded %d file(s) (%d bytes), skipped %d, failed %d",
			s.uploadTimeout, s.uploaded, s.bytes, s.skipped, s.failed)
		return
	}
	if errors.Is(walkErr, errArtifactUploadCancelled) || s.cancelled {
		s.runner.logArtifactLine("artifacts: cancellation requested during upload; uploaded %d file(s) (%d bytes), skipped %d, failed %d",
			s.uploaded, s.bytes, s.skipped, s.failed)
		return
	}
	if walkErr != nil && !errors.Is(walkErr, errArtifactUploadDisabled) {
		s.runner.logArtifactLine("artifacts: walk failed: %v", walkErr)
	}
	if s.uploaded > 0 || s.skipped > 0 || s.failed > 0 {
		s.runner.logArtifactLine("artifacts: uploaded %d file(s) (%d bytes), skipped %d, failed %d",
			s.uploaded, s.bytes, s.skipped, s.failed)
	}
}

func (s *artifactUploadState) checkContinue() error {
	if s.supervisor.LeaseLost() {
		return errArtifactUploadFenced
	}
	if err := s.uploadCtx.Err(); err != nil {
		if s.supervisor.LeaseLost() {
			return errArtifactUploadFenced
		}
		if errors.Is(err, context.DeadlineExceeded) {
			s.timedOut = true
			return errArtifactUploadTimedOut
		}
		return err
	}
	if s.supervisor.CancelRequested() {
		s.cancelled = true
		return errArtifactUploadCancelled
	}
	return nil
}

func (s *artifactUploadState) visitEntry(path string, entry fs.DirEntry, walkErr error) error {
	if s.supervisor.LeaseLost() {
		return errArtifactUploadFenced
	}
	if walkErr != nil {
		s.failed++
		s.runner.logArtifactLine("artifacts: error inspecting %s: %v", path, walkErr)
		return nil
	}
	if path == s.dir {
		return nil
	}
	if err := s.checkContinue(); err != nil {
		return err
	}
	rel, err := filepath.Rel(s.dir, path)
	if err != nil {
		s.skipped++
		s.runner.logArtifactLine("artifacts: skipped (relative path error): %s: %v", path, err)
		return nil
	}
	artifactPath := filepath.ToSlash(rel)
	if entry.Type()&os.ModeSymlink != 0 {
		s.skipped++
		s.runner.logArtifactLine("artifacts: skipped (symlink): %s", artifactPath)
		return nil
	}
	if entry.IsDir() {
		return nil
	}
	if !entry.Type().IsRegular() {
		s.skipped++
		s.runner.logArtifactLine("artifacts: skipped (not a regular file): %s", artifactPath)
		return nil
	}
	if err := storage.ValidateObjectPath(artifactPath); err != nil {
		s.skipped++
		s.runner.logArtifactLine("artifacts: skipped (invalid path): %s: %v", artifactPath, err)
		return nil
	}
	return s.uploadRegularFile(rel, artifactPath)
}

func (s *artifactUploadState) uploadRegularFile(rel, artifactPath string) error {
	cfg := s.runner.cfg.Artifacts
	if cfg.MaxFiles > 0 && s.uploaded >= cfg.MaxFiles {
		s.skipped++
		s.runner.logArtifactLine("artifacts: skipped (max files limit %d reached): %s", cfg.MaxFiles, artifactPath)
		return nil
	}
	f, err := s.root.Open(rel)
	if err != nil {
		s.skipped++
		s.runner.logArtifactLine("artifacts: skipped (open failed): %s: %v", artifactPath, err)
		return nil
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		s.skipped++
		s.runner.logArtifactLine("artifacts: skipped (not a regular file): %s", artifactPath)
		return nil
	}
	size := info.Size()
	if cfg.MaxBytes > 0 && s.bytes+size > cfg.MaxBytes {
		s.skipped++
		s.runner.logArtifactLine("artifacts: skipped (max bytes limit %d exceeded): %s (%d bytes)", cfg.MaxBytes, artifactPath, size)
		return nil
	}
	if err := s.uploader.UploadArtifact(s.uploadCtx, s.attemptID, s.fenceToken, artifactPath, io.LimitReader(f, size)); err != nil {
		return s.handleUploadError(artifactPath, err)
	}
	s.uploaded++
	s.bytes += size
	return nil
}

func (s *artifactUploadState) handleUploadError(artifactPath string, err error) error {
	if s.supervisor.LeaseLost() || leaseConflict(err) {
		return errArtifactUploadFenced
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(s.uploadCtx.Err(), context.DeadlineExceeded) {
		s.failed++
		s.timedOut = true
		s.runner.logArtifactLine("artifacts: upload timed out after %s during %s; stopping remaining uploads", s.uploadTimeout, artifactPath)
		return errArtifactUploadTimedOut
	}
	if isArtifactNotImplemented(err) {
		s.failed++
		s.runner.logArtifactLine("artifacts: presign disabled on server (HTTP 501); skipping remaining uploads")
		return errArtifactUploadDisabled
	}
	s.failed++
	s.runner.logArtifactLine("artifacts: upload failed for %s: %v", artifactPath, err)
	return nil
}

func isArtifactNotImplemented(err error) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && apiErr.Status == http.StatusNotImplemented
}
