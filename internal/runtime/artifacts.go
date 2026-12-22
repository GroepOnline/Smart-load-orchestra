package runtime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
)

// AttemptArtifactPlane is the optional Plane 2 surface used to upload attempt
// artifacts before attempt completion. *NodeClient implements it in production.
type AttemptArtifactPlane interface {
	UploadArtifact(ctx context.Context, attemptID string, fenceToken int64, artifactPath string, body io.Reader) error
}

// ArtifactUploadLimits carries Class-C artifact upload caps supplied by the
// runner operator. Zero means uncapped; negative values are rejected.
type ArtifactUploadLimits struct {
	MaxFiles      int64
	MaxFileBytes  int64
	MaxTotalBytes int64
}

func (l ArtifactUploadLimits) validate() error {
	if l.MaxFiles < 0 {
		return errors.New("runtime: artifact max files must be non-negative")
	}
	if l.MaxFileBytes < 0 {
		return errors.New("runtime: artifact max file bytes must be non-negative")
	}
	if l.MaxTotalBytes < 0 {
		return errors.New("runtime: artifact max total bytes must be non-negative")
	}
	return nil
}

type artifactCandidate struct {
	relPath  string
	fullPath string
	size     int64
}

type artifactCollector struct {
	seen       map[string]struct{}
	candidates []artifactCandidate
	skipped    int
	logs       []string
}

type artifactUploadOutcome struct {
	uploaded    int
	skipped     int
	failed      int
	totalBytes  int64
	fenced      bool
	failAttempt bool
}

func (c *artifactCollector) recordSkip(target, reason string) {
	c.skipped++
	c.logs = append(c.logs, fmt.Sprintf("[artifacts] skipped %q: %s", target, reason))
}

func (c *artifactCollector) addRegularFile(rootResolved, relSlash, fullPath string, info fs.FileInfo) {
	if err := storage.ValidateObjectPath(relSlash); err != nil {
		c.recordSkip(relSlash, fmt.Sprintf("invalid artifact path: %v", err))
		return
	}
	if !info.Mode().IsRegular() {
		c.recordSkip(relSlash, "not a regular file")
		return
	}
	if err := verifyNoSymlinkEscape(rootResolved, relSlash, fullPath); err != nil {
		c.recordSkip(relSlash, err.Error())
		return
	}
	if _, exists := c.seen[relSlash]; exists {
		return
	}
	c.seen[relSlash] = struct{}{}
	c.candidates = append(c.candidates, artifactCandidate{
		relPath:  relSlash,
		fullPath: fullPath,
		size:     info.Size(),
	})
}

func verifyNoSymlinkEscape(rootResolved, relSlash, fullPath string) error {
	cur := rootResolved
	for _, seg := range strings.Split(relSlash, "/") {
		cur = filepath.Join(cur, seg)
		linfo, err := os.Lstat(cur)
		if err != nil {
			return fmt.Errorf("stat path component: %v", err)
		}
		if linfo.Mode()&os.ModeSymlink != 0 {
			return errors.New("symlink is not allowed")
		}
	}
	resolved, err := filepath.EvalSymlinks(fullPath)
	if err != nil {
		return fmt.Errorf("resolve path: %v", err)
	}
	rel, err := filepath.Rel(rootResolved, resolved)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return errors.New("path escapes workspace root")
	}
	return nil
}

func resolveExistingRoot(dir string) (string, bool, error) {
	if strings.TrimSpace(dir) == "" {
		return "", false, nil
	}
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	if !info.IsDir() {
		return "", false, errors.New("not a directory")
	}
	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return "", false, err
	}
	return resolved, true, nil
}

func (c *artifactCollector) collectConventionDir(artifactDir string) {
	root, ok, err := resolveExistingRoot(artifactDir)
	if err != nil {
		c.recordSkip(artifactDir, fmt.Sprintf("artifact directory error: %v", err))
		return
	}
	if !ok {
		return
	}
	_ = filepath.WalkDir(root, func(walkPath string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			c.recordSkip(walkPath, walkErr.Error())
			return nil
		}
		if walkPath == root {
			return nil
		}
		rel, err := filepath.Rel(root, walkPath)
		if err != nil {
			c.recordSkip(walkPath, err.Error())
			return nil
		}
		relSlash := filepath.ToSlash(rel)
		if entry.Type()&os.ModeSymlink != 0 {
			c.recordSkip(relSlash, "symlink is not allowed")
			return nil
		}
		if entry.IsDir() {
			return nil
		}
		info, err := os.Lstat(walkPath)
		if err != nil {
			c.recordSkip(relSlash, err.Error())
			return nil
		}
		c.addRegularFile(root, relSlash, walkPath, info)
		return nil
	})
}

func validateDeclarativePattern(pattern string) error {
	if strings.TrimSpace(pattern) == "" {
		return errors.New("empty artifact path pattern")
	}
	if strings.HasPrefix(pattern, "/") || strings.ContainsRune(pattern, '\\') {
		return errors.New("artifact path must be slash-separated and workspace-relative")
	}
	for i := range len(pattern) {
		if ch := pattern[i]; ch < 0x20 || ch == 0x7f {
			return fmt.Errorf("artifact path contains control character 0x%02x", ch)
		}
	}
	for _, seg := range strings.Split(pattern, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("artifact path contains forbidden segment %q", seg)
		}
		if _, err := path.Match(seg, "x"); err != nil {
			return fmt.Errorf("invalid glob segment %q: %v", seg, err)
		}
	}
	return nil
}

func matchGlobSegments(patSegs, pathSegs []string) bool {
	if len(patSegs) == 0 {
		return len(pathSegs) == 0
	}
	if patSegs[0] == "**" {
		if matchGlobSegments(patSegs[1:], pathSegs) {
			return true
		}
		return len(pathSegs) > 0 && matchGlobSegments(patSegs, pathSegs[1:])
	}
	if len(pathSegs) == 0 {
		return false
	}
	ok, err := path.Match(patSegs[0], pathSegs[0])
	if err != nil || !ok {
		return false
	}
	return matchGlobSegments(patSegs[1:], pathSegs[1:])
}

func matchesAnyPattern(relSlash string, patterns [][]string) bool {
	pathSegs := strings.Split(relSlash, "/")
	for _, pat := range patterns {
		if matchGlobSegments(pat, pathSegs) {
			return true
		}
	}
	return false
}

func (c *artifactCollector) walkDeclarativeEntry(root, walkPath string, entry fs.DirEntry, walkErr error, patterns [][]string) error {
	if walkErr != nil {
		c.recordSkip(walkPath, walkErr.Error())
		return nil
	}
	if walkPath == root {
		return nil
	}
	rel, err := filepath.Rel(root, walkPath)
	if err != nil {
		return nil
	}
	relSlash := filepath.ToSlash(rel)
	if entry.Type()&os.ModeSymlink != 0 {
		if matchesAnyPattern(relSlash, patterns) {
			c.recordSkip(relSlash, "symlink is not allowed")
		}
		return nil
	}
	if entry.IsDir() {
		if entry.Name() == ".git" {
			return filepath.SkipDir
		}
		return nil
	}
	if !matchesAnyPattern(relSlash, patterns) {
		return nil
	}
	info, err := os.Lstat(walkPath)
	if err != nil {
		c.recordSkip(relSlash, err.Error())
		return nil
	}
	c.addRegularFile(root, relSlash, walkPath, info)
	return nil
}

func (c *artifactCollector) collectDeclarativePaths(workDir string, rawPatterns []string) {
	if len(rawPatterns) == 0 {
		return
	}
	validPatterns := make([][]string, 0, len(rawPatterns))
	for _, pat := range rawPatterns {
		if err := validateDeclarativePattern(pat); err != nil {
			c.recordSkip(pat, err.Error())
			continue
		}
		validPatterns = append(validPatterns, strings.Split(pat, "/"))
	}
	if len(validPatterns) == 0 {
		return
	}
	root, ok, err := resolveExistingRoot(workDir)
	if err != nil {
		c.recordSkip(workDir, fmt.Sprintf("workspace error: %v", err))
		return
	}
	if !ok {
		return
	}
	_ = filepath.WalkDir(root, func(walkPath string, entry fs.DirEntry, walkErr error) error {
		return c.walkDeclarativeEntry(root, walkPath, entry, walkErr, validPatterns)
	})
}

func isPresignNotImplemented(err error) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && apiErr.Status == http.StatusNotImplemented
}

func (r *AttemptRunner) appendArtifactLogs(lines []string) {
	for _, line := range lines {
		r.logbuf.Append([]byte(line))
	}
}

func (r *AttemptRunner) finishSupervisedExecution(ctx context.Context, attemptID string, fenceToken int64, prepared PreparedCommand, process *preparedProcess, supervisor *attemptLeaseSupervisor, result attemptWaitResult) (int, error) {
	process.stdout.Flush()
	process.stderr.Flush()
	if result.cancelledByFence || supervisor.LeaseLost() {
		supervisor.Stop()
		return 125, nil
	}
	artifactOutcome := r.runArtifactUploadPhase(ctx, attemptID, fenceToken, prepared, supervisor)
	result = finalizeSupervisedWait(supervisor, result)
	if artifactOutcome.fenced || result.cancelledByFence || fenceFired(result.fenceEpoch) {
		return 125, nil
	}
	result.artifactFailed = artifactOutcome.failAttempt
	return r.completeCommandResult(ctx, attemptID, fenceToken, result, process.executorDigest, prepared.WallClockUsageStartedAt)
}

func (r *AttemptRunner) runArtifactUploadPhase(ctx context.Context, attemptID string, fenceToken int64, prepared PreparedCommand, supervisor *attemptLeaseSupervisor) artifactUploadOutcome {
	if prepared.ArtifactDir == "" && len(prepared.ArtifactPaths) == 0 {
		return artifactUploadOutcome{}
	}
	collector := &artifactCollector{seen: map[string]struct{}{}}
	collector.collectConventionDir(prepared.ArtifactDir)
	collector.collectDeclarativePaths(prepared.Dir, prepared.ArtifactPaths)
	sort.Slice(collector.candidates, func(i, j int) bool {
		return collector.candidates[i].relPath < collector.candidates[j].relPath
	})

	outcome := artifactUploadOutcome{skipped: collector.skipped}
	r.appendArtifactLogs(collector.logs)

	if len(collector.candidates) == 0 {
		if outcome.skipped > 0 {
			r.logbuf.Append([]byte(fmt.Sprintf("[artifacts] uploaded=0 skipped=%d failed=0 bytes=0", outcome.skipped)))
			outcome.failAttempt = prepared.ArtifactFailurePolicy == domain.ArtifactFailurePolicyFail
		}
		return outcome
	}

	uploader, ok := r.node.(AttemptArtifactPlane)
	if !ok {
		r.logbuf.Append([]byte("[artifacts] warning: node client does not support artifact uploads"))
		outcome.failed = len(collector.candidates)
		outcome.failAttempt = prepared.ArtifactFailurePolicy == domain.ArtifactFailurePolicyFail
		r.logbuf.Append([]byte(fmt.Sprintf("[artifacts] uploaded=0 skipped=%d failed=%d bytes=0", outcome.skipped, outcome.failed)))
		return outcome
	}

	uploadCtx, uploadCancel := supervisor.LeaseContext(ctx)
	defer uploadCancel()

	r.uploadArtifactCandidates(uploadCtx, uploader, attemptID, fenceToken, collector.candidates, supervisor, &outcome)
	if outcome.fenced {
		return outcome
	}
	r.logbuf.Append([]byte(fmt.Sprintf("[artifacts] uploaded=%d skipped=%d failed=%d bytes=%d", outcome.uploaded, outcome.skipped, outcome.failed, outcome.totalBytes)))
	if prepared.ArtifactFailurePolicy == domain.ArtifactFailurePolicyFail && (outcome.failed > 0 || outcome.skipped > 0) {
		outcome.failAttempt = true
	}
	return outcome
}

func (r *AttemptRunner) checkCandidateLimits(cand artifactCandidate, outcome *artifactUploadOutcome) (string, bool) {
	limits := r.cfg.ArtifactLimits
	if limits.MaxFiles > 0 && int64(outcome.uploaded) >= limits.MaxFiles {
		return fmt.Sprintf("exceeds max artifact file count (%d)", limits.MaxFiles), false
	}
	if limits.MaxFileBytes > 0 && cand.size > limits.MaxFileBytes {
		return fmt.Sprintf("file size %d exceeds max single-file bytes (%d)", cand.size, limits.MaxFileBytes), false
	}
	if limits.MaxTotalBytes > 0 && outcome.totalBytes+cand.size > limits.MaxTotalBytes {
		return fmt.Sprintf("total upload size %d exceeds max total bytes (%d)", outcome.totalBytes+cand.size, limits.MaxTotalBytes), false
	}
	return "", true
}

func (r *AttemptRunner) uploadOneArtifact(ctx context.Context, uploader AttemptArtifactPlane, attemptID string, fenceToken int64, cand artifactCandidate) (int64, error) {
	f, err := os.Open(cand.fullPath)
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
	if r.cfg.ArtifactLimits.MaxFileBytes > 0 && size > r.cfg.ArtifactLimits.MaxFileBytes {
		return 0, fmt.Errorf("file size %d exceeds max single-file bytes (%d)", size, r.cfg.ArtifactLimits.MaxFileBytes)
	}
	var reader io.Reader = f
	if size >= 0 {
		reader = io.LimitReader(f, size)
	}
	if err := uploader.UploadArtifact(ctx, attemptID, fenceToken, cand.relPath, reader); err != nil {
		return 0, err
	}
	return size, nil
}

func (r *AttemptRunner) uploadArtifactCandidates(ctx context.Context, uploader AttemptArtifactPlane, attemptID string, fenceToken int64, candidates []artifactCandidate, supervisor *attemptLeaseSupervisor, outcome *artifactUploadOutcome) {
	for _, cand := range candidates {
		if supervisor.LeaseLost() || ctx.Err() != nil {
			if supervisor.LeaseLost() {
				outcome.fenced = true
				return
			}
			outcome.failed++
			r.logbuf.Append([]byte(fmt.Sprintf("[artifacts] failed %q: %v", cand.relPath, ctx.Err())))
			return
		}
		if reason, ok := r.checkCandidateLimits(cand, outcome); !ok {
			outcome.skipped++
			r.logbuf.Append([]byte(fmt.Sprintf("[artifacts] skipped %q: %s", cand.relPath, reason)))
			continue
		}
		size, err := r.uploadOneArtifact(ctx, uploader, attemptID, fenceToken, cand)
		if err != nil {
			if supervisor.LeaseLost() || leaseConflict(err) {
				outcome.fenced = true
				return
			}
			if isPresignNotImplemented(err) {
				outcome.failed++
				r.logbuf.Append([]byte("[artifacts] warning: control plane artifact presigning is not configured (HTTP 501); skipping remaining uploads"))
				return
			}
			outcome.failed++
			r.logbuf.Append([]byte(fmt.Sprintf("[artifacts] failed %q: %v", cand.relPath, err)))
			continue
		}
		outcome.uploaded++
		outcome.totalBytes += size
	}
}
