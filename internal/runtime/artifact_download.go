package runtime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// ArtifactDownloader is the optional Plane 2 + object-storage surface used to
// stage declared upstream dependency artifacts into the workspace before
// workload launch. *NodeClient implements it in production.
type ArtifactDownloader interface {
	PresignUpstreamArtifacts(ctx context.Context, attemptID string, fenceToken int64, req UpstreamArtifactRequest) ([]UpstreamArtifactDownload, error)
	FetchPresignedArtifact(ctx context.Context, url string, dst io.Writer) (int64, error)
}

// StagedUpstreamArtifact records one upstream artifact verified and staged
// inside the workspace before workload launch.
type StagedUpstreamArtifact struct {
	UpstreamJobID     string
	UpstreamAttemptID string
	ArtifactPath      string
	LocalPath         string
	SHA256            string
	SizeBytes         int64
}

func (p *jobImpactPreparer) resolveArtifactDownloader() ArtifactDownloader {
	if p.artifactDownloader != nil {
		return p.artifactDownloader
	}
	dl, _ := p.plane.(ArtifactDownloader)
	return dl
}

func hasDeclaredArtifactInputs(deps []domain.JobDependency) bool {
	for _, dep := range deps {
		if len(dep.ArtifactInputs) > 0 {
			return true
		}
	}
	return false
}

func (p *jobImpactPreparer) stageUpstreamArtifacts(ctx context.Context, attempt Attempt, job AttemptJob, workspaceDir string) ([]StagedUpstreamArtifact, error) {
	if !hasDeclaredArtifactInputs(job.DependsOn) {
		return nil, nil
	}
	failOnMissing := job.Impact.ArtifactFailurePolicy != domain.ArtifactFailurePolicyWarn
	dl := p.resolveArtifactDownloader()
	if dl == nil {
		if failOnMissing && hasRequiredArtifactInputs(job.DependsOn) {
			return nil, errors.New("runtime: upstream artifact downloader is not configured")
		}
		return nil, nil
	}
	rootDir, err := canonicalWorkspaceRoot(workspaceDir)
	if err != nil {
		return nil, err
	}
	var staged []StagedUpstreamArtifact
	for _, dep := range job.DependsOn {
		for _, input := range dep.ArtifactInputs {
			items, err := stageOneArtifactInput(ctx, dl, attempt, dep.JobID, input, rootDir, failOnMissing)
			if err != nil {
				if errors.Is(context.Cause(ctx), errImpactExecutionTimeout) {
					return nil, fmt.Errorf("%w during upstream artifact staging", errImpactExecutionTimeout)
				}
				return nil, err
			}
			staged = append(staged, items...)
		}
	}
	return staged, nil
}

func hasRequiredArtifactInputs(deps []domain.JobDependency) bool {
	for _, dep := range deps {
		for _, input := range dep.ArtifactInputs {
			if input.Required {
				return true
			}
		}
	}
	return false
}

func canonicalWorkspaceRoot(dir string) (string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", fmt.Errorf("runtime: resolve workspace root: %w", err)
	}
	real, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", fmt.Errorf("runtime: evaluate workspace root symlinks: %w", err)
	}
	return real, nil
}

func stageOneArtifactInput(ctx context.Context, dl ArtifactDownloader, attempt Attempt, upstreamJobID string, input domain.ArtifactInput, workspaceRoot string, failOnMissing bool) ([]StagedUpstreamArtifact, error) {
	downloads, err := dl.PresignUpstreamArtifacts(ctx, attempt.ID, attempt.FenceToken, UpstreamArtifactRequest{
		UpstreamJobID: upstreamJobID,
		ArtifactPath:  input.Path,
	})
	if err != nil {
		return nil, fmt.Errorf("runtime: presign upstream artifact %q from %s: %w", input.Path, upstreamJobID, err)
	}
	if len(downloads) == 0 {
		if input.Required && failOnMissing {
			return nil, fmt.Errorf("runtime: required upstream artifact %q from %s not found", input.Path, upstreamJobID)
		}
		return nil, nil
	}
	isMulti := len(downloads) > 1 || strings.ContainsAny(input.Path, "*?[") || strings.HasSuffix(input.Dest, "/")
	staged := make([]StagedUpstreamArtifact, 0, len(downloads))
	for _, item := range downloads {
		relDest, err := resolveArtifactDestRelative(input.Dest, item.ArtifactPath, isMulti)
		if err != nil {
			return nil, err
		}
		targetPath, err := safeWorkspaceDestination(workspaceRoot, relDest)
		if err != nil {
			return nil, err
		}
		actualSHA, n, err := downloadAndVerifyArtifact(ctx, dl, item.URL, item.SHA256, targetPath)
		if err != nil {
			return nil, fmt.Errorf("runtime: stage upstream artifact %q from %s: %w", item.ArtifactPath, upstreamJobID, err)
		}
		staged = append(staged, StagedUpstreamArtifact{
			UpstreamJobID:     item.UpstreamJobID,
			UpstreamAttemptID: item.UpstreamAttemptID,
			ArtifactPath:      item.ArtifactPath,
			LocalPath:         targetPath,
			SHA256:            actualSHA,
			SizeBytes:         n,
		})
	}
	return staged, nil
}

func resolveArtifactDestRelative(dest, artifactPath string, isMulti bool) (string, error) {
	if err := domain.ValidateArtifactDestPath(artifactPath); err != nil {
		return "", fmt.Errorf("runtime: invalid upstream artifact path %q: %w", artifactPath, err)
	}
	trimmedDest := strings.TrimSuffix(dest, "/")
	if trimmedDest == "" {
		return artifactPath, nil
	}
	if err := domain.ValidateArtifactDestPath(trimmedDest); err != nil {
		return "", fmt.Errorf("runtime: invalid artifact dest %q: %w", dest, err)
	}
	if isMulti {
		joined := path.Join(trimmedDest, artifactPath)
		if err := domain.ValidateArtifactDestPath(joined); err != nil {
			return "", fmt.Errorf("runtime: invalid joined artifact dest %q: %w", joined, err)
		}
		return joined, nil
	}
	return trimmedDest, nil
}

func safeWorkspaceDestination(workspaceRoot, relDest string) (string, error) {
	target := filepath.Join(workspaceRoot, filepath.FromSlash(relDest))
	rel, err := filepath.Rel(workspaceRoot, target)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", fmt.Errorf("runtime: artifact destination %q escapes workspace", relDest)
	}
	parent := filepath.Dir(target)
	if err := ensureNoSymlinkEscape(workspaceRoot, parent); err != nil {
		return "", err
	}
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return "", fmt.Errorf("runtime: create artifact destination dir: %w", err)
	}
	realParent, err := filepath.EvalSymlinks(parent)
	if err != nil {
		return "", fmt.Errorf("runtime: resolve artifact destination dir: %w", err)
	}
	relParent, err := filepath.Rel(workspaceRoot, realParent)
	if err != nil || relParent == ".." || strings.HasPrefix(relParent, ".."+string(filepath.Separator)) || filepath.IsAbs(relParent) {
		return "", fmt.Errorf("runtime: artifact destination %q escapes workspace via symlink", relDest)
	}
	if info, err := os.Lstat(target); err == nil && info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("runtime: artifact destination %q refuses to overwrite symlink", relDest)
	}
	return filepath.Join(realParent, filepath.Base(target)), nil
}

func ensureNoSymlinkEscape(workspaceRoot, dir string) error {
	rel, err := filepath.Rel(workspaceRoot, dir)
	if err != nil {
		return fmt.Errorf("runtime: artifact destination escapes workspace: %w", err)
	}
	if rel == "." {
		return nil
	}
	cur := workspaceRoot
	for seg := range strings.SplitSeq(rel, string(filepath.Separator)) {
		if seg == "" || seg == "." {
			continue
		}
		cur = filepath.Join(cur, seg)
		info, err := os.Lstat(cur)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("runtime: inspect artifact destination dir: %w", err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("runtime: artifact destination traverses symlink %q", seg)
		}
	}
	return nil
}

func downloadAndVerifyArtifact(ctx context.Context, dl ArtifactDownloader, rawURL, expectedSHA256, targetPath string) (string, int64, error) {
	tmpFile, err := os.CreateTemp(filepath.Dir(targetPath), ".chef-art-*")
	if err != nil {
		return "", 0, fmt.Errorf("create staging temp file: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()
	hasher := sha256.New()
	n, err := dl.FetchPresignedArtifact(ctx, rawURL, io.MultiWriter(tmpFile, hasher))
	closeErr := tmpFile.Close()
	if err != nil {
		return "", 0, err
	}
	if closeErr != nil {
		return "", 0, fmt.Errorf("close staging temp file: %w", closeErr)
	}
	actualSHA := hex.EncodeToString(hasher.Sum(nil))
	if expectedSHA256 != "" && actualSHA != expectedSHA256 {
		return "", 0, fmt.Errorf("sha256 mismatch: got %s, want %s", actualSHA, expectedSHA256)
	}
	if err := os.Rename(tmpPath, targetPath); err != nil {
		return "", 0, fmt.Errorf("commit staged artifact: %w", err)
	}
	cleanupTmp = false
	return actualSHA, n, nil
}

// CommitArtifactRequest mirrors POST /v1/node/attempts/{attId}/artifacts/commit.
type CommitArtifactRequest struct {
	ArtifactPath string `json:"artifact_path"`
	UploadID     string `json:"upload_id"`
}

// CommittedArtifact mirrors the response of POST /v1/node/attempts/{attId}/artifacts/commit.
type CommittedArtifact struct {
	ArtifactPath string    `json:"artifact_path"`
	SHA256       string    `json:"sha256,omitempty"`
	SizeBytes    int64     `json:"size_bytes,omitempty"`
	RecordedAt   time.Time `json:"recorded_at"`
}

type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

func measureArtifactUploadBody(ctx context.Context, body io.Reader, maxBytes int64) (io.Reader, string, int64, func(), error) {
	noop := func() {}
	if err := ctx.Err(); err != nil {
		return nil, "", 0, noop, fmt.Errorf("runtime: measure artifact body: %w", err)
	}
	if body == nil {
		sum := sha256.Sum256(nil)
		return bytes.NewReader(nil), hex.EncodeToString(sum[:]), 0, noop, nil
	}
	return spoolArtifactUploadBody(ctx, body, maxBytes)
}

func spoolArtifactUploadBody(ctx context.Context, body io.Reader, maxBytes int64) (io.Reader, string, int64, func(), error) {
	noop := func() {}
	tmp, err := os.CreateTemp("", "chef-artifact-upload-*")
	if err != nil {
		return nil, "", 0, noop, fmt.Errorf("runtime: create artifact upload spool: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}
	var src io.Reader = ctxReader{ctx: ctx, r: body}
	if maxBytes > 0 && maxBytes < math.MaxInt64 {
		src = io.LimitReader(src, maxBytes+1)
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(tmp, h), src)
	if err != nil {
		cleanup()
		return nil, "", 0, noop, fmt.Errorf("runtime: spool artifact body: %w", err)
	}
	if maxBytes > 0 && n > maxBytes {
		cleanup()
		return nil, "", 0, noop, fmt.Errorf("runtime: spool artifact body: %w (exceeds %d bytes)", errArtifactLimitExceeded, maxBytes)
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		cleanup()
		return nil, "", 0, noop, fmt.Errorf("runtime: rewind artifact upload spool: %w", err)
	}
	return tmp, hex.EncodeToString(h.Sum(nil)), n, cleanup, nil
}
