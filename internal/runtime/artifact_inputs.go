package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// DownloadedArtifact is one upstream artifact payload fetched via a
// lease-fenced read-only presigned download URL.
type DownloadedArtifact struct {
	ArtifactPath string
	Data         []byte
	SHA256       string
}

// ArtifactDownloader is the optional Plane 2 surface used during job
// preparation to fetch upstream artifacts declared in Job.DependsOn.
// *NodeClient implements it in production.
type ArtifactDownloader interface {
	DownloadUpstreamArtifacts(ctx context.Context, attemptID string, fenceToken int64, upstreamJobID, upstreamPath string) ([]DownloadedArtifact, error)
}

// PreparedArtifactInput records one declared upstream artifact binding staged
// into the workspace before workload launch.
type PreparedArtifactInput struct {
	UpstreamJobID string
	UpstreamPath  string
	DestPath      string
	Required      bool
	StagedPaths   []string
}

func (p *jobImpactPreparer) resolveArtifactDownloader() ArtifactDownloader {
	if p.artifactDownloader != nil {
		return p.artifactDownloader
	}
	if dl, ok := p.plane.(ArtifactDownloader); ok {
		return dl
	}
	return nil
}

func (p *jobImpactPreparer) stageArtifactInputs(ctx context.Context, attempt Attempt, job AttemptJob, workspaceDir string) ([]PreparedArtifactInput, error) {
	bindings := collectDependencyArtifactInputs(job.DependsOn)
	if len(bindings) == 0 {
		return nil, nil
	}
	downloader := p.resolveArtifactDownloader()
	policy := job.Impact.ArtifactFailurePolicy
	if downloader == nil {
		for _, b := range bindings {
			if b.input.Required && policy == domain.ArtifactFailurePolicyFail {
				return nil, fmt.Errorf("runtime: artifact downloader is not configured for required input %q from %q", b.input.UpstreamPath, b.upstreamJobID)
			}
		}
		return nil, nil
	}
	root, err := os.OpenRoot(workspaceDir)
	if err != nil {
		return nil, fmt.Errorf("runtime: open workspace root for artifact staging: %w", err)
	}
	defer func() { _ = root.Close() }()

	staged := make([]PreparedArtifactInput, 0, len(bindings))
	for _, b := range bindings {
		item, err := stageOneArtifactInput(ctx, downloader, root, attempt, b.upstreamJobID, b.input, policy)
		if err != nil {
			return nil, err
		}
		staged = append(staged, item)
	}
	return staged, nil
}

type depArtifactBinding struct {
	upstreamJobID string
	input         domain.ArtifactInput
}

func collectDependencyArtifactInputs(deps []domain.JobDependency) []depArtifactBinding {
	var out []depArtifactBinding
	for _, dep := range deps {
		for _, inp := range dep.ArtifactInputs {
			out = append(out, depArtifactBinding{
				upstreamJobID: dep.JobID,
				input:         inp,
			})
		}
	}
	return out
}

func stageOneArtifactInput(ctx context.Context, downloader ArtifactDownloader, root *os.Root, attempt Attempt, upstreamJobID string, inp domain.ArtifactInput, policy domain.ArtifactFailurePolicy) (PreparedArtifactInput, error) {
	if err := domain.ValidateArtifactInput(inp); err != nil {
		return PreparedArtifactInput{}, fmt.Errorf("runtime: invalid artifact input for %q: %w", upstreamJobID, err)
	}
	res := PreparedArtifactInput{
		UpstreamJobID: upstreamJobID,
		UpstreamPath:  inp.UpstreamPath,
		DestPath:      inp.DestPath,
		Required:      inp.Required,
	}
	downloaded, err := downloader.DownloadUpstreamArtifacts(ctx, attempt.ID, attempt.FenceToken, upstreamJobID, inp.UpstreamPath)
	if err != nil {
		if errors.Is(context.Cause(ctx), errImpactExecutionTimeout) {
			return res, fmt.Errorf("%w during upstream artifact staging", errImpactExecutionTimeout)
		}
		if inp.Required && policy == domain.ArtifactFailurePolicyFail {
			return res, fmt.Errorf("runtime: download required upstream artifact %q from %q: %w", inp.UpstreamPath, upstreamJobID, err)
		}
		return res, nil
	}
	if len(downloaded) == 0 {
		if inp.Required && policy == domain.ArtifactFailurePolicyFail {
			return res, fmt.Errorf("runtime: required upstream artifact %q from %q not found under artifact_failure_policy=fail", inp.UpstreamPath, upstreamJobID)
		}
		return res, nil
	}
	isSingleFile := len(downloaded) == 1 && !strings.ContainsAny(inp.UpstreamPath, "*?[") && !strings.HasSuffix(inp.DestPath, "/")
	for _, art := range downloaded {
		if err := verifyDownloadedArtifactDigest(art); err != nil {
			return res, err
		}
		relDest, err := resolveStagedDestPath(inp.DestPath, art.ArtifactPath, isSingleFile)
		if err != nil {
			return res, err
		}
		if err := writeStagedArtifactFile(root, relDest, art.Data); err != nil {
			return res, err
		}
		res.StagedPaths = append(res.StagedPaths, relDest)
	}
	return res, nil
}

func verifyDownloadedArtifactDigest(art DownloadedArtifact) error {
	if art.SHA256 == "" {
		return nil
	}
	if !domain.ValidSHA256Digest("sha256:" + art.SHA256) {
		return fmt.Errorf("runtime: upstream artifact %q carries invalid sha256 digest %q", art.ArtifactPath, art.SHA256)
	}
	sum := sha256.Sum256(art.Data)
	actual := hex.EncodeToString(sum[:])
	if actual != art.SHA256 {
		return fmt.Errorf("runtime: upstream artifact %q sha256 mismatch: got %s want %s", art.ArtifactPath, actual, art.SHA256)
	}
	return nil
}

func resolveStagedDestPath(destPath, artifactPath string, singleFile bool) (string, error) {
	cleanDest := strings.TrimSuffix(destPath, "/")
	if singleFile {
		return cleanDest, nil
	}
	base := path.Base(artifactPath)
	if base == "" || base == "." || base == "/" || base == ".." {
		return "", fmt.Errorf("runtime: invalid upstream artifact path %q", artifactPath)
	}
	combined := path.Join(cleanDest, base)
	if err := domain.ValidateArtifactPathPattern(combined); err != nil {
		return "", fmt.Errorf("runtime: invalid staged destination %q: %w", combined, err)
	}
	return combined, nil
}

func writeStagedArtifactFile(root *os.Root, relSlashPath string, data []byte) error {
	relOS := filepath.FromSlash(relSlashPath)
	dir := filepath.Dir(relOS)
	if dir != "." && dir != "" {
		if err := mkdirAllInRoot(root, dir); err != nil {
			return fmt.Errorf("runtime: create staged artifact directory %q: %w", relSlashPath, err)
		}
	}
	f, err := root.OpenFile(relOS, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("runtime: write staged artifact %q: %w", relSlashPath, err)
	}
	_, writeErr := f.Write(data)
	closeErr := f.Close()
	if writeErr != nil {
		return fmt.Errorf("runtime: write staged artifact %q: %w", relSlashPath, writeErr)
	}
	if closeErr != nil {
		return fmt.Errorf("runtime: close staged artifact %q: %w", relSlashPath, closeErr)
	}
	return nil
}

func mkdirAllInRoot(root *os.Root, relDir string) error {
	parts := strings.Split(filepath.ToSlash(relDir), "/")
	cur := ""
	for _, part := range parts {
		if part == "" || part == "." {
			continue
		}
		if cur == "" {
			cur = part
		} else {
			cur = filepath.Join(cur, part)
		}
		err := root.Mkdir(cur, 0o700)
		if err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
	}
	return nil
}
