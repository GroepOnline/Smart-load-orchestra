package nodeapi

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi"
)

// UpstreamArtifactDownload carries one lease-fenced read-only presigned
// download URL and optional recorded SHA-256 digest for an upstream artifact.
type UpstreamArtifactDownload struct {
	ArtifactPath string    `json:"artifact_path"`
	URL          string    `json:"url"`
	ExpiresAt    time.Time `json:"expires_at"`
	SHA256       string    `json:"sha256,omitempty"`
}

// UpstreamArtifactDownloads is the Plane 2 response for
// GET /v1/node/attempts/{attId}/upstream-artifacts.
type UpstreamArtifactDownloads struct {
	UpstreamJobID     string                     `json:"upstream_job_id"`
	UpstreamAttemptID string                     `json:"upstream_attempt_id"`
	Artifacts         []UpstreamArtifactDownload `json:"artifacts"`
}

type latestAttemptIDReader interface {
	LatestJobAttemptID(ctx context.Context, jobID string) (string, bool, error)
}

// ListUpstreamArtifactDownloads mints lease-fenced read-only presigned GET
// URLs for artifacts uploaded by a direct upstream job's latest attempt within
// the same tenant.
func (s *Service) ListUpstreamArtifactDownloads(ctx context.Context, sysID, attemptID string, fence int64, upstreamJobID, pattern string) (UpstreamArtifactDownloads, error) {
	var zero UpstreamArtifactDownloads
	if s.deps.DownloadPresigner == nil {
		return zero, ErrNotImplemented
	}
	if err := validateUpstreamArtifactQuery(attemptID, upstreamJobID, pattern); err != nil {
		return zero, err
	}
	sys, err := s.systemAndPool(ctx, sysID)
	if err != nil {
		return zero, err
	}
	att, err := s.readAttempt(ctx, sys.PoolID, attemptID)
	if err != nil {
		return zero, err
	}
	if err := s.validateLiveAttemptLease(att, sysID, fence); err != nil {
		return zero, err
	}
	var job domain.Job
	if err := s.loadEntityJSON(ctx, domain.KindJob, att.JobID, &job); err != nil {
		return zero, err
	}
	if err := authorizeUpstreamArtifactRequest(job, upstreamJobID, pattern); err != nil {
		return zero, err
	}
	var upstreamJob domain.Job
	if err := s.loadEntityJSON(ctx, domain.KindJob, upstreamJobID, &upstreamJob); err != nil {
		return zero, err
	}
	if upstreamJob.TenantID != job.TenantID {
		return zero, fmt.Errorf("%w: upstream job %q belongs to a different tenant", ErrForbidden, upstreamJobID)
	}
	upstreamAttemptID, err := s.resolveUpstreamLatestAttemptID(ctx, upstreamJob)
	if err != nil {
		return zero, err
	}
	records, err := s.loadMatchingUpstreamArtifacts(ctx, upstreamJob, upstreamAttemptID, pattern)
	if err != nil {
		return zero, err
	}
	downloads := make([]UpstreamArtifactDownload, 0, len(records))
	for _, rec := range records {
		dl, err := s.deps.DownloadPresigner.PresignArtifactDownload(ctx, telemetryapi.ArtifactDownloadRequest{
			AttemptID:    upstreamAttemptID,
			JobID:        upstreamJob.ID,
			TenantID:     upstreamJob.TenantID,
			TrustTier:    upstreamJob.TrustTier,
			ArtifactPath: rec.ArtifactPath,
		})
		if err != nil {
			return zero, translatePresignErr(err)
		}
		downloads = append(downloads, UpstreamArtifactDownload{
			ArtifactPath: rec.ArtifactPath,
			URL:          dl.URL,
			ExpiresAt:    dl.ExpiresAt,
			SHA256:       rec.SHA256,
		})
	}
	return UpstreamArtifactDownloads{
		UpstreamJobID:     upstreamJob.ID,
		UpstreamAttemptID: upstreamAttemptID,
		Artifacts:         downloads,
	}, nil
}

func validateUpstreamArtifactQuery(attemptID, upstreamJobID, pattern string) error {
	if err := domain.ValidateEntityID(domain.KindAttempt, attemptID); err != nil {
		return fmt.Errorf("%w: %v", ErrUnprocessable, err)
	}
	if err := domain.ValidateEntityID(domain.KindJob, upstreamJobID); err != nil {
		return fmt.Errorf("%w: %v", ErrUnprocessable, err)
	}
	if err := domain.ValidateArtifactPathPattern(pattern); err != nil {
		return fmt.Errorf("%w: %v", ErrUnprocessable, err)
	}
	return nil
}

func authorizeUpstreamArtifactRequest(job domain.Job, upstreamJobID, pattern string) error {
	for _, dep := range job.DependsOn {
		if dep.JobID != upstreamJobID {
			continue
		}
		for _, inp := range dep.ArtifactInputs {
			if inp.UpstreamPath == pattern {
				return nil
			}
		}
		return fmt.Errorf("%w: artifact path %q is not declared in artifact_inputs for upstream job %q", ErrForbidden, pattern, upstreamJobID)
	}
	return fmt.Errorf("%w: job %q is not a direct upstream dependency of %q", ErrForbidden, upstreamJobID, job.ID)
}

func (s *Service) resolveUpstreamLatestAttemptID(ctx context.Context, upstreamJob domain.Job) (string, error) {
	if upstreamJob.LatestAttemptID != nil && strings.TrimSpace(*upstreamJob.LatestAttemptID) != "" {
		return strings.TrimSpace(*upstreamJob.LatestAttemptID), nil
	}
	if reader, ok := s.deps.Entities.(latestAttemptIDReader); ok {
		attID, found, err := reader.LatestJobAttemptID(ctx, upstreamJob.ID)
		if err != nil {
			return "", fmt.Errorf("nodeapi: resolve latest attempt for %q: %w", upstreamJob.ID, err)
		}
		if found && strings.TrimSpace(attID) != "" {
			return strings.TrimSpace(attID), nil
		}
	}
	return "", fmt.Errorf("%w: upstream job %q has no recorded attempt", ErrNotFound, upstreamJob.ID)
}

func (s *Service) loadMatchingUpstreamArtifacts(ctx context.Context, upstreamJob domain.Job, upstreamAttemptID, pattern string) ([]redisstore.AttemptArtifactRecord, error) {
	artKey, err := redisstore.PoolAttemptArtifactsKey(upstreamJob.PoolID, upstreamAttemptID)
	if err != nil {
		return nil, fmt.Errorf("nodeapi: upstream artifact index key: %w", err)
	}
	c, err := s.cmd(ctx, artKey)
	if err != nil {
		return nil, fmt.Errorf("nodeapi: upstream artifact index slot: %w", err)
	}
	rawMap, err := c.HGetAll(ctx, artKey).Result()
	if err != nil {
		return nil, fmt.Errorf("nodeapi: read upstream artifact index: %w", err)
	}
	matched := make([]redisstore.AttemptArtifactRecord, 0, len(rawMap))
	for fieldPath, rawRec := range rawMap {
		var rec redisstore.AttemptArtifactRecord
		if err := json.Unmarshal([]byte(rawRec), &rec); err != nil {
			continue
		}
		if rec.ArtifactPath == "" {
			rec.ArtifactPath = fieldPath
		}
		if rec.TenantID != upstreamJob.TenantID || rec.JobID != upstreamJob.ID {
			continue
		}
		if matchArtifactPattern(pattern, rec.ArtifactPath) {
			matched = append(matched, rec)
		}
	}
	slices.SortFunc(matched, func(a, b redisstore.AttemptArtifactRecord) int {
		return cmp.Compare(a.ArtifactPath, b.ArtifactPath)
	})
	return matched, nil
}

func matchArtifactPattern(pattern, candidate string) bool {
	if pattern == candidate {
		return true
	}
	if !strings.Contains(pattern, "**") {
		ok, err := path.Match(pattern, candidate)
		return err == nil && ok
	}
	return matchDoublestar(strings.Split(pattern, "/"), strings.Split(candidate, "/"))
}

func matchDoublestar(patSegs, candSegs []string) bool {
	if len(patSegs) == 0 {
		return len(candSegs) == 0
	}
	if patSegs[0] == "**" {
		if matchDoublestar(patSegs[1:], candSegs) {
			return true
		}
		if len(candSegs) > 0 {
			return matchDoublestar(patSegs, candSegs[1:])
		}
		return false
	}
	if len(candSegs) == 0 {
		return false
	}
	ok, err := path.Match(patSegs[0], candSegs[0])
	if err != nil || !ok {
		return false
	}
	return matchDoublestar(patSegs[1:], candSegs[1:])
}
