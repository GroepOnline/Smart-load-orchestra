package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi"
)

// UpstreamArtifactRequest requests lease-fenced read-only download URLs for
// artifacts produced by one direct upstream dependency job.
type UpstreamArtifactRequest struct {
	UpstreamJobID string `json:"upstream_job_id"`
	ArtifactPath  string `json:"artifact_path"`
}

// UpstreamArtifactDownload describes one matched, presigned upstream artifact.
type UpstreamArtifactDownload struct {
	UpstreamJobID     string    `json:"upstream_job_id"`
	UpstreamAttemptID string    `json:"upstream_attempt_id"`
	ArtifactPath      string    `json:"artifact_path"`
	URL               string    `json:"url"`
	ExpiresAt         time.Time `json:"expires_at"`
	SHA256            string    `json:"sha256,omitempty"`
	SizeBytes         int64     `json:"size_bytes,omitempty"`
}

// UpstreamArtifactDownloadsResponse lists presigned read-only downloads
// matching the requested upstream artifact path or glob pattern.
type UpstreamArtifactDownloadsResponse struct {
	Items []UpstreamArtifactDownload `json:"items"`
}

type latestAttemptLookup interface {
	LatestJobAttemptID(ctx context.Context, jobID string) (string, bool, error)
}

func parseArtifactUploadMeta(rawBody []byte) (string, int64, bool, error) {
	if len(rawBody) == 0 {
		return "", 0, false, nil
	}
	var meta struct {
		SHA256    string `json:"sha256"`
		SizeBytes *int64 `json:"size_bytes"`
	}
	if err := json.Unmarshal(rawBody, &meta); err != nil {
		return "", 0, false, fmt.Errorf("%w: invalid upload metadata", ErrUnprocessable)
	}
	var sizeBytes int64
	hasSizeBytes := meta.SizeBytes != nil
	if hasSizeBytes {
		sizeBytes = *meta.SizeBytes
		if sizeBytes < 0 {
			return "", 0, false, fmt.Errorf("%w: size_bytes must be non-negative", ErrUnprocessable)
		}
	}
	if meta.SHA256 != "" && !isLowerHex64(meta.SHA256) {
		return "", 0, false, fmt.Errorf("%w: sha256 must be 64 lowercase hex characters", ErrUnprocessable)
	}
	return meta.SHA256, sizeBytes, hasSizeBytes, nil
}

func isLowerHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// PresignUpstreamArtifacts returns lease-fenced read-only presigned GET URLs
// and stored SHA-256 digests for artifacts uploaded by a direct upstream
// dependency job's latest attempt within the same tenant and trust tier,
// deduplicated by Idempotency-Key.
func (s *Service) PresignUpstreamArtifacts(ctx context.Context, sysID, attemptID string, fence int64, req UpstreamArtifactRequest, idemKey string, rawBody []byte) (UpstreamArtifactDownloadsResponse, int, []byte, error) {
	if s.deps.DownloadPresigner == nil {
		return UpstreamArtifactDownloadsResponse{}, 0, nil, ErrNotImplemented
	}
	if err := validateUpstreamArtifactRequest(req); err != nil {
		return UpstreamArtifactDownloadsResponse{}, 0, nil, err
	}
	if len(rawBody) == 0 {
		encoded, err := json.Marshal(req)
		if err != nil {
			return UpstreamArtifactDownloadsResponse{}, 0, nil, fmt.Errorf("nodeapi: encode upstream artifact request: %w", err)
		}
		rawBody = encoded
	}
	m := attemptMutation{scope: "upstream-artifacts/" + attemptID, key: idemKey, raw: rawBody}
	rec, err := s.beginAttemptMutation(ctx, &m, sysID, attemptID, false)
	if err != nil {
		return UpstreamArtifactDownloadsResponse{}, rec.StatusCode, rec.Body, err
	}
	if err := s.validateLiveAttemptLease(m.before, sysID, fence); err != nil {
		if rec.Outcome != redisstore.IdemReplay {
			s.abortIdem(ctx, m.scope, m.key, m.raw)
		}
		return UpstreamArtifactDownloadsResponse{}, 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return replayUpstreamArtifacts(rec)
	}
	resp, err := s.presignUpstreamArtifactsFresh(ctx, m.before, req)
	if err != nil {
		s.abortIdem(ctx, m.scope, m.key, m.raw)
		return UpstreamArtifactDownloadsResponse{}, 0, nil, err
	}
	return s.commitUpstreamArtifacts(ctx, m, resp)
}

func (s *Service) presignUpstreamArtifactsFresh(ctx context.Context, att Attempt, req UpstreamArtifactRequest) (UpstreamArtifactDownloadsResponse, error) {
	job, err := s.loadJobForUpstreamAccess(ctx, att.JobID)
	if err != nil {
		return UpstreamArtifactDownloadsResponse{}, err
	}
	if !jobHasDirectDependency(job, req.UpstreamJobID) {
		return UpstreamArtifactDownloadsResponse{}, fmt.Errorf("%w: job %q does not directly depend on %q", ErrForbidden, job.ID, req.UpstreamJobID)
	}
	upstreamJob, err := s.loadJobForUpstreamAccess(ctx, req.UpstreamJobID)
	if err != nil {
		return UpstreamArtifactDownloadsResponse{}, err
	}
	if upstreamJob.TenantID != job.TenantID {
		return UpstreamArtifactDownloadsResponse{}, fmt.Errorf("%w: upstream job %q belongs to a different tenant", ErrForbidden, upstreamJob.ID)
	}
	if upstreamJob.TrustTier != job.TrustTier {
		return UpstreamArtifactDownloadsResponse{}, fmt.Errorf("%w: upstream job %q trust_tier %q does not match job %q trust_tier %q", ErrForbidden, upstreamJob.ID, upstreamJob.TrustTier, job.ID, job.TrustTier)
	}
	upstreamAttID, err := s.resolveUpstreamLatestAttemptID(ctx, upstreamJob)
	if err != nil {
		return UpstreamArtifactDownloadsResponse{}, err
	}
	if upstreamAttID == "" {
		return UpstreamArtifactDownloadsResponse{Items: []UpstreamArtifactDownload{}}, nil
	}
	records, err := s.loadMatchedUpstreamArtifacts(ctx, upstreamJob, upstreamAttID, req.ArtifactPath)
	if err != nil {
		return UpstreamArtifactDownloadsResponse{}, err
	}
	items := make([]UpstreamArtifactDownload, 0, len(records))
	for _, rec := range records {
		presigned, err := s.deps.DownloadPresigner.PresignArtifactDownload(ctx, telemetryapi.ArtifactDownloadRequest{
			AttemptID:    upstreamAttID,
			JobID:        upstreamJob.ID,
			TenantID:     upstreamJob.TenantID,
			TrustTier:    upstreamJob.TrustTier,
			ArtifactPath: rec.ArtifactPath,
		})
		if err != nil {
			return UpstreamArtifactDownloadsResponse{}, translatePresignErr(err)
		}
		items = append(items, UpstreamArtifactDownload{
			UpstreamJobID:     upstreamJob.ID,
			UpstreamAttemptID: upstreamAttID,
			ArtifactPath:      rec.ArtifactPath,
			URL:               presigned.URL,
			ExpiresAt:         presigned.ExpiresAt,
			SHA256:            rec.SHA256,
			SizeBytes:         rec.SizeBytes,
		})
	}
	return UpstreamArtifactDownloadsResponse{Items: items}, nil
}

func replayUpstreamArtifacts(rec redisstore.IdempotencyRecord) (UpstreamArtifactDownloadsResponse, int, []byte, error) {
	var replayed UpstreamArtifactDownloadsResponse
	if err := json.Unmarshal(rec.Body, &replayed); err != nil {
		return UpstreamArtifactDownloadsResponse{}, 0, nil, ErrConflict
	}
	return replayed, rec.StatusCode, rec.Body, nil
}

func (s *Service) commitUpstreamArtifacts(ctx context.Context, m attemptMutation, resp UpstreamArtifactDownloadsResponse) (UpstreamArtifactDownloadsResponse, int, []byte, error) {
	body, err := json.Marshal(resp)
	if err != nil {
		s.abortIdem(ctx, m.scope, m.key, m.raw)
		return UpstreamArtifactDownloadsResponse{}, 0, nil, err
	}
	if err := s.commitIdem(ctx, m.scope, m.key, m.raw, http.StatusOK, body); err != nil {
		s.abortIdem(ctx, m.scope, m.key, m.raw)
		return UpstreamArtifactDownloadsResponse{}, 0, nil, err
	}
	return resp, http.StatusOK, body, nil
}

func validateUpstreamArtifactRequest(req UpstreamArtifactRequest) error {
	if err := domain.ValidateEntityID(domain.KindJob, req.UpstreamJobID); err != nil {
		return fmt.Errorf("%w: upstream_job_id: %w", ErrUnprocessable, err)
	}
	if err := domain.ValidateArtifactPathPattern(req.ArtifactPath); err != nil {
		return fmt.Errorf("%w: artifact_path: %w", ErrUnprocessable, err)
	}
	return nil
}

func (s *Service) loadJobForUpstreamAccess(ctx context.Context, jobID string) (domain.Job, error) {
	raw, _, err := s.deps.Entities.Load(ctx, domain.KindJob, jobID)
	if errors.Is(err, redisstore.ErrNotFound) {
		return domain.Job{}, fmt.Errorf("%w: job %q", ErrNotFound, jobID)
	}
	if err != nil {
		return domain.Job{}, fmt.Errorf("nodeapi: load job %q: %w", jobID, err)
	}
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		return domain.Job{}, fmt.Errorf("nodeapi: decode job %q: %w", jobID, err)
	}
	if job.ID != jobID {
		return domain.Job{}, fmt.Errorf("nodeapi: job identity mismatch for %q", jobID)
	}
	return job, nil
}

func jobHasDirectDependency(job domain.Job, upstreamJobID string) bool {
	for _, dep := range job.DependsOn {
		if dep.JobID == upstreamJobID {
			return true
		}
	}
	return false
}

func (s *Service) resolveUpstreamLatestAttemptID(ctx context.Context, upstream domain.Job) (string, error) {
	if upstream.LatestAttemptID != nil && *upstream.LatestAttemptID != "" {
		return *upstream.LatestAttemptID, nil
	}
	if lookup, ok := s.deps.Entities.(latestAttemptLookup); ok {
		attID, found, err := lookup.LatestJobAttemptID(ctx, upstream.ID)
		if err != nil {
			return "", fmt.Errorf("nodeapi: resolve latest attempt for %q: %w", upstream.ID, err)
		}
		if found {
			return attID, nil
		}
	}
	return "", nil
}

func (s *Service) loadMatchedUpstreamArtifacts(ctx context.Context, upstream domain.Job, upstreamAttID, pattern string) ([]redisstore.AttemptArtifactRecord, error) {
	artKey, err := redisstore.PoolAttemptArtifactsKey(upstream.PoolID, upstreamAttID)
	if err != nil {
		return nil, fmt.Errorf("nodeapi: upstream artifact index key: %w", err)
	}
	c, err := s.cmd(ctx, artKey)
	if err != nil {
		return nil, fmt.Errorf("nodeapi: upstream artifact index slot: %w", err)
	}
	entries, err := c.HGetAll(ctx, artKey).Result()
	if err != nil {
		return nil, fmt.Errorf("nodeapi: read upstream artifact index: %w", err)
	}
	paths := make([]string, 0, len(entries))
	for artifactPath := range entries {
		if matchArtifactPattern(pattern, artifactPath) {
			paths = append(paths, artifactPath)
		}
	}
	slices.Sort(paths)
	matched := make([]redisstore.AttemptArtifactRecord, 0, len(paths))
	for _, artifactPath := range paths {
		var rec redisstore.AttemptArtifactRecord
		if err := json.Unmarshal([]byte(entries[artifactPath]), &rec); err != nil {
			continue
		}
		if rec.ArtifactPath == "" {
			rec.ArtifactPath = artifactPath
		}
		if rec.JobID != upstream.ID || rec.TenantID != upstream.TenantID {
			continue
		}
		matched = append(matched, rec)
	}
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
	return matchDoublestarSegments(strings.Split(pattern, "/"), strings.Split(candidate, "/"))
}

func matchDoublestarSegments(patSegs, candSegs []string) bool {
	pLen, cLen := len(patSegs), len(candSegs)
	dp := make([]bool, cLen+1)
	next := make([]bool, cLen+1)
	dp[cLen] = true
	for i := pLen - 1; i >= 0; i-- {
		clear(next)
		if patSegs[i] == "**" {
			next[cLen] = dp[cLen]
			for j := cLen - 1; j >= 0; j-- {
				next[j] = dp[j] || next[j+1]
			}
		} else {
			for j := cLen - 1; j >= 0; j-- {
				if dp[j+1] {
					ok, err := path.Match(patSegs[i], candSegs[j])
					if err == nil && ok {
						next[j] = true
					}
				}
			}
		}
		dp, next = next, dp
	}
	return dp[0]
}
