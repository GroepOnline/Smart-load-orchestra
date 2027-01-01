package telemetryapi

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
	"github.com/redis/go-redis/v9"
)

// ArtifactReader reads the pool-slot attempt artifact index without exposing
// Valkey/Redis details to the telemetry service.
type ArtifactReader interface {
	AttemptArtifacts(ctx context.Context, poolID, attemptID string) (map[string]string, error)
	AttemptArtifact(ctx context.Context, poolID, attemptID, artifactPath string) (string, bool, error)
}

// ArtifactDownloadRequest carries the resolved attempt/job storage context for
// one read-only presigned artifact download. It intentionally has no HTTP
// method field so the telemetry plane can never issue s3:PutObject URLs.
type ArtifactDownloadRequest struct {
	AttemptID    string
	JobID        string
	TenantID     string
	TrustTier    string
	ArtifactPath string
}

// PresignedArtifactDownload is a short-lived read-only object storage URL.
type PresignedArtifactDownload struct {
	URL       string
	ExpiresAt time.Time
}

// ArtifactDownloadPresigner signs STS-scoped s3:GetObject URLs for indexed
// attempt artifacts.
type ArtifactDownloadPresigner interface {
	PresignArtifactDownload(ctx context.Context, req ArtifactDownloadRequest) (PresignedArtifactDownload, error)
}

func (r redisReadModel) AttemptArtifacts(ctx context.Context, poolID, attemptID string) (map[string]string, error) {
	key, err := redisstore.PoolAttemptArtifactsKey(poolID, attemptID)
	if err != nil {
		return nil, err
	}
	c, err := r.slots.Cmdable(ctx, key)
	if err != nil {
		return nil, err
	}
	return c.HGetAll(ctx, key).Result()
}

func (r redisReadModel) AttemptArtifact(ctx context.Context, poolID, attemptID, artifactPath string) (string, bool, error) {
	key, err := redisstore.PoolAttemptArtifactsKey(poolID, attemptID)
	if err != nil {
		return "", false, err
	}
	c, err := r.slots.Cmdable(ctx, key)
	if err != nil {
		return "", false, err
	}
	raw, err := c.HGet(ctx, key, artifactPath).Result()
	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return raw, true, nil
}

func (r *replayArtifactService) artifactReader() (ArtifactReader, error) {
	s := r.svc
	if s.deps.Artifacts != nil {
		return s.deps.Artifacts, nil
	}
	if reader, ok := s.deps.Logs.(ArtifactReader); ok {
		return reader, nil
	}
	return nil, ErrNotImplemented
}

func (r *replayArtifactService) loadJob(ctx context.Context, jobID string) (domain.Job, error) {
	s := r.svc
	raw, _, err := s.deps.Entities.Load(ctx, domain.KindJob, jobID)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			return domain.Job{}, fmt.Errorf("%w: job %q", ErrNotFound, jobID)
		}
		return domain.Job{}, translateError(err)
	}
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		return domain.Job{}, fmt.Errorf("telemetryapi: decode job: %w", err)
	}
	return job, nil
}

func (r *replayArtifactService) loadJobPool(ctx context.Context, jobID string) (domain.Job, string, error) {
	s := r.svc
	job, err := s.loadJob(ctx, jobID)
	if err != nil {
		return domain.Job{}, "", err
	}
	if job.PoolID == "" {
		return domain.Job{}, "", fmt.Errorf("telemetryapi: job %q has no pool", jobID)
	}
	return job, job.PoolID, nil
}

func decodeAttemptArtifact(field, raw string) (telemetryhttp.AttemptArtifact, error) {
	var rec redisstore.AttemptArtifactRecord
	if err := json.Unmarshal([]byte(raw), &rec); err != nil {
		return telemetryhttp.AttemptArtifact{}, fmt.Errorf("telemetryapi: decode artifact %q: %w", field, err)
	}
	if rec.ArtifactPath == "" {
		rec.ArtifactPath = field
	}
	return telemetryhttp.AttemptArtifact{
		ArtifactPath: rec.ArtifactPath,
		StorageKey:   rec.StorageKey,
		JobId:        rec.JobID,
		TenantId:     rec.TenantID,
		TrustTier:    rec.TrustTier,
		RecordedAt:   rec.RecordedAt.UTC(),
	}, nil
}

func paginateAttemptArtifacts(fields map[string]string, cursor *string, limit int) (Page[telemetryhttp.AttemptArtifact], error) {
	if len(fields) == 0 {
		return Page[telemetryhttp.AttemptArtifact]{Items: []telemetryhttp.AttemptArtifact{}}, nil
	}
	items := make([]telemetryhttp.AttemptArtifact, 0, len(fields))
	for field, raw := range fields {
		item, err := decodeAttemptArtifact(field, raw)
		if err != nil {
			return Page[telemetryhttp.AttemptArtifact]{}, err
		}
		items = append(items, item)
	}
	slices.SortFunc(items, func(a, b telemetryhttp.AttemptArtifact) int {
		return cmp.Compare(a.ArtifactPath, b.ArtifactPath)
	})
	start := 0
	if cursor != nil && *cursor != "" {
		for start < len(items) && cmp.Compare(items[start].ArtifactPath, *cursor) <= 0 {
			start++
		}
	}
	remaining := items[start:]
	if len(remaining) == 0 {
		return Page[telemetryhttp.AttemptArtifact]{Items: []telemetryhttp.AttemptArtifact{}}, nil
	}
	hasMore := len(remaining) > limit
	if hasMore {
		remaining = remaining[:limit]
	}
	var next *string
	if hasMore {
		c := remaining[len(remaining)-1].ArtifactPath
		next = &c
	}
	return Page[telemetryhttp.AttemptArtifact]{Items: remaining, Next: next}, nil
}

// ListAttemptArtifacts returns a deterministic, cursor-paginated list of
// artifacts indexed for a running or completed attempt.
func (r *replayArtifactService) ListAttemptArtifacts(ctx context.Context, attemptID string, cursor *string) (Page[telemetryhttp.AttemptArtifact], error) {
	s := r.svc
	reader, err := s.artifactReader()
	if err != nil {
		return Page[telemetryhttp.AttemptArtifact]{}, err
	}
	att, err := s.loadAttempt(ctx, attemptID)
	if err != nil {
		return Page[telemetryhttp.AttemptArtifact]{}, err
	}
	_, poolID, err := s.loadJobPool(ctx, att.JobID)
	if err != nil {
		return Page[telemetryhttp.AttemptArtifact]{}, err
	}
	fields, err := reader.AttemptArtifacts(ctx, poolID, attemptID)
	if err != nil {
		return Page[telemetryhttp.AttemptArtifact]{}, fmt.Errorf("telemetryapi: read attempt artifacts: %w", err)
	}
	return paginateAttemptArtifacts(fields, cursor, s.cfg.PageLimit)
}

// DownloadAttemptArtifact verifies that artifactPath is indexed for attemptID,
// derives TenantID and TrustTier from the parent domain.Job, and returns a
// short-lived read-only s3:GetObject presigned URL.
func (r *replayArtifactService) DownloadAttemptArtifact(ctx context.Context, attemptID, artifactPath string) (telemetryhttp.ArtifactDownload, error) {
	s := r.svc
	if s.deps.ArtifactPresigner == nil {
		return telemetryhttp.ArtifactDownload{}, ErrNotImplemented
	}
	if strings.TrimSpace(artifactPath) == "" {
		return telemetryhttp.ArtifactDownload{}, fmt.Errorf("%w: path is required", ErrBadRequest)
	}
	reader, err := s.artifactReader()
	if err != nil {
		return telemetryhttp.ArtifactDownload{}, err
	}
	att, err := s.loadAttempt(ctx, attemptID)
	if err != nil {
		return telemetryhttp.ArtifactDownload{}, err
	}
	job, poolID, err := s.loadJobPool(ctx, att.JobID)
	if err != nil {
		return telemetryhttp.ArtifactDownload{}, err
	}
	raw, found, err := reader.AttemptArtifact(ctx, poolID, attemptID, artifactPath)
	if err != nil {
		return telemetryhttp.ArtifactDownload{}, fmt.Errorf("telemetryapi: read attempt artifact: %w", err)
	}
	if !found {
		return telemetryhttp.ArtifactDownload{}, fmt.Errorf("%w: artifact %q", ErrNotFound, artifactPath)
	}
	rec, err := decodeAttemptArtifact(artifactPath, raw)
	if err != nil {
		return telemetryhttp.ArtifactDownload{}, err
	}
	if rec.JobId != job.ID || rec.TenantId != job.TenantID || rec.TrustTier != job.TrustTier {
		return telemetryhttp.ArtifactDownload{}, fmt.Errorf("%w: artifact %q", ErrNotFound, artifactPath)
	}
	presigned, err := s.deps.ArtifactPresigner.PresignArtifactDownload(ctx, ArtifactDownloadRequest{
		AttemptID:    attemptID,
		JobID:        job.ID,
		TenantID:     job.TenantID,
		TrustTier:    job.TrustTier,
		ArtifactPath: artifactPath,
	})
	if err != nil {
		if errors.Is(err, storage.ErrInvalidPresignInput) {
			return telemetryhttp.ArtifactDownload{}, fmt.Errorf("%w: %w", ErrBadRequest, err)
		}
		return telemetryhttp.ArtifactDownload{}, err
	}
	return telemetryhttp.ArtifactDownload{
		ArtifactPath: artifactPath,
		Url:          presigned.URL,
		ExpiresAt:    presigned.ExpiresAt.UTC(),
	}, nil
}
