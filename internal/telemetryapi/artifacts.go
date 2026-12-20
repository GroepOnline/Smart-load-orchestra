package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
)

// ArtifactStore lists attempt-scoped objects and mints read-only presigned
// download URLs from object storage. *storage.Presigner implements it directly.
type ArtifactStore interface {
	ListAttemptObjects(ctx context.Context, scope storage.Scope, tenant, attemptID, cursor string, maxKeys int32) (storage.AttemptObjectPage, error)
	Presign(ctx context.Context, scope storage.Scope, tenant, attemptID, artifactPath, method string) (storage.PresignedURL, error)
}

func (s *Service) loadAttemptArtifactScope(ctx context.Context, attemptID string) (storage.Scope, string, error) {
	att, err := s.loadAttempt(ctx, attemptID)
	if err != nil {
		return "", "", err
	}
	raw, _, err := s.deps.Entities.Load(ctx, domain.KindJob, att.JobID)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) || errors.Is(err, ErrNotFound) {
			return "", "", fmt.Errorf("%w: job %q", ErrNotFound, att.JobID)
		}
		return "", "", fmt.Errorf("telemetryapi: load job %q: %w", att.JobID, err)
	}
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		return "", "", fmt.Errorf("telemetryapi: decode job: %w", err)
	}
	scope, err := storage.ScopeForTrustTier(job.TrustTier)
	if err != nil {
		return "", "", fmt.Errorf("%w: %v", ErrBadRequest, err)
	}
	return scope, job.TenantID, nil
}

// ListAttemptArtifacts returns cursor-paginated artifact metadata directly from
// object storage under the attempt's prefix for both running and finished attempts.
func (s *Service) ListAttemptArtifacts(ctx context.Context, attemptID string, cursor *string, limit *int) (page[telemetryhttp.AttemptArtifact], error) {
	if s.deps.Artifacts == nil {
		return page[telemetryhttp.AttemptArtifact]{}, ErrNotImplemented
	}
	pageLimit := s.cfg.PageLimit
	if limit != nil {
		if *limit < 1 {
			return page[telemetryhttp.AttemptArtifact]{}, fmt.Errorf("%w: limit must be positive", ErrBadRequest)
		}
		if *limit < pageLimit {
			pageLimit = *limit
		}
	}
	scope, tenantID, err := s.loadAttemptArtifactScope(ctx, attemptID)
	if err != nil {
		return page[telemetryhttp.AttemptArtifact]{}, err
	}
	var token string
	if cursor != nil {
		token = *cursor
	}
	maxKeys := int32(min(pageLimit, storage.MaxListObjectsV2Keys))
	listed, err := s.deps.Artifacts.ListAttemptObjects(ctx, scope, tenantID, attemptID, token, maxKeys)
	if err != nil {
		if errors.Is(err, storage.ErrInvalidPresignInput) {
			return page[telemetryhttp.AttemptArtifact]{}, fmt.Errorf("%w: %v", ErrBadRequest, err)
		}
		return page[telemetryhttp.AttemptArtifact]{}, fmt.Errorf("telemetryapi: list attempt artifacts: %w", err)
	}
	items := make([]telemetryhttp.AttemptArtifact, 0, len(listed.Items))
	for _, obj := range listed.Items {
		items = append(items, telemetryhttp.AttemptArtifact{
			Path:         obj.Path,
			SizeBytes:    obj.SizeBytes,
			Etag:         obj.ETag,
			LastModified: obj.LastModified.UTC(),
		})
	}
	var next *string
	if listed.NextCursor != "" {
		c := listed.NextCursor
		next = &c
	}
	return page[telemetryhttp.AttemptArtifact]{Items: items, Next: next}, nil
}

// DownloadAttemptArtifact mints a short-lived read-only (s3:GetObject)
// presigned URL for one artifact under the attempt's prefix.
func (s *Service) DownloadAttemptArtifact(ctx context.Context, attemptID, artifactPath string) (telemetryhttp.ArtifactDownload, error) {
	if s.deps.Artifacts == nil {
		return telemetryhttp.ArtifactDownload{}, ErrNotImplemented
	}
	if strings.TrimSpace(artifactPath) == "" {
		return telemetryhttp.ArtifactDownload{}, fmt.Errorf("%w: artifact path is required", ErrBadRequest)
	}
	scope, tenantID, err := s.loadAttemptArtifactScope(ctx, attemptID)
	if err != nil {
		return telemetryhttp.ArtifactDownload{}, err
	}
	signed, err := s.deps.Artifacts.Presign(ctx, scope, tenantID, attemptID, artifactPath, http.MethodGet)
	if err != nil {
		if errors.Is(err, storage.ErrInvalidPresignInput) {
			return telemetryhttp.ArtifactDownload{}, fmt.Errorf("%w: %v", ErrBadRequest, err)
		}
		return telemetryhttp.ArtifactDownload{}, fmt.Errorf("telemetryapi: presign artifact download: %w", err)
	}
	return telemetryhttp.ArtifactDownload{
		Path:      artifactPath,
		Url:       signed.URL,
		ExpiresAt: signed.ExpiresAt.UTC(),
	}, nil
}
