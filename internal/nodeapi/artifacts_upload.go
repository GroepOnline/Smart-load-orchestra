package nodeapi

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
	"github.com/redis/go-redis/v9"
)

// PresignArtifact validates the live attempt lease and generates an STS-scoped
// presigned GET or PUT URL bound to the attempt job's tenant and trust tier.
// For PUT requests, upload metadata is staged under the attempt's pending
// artifact hash and is never written to the committed artifact index until
// CommitArtifact verifies and finalizes the upload.
func (s *credentialService) PresignArtifact(ctx context.Context, sysID, attemptID string, fence int64, artifactPath, method, idemKey string, rawBody []byte) (PresignedArtifact, int, []byte, error) {
	if s.svc.deps.Presigner == nil {
		return PresignedArtifact{}, 0, nil, ErrNotImplemented
	}
	if strings.TrimSpace(artifactPath) == "" || (method != http.MethodGet && method != http.MethodPut) {
		return PresignedArtifact{}, 0, nil, fmt.Errorf("%w: artifact_path and GET/PUT method are required", ErrUnprocessable)
	}
	var (
		sha256Hex    string
		sizeBytes    int64
		hasSizeBytes bool
	)
	if method == http.MethodPut {
		var err error
		sha256Hex, sizeBytes, hasSizeBytes, err = parseArtifactUploadMeta(rawBody)
		if err != nil {
			return PresignedArtifact{}, 0, nil, err
		}
	}
	m := attemptMutation{scope: "presign/" + attemptID, key: idemKey, raw: rawBody}
	rec, err := s.svc.beginAttemptMutation(ctx, &m, sysID, attemptID, false)
	if err != nil {
		return PresignedArtifact{}, rec.StatusCode, rec.Body, err
	}
	if err := s.svc.validateLiveAttemptLease(m.before, sysID, fence); err != nil {
		if rec.Outcome != redisstore.IdemReplay {
			s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		}
		return PresignedArtifact{}, 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return replayPresignedArtifact(rec)
	}
	var job domain.Job
	if err := s.svc.loadEntityJSON(ctx, domain.KindJob, m.before.JobID, &job); err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return PresignedArtifact{}, 0, nil, err
	}
	presigned, err := s.svc.deps.Presigner.PresignArtifact(ctx, ArtifactPresignRequest{
		AttemptID:    attemptID,
		JobID:        job.ID,
		TenantID:     job.TenantID,
		TrustTier:    job.TrustTier,
		ArtifactPath: artifactPath,
		Method:       method,
		SHA256:       sha256Hex,
		SizeBytes:    sizeBytes,
		HasSizeBytes: hasSizeBytes,
	})
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return PresignedArtifact{}, 0, nil, translatePresignErr(err)
	}
	if method == http.MethodPut {
		uploadID, stageErr := s.stagePendingAttemptArtifact(ctx, m.poolID, attemptID, artifactPath, presigned.StorageKey, job, sha256Hex, sizeBytes, hasSizeBytes, presigned.Headers)
		if stageErr != nil {
			s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
			return PresignedArtifact{}, 0, nil, stageErr
		}
		presigned.UploadID = uploadID
	}
	return s.commitPresignedArtifact(ctx, m, presigned)
}

// CommitArtifact verifies a completed presigned PUT upload (via the configured
// ArtifactVerifier and/or cryptographically bound presigned PUT headers) and
// commits the verified AttemptArtifactRecord into {pool:<pid>}:att:<aid>:artifacts.
func (s *credentialService) CommitArtifact(ctx context.Context, sysID, attemptID string, fence int64, artifactPath, uploadID, idemKey string, rawBody []byte) (CommittedArtifact, int, []byte, error) {
	if s.svc.deps.Presigner == nil {
		return CommittedArtifact{}, 0, nil, ErrNotImplemented
	}
	if strings.TrimSpace(artifactPath) == "" || strings.TrimSpace(uploadID) == "" {
		return CommittedArtifact{}, 0, nil, fmt.Errorf("%w: artifact_path and upload_id are required", ErrUnprocessable)
	}
	m := attemptMutation{scope: "artifact-commit/" + attemptID, key: idemKey, raw: rawBody}
	rec, err := s.svc.beginAttemptMutation(ctx, &m, sysID, attemptID, false)
	if err != nil {
		return CommittedArtifact{}, rec.StatusCode, rec.Body, err
	}
	if err := s.svc.validateLiveAttemptLease(m.before, sysID, fence); err != nil {
		if rec.Outcome != redisstore.IdemReplay {
			s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		}
		return CommittedArtifact{}, 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return replayCommittedArtifact(rec)
	}
	pending, pendingKey, c, err := s.loadPendingAttemptArtifact(ctx, m.poolID, attemptID, uploadID)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return CommittedArtifact{}, 0, nil, err
	}
	if pending.ArtifactPath != artifactPath || pending.JobID != m.before.JobID {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return CommittedArtifact{}, 0, nil, fmt.Errorf("%w: upload %q does not match attempt artifact %q", ErrConflict, uploadID, artifactPath)
	}
	verifiedSHA, verifiedSize, err := s.verifyAndResolveArtifactMetadata(ctx, attemptID, pending)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return CommittedArtifact{}, 0, nil, err
	}
	recordedAt := s.svc.deps.Clock.Now().UTC()
	if err := s.writeCommittedAttemptArtifact(ctx, c, m.poolID, attemptID, pending, verifiedSHA, verifiedSize, recordedAt); err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return CommittedArtifact{}, 0, nil, err
	}
	if err := c.HDel(ctx, pendingKey, uploadID).Err(); err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return CommittedArtifact{}, 0, nil, fmt.Errorf("nodeapi: delete pending artifact: %w", err)
	}
	committed := CommittedArtifact{
		ArtifactPath: pending.ArtifactPath,
		SHA256:       verifiedSHA,
		SizeBytes:    verifiedSize,
		RecordedAt:   recordedAt,
	}
	return s.commitArtifactReceipt(ctx, m, committed)
}

func (s *credentialService) stagePendingAttemptArtifact(
	ctx context.Context,
	poolID, attemptID, artifactPath, storageKey string,
	job domain.Job,
	sha256Hex string,
	sizeBytes int64,
	hasSizeBytes bool,
	boundHeaders map[string]string,
) (string, error) {
	u, err := s.svc.deps.IDs.New()
	if err != nil {
		return "", fmt.Errorf("nodeapi: generate artifact upload id: %w", err)
	}
	uploadID := "upl_" + u.String()
	pendingKey, err := redisstore.PoolAttemptPendingArtifactsKey(poolID, attemptID)
	if err != nil {
		return "", fmt.Errorf("nodeapi: pending artifact key: %w", err)
	}
	c, err := s.svc.cmd(ctx, pendingKey)
	if err != nil {
		return "", fmt.Errorf("nodeapi: pending artifact slot: %w", err)
	}
	raw, err := json.Marshal(redisstore.AttemptPendingArtifactRecord{
		UploadID:     uploadID,
		ArtifactPath: artifactPath,
		StorageKey:   storageKey,
		JobID:        job.ID,
		TenantID:     job.TenantID,
		TrustTier:    job.TrustTier,
		SHA256:       sha256Hex,
		SizeBytes:    sizeBytes,
		HasSizeBytes: hasSizeBytes,
		BoundHeaders: cloneHeaderMap(boundHeaders),
		RecordedAt:   s.svc.deps.Clock.Now().UTC(),
	})
	if err != nil {
		return "", fmt.Errorf("nodeapi: encode pending artifact record: %w", err)
	}
	if err := c.HSet(ctx, pendingKey, uploadID, string(raw)).Err(); err != nil {
		return "", fmt.Errorf("nodeapi: write pending artifact: %w", err)
	}
	if err := c.PExpire(ctx, pendingKey, s.svc.cfg.LogRetentionTTL).Err(); err != nil {
		return "", fmt.Errorf("nodeapi: expire pending artifact: %w", err)
	}
	return uploadID, nil
}

func (s *credentialService) loadPendingAttemptArtifact(ctx context.Context, poolID, attemptID, uploadID string) (redisstore.AttemptPendingArtifactRecord, string, redis.Cmdable, error) {
	pendingKey, err := redisstore.PoolAttemptPendingArtifactsKey(poolID, attemptID)
	if err != nil {
		return redisstore.AttemptPendingArtifactRecord{}, "", nil, fmt.Errorf("nodeapi: pending artifact key: %w", err)
	}
	c, err := s.svc.cmd(ctx, pendingKey)
	if err != nil {
		return redisstore.AttemptPendingArtifactRecord{}, "", nil, fmt.Errorf("nodeapi: pending artifact slot: %w", err)
	}
	raw, err := c.HGet(ctx, pendingKey, uploadID).Result()
	if errors.Is(err, redis.Nil) {
		return redisstore.AttemptPendingArtifactRecord{}, "", nil, fmt.Errorf("%w: pending artifact upload %q", ErrNotFound, uploadID)
	}
	if err != nil {
		return redisstore.AttemptPendingArtifactRecord{}, "", nil, fmt.Errorf("nodeapi: read pending artifact: %w", err)
	}
	var pending redisstore.AttemptPendingArtifactRecord
	if err := json.Unmarshal([]byte(raw), &pending); err != nil {
		return redisstore.AttemptPendingArtifactRecord{}, "", nil, fmt.Errorf("nodeapi: decode pending artifact: %w", err)
	}
	return pending, pendingKey, c, nil
}

func (s *credentialService) resolveArtifactVerifier() ArtifactVerifier {
	if s.svc.deps.ArtifactVerifier != nil {
		return s.svc.deps.ArtifactVerifier
	}
	if v, ok := s.svc.deps.Presigner.(ArtifactVerifier); ok {
		return v
	}
	return nil
}

func reconcileVerifiedMetadata(pending redisstore.AttemptPendingArtifactRecord, obs VerifiedArtifact) (sha string, size int64, hasSize bool, err error) {
	if obs.HasContentLength {
		if pending.HasSizeBytes && obs.ContentLength != pending.SizeBytes {
			return "", 0, false, fmt.Errorf("%w: artifact %q size mismatch (storage=%d, claimed=%d)", ErrConflict, pending.ArtifactPath, obs.ContentLength, pending.SizeBytes)
		}
		size = obs.ContentLength
		hasSize = true
	}
	if obs.SHA256Hex != "" {
		if !isLowerHex64(obs.SHA256Hex) {
			return "", 0, false, fmt.Errorf("nodeapi: storage verifier returned invalid sha256")
		}
		if pending.SHA256 != "" && obs.SHA256Hex != pending.SHA256 {
			return "", 0, false, fmt.Errorf("%w: artifact %q sha256 mismatch against storage", ErrConflict, pending.ArtifactPath)
		}
		sha = obs.SHA256Hex
	}
	return sha, size, hasSize, nil
}

func (s *credentialService) verifyAndResolveArtifactMetadata(ctx context.Context, attemptID string, pending redisstore.AttemptPendingArtifactRecord) (string, int64, error) {
	shaBound := hasBoundChecksumHeader(pending.BoundHeaders, pending.SHA256)
	sizeBound := pending.HasSizeBytes && hasBoundContentLengthHeader(pending.BoundHeaders, pending.SizeBytes)

	var (
		verifiedSHA  string
		verifiedSize int64
		hasSize      bool
	)
	if verifier := s.resolveArtifactVerifier(); verifier != nil {
		obs, err := verifier.VerifyArtifact(ctx, ArtifactVerifyRequest{
			AttemptID:    attemptID,
			JobID:        pending.JobID,
			TenantID:     pending.TenantID,
			TrustTier:    pending.TrustTier,
			ArtifactPath: pending.ArtifactPath,
			StorageKey:   pending.StorageKey,
		})
		if errors.Is(err, storage.ErrObjectNotFound) {
			return "", 0, fmt.Errorf("%w: artifact %q was not uploaded to storage", ErrConflict, pending.ArtifactPath)
		}
		if err != nil {
			return "", 0, translatePresignErr(err)
		}
		verifiedSHA, verifiedSize, hasSize, err = reconcileVerifiedMetadata(pending, obs)
		if err != nil {
			return "", 0, err
		}
	}

	if verifiedSHA == "" && pending.SHA256 != "" {
		if !shaBound {
			return "", 0, fmt.Errorf("%w: artifact %q sha256 was neither bound in presigned PUT conditions nor verified against storage", ErrUnprocessable, pending.ArtifactPath)
		}
		verifiedSHA = pending.SHA256
	}
	if !hasSize && pending.HasSizeBytes {
		if !sizeBound {
			return "", 0, fmt.Errorf("%w: artifact %q size_bytes was neither bound in presigned PUT conditions nor verified against storage", ErrUnprocessable, pending.ArtifactPath)
		}
		verifiedSize = pending.SizeBytes
		hasSize = true
	}
	if !hasSize {
		return "", 0, fmt.Errorf("%w: artifact %q size_bytes could not be verified", ErrUnprocessable, pending.ArtifactPath)
	}
	return verifiedSHA, verifiedSize, nil
}

func (s *credentialService) writeCommittedAttemptArtifact(
	ctx context.Context,
	c redis.Cmdable,
	poolID, attemptID string,
	pending redisstore.AttemptPendingArtifactRecord,
	verifiedSHA string,
	verifiedSize int64,
	recordedAt time.Time,
) error {
	artKey, err := redisstore.PoolAttemptArtifactsKey(poolID, attemptID)
	if err != nil {
		return fmt.Errorf("nodeapi: artifact index key: %w", err)
	}
	raw, err := json.Marshal(redisstore.AttemptArtifactRecord{
		ArtifactPath: pending.ArtifactPath,
		StorageKey:   pending.StorageKey,
		JobID:        pending.JobID,
		TenantID:     pending.TenantID,
		TrustTier:    pending.TrustTier,
		SHA256:       verifiedSHA,
		SizeBytes:    verifiedSize,
		RecordedAt:   recordedAt,
	})
	if err != nil {
		return fmt.Errorf("nodeapi: encode artifact index record: %w", err)
	}
	if err := c.HSet(ctx, artKey, pending.ArtifactPath, string(raw)).Err(); err != nil {
		return fmt.Errorf("nodeapi: write artifact index: %w", err)
	}
	if err := c.PExpire(ctx, artKey, s.svc.cfg.LogRetentionTTL).Err(); err != nil {
		return fmt.Errorf("nodeapi: expire artifact index: %w", err)
	}
	return nil
}

func replayPresignedArtifact(rec redisstore.IdempotencyRecord) (PresignedArtifact, int, []byte, error) {
	var replayed PresignedArtifact
	if err := json.Unmarshal(rec.Body, &replayed); err != nil {
		return PresignedArtifact{}, 0, nil, ErrConflict
	}
	return replayed, rec.StatusCode, rec.Body, nil
}

func replayCommittedArtifact(rec redisstore.IdempotencyRecord) (CommittedArtifact, int, []byte, error) {
	var replayed CommittedArtifact
	if err := json.Unmarshal(rec.Body, &replayed); err != nil {
		return CommittedArtifact{}, 0, nil, ErrConflict
	}
	return replayed, rec.StatusCode, rec.Body, nil
}

func translatePresignErr(err error) error {
	if errors.Is(err, storage.ErrInvalidPresignInput) {
		return fmt.Errorf("%w: %v", ErrUnprocessable, err)
	}
	return err
}

func (s *credentialService) commitPresignedArtifact(ctx context.Context, m attemptMutation, presigned PresignedArtifact) (PresignedArtifact, int, []byte, error) {
	body, err := json.Marshal(presigned)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return PresignedArtifact{}, 0, nil, err
	}
	if err := s.svc.commitIdem(ctx, m.scope, m.key, m.raw, http.StatusOK, body); err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return PresignedArtifact{}, 0, nil, err
	}
	return presigned, http.StatusOK, body, nil
}

func (s *credentialService) commitArtifactReceipt(ctx context.Context, m attemptMutation, committed CommittedArtifact) (CommittedArtifact, int, []byte, error) {
	body, err := json.Marshal(committed)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return CommittedArtifact{}, 0, nil, err
	}
	if err := s.svc.commitIdem(ctx, m.scope, m.key, m.raw, http.StatusOK, body); err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return CommittedArtifact{}, 0, nil, err
	}
	return committed, http.StatusOK, body, nil
}

func cloneHeaderMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	maps.Copy(out, in)
	return out
}

func headerValueCI(headers map[string]string, name string) (string, bool) {
	for k, v := range headers {
		if strings.EqualFold(k, name) {
			return strings.TrimSpace(v), true
		}
	}
	return "", false
}

func hasBoundChecksumHeader(headers map[string]string, sha256Hex string) bool {
	if sha256Hex == "" {
		return false
	}
	raw, ok := headerValueCI(headers, "x-amz-checksum-sha256")
	if !ok || raw == "" {
		return false
	}
	decoded, err := base64.StdEncoding.DecodeString(raw)
	if err != nil || len(decoded) != sha256.Size {
		return false
	}
	return hex.EncodeToString(decoded) == sha256Hex
}

func hasBoundContentLengthHeader(headers map[string]string, sizeBytes int64) bool {
	raw, ok := headerValueCI(headers, "Content-Length")
	if !ok || raw == "" {
		return false
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	return err == nil && n == sizeBytes
}
