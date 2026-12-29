package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
)

func (s *credentialCoordinator) validateLiveAttemptLease(att Attempt, sysID string, fence int64) error {
	if err := validateAttemptHolderFence(att, sysID, &fence); err != nil {
		return err
	}
	if att.State != domain.AttemptClaimed && att.State != domain.AttemptRunning {
		return translateLeaseErr(redisstore.ErrAttemptState)
	}
	if att.LeaseExpiresAtMs <= s.svc.deps.Store.NowMs() {
		return translateLeaseErr(redisstore.ErrNoLease)
	}
	return nil
}

func (s *credentialCoordinator) loadEntityJSON(ctx context.Context, kind domain.EntityKind, id string, out any) error {
	raw, _, err := s.svc.deps.Entities.Load(ctx, kind, id)
	if errors.Is(err, redisstore.ErrNotFound) {
		return fmt.Errorf("%w: %s %q", ErrNotFound, kind, id)
	}
	if err != nil {
		return fmt.Errorf("nodeapi: load %s %q: %w", kind, id, err)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("nodeapi: decode %s %q: %w", kind, id, err)
	}
	return nil
}

func translateCredentialErr(err error) error {
	switch {
	case errors.Is(err, auth.ErrSecretBindingDenied):
		return fmt.Errorf("%w: secret binding denied", ErrForbidden)
	case errors.Is(err, auth.ErrSecretNotFound):
		return fmt.Errorf("%w: secret not found", ErrNotFound)
	case errors.Is(err, auth.ErrInvalidSecretRef), errors.Is(err, auth.ErrUnknownSecretProvider):
		return fmt.Errorf("%w: %v", ErrUnprocessable, err)
	default:
		return err
	}
}

func (s *credentialCoordinator) resolveCredentialPolicy(ctx context.Context, att Attempt) (domain.Job, domain.SecretRef, error) {
	var job domain.Job
	if err := s.svc.loadEntityJSON(ctx, domain.KindJob, att.JobID, &job); err != nil {
		return domain.Job{}, domain.SecretRef{}, err
	}
	if job.Impact == nil || strings.TrimSpace(job.Impact.Repo) == "" {
		return domain.Job{}, domain.SecretRef{}, fmt.Errorf("%w: job %q has no repository impact", ErrUnprocessable, att.JobID)
	}
	var src domain.Source
	if err := s.svc.loadEntityJSON(ctx, domain.KindSource, job.SourceID, &src); err != nil {
		return domain.Job{}, domain.SecretRef{}, err
	}
	if strings.TrimSpace(src.SecretRef) == "" {
		return domain.Job{}, domain.SecretRef{}, fmt.Errorf("%w: source %q has no secret_ref", ErrUnprocessable, job.SourceID)
	}
	var profile domain.ExecutionProfile
	if err := s.svc.loadEntityJSON(ctx, domain.KindExecutionProfile, job.ProfileID, &profile); err != nil {
		return domain.Job{}, domain.SecretRef{}, err
	}
	if !slices.Contains(profile.AllowedSecretRefs, src.SecretRef) {
		return domain.Job{}, domain.SecretRef{}, fmt.Errorf("%w: secret_ref %q is not allowed by execution profile %q", ErrForbidden, src.SecretRef, job.ProfileID)
	}
	var secretRef domain.SecretRef
	if err := s.svc.loadEntityJSON(ctx, domain.KindSecretRef, src.SecretRef, &secretRef); err != nil {
		return domain.Job{}, domain.SecretRef{}, err
	}
	return job, secretRef, nil
}

// credentialIdemReceipt is the non-secret metadata persisted in IdempotencyStore
// for POST /v1/node/attempts/{attId}/credentials. Plaintext tokens are never
// written into the idempotency store; Token is decoded read-only for legacy
// pre-ledger receipts that lack handle_id.
type credentialIdemReceipt struct {
	SecretRef string    `json:"secret_ref"`
	Token     string    `json:"token,omitempty"`
	ExpiresAt time.Time `json:"expires_at"`
	HandleID  string    `json:"handle_id,omitempty"`
}

func (s *credentialCoordinator) resolveReplayedToken(ctx context.Context, attemptID string, receipt credentialIdemReceipt) (string, error) {
	handleID := strings.TrimSpace(receipt.HandleID)
	if handleID == "" {
		if tok := strings.TrimSpace(receipt.Token); tok != "" {
			return tok, nil
		}
	}
	loader, ok := s.svc.deps.Credentials.(CredentialHandleLoader)
	if !ok {
		return "", ErrConflict
	}
	tok, err := loader.LoadAttemptToken(ctx, attemptID, handleID)
	if err != nil {
		if errors.Is(err, auth.ErrSecretNotFound) || (handleID == "" && errors.Is(err, auth.ErrInvalidSecretRef)) {
			return "", ErrConflict
		}
		return "", err
	}
	if strings.TrimSpace(tok) == "" {
		return "", ErrConflict
	}
	return tok, nil
}

func (s *credentialCoordinator) replayIssuedCredential(ctx context.Context, attemptID string, rec redisstore.IdempotencyRecord) (IssuedCredential, int, []byte, error) {
	var receipt credentialIdemReceipt
	if err := json.Unmarshal(rec.Body, &receipt); err != nil || receipt.SecretRef == "" || receipt.ExpiresAt.IsZero() {
		return IssuedCredential{}, 0, nil, ErrConflict
	}
	token, err := s.svc.resolveReplayedToken(ctx, attemptID, receipt)
	if err != nil {
		return IssuedCredential{}, 0, nil, err
	}
	replayed := IssuedCredential{
		SecretRef: receipt.SecretRef,
		Token:     token,
		ExpiresAt: receipt.ExpiresAt,
		HandleID:  receipt.HandleID,
	}
	body, err := json.Marshal(replayed)
	if err != nil {
		return IssuedCredential{}, 0, nil, err
	}
	return replayed, rec.StatusCode, body, nil
}

func (s *credentialCoordinator) persistCredentialIdemReceipt(ctx context.Context, m attemptMutation, issued IssuedCredential, leaseTTL time.Duration) error {
	receiptBody, err := json.Marshal(credentialIdemReceipt{
		SecretRef: issued.SecretRef,
		ExpiresAt: issued.ExpiresAt,
		HandleID:  strings.TrimSpace(issued.HandleID),
	})
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return err
	}
	idemTTL := min(leaseTTL, s.svc.cfg.IdempotencyTTL)
	if idemTTL < time.Millisecond {
		idemTTL = time.Millisecond
	}
	if err := s.svc.commitIdemWithTTL(ctx, m.scope, m.key, m.raw, http.StatusOK, receiptBody, idemTTL); err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return err
	}
	return nil
}

func (s *credentialCoordinator) compensateIssuedCredential(ctx context.Context, att Attempt, handleID, reason string) {
	timeout := s.svc.cfg.AcceptLeaseTTL
	if s.svc.cfg.WritePin.Timeout > 0 && s.svc.cfg.WritePin.Timeout < timeout {
		timeout = s.svc.cfg.WritePin.Timeout
	}
	revokeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	trimmedHandle := strings.TrimSpace(handleID)
	if trimmedHandle != "" {
		if handleRevoker, ok := s.svc.deps.Credentials.(CredentialHandleRevoker); ok {
			s.svc.revokeAttemptHandle(revokeCtx, att, handleRevoker, trimmedHandle, reason)
			return
		}
	}
	s.svc.revokeAttemptCredentials(revokeCtx, att, reason)
}

func (s *credentialCoordinator) revokeAttemptHandle(ctx context.Context, att Attempt, revoker CredentialHandleRevoker, handleID, reason string) {
	if err := revoker.RevokeAttemptHandle(ctx, att.ID, handleID); err != nil {
		s.credRevokeErrors.Add(1)
		s.svc.cfg.Logger.WarnContext(ctx, "attempt credential handle revocation failed",
			"attempt_id", att.ID,
			"job_id", att.JobID,
			"system_id", att.SystemID,
			"handle_id", handleID,
			"reason", reason,
			"outcome", string(RevocationFailed),
			"error", err,
		)
		s.svc.emitCredentialAuditEvent(ctx, att, "attempt.credentials.revocation_failed", map[string]any{
			"attempt_id": att.ID,
			"job_id":     att.JobID,
			"system_id":  att.SystemID,
			"handle_id":  handleID,
			"reason":     reason,
			"outcome":    string(RevocationFailed),
		})
		return
	}
	s.credRevokeOK.Add(1)
	s.svc.emitCredentialAuditEvent(ctx, att, "attempt.credentials.revoked", map[string]any{
		"attempt_id": att.ID,
		"job_id":     att.JobID,
		"system_id":  att.SystemID,
		"handle_id":  handleID,
		"reason":     reason,
		"outcome":    string(RevocationRevoked),
	})
}

// IssueAttemptCredentials validates the live attempt lease, enforces
// ExecutionProfile.AllowedSecretRefs and SecretRef.AllowedBindings, mints a
// single-repository lease-bounded ephemeral token, and emits an audit event.
func (s *credentialCoordinator) IssueAttemptCredentials(ctx context.Context, sysID, attemptID string, fence int64, idemKey string, rawBody []byte) (IssuedCredential, int, []byte, error) {
	if s.svc.deps.Credentials == nil {
		return IssuedCredential{}, 0, nil, ErrNotImplemented
	}
	m := attemptMutation{scope: "creds/" + attemptID, key: idemKey, raw: rawBody}
	rec, err := s.svc.beginAttemptMutation(ctx, &m, sysID, attemptID, false)
	if err != nil {
		return IssuedCredential{}, rec.StatusCode, rec.Body, err
	}
	if err := s.svc.validateLiveAttemptLease(m.before, sysID, fence); err != nil {
		if rec.Outcome != redisstore.IdemReplay {
			s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		}
		return IssuedCredential{}, 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return s.svc.replayIssuedCredential(ctx, attemptID, rec)
	}
	job, secretRef, err := s.svc.resolveCredentialPolicy(ctx, m.before)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return IssuedCredential{}, 0, nil, err
	}
	leaseTTL := time.Duration(m.before.LeaseExpiresAtMs-s.svc.deps.Store.NowMs()) * time.Millisecond
	if leaseTTL > s.svc.cfg.RunningLeaseTTL {
		leaseTTL = s.svc.cfg.RunningLeaseTTL
	}
	issued, err := s.svc.deps.Credentials.IssueAttemptToken(ctx, CredentialRequest{
		AttemptID:  attemptID,
		JobID:      job.ID,
		TenantID:   job.TenantID,
		SourceID:   job.SourceID,
		ProfileID:  job.ProfileID,
		Repository: job.Impact.Repo,
		SecretRef:  secretRef,
		LeaseTTL:   leaseTTL,
	})
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return IssuedCredential{}, 0, nil, translateCredentialErr(err)
	}
	body, err := json.Marshal(issued)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		s.svc.compensateIssuedCredential(ctx, m.before, issued.HandleID, "credential_marshal_failed")
		return IssuedCredential{}, 0, nil, err
	}
	if err := s.svc.persistCredentialIdemReceipt(ctx, m, issued, leaseTTL); err != nil {
		s.svc.compensateIssuedCredential(ctx, m.before, issued.HandleID, "credential_receipt_persist_failed")
		return IssuedCredential{}, 0, nil, err
	}
	s.svc.emitCredentialAuditEvent(ctx, m.before, "attempt.credentials.issued", map[string]any{
		"attempt_id": attemptID,
		"job_id":     job.ID,
		"source_id":  job.SourceID,
		"secret_ref": issued.SecretRef,
		"repository": job.Impact.Repo,
		"expires_at": issued.ExpiresAt.UTC().Format(time.RFC3339),
	})
	return issued, http.StatusOK, body, nil
}

// PresignArtifact validates the live attempt lease and generates an STS-scoped
// presigned GET or PUT URL bound to the attempt job's tenant and trust tier.
func (s *credentialCoordinator) PresignArtifact(ctx context.Context, sysID, attemptID string, fence int64, artifactPath, method, idemKey string, rawBody []byte) (PresignedArtifact, int, []byte, error) {
	if s.svc.deps.Presigner == nil {
		return PresignedArtifact{}, 0, nil, ErrNotImplemented
	}
	if strings.TrimSpace(artifactPath) == "" || (method != http.MethodGet && method != http.MethodPut) {
		return PresignedArtifact{}, 0, nil, fmt.Errorf("%w: artifact_path and GET/PUT method are required", ErrUnprocessable)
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
	})
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return PresignedArtifact{}, 0, nil, translatePresignErr(err)
	}
	if err := s.svc.recordAttemptArtifactIfPut(ctx, method, m.poolID, attemptID, artifactPath, presigned.StorageKey, job); err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return PresignedArtifact{}, 0, nil, err
	}
	return s.svc.commitPresignedArtifact(ctx, m, presigned)
}

func replayPresignedArtifact(rec redisstore.IdempotencyRecord) (PresignedArtifact, int, []byte, error) {
	var replayed PresignedArtifact
	if err := json.Unmarshal(rec.Body, &replayed); err != nil {
		return PresignedArtifact{}, 0, nil, ErrConflict
	}
	return replayed, rec.StatusCode, rec.Body, nil
}

func translatePresignErr(err error) error {
	if errors.Is(err, storage.ErrInvalidPresignInput) {
		return fmt.Errorf("%w: %v", ErrUnprocessable, err)
	}
	return err
}

func (s *credentialCoordinator) commitPresignedArtifact(ctx context.Context, m attemptMutation, presigned PresignedArtifact) (PresignedArtifact, int, []byte, error) {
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

func (s *credentialCoordinator) recordAttemptArtifactIfPut(ctx context.Context, method, poolID, attemptID, artifactPath, storageKey string, job domain.Job) error {
	if method != http.MethodPut {
		return nil
	}
	artKey, err := redisstore.PoolAttemptArtifactsKey(poolID, attemptID)
	if err != nil {
		return fmt.Errorf("nodeapi: artifact index key: %w", err)
	}
	c, err := s.svc.cmd(ctx, artKey)
	if err != nil {
		return fmt.Errorf("nodeapi: artifact index slot: %w", err)
	}
	raw, err := json.Marshal(redisstore.AttemptArtifactRecord{
		ArtifactPath: artifactPath,
		StorageKey:   storageKey,
		JobID:        job.ID,
		TenantID:     job.TenantID,
		TrustTier:    job.TrustTier,
		RecordedAt:   s.svc.deps.Clock.Now().UTC(),
	})
	if err != nil {
		return fmt.Errorf("nodeapi: encode artifact index record: %w", err)
	}
	if err := c.HSet(ctx, artKey, artifactPath, string(raw)).Err(); err != nil {
		return fmt.Errorf("nodeapi: write artifact index: %w", err)
	}
	if err := c.PExpire(ctx, artKey, s.svc.cfg.LogRetentionTTL).Err(); err != nil {
		return fmt.Errorf("nodeapi: expire artifact index: %w", err)
	}
	return nil
}

// revokeAttemptCredentials performs best-effort token revocation on attempt
// completion or lease expiry. Failures are logged with structured warnings,
// counted in telemetry, and recorded as audit events without ever blocking
// attempt completion or lease failover. When no tokens were issued for the
// attempt, no false-positive revocation event is emitted.
func (s *credentialCoordinator) revokeAttemptCredentials(ctx context.Context, att Attempt, reason string) {
	if s.svc.deps.Credentials == nil {
		return
	}
	var (
		outcome RevocationOutcome
		err     error
	)
	if reporter, ok := s.svc.deps.Credentials.(CredentialRevocationReporter); ok {
		outcome, err = reporter.RevokeAttemptTokenWithOutcome(ctx, att.ID)
	} else {
		err = s.svc.deps.Credentials.RevokeAttemptToken(ctx, att.ID)
		if err != nil {
			outcome = RevocationFailed
		} else {
			outcome = RevocationRevoked
		}
	}
	if outcome == RevocationNoneIssued && err == nil {
		return
	}
	if err != nil || outcome != RevocationRevoked {
		if outcome == "" {
			outcome = RevocationFailed
		}
		s.credRevokeErrors.Add(1)
		s.svc.cfg.Logger.WarnContext(ctx, "attempt credential revocation failed",
			"attempt_id", att.ID,
			"job_id", att.JobID,
			"system_id", att.SystemID,
			"reason", reason,
			"outcome", string(outcome),
			"error", err,
		)
		s.svc.emitCredentialAuditEvent(ctx, att, "attempt.credentials.revocation_failed", map[string]any{
			"attempt_id": att.ID,
			"job_id":     att.JobID,
			"system_id":  att.SystemID,
			"reason":     reason,
			"outcome":    string(outcome),
		})
		return
	}
	s.credRevokeOK.Add(1)
	s.svc.emitCredentialAuditEvent(ctx, att, "attempt.credentials.revoked", map[string]any{
		"attempt_id": att.ID,
		"job_id":     att.JobID,
		"system_id":  att.SystemID,
		"reason":     reason,
		"outcome":    string(RevocationRevoked),
	})
}

func (s *credentialCoordinator) emitCredentialAuditEvent(ctx context.Context, att Attempt, eventType string, data map[string]any) {
	id, err := s.svc.deps.IDs.NewEntityID(domain.KindEvent)
	if err != nil {
		s.svc.cfg.Logger.WarnContext(ctx, "credential audit event id failed", "attempt_id", att.ID, "event_type", eventType, "error", err)
		return
	}
	now := s.svc.deps.Clock.Now().UTC()
	var fromSys *string
	if att.SystemID != "" {
		sys := att.SystemID
		fromSys = &sys
	}
	ev := domain.Event{
		Envelope: domain.Envelope{
			ID:            id,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		Type:         eventType,
		Shard:        s.svc.shardFor(att.ID),
		FromSystemID: fromSys,
		Data:         data,
	}
	if err := s.svc.deps.Outbox.Append(ctx, ev); err != nil {
		s.svc.cfg.Logger.WarnContext(ctx, "credential audit event append failed", "attempt_id", att.ID, "event_type", eventType, "error", err)
	}
}
