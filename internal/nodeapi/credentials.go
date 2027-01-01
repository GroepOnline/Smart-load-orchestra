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
)

func (s *credentialService) validateLiveAttemptLease(att Attempt, sysID string, fence int64) error {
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

func (s *credentialService) loadEntityJSON(ctx context.Context, kind domain.EntityKind, id string, out any) error {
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
		return fmt.Errorf("%w: %w", ErrUnprocessable, err)
	default:
		return err
	}
}

func (s *credentialService) resolveCredentialPolicy(ctx context.Context, att Attempt) (domain.Job, domain.SecretRef, error) {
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
	SecretRef         string    `json:"secret_ref"`
	Token             string    `json:"token,omitempty"`
	ExpiresAt         time.Time `json:"expires_at"`
	HandleID          string    `json:"handle_id,omitempty"`
	RuntimeSecretRefs []string  `json:"runtime_secret_refs,omitempty"`
	RuntimeHandleID   string    `json:"runtime_handle_id,omitempty"`
}

func (s *credentialService) resolveReplayedToken(ctx context.Context, attemptID string, receipt credentialIdemReceipt) (string, error) {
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

func (s *credentialService) replayIssuedCredential(ctx context.Context, attemptID string, rec redisstore.IdempotencyRecord) (IssuedCredential, int, []byte, error) {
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

func (s *credentialService) beginCredentialIssuance(
	ctx context.Context,
	sysID, attemptID string,
	fence int64,
	idemKey string,
	rawBody []byte,
) (attemptMutation, redisstore.IdempotencyRecord, error) {
	m := attemptMutation{scope: "creds/" + attemptID, key: idemKey, raw: rawBody}
	rec, err := s.svc.beginAttemptMutation(ctx, &m, sysID, attemptID, false)
	if err != nil {
		return m, rec, err
	}
	if err := s.svc.validateLiveAttemptLease(m.before, sysID, fence); err != nil {
		if rec.Outcome != redisstore.IdemReplay {
			s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		}
		return m, redisstore.IdempotencyRecord{}, err
	}
	return m, rec, nil
}

func (s *credentialService) remainingLeaseTTL(att Attempt) time.Duration {
	return min(time.Duration(att.LeaseExpiresAtMs-s.svc.deps.Store.NowMs())*time.Millisecond, s.svc.cfg.RunningLeaseTTL)
}

func (s *credentialService) commitCredentialIdemReceipt(ctx context.Context, m attemptMutation, receipt credentialIdemReceipt, leaseTTL time.Duration) error {
	if receipt.ExpiresAt.IsZero() {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return errors.New("nodeapi: issued credential missing expires_at")
	}
	receiptBody, err := json.Marshal(receipt)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return err
	}
	idemTTL := max(min(leaseTTL, s.svc.cfg.IdempotencyTTL), time.Millisecond)
	if err := s.svc.commitIdemWithTTL(ctx, m.scope, m.key, m.raw, http.StatusOK, receiptBody, idemTTL); err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return err
	}
	return nil
}

func (s *credentialService) withCompensationTimeout(ctx context.Context, fn func(context.Context)) {
	timeout := s.svc.cfg.AcceptLeaseTTL
	if s.svc.cfg.WritePin.Timeout > 0 && s.svc.cfg.WritePin.Timeout < timeout {
		timeout = s.svc.cfg.WritePin.Timeout
	}
	revokeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	fn(revokeCtx)
}

func (s *credentialService) reportRevocationOutcome(
	ctx context.Context,
	att Attempt,
	handleID, reason, warnMsg string,
	outcome RevocationOutcome,
	err error,
) {
	if outcome == RevocationNoneIssued && err == nil {
		return
	}
	data := map[string]any{
		"attempt_id": att.ID,
		"job_id":     att.JobID,
		"system_id":  att.SystemID,
		"reason":     reason,
	}
	if handleID != "" {
		data["handle_id"] = handleID
	}
	if err != nil || outcome != RevocationRevoked {
		if outcome == "" {
			outcome = RevocationFailed
		}
		data["outcome"] = string(outcome)
		s.revoke.errors.Add(1)
		logArgs := []any{
			"attempt_id", att.ID,
			"job_id", att.JobID,
			"system_id", att.SystemID,
		}
		if handleID != "" {
			logArgs = append(logArgs, "handle_id", handleID)
		}
		logArgs = append(logArgs,
			"reason", reason,
			"outcome", string(outcome),
			"error", err,
		)
		s.svc.cfg.Logger.WarnContext(ctx, warnMsg, logArgs...)
		s.svc.emitCredentialAuditEvent(ctx, att, "attempt.credentials.revocation_failed", data)
		return
	}
	data["outcome"] = string(RevocationRevoked)
	s.revoke.ok.Add(1)
	s.svc.emitCredentialAuditEvent(ctx, att, "attempt.credentials.revoked", data)
}

func (s *credentialService) reportHandleRevocation(
	ctx context.Context,
	att Attempt,
	handleID, reason, warnMsg string,
	err error,
) {
	outcome := RevocationRevoked
	if err != nil {
		outcome = RevocationFailed
	}
	s.reportRevocationOutcome(ctx, att, handleID, reason, warnMsg, outcome, err)
}

func (s *credentialService) compensateIssuedCredential(ctx context.Context, att Attempt, handleID, reason string) {
	s.withCompensationTimeout(ctx, func(revokeCtx context.Context) {
		trimmedHandle := strings.TrimSpace(handleID)
		if trimmedHandle != "" {
			if handleRevoker, ok := s.svc.deps.Credentials.(CredentialHandleRevoker); ok {
				err := handleRevoker.RevokeAttemptHandle(revokeCtx, att.ID, trimmedHandle)
				s.reportHandleRevocation(revokeCtx, att, trimmedHandle, reason, "attempt credential handle revocation failed", err)
				return
			}
		}
		s.svc.revokeAttemptCredentials(revokeCtx, att, reason)
	})
}

// IssueAttemptCredentials validates the live attempt lease, enforces
// ExecutionProfile.AllowedSecretRefs and SecretRef.AllowedBindings, mints a
// single-repository lease-bounded ephemeral token, and emits an audit event.
func (s *credentialService) IssueAttemptCredentials(ctx context.Context, sysID, attemptID string, fence int64, idemKey string, rawBody []byte) (IssuedCredential, int, []byte, error) {
	if s.svc.deps.Credentials == nil {
		return IssuedCredential{}, 0, nil, ErrNotImplemented
	}
	m, rec, err := s.beginCredentialIssuance(ctx, sysID, attemptID, fence, idemKey, rawBody)
	if err != nil {
		return IssuedCredential{}, rec.StatusCode, rec.Body, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return s.svc.replayIssuedCredential(ctx, attemptID, rec)
	}
	job, secretRef, err := s.svc.resolveCredentialPolicy(ctx, m.before)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return IssuedCredential{}, 0, nil, err
	}
	leaseTTL := s.remainingLeaseTTL(m.before)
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
	receipt := credentialIdemReceipt{
		SecretRef: issued.SecretRef,
		ExpiresAt: issued.ExpiresAt,
		HandleID:  strings.TrimSpace(issued.HandleID),
	}
	if err := s.commitCredentialIdemReceipt(ctx, m, receipt, leaseTTL); err != nil {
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

// revokeAttemptCredentials performs best-effort token revocation on attempt
// completion or lease expiry. Failures are logged with structured warnings,
// counted in telemetry, and recorded as audit events without ever blocking
// attempt completion or lease failover. When no tokens were issued for the
// attempt, no false-positive revocation event is emitted.
func (s *credentialService) revokeAttemptCredentials(ctx context.Context, att Attempt, reason string) {
	s.revokeAttemptRuntimeSecrets(ctx, att, reason)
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
	s.reportRevocationOutcome(ctx, att, "", reason, "attempt credential revocation failed", outcome, err)
}

func (s *credentialService) emitCredentialAuditEvent(ctx context.Context, att Attempt, eventType string, data map[string]any) {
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
		ID:            id,
		SchemaVersion: domain.SchemaV1,
		Revision:      1,
		CreatedAt:     now,
		UpdatedAt:     now,
		Type:          eventType,
		Provenance:    domain.EventProvenanceInternal,
		Shard:         s.svc.shardFor(att.ID),
		FromSystemID:  fromSys,
		Data:          data,
	}
	if err := s.svc.deps.Outbox.Append(ctx, ev); err != nil {
		s.svc.cfg.Logger.WarnContext(ctx, "credential audit event append failed", "attempt_id", att.ID, "event_type", eventType, "error", err)
	}
}
