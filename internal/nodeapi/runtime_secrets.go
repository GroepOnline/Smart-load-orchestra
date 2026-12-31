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

func validateCredentialsRequest(req *CredentialsRequest) error {
	if req == nil {
		return nil
	}
	if d := strings.TrimSpace(req.Delivery); d != "" && d != "file" && d != "env" {
		return fmt.Errorf("%w: unsupported secret delivery %q", ErrUnprocessable, req.Delivery)
	}
	seen := make(map[string]struct{}, len(req.SecretRefs))
	for _, ref := range req.SecretRefs {
		trimmed := strings.TrimSpace(ref)
		if trimmed == "" || trimmed != ref {
			return fmt.Errorf("%w: invalid secret_ref %q", ErrUnprocessable, ref)
		}
		if _, dup := seen[trimmed]; dup {
			return fmt.Errorf("%w: duplicate secret_ref %q", ErrUnprocessable, ref)
		}
		seen[trimmed] = struct{}{}
	}
	return nil
}

func (s *credentialService) resolveRuntimeSecretPolicy(ctx context.Context, att Attempt, requested []string) (domain.Job, []domain.SecretRef, error) {
	var job domain.Job
	if err := s.svc.loadEntityJSON(ctx, domain.KindJob, att.JobID, &job); err != nil {
		return domain.Job{}, nil, err
	}
	if !domain.IsTrustedTier(job.TrustTier) {
		return domain.Job{}, nil, fmt.Errorf("%w: runtime secrets require trusted job trust_tier (got %q)", ErrForbidden, job.TrustTier)
	}
	if job.Impact != nil && job.Impact.SourceEvent != nil {
		if job.Impact.SourceEvent.TargetUntrustedEphemeral {
			return domain.Job{}, nil, fmt.Errorf("%w: runtime secrets are forbidden for untrusted ephemeral targets", ErrForbidden)
		}
		if caps := job.Impact.SourceEvent.Capabilities; caps != nil {
			if caps.SecretsInherit {
				return domain.Job{}, nil, fmt.Errorf("%w: secrets_inherit is forbidden for runtime secret brokering", ErrForbidden)
			}
			for _, refID := range requested {
				if !slices.Contains(caps.SecretReferences, refID) {
					return domain.Job{}, nil, fmt.Errorf("%w: secret_ref %q is not declared in workflow capabilities.secret_references", ErrForbidden, refID)
				}
			}
		}
	}
	var profile domain.ExecutionProfile
	if err := s.svc.loadEntityJSON(ctx, domain.KindExecutionProfile, job.ProfileID, &profile); err != nil {
		return domain.Job{}, nil, err
	}
	refs := make([]domain.SecretRef, 0, len(requested))
	for _, refID := range requested {
		if !slices.Contains(profile.AllowedSecretRefs, refID) {
			return domain.Job{}, nil, fmt.Errorf("%w: secret_ref %q is not allowed by execution profile %q", ErrForbidden, refID, job.ProfileID)
		}
		var secretRef domain.SecretRef
		if err := s.svc.loadEntityJSON(ctx, domain.KindSecretRef, refID, &secretRef); err != nil {
			return domain.Job{}, nil, err
		}
		if len(secretRef.AllowedBindings) == 0 {
			return domain.Job{}, nil, fmt.Errorf("%w: secret_ref %q has no allowed_bindings", ErrForbidden, refID)
		}
		refs = append(refs, secretRef)
	}
	return job, refs, nil
}

// IssueAttemptCredentialsWithRequest validates the live attempt lease and
// fence token, enforces trust tier, ExecutionProfile.AllowedSecretRefs, and
// SecretRef.AllowedBindings, mints either checkout credentials (when req is
// nil or has no secret_refs) or an attempt-scoped runtime secret bundle, and
// emits credential audit events without persisting plaintext secrets.
func (s *credentialService) IssueAttemptCredentialsWithRequest(
	ctx context.Context,
	sysID, attemptID string,
	fence int64,
	idemKey string,
	rawBody []byte,
	req *CredentialsRequest,
) (IssuedCredential, int, []byte, error) {
	if err := validateCredentialsRequest(req); err != nil {
		return IssuedCredential{}, 0, nil, err
	}
	if req == nil || len(req.SecretRefs) == 0 {
		return s.IssueAttemptCredentials(ctx, sysID, attemptID, fence, idemKey, rawBody)
	}
	if s.svc.deps.RuntimeSecrets == nil {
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
		return s.replayIssuedRuntimeSecrets(ctx, attemptID, rec)
	}
	job, secretRefs, err := s.resolveRuntimeSecretPolicy(ctx, m.before, req.SecretRefs)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return IssuedCredential{}, 0, nil, err
	}
	leaseTTL := min(time.Duration(m.before.LeaseExpiresAtMs-s.svc.deps.Store.NowMs())*time.Millisecond, s.svc.cfg.RunningLeaseTTL)
	bundle, err := s.svc.deps.RuntimeSecrets.IssueRuntimeSecrets(ctx, RuntimeSecretRequest{
		AttemptID:  attemptID,
		JobID:      job.ID,
		TenantID:   job.TenantID,
		ProfileID:  job.ProfileID,
		TrustTier:  job.TrustTier,
		Delivery:   strings.TrimSpace(req.Delivery),
		SecretRefs: secretRefs,
		LeaseTTL:   leaseTTL,
	})
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return IssuedCredential{}, 0, nil, translateCredentialErr(err)
	}
	issued := IssuedCredential{
		SecretRef:       req.SecretRefs[0],
		Token:           "",
		ExpiresAt:       bundle.ExpiresAt,
		RuntimeSecrets:  bundle.Secrets,
		RuntimeHandleID: bundle.HandleID,
	}
	body, err := json.Marshal(issued)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		s.compensateIssuedRuntimeSecrets(ctx, m.before, bundle.HandleID, "runtime_secret_marshal_failed")
		return IssuedCredential{}, 0, nil, err
	}
	if err := s.persistRuntimeSecretIdemReceipt(ctx, m, req.SecretRefs, issued, leaseTTL); err != nil {
		s.compensateIssuedRuntimeSecrets(ctx, m.before, bundle.HandleID, "runtime_secret_receipt_persist_failed")
		return IssuedCredential{}, 0, nil, err
	}
	s.svc.emitCredentialAuditEvent(ctx, m.before, "attempt.credentials.issued", map[string]any{
		"attempt_id":  attemptID,
		"job_id":      job.ID,
		"profile_id":  job.ProfileID,
		"trust_tier":  job.TrustTier,
		"secret_refs": append([]string(nil), req.SecretRefs...),
		"expires_at":  issued.ExpiresAt.UTC().Format(time.RFC3339),
	})
	return issued, http.StatusOK, body, nil
}

func (s *credentialService) persistRuntimeSecretIdemReceipt(
	ctx context.Context,
	m attemptMutation,
	secretRefs []string,
	issued IssuedCredential,
	leaseTTL time.Duration,
) error {
	receiptBody, err := json.Marshal(credentialIdemReceipt{
		SecretRef:         issued.SecretRef,
		ExpiresAt:         issued.ExpiresAt,
		RuntimeSecretRefs: append([]string(nil), secretRefs...),
		RuntimeHandleID:   strings.TrimSpace(issued.RuntimeHandleID),
	})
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

func (s *credentialService) replayIssuedRuntimeSecrets(ctx context.Context, attemptID string, rec redisstore.IdempotencyRecord) (IssuedCredential, int, []byte, error) {
	var receipt credentialIdemReceipt
	if err := json.Unmarshal(rec.Body, &receipt); err != nil || receipt.RuntimeHandleID == "" || receipt.ExpiresAt.IsZero() {
		return IssuedCredential{}, 0, nil, ErrConflict
	}
	loader, ok := s.svc.deps.RuntimeSecrets.(RuntimeSecretHandleLoader)
	if !ok {
		return IssuedCredential{}, 0, nil, ErrConflict
	}
	bundle, err := loader.LoadRuntimeSecrets(ctx, attemptID, receipt.RuntimeHandleID)
	if err != nil {
		if errors.Is(err, auth.ErrSecretNotFound) {
			return IssuedCredential{}, 0, nil, ErrConflict
		}
		return IssuedCredential{}, 0, nil, err
	}
	replayed := IssuedCredential{
		SecretRef:       receipt.SecretRef,
		Token:           "",
		ExpiresAt:       receipt.ExpiresAt,
		RuntimeSecrets:  bundle.Secrets,
		RuntimeHandleID: receipt.RuntimeHandleID,
	}
	body, err := json.Marshal(replayed)
	if err != nil {
		return IssuedCredential{}, 0, nil, err
	}
	return replayed, rec.StatusCode, body, nil
}

func (s *credentialService) compensateIssuedRuntimeSecrets(ctx context.Context, att Attempt, handleID, reason string) {
	timeout := s.svc.cfg.AcceptLeaseTTL
	if s.svc.cfg.WritePin.Timeout > 0 && s.svc.cfg.WritePin.Timeout < timeout {
		timeout = s.svc.cfg.WritePin.Timeout
	}
	revokeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	trimmedHandle := strings.TrimSpace(handleID)
	if trimmedHandle != "" {
		if handleRevoker, ok := s.svc.deps.RuntimeSecrets.(RuntimeSecretHandleRevoker); ok {
			if err := handleRevoker.RevokeRuntimeSecretHandle(revokeCtx, att.ID, trimmedHandle); err != nil {
				s.revoke.errors.Add(1)
				s.svc.emitCredentialAuditEvent(revokeCtx, att, "attempt.credentials.revocation_failed", map[string]any{
					"attempt_id": att.ID,
					"job_id":     att.JobID,
					"system_id":  att.SystemID,
					"handle_id":  trimmedHandle,
					"reason":     reason,
					"outcome":    string(RevocationFailed),
				})
				return
			}
			s.revoke.ok.Add(1)
			s.svc.emitCredentialAuditEvent(revokeCtx, att, "attempt.credentials.revoked", map[string]any{
				"attempt_id": att.ID,
				"job_id":     att.JobID,
				"system_id":  att.SystemID,
				"handle_id":  trimmedHandle,
				"reason":     reason,
				"outcome":    string(RevocationRevoked),
			})
			return
		}
	}
	s.revokeAttemptRuntimeSecrets(revokeCtx, att, reason)
}

func (s *credentialService) revokeAttemptRuntimeSecrets(ctx context.Context, att Attempt, reason string) {
	if s.svc.deps.RuntimeSecrets == nil {
		return
	}
	outcome, err := s.svc.deps.RuntimeSecrets.RevokeRuntimeSecretsWithOutcome(ctx, att.ID)
	if outcome == RevocationNoneIssued && err == nil {
		return
	}
	if err != nil || outcome != RevocationRevoked {
		if outcome == "" {
			outcome = RevocationFailed
		}
		s.revoke.errors.Add(1)
		s.svc.cfg.Logger.WarnContext(ctx, "attempt runtime secret revocation failed",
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
	s.revoke.ok.Add(1)
	s.svc.emitCredentialAuditEvent(ctx, att, "attempt.credentials.revoked", map[string]any{
		"attempt_id": att.ID,
		"job_id":     att.JobID,
		"system_id":  att.SystemID,
		"reason":     reason,
		"outcome":    string(RevocationRevoked),
	})
}
