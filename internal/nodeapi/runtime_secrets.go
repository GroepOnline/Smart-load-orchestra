package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

type runtimeSecretStrategy struct {
	s          *credentialService
	req        *CredentialsRequest
	job        domain.Job
	secretRefs []domain.SecretRef
}

func (r *runtimeSecretStrategy) available() bool {
	return r.s.svc.deps.RuntimeSecrets != nil
}

func (r *runtimeSecretStrategy) resolvePolicy(ctx context.Context, att Attempt) error {
	job, secretRefs, err := r.s.resolveRuntimeSecretPolicy(ctx, att, r.req.SecretRefs)
	if err != nil {
		return err
	}
	r.job = job
	r.secretRefs = secretRefs
	return nil
}

func (r *runtimeSecretStrategy) mint(ctx context.Context, att Attempt, leaseTTL time.Duration) (IssuedCredential, error) {
	bundle, err := r.s.svc.deps.RuntimeSecrets.IssueRuntimeSecrets(ctx, RuntimeSecretRequest{
		AttemptID:  att.ID,
		JobID:      r.job.ID,
		TenantID:   r.job.TenantID,
		ProfileID:  r.job.ProfileID,
		TrustTier:  r.job.TrustTier,
		Delivery:   strings.TrimSpace(r.req.Delivery),
		SecretRefs: r.secretRefs,
		LeaseTTL:   leaseTTL,
	})
	if err != nil {
		return IssuedCredential{}, err
	}
	return IssuedCredential{
		SecretRef:       r.req.SecretRefs[0],
		Token:           "",
		ExpiresAt:       bundle.ExpiresAt,
		RuntimeSecrets:  bundle.Secrets,
		RuntimeHandleID: bundle.HandleID,
	}, nil
}

func (r *runtimeSecretStrategy) buildReceipt(issued IssuedCredential) credentialIdemReceipt {
	return credentialIdemReceipt{
		SecretRef:         issued.SecretRef,
		ExpiresAt:         issued.ExpiresAt,
		RuntimeSecretRefs: append([]string(nil), r.req.SecretRefs...),
		RuntimeHandleID:   strings.TrimSpace(issued.RuntimeHandleID),
	}
}

func (r *runtimeSecretStrategy) auditData(attemptID string, issued IssuedCredential) map[string]any {
	return map[string]any{
		"attempt_id":  attemptID,
		"job_id":      r.job.ID,
		"profile_id":  r.job.ProfileID,
		"trust_tier":  r.job.TrustTier,
		"secret_refs": append([]string(nil), r.req.SecretRefs...),
		"expires_at":  issued.ExpiresAt.UTC().Format(time.RFC3339),
	}
}

func (r *runtimeSecretStrategy) handleID(issued IssuedCredential) string {
	return issued.RuntimeHandleID
}

func (r *runtimeSecretStrategy) replay(ctx context.Context, attemptID string, rec redisstore.IdempotencyRecord) (IssuedCredential, int, []byte, error) {
	return r.s.replayIssuedRuntimeSecrets(ctx, attemptID, rec)
}

func (r *runtimeSecretStrategy) revokeHandle(ctx context.Context, att Attempt, handleID string) (bool, error) {
	handleRevoker, ok := r.s.svc.deps.RuntimeSecrets.(RuntimeSecretHandleRevoker)
	if !ok {
		return false, nil
	}
	return true, handleRevoker.RevokeRuntimeSecretHandle(ctx, att.ID, handleID)
}

func (r *runtimeSecretStrategy) revokeAttempt(ctx context.Context, att Attempt, reason string) {
	r.s.revokeAttemptRuntimeSecrets(ctx, att, reason)
}

func (r *runtimeSecretStrategy) compensationReasons() (string, string) {
	return "runtime_secret_marshal_failed", "runtime_secret_receipt_persist_failed"
}

func (r *runtimeSecretStrategy) handleRevocationFailMessage() string {
	return "attempt runtime secret handle revocation failed"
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
	return s.issueAttemptSecrets(ctx, sysID, attemptID, fence, idemKey, rawBody, &runtimeSecretStrategy{
		s:   s,
		req: req,
	})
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

func (s *credentialService) revokeAttemptRuntimeSecrets(ctx context.Context, att Attempt, reason string) {
	if s.svc.deps.RuntimeSecrets == nil {
		return
	}
	outcome, err := s.svc.deps.RuntimeSecrets.RevokeRuntimeSecretsWithOutcome(ctx, att.ID)
	s.reportAttemptRevocation(ctx, att, "attempt runtime secret revocation failed", reason, outcome, err)
}
