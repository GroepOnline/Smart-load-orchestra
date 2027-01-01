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

type checkoutCredentialStrategy struct {
	s         *credentialService
	job       domain.Job
	secretRef domain.SecretRef
}

func (c *checkoutCredentialStrategy) available() bool {
	return c.s.svc.deps.Credentials != nil
}

func (c *checkoutCredentialStrategy) resolvePolicy(ctx context.Context, att Attempt) error {
	job, secretRef, err := c.s.svc.resolveCredentialPolicy(ctx, att)
	if err != nil {
		return err
	}
	c.job = job
	c.secretRef = secretRef
	return nil
}

func (c *checkoutCredentialStrategy) mint(ctx context.Context, att Attempt, leaseTTL time.Duration) (IssuedCredential, error) {
	return c.s.svc.deps.Credentials.IssueAttemptToken(ctx, CredentialRequest{
		AttemptID:  att.ID,
		JobID:      c.job.ID,
		TenantID:   c.job.TenantID,
		SourceID:   c.job.SourceID,
		ProfileID:  c.job.ProfileID,
		Repository: c.job.Impact.Repo,
		SecretRef:  c.secretRef,
		LeaseTTL:   leaseTTL,
	})
}

func (c *checkoutCredentialStrategy) buildReceipt(issued IssuedCredential) credentialIdemReceipt {
	return credentialIdemReceipt{
		SecretRef: issued.SecretRef,
		ExpiresAt: issued.ExpiresAt,
		HandleID:  strings.TrimSpace(issued.HandleID),
	}
}

func (c *checkoutCredentialStrategy) auditData(attemptID string, issued IssuedCredential) map[string]any {
	return map[string]any{
		"attempt_id": attemptID,
		"job_id":     c.job.ID,
		"source_id":  c.job.SourceID,
		"secret_ref": issued.SecretRef,
		"repository": c.job.Impact.Repo,
		"expires_at": issued.ExpiresAt.UTC().Format(time.RFC3339),
	}
}

func (c *checkoutCredentialStrategy) handleID(issued IssuedCredential) string {
	return issued.HandleID
}

func (c *checkoutCredentialStrategy) replay(ctx context.Context, attemptID string, rec redisstore.IdempotencyRecord) (IssuedCredential, int, []byte, error) {
	return c.s.svc.replayIssuedCredential(ctx, attemptID, rec)
}

func (c *checkoutCredentialStrategy) revokeHandle(ctx context.Context, att Attempt, handleID string) (bool, error) {
	handleRevoker, ok := c.s.svc.deps.Credentials.(CredentialHandleRevoker)
	if !ok {
		return false, nil
	}
	return true, handleRevoker.RevokeAttemptHandle(ctx, att.ID, handleID)
}

func (c *checkoutCredentialStrategy) revokeAttempt(ctx context.Context, att Attempt, reason string) {
	c.s.svc.revokeAttemptCredentials(ctx, att, reason)
}

func (c *checkoutCredentialStrategy) compensationReasons() (string, string) {
	return "credential_marshal_failed", "credential_receipt_persist_failed"
}

func (c *checkoutCredentialStrategy) handleRevocationFailMessage() string {
	return "attempt credential handle revocation failed"
}

// IssueAttemptCredentials validates the live attempt lease, enforces
// ExecutionProfile.AllowedSecretRefs and SecretRef.AllowedBindings, mints a
// single-repository lease-bounded ephemeral token, and emits an audit event.
func (s *credentialService) IssueAttemptCredentials(ctx context.Context, sysID, attemptID string, fence int64, idemKey string, rawBody []byte) (IssuedCredential, int, []byte, error) {
	return s.issueAttemptSecrets(ctx, sysID, attemptID, fence, idemKey, rawBody, &checkoutCredentialStrategy{s: s})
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
	s.reportAttemptRevocation(ctx, att, "attempt credential revocation failed", reason, outcome, err)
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
