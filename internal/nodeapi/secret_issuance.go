package nodeapi

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type secretIssuanceStrategy interface {
	available() bool
	resolvePolicy(ctx context.Context, att Attempt) error
	mint(ctx context.Context, att Attempt, leaseTTL time.Duration) (IssuedCredential, error)
	buildReceipt(issued IssuedCredential) credentialIdemReceipt
	auditData(attemptID string, issued IssuedCredential) map[string]any
	handleID(issued IssuedCredential) string
	replay(ctx context.Context, attemptID string, rec redisstore.IdempotencyRecord) (IssuedCredential, int, []byte, error)
	revokeHandle(ctx context.Context, att Attempt, handleID string) (bool, error)
	revokeAttempt(ctx context.Context, att Attempt, reason string)
	compensationReasons() (marshalReason, persistReason string)
	handleRevocationFailMessage() string
}

func (s *credentialService) issueAttemptSecrets(
	ctx context.Context,
	sysID, attemptID string,
	fence int64,
	idemKey string,
	rawBody []byte,
	strategy secretIssuanceStrategy,
) (IssuedCredential, int, []byte, error) {
	if !strategy.available() {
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
		return strategy.replay(ctx, attemptID, rec)
	}
	if err := strategy.resolvePolicy(ctx, m.before); err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return IssuedCredential{}, 0, nil, err
	}
	leaseTTL := min(time.Duration(m.before.LeaseExpiresAtMs-s.svc.deps.Store.NowMs())*time.Millisecond, s.svc.cfg.RunningLeaseTTL)
	issued, err := strategy.mint(ctx, m.before, leaseTTL)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return IssuedCredential{}, 0, nil, translateCredentialErr(err)
	}
	marshalReason, persistReason := strategy.compensationReasons()
	handleID := strategy.handleID(issued)
	body, err := json.Marshal(issued)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		s.compensateAndReportRevocation(ctx, m.before, strategy, handleID, marshalReason)
		return IssuedCredential{}, 0, nil, err
	}
	if err := s.persistIdemReceipt(ctx, m, strategy.buildReceipt(issued), leaseTTL); err != nil {
		s.compensateAndReportRevocation(ctx, m.before, strategy, handleID, persistReason)
		return IssuedCredential{}, 0, nil, err
	}
	s.svc.emitCredentialAuditEvent(ctx, m.before, "attempt.credentials.issued", strategy.auditData(attemptID, issued))
	return issued, http.StatusOK, body, nil
}

func (s *credentialService) persistIdemReceipt(
	ctx context.Context,
	m attemptMutation,
	receipt credentialIdemReceipt,
	leaseTTL time.Duration,
) error {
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

func (s *credentialService) compensateAndReportRevocation(
	ctx context.Context,
	att Attempt,
	strategy secretIssuanceStrategy,
	handleID, reason string,
) {
	timeout := s.svc.cfg.AcceptLeaseTTL
	if s.svc.cfg.WritePin.Timeout > 0 && s.svc.cfg.WritePin.Timeout < timeout {
		timeout = s.svc.cfg.WritePin.Timeout
	}
	revokeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	trimmedHandle := strings.TrimSpace(handleID)
	if trimmedHandle != "" {
		handled, err := strategy.revokeHandle(revokeCtx, att, trimmedHandle)
		if handled {
			s.reportHandleRevocation(revokeCtx, att, strategy.handleRevocationFailMessage(), trimmedHandle, reason, err)
			return
		}
	}
	strategy.revokeAttempt(revokeCtx, att, reason)
}

func (s *credentialService) reportHandleRevocation(
	ctx context.Context,
	att Attempt,
	failMsg, handleID, reason string,
	err error,
) {
	if err != nil {
		s.revoke.errors.Add(1)
		s.svc.cfg.Logger.WarnContext(ctx, failMsg,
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
	s.revoke.ok.Add(1)
	s.svc.emitCredentialAuditEvent(ctx, att, "attempt.credentials.revoked", map[string]any{
		"attempt_id": att.ID,
		"job_id":     att.JobID,
		"system_id":  att.SystemID,
		"handle_id":  handleID,
		"reason":     reason,
		"outcome":    string(RevocationRevoked),
	})
}

func (s *credentialService) reportAttemptRevocation(
	ctx context.Context,
	att Attempt,
	failMsg, reason string,
	outcome RevocationOutcome,
	err error,
) {
	if outcome == RevocationNoneIssued && err == nil {
		return
	}
	if err != nil || outcome != RevocationRevoked {
		if outcome == "" {
			outcome = RevocationFailed
		}
		s.revoke.errors.Add(1)
		s.svc.cfg.Logger.WarnContext(ctx, failMsg,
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
