package nodeapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/wsticket"
	"github.com/redis/go-redis/v9"
)

func hashRequest(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (s *Service) beginIdem(ctx context.Context, scope, key string, raw []byte) (redisstore.IdempotencyRecord, error) {
	if key == "" {
		return redisstore.IdempotencyRecord{}, fmt.Errorf("%w: Idempotency-Key is required", ErrBadRequest)
	}
	rec, err := s.deps.Idempotency.Begin(ctx, s.cfg.IdempotencyTenant, scope+":"+key, hashRequest(raw), "", "", s.cfg.IdempotencyTTL)
	if err != nil {
		return rec, err
	}
	return rec, nil
}

func (s *Service) commitIdem(ctx context.Context, scope, key string, raw []byte, status int, body []byte) error {
	return s.commitIdemWithTTL(ctx, scope, key, raw, status, body, s.cfg.IdempotencyTTL)
}

func (s *Service) commitIdemWithTTL(ctx context.Context, scope, key string, raw []byte, status int, body []byte, ttl time.Duration) error {
	return s.deps.Idempotency.Commit(ctx, s.cfg.IdempotencyTenant, scope+":"+key, hashRequest(raw), status, "", body, ttl)
}

func (s *Service) abortIdem(ctx context.Context, scope, key string, raw []byte) {
	_ = s.deps.Idempotency.Abort(ctx, s.cfg.IdempotencyTenant, scope+":"+key, hashRequest(raw))
}

func (s *Service) loadSystem(ctx context.Context, sysID string) (domain.System, error) {
	raw, _, err := s.deps.Entities.Load(ctx, domain.KindSystem, sysID)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			return domain.System{}, fmt.Errorf("%w: system %q", ErrNotFound, sysID)
		}
		return domain.System{}, fmt.Errorf("nodeapi: load system %q: %w", sysID, err)
	}
	var sys domain.System
	if err := json.Unmarshal(raw, &sys); err != nil {
		return domain.System{}, fmt.Errorf("nodeapi: decode system: %w", err)
	}
	return sys, nil
}

func (s *Service) cmd(ctx context.Context, key string) (redis.Cmdable, error) {
	return s.deps.Slots.Cmdable(ctx, key)
}

func parseInt(v string) int64 {
	n, _ := strconv.ParseInt(v, 10, 64)
	return n
}

func msTime(ms int64) time.Time {
	if ms <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms).UTC()
}

func (s *Service) readAttempt(ctx context.Context, poolID, attemptID string) (Attempt, error) {
	key, err := redisstore.PoolAttemptKey(poolID, attemptID)
	if err != nil {
		return Attempt{}, err
	}
	c, err := s.cmd(ctx, key)
	if err != nil {
		return Attempt{}, err
	}
	fields, err := c.HGetAll(ctx, key).Result()
	if err != nil {
		return Attempt{}, fmt.Errorf("nodeapi: read attempt: %w", err)
	}
	return decodeAttemptFields(poolID, attemptID, fields)
}

func applyAttemptCancellationMarker(fields map[string]string, attemptID string, out *Attempt) error {
	if value := fields["cancel_requested"]; value != "" {
		if value != "1" {
			return fmt.Errorf("nodeapi: attempt %q has invalid cancellation marker %q", attemptID, value)
		}
		out.cancelRequested = true
	}
	return nil
}

func validateAttemptOutcomeEvidence(attemptID string, out *Attempt) error {
	if out.OutcomeClass == nil {
		return nil
	}
	if !terminalAttemptState(out.State) {
		return fmt.Errorf("nodeapi: attempt %q has outcome class before terminal state %q", attemptID, out.State)
	}
	if out.OutcomeClass.TerminalAttemptState() != out.State {
		return fmt.Errorf("nodeapi: attempt %q has outcome class %q inconsistent with state %q", attemptID, *out.OutcomeClass, out.State)
	}
	return nil
}

func applyAttemptOptionalEvidence(fields map[string]string, attemptID string, out *Attempt) error {
	if err := applyAttemptCancellationMarker(fields, attemptID, out); err != nil {
		return err
	}
	if value, ok := fields["budget_id"]; ok {
		out.budgetID = &value
	}
	if v := fields["measured_usage"]; v != "" {
		n := parseInt(v)
		out.MeasuredUsage = &n
	}
	if v := fields["measured_duration_ms"]; v != "" {
		n := parseInt(v)
		out.MeasuredDurationMS = &n
	}
	if v := fields["log_complete"]; v != "" {
		if v != "true" && v != "false" {
			return fmt.Errorf("nodeapi: attempt %q has invalid log completeness %q", attemptID, v)
		}
		logComplete := v == "true"
		out.LogComplete = &logComplete
	}
	if v := fields["executor_digest"]; v != "" {
		if !domain.ValidSHA256Digest(v) {
			return fmt.Errorf("nodeapi: attempt %q has invalid executor digest", attemptID)
		}
		out.ExecutorDigest = &v
	}
	if v := fields["outcome_class"]; v != "" {
		class := domain.OutcomeClass(v)
		if !class.Valid() {
			return fmt.Errorf("nodeapi: attempt %q has invalid outcome class %q", attemptID, v)
		}
		out.OutcomeClass = &class
	}
	return validateAttemptOutcomeEvidence(attemptID, out)
}

// GetAttemptJob returns the canonical job impact for a live claimed or
// running attempt held by systemID. Terminal or expired attempts do not expose
// execution input because a stale holder must not start or restart work from
// it.
func (s *Service) GetAttemptJob(ctx context.Context, sysID, attemptID string) (AttemptJob, error) {
	sys, err := s.systemAndPool(ctx, sysID)
	if err != nil {
		return AttemptJob{}, err
	}
	att, err := s.readAttempt(ctx, sys.PoolID, attemptID)
	if err != nil {
		return AttemptJob{}, err
	}
	if att.SystemID != sysID {
		return AttemptJob{}, fmt.Errorf("%w: attempt %q is not held by system %q", ErrForbidden, attemptID, sysID)
	}
	if att.State != domain.AttemptClaimed && att.State != domain.AttemptRunning {
		return AttemptJob{}, fmt.Errorf("%w: attempt %q is not claimed or running", ErrConflict, attemptID)
	}
	if att.LeaseExpiresAtMs <= s.deps.Store.NowMs() {
		return AttemptJob{}, fmt.Errorf("%w: attempt %q lease is expired", ErrConflict, attemptID)
	}
	raw, _, err := s.deps.Entities.Load(ctx, domain.KindJob, att.JobID)
	if errors.Is(err, redisstore.ErrNotFound) {
		return AttemptJob{}, fmt.Errorf("%w: job %q", ErrNotFound, att.JobID)
	}
	if err != nil {
		return AttemptJob{}, fmt.Errorf("nodeapi: load job %q: %w", att.JobID, err)
	}
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		return AttemptJob{}, fmt.Errorf("nodeapi: decode job %q: %w", att.JobID, err)
	}
	if job.ID != att.JobID {
		return AttemptJob{}, fmt.Errorf("nodeapi: job identity mismatch for attempt %q", attemptID)
	}
	if job.Impact == nil {
		return AttemptJob{}, fmt.Errorf("%w: job %q has no impact evidence", ErrUnprocessable, att.JobID)
	}
	bindings, err := domain.BindToolchainCapabilities(job.Impact.ToolchainRequirements, sys.ToolchainCapabilities)
	if err != nil {
		return AttemptJob{}, fmt.Errorf("%w: bind system toolchain capabilities: %v", ErrUnprocessable, err)
	}
	return AttemptJob{JobID: job.ID, SourceID: job.SourceID, ProfileID: job.ProfileID, TrustTier: job.TrustTier, HandoffMode: job.HandoffMode, CancelRequested: att.cancelRequested, Impact: *job.Impact, ToolchainBindings: bindings}, nil
}

// IssueTicket mints a one-time channel ticket for an online system under the
// Idempotency-Key saga. The ticket subject is the system ID, so a ticket can
// never be replayed against another system's channel.
func (s *Service) IssueTicket(ctx context.Context, sysID, idemKey string) (wsticket.Record, int, []byte, error) {
	rawBody := []byte("ws-ticket:" + sysID)
	rec, err := s.beginIdem(ctx, "ws-ticket", idemKey, rawBody)
	if err != nil {
		return wsticket.Record{}, 0, nil, err
	}
	replay := rec.Outcome == redisstore.IdemReplay
	sys, err := s.loadSystem(ctx, sysID)
	if err == nil && sys.Status != domain.SystemOnline {
		err = fmt.Errorf("%w: system is not online", ErrConflict)
	}
	if err != nil {
		if !replay {
			s.abortIdem(ctx, "ws-ticket", idemKey, rawBody)
		}
		return wsticket.Record{}, 0, nil, err
	}
	if replay {
		return wsticket.Record{}, rec.StatusCode, rec.Body, nil
	}
	ticket, err := s.deps.Tickets.Issue(ctx, sysID, s.cfg.TicketTTL)
	if err != nil {
		s.abortIdem(ctx, "ws-ticket", idemKey, rawBody)
		return wsticket.Record{}, 0, nil, err
	}
	body, err := json.Marshal(struct {
		ExpiresAt time.Time `json:"expires_at"`
		Ticket    string    `json:"ticket"`
	}{ExpiresAt: ticket.ExpiresAt, Ticket: ticket.Token})
	if err != nil {
		return wsticket.Record{}, 0, nil, err
	}
	if err := s.commitIdem(ctx, "ws-ticket", idemKey, rawBody, 200, body); err != nil {
		return wsticket.Record{}, 0, nil, err
	}
	return ticket, 200, body, nil
}

// ReapExpiredLeases runs the durable failover boundary for every configured
// pool. Expired claimed/running attempts become reconciling with a fresh fence
// generation; they are never blindly returned to queued. The scan is bounded
// by the same Class-C page/batch knobs as the rest of the node plane.
func (s *Service) ReapExpiredLeases(ctx context.Context) (int64, error) {
	var total int64
	cursor := ""
	for {
		items, next, err := s.deps.Entities.Scan(ctx, domain.KindPool, cursor, s.cfg.ChannelPageLimit)
		if err != nil {
			return total, fmt.Errorf("nodeapi: scan pools for reaper: %w", err)
		}
		for _, raw := range items {
			var pool domain.Pool
			if err := json.Unmarshal(raw, &pool); err != nil {
				return total, fmt.Errorf("nodeapi: decode pool for reaper: %w", err)
			}
			reaped, err := s.deps.Store.ReapExpiredLeases(ctx, pool.ID, s.cfg.ReaperBatchSize, s.cfg.WritePin)
			if err != nil {
				return total, fmt.Errorf("nodeapi: reap pool %q: %w", pool.ID, err)
			}
			if err := s.releaseReapedAttemptBudgets(ctx, pool.ID, reaped); err != nil {
				return total, err
			}
			total += int64(len(reaped))
		}
		if next == "" {
			break
		}
		cursor = next
	}

	// Budget reservations share the lease lifetime chosen at dispatch. When
	// the holder disappears, expiring the lease must also expire the reserved
	// units exactly once; settlement remains the only path that converts them
	// into spend.
	cursor = ""
	for {
		items, next, err := s.deps.Entities.Scan(ctx, domain.KindBudget, cursor, s.cfg.ChannelPageLimit)
		if err != nil {
			return total, fmt.Errorf("nodeapi: scan budgets for reaper: %w", err)
		}
		for _, raw := range items {
			var budget domain.Budget
			if err := json.Unmarshal(raw, &budget); err != nil {
				return total, fmt.Errorf("nodeapi: decode budget for reaper: %w", err)
			}
			released, err := s.deps.Store.ReapExpiredReservations(ctx, budget.ID, s.cfg.ReaperBatchSize, s.cfg.WritePin)
			if err != nil {
				return total, fmt.Errorf("nodeapi: reap budget %q: %w", budget.ID, err)
			}
			total += released
		}
		if next == "" {
			return total, nil
		}
		cursor = next
	}
}

// ConsumeTicket atomically consumes a ticket and binds it to sysID.
func (s *Service) ConsumeTicket(ctx context.Context, sysID, token string) error {
	if sysID == "" || token == "" {
		return ErrBadRequest
	}
	rec, err := s.deps.Tickets.Consume(ctx, token)
	if err != nil {
		if errors.Is(err, wsticket.ErrNotFound) {
			return ErrForbidden
		}
		return err
	}
	if rec.Subject != sysID {
		return ErrForbidden
	}
	if !rec.ExpiresAt.After(s.deps.Clock.Now()) {
		return ErrForbidden
	}
	return nil
}

func leaseValidationFailure(err error) bool {
	return errors.Is(err, redisstore.ErrNoAttempt) ||
		errors.Is(err, redisstore.ErrFenceMismatch) ||
		errors.Is(err, redisstore.ErrNotHolder) ||
		errors.Is(err, redisstore.ErrSystemNotOnline) ||
		errors.Is(err, redisstore.ErrAttemptNotClaimable) ||
		errors.Is(err, redisstore.ErrAttemptState) ||
		errors.Is(err, redisstore.ErrCancellationRequired) ||
		errors.Is(err, redisstore.ErrNoLease)
}

func (s *Service) translateLeaseFailure(ctx context.Context, scope, key string, rawBody []byte, err error) error {
	if leaseValidationFailure(err) {
		s.abortIdem(ctx, scope, key, rawBody)
	}
	return translateLeaseErr(err)
}

func translateLeaseErr(err error) error {
	switch {
	case errors.Is(err, redisstore.ErrNoAttempt):
		return fmt.Errorf("%w: attempt", ErrNotFound)
	case errors.Is(err, redisstore.ErrFenceMismatch):
		return fmt.Errorf("%w: ERR_FENCE_MISMATCH", ErrConflict)
	case errors.Is(err, redisstore.ErrNotHolder):
		return fmt.Errorf("%w: not lease holder", ErrForbidden)
	case errors.Is(err, redisstore.ErrSystemNotOnline),
		errors.Is(err, redisstore.ErrAttemptNotClaimable),
		errors.Is(err, redisstore.ErrAttemptState),
		errors.Is(err, redisstore.ErrCancellationRequired),
		errors.Is(err, redisstore.ErrNoLease),
		errors.Is(err, redisstore.ErrNoReservation):
		return fmt.Errorf("%w: %v", ErrConflict, err)
	default:
		return err
	}
}

func (s *Service) releaseReapedAttemptBudgets(ctx context.Context, poolID string, reaped []string) error {
	for _, attemptID := range reaped {
		att, err := s.readAttempt(ctx, poolID, attemptID)
		if err != nil {
			return fmt.Errorf("nodeapi: read reaped attempt %q: %w", attemptID, err)
		}
		s.pruneReapedOffer(ctx, poolID, att)
		s.revokeAttemptCredentials(ctx, att, "lease_expired")
		if err := s.releaseAttemptBudget(ctx, att); err != nil {
			return fmt.Errorf("nodeapi: release reaped attempt %q budget: %w", attemptID, err)
		}
	}
	return nil
}

// attemptBudgetID reads the immutable dispatch snapshot. Legacy attempts fall
// back to the job document because they were created without that snapshot.
func (s *Service) attemptBudgetID(ctx context.Context, att Attempt) (string, error) {
	if att.budgetID != nil {
		return *att.budgetID, nil
	}
	if att.JobID == "" {
		return "", nil
	}
	raw, _, err := s.deps.Entities.Load(ctx, domain.KindJob, att.JobID)
	if errors.Is(err, redisstore.ErrNotFound) {
		return "", nil // Legacy and test fixtures can have no job projection.
	}
	if err != nil {
		return "", fmt.Errorf("nodeapi: load job for attempt budget: %w", err)
	}
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		return "", fmt.Errorf("nodeapi: decode job for attempt budget: %w", err)
	}
	if job.BudgetID == nil {
		return "", nil
	}
	return *job.BudgetID, nil
}

func (s *Service) releaseAttemptBudget(ctx context.Context, att Attempt) error {
	budgetID, err := s.attemptBudgetID(ctx, att)
	if err != nil || budgetID == "" {
		return err
	}
	_, err = s.deps.Store.BudgetRelease(ctx, budgetID, att.ID, s.cfg.WritePin)
	if err != nil {
		return fmt.Errorf("nodeapi: release attempt budget: %w", err)
	}
	return nil
}

func (s *Service) extendAttemptBudget(ctx context.Context, att Attempt, expiresAtMs int64) error {
	budgetID, err := s.attemptBudgetID(ctx, att)
	if err != nil || budgetID == "" {
		return err
	}
	_, err = s.deps.Store.ExtendBudgetReservation(ctx, budgetID, att.ID, expiresAtMs, s.cfg.WritePin)
	if err != nil {
		return fmt.Errorf("nodeapi: extend attempt budget: %w", err)
	}
	return nil
}

func (s *Service) protectAttemptBudget(ctx context.Context, att Attempt, expiresAtMs int64) error {
	budgetID, err := s.attemptBudgetID(ctx, att)
	if err != nil || budgetID == "" {
		return err
	}
	_, err = s.deps.Store.ProtectBudgetReservation(ctx, budgetID, att.ID, expiresAtMs, s.cfg.WritePin)
	if err != nil {
		return fmt.Errorf("nodeapi: protect attempt budget: %w", err)
	}
	return nil
}

type attemptBudgetSettler interface {
	SettleBudget(ctx context.Context, budgetID, reservationID string, actualUnits int64) (bool, int64, error)
}

// BudgetSettlementCounts reports settlement calls by result, including retries.
func (s *Service) BudgetSettlementCounts() (settled, failed uint64) {
	return s.settlementOK.Load(), s.settlementErrors.Load()
}

// CredentialRevocationCounts reports best-effort credential revocation calls
// by result across attempt completions and lease reapings.
func (s *Service) CredentialRevocationCounts() (revoked, failed uint64) {
	return s.credRevokeOK.Load(), s.credRevokeErrors.Load()
}

func (s *Service) settleAttemptBudget(ctx context.Context, att Attempt) (err error) {
	if att.budgetID != nil && *att.budgetID == "" {
		return nil
	}
	defer func() {
		if err != nil {
			s.settlementErrors.Add(1)
			return
		}
		s.settlementOK.Add(1)
	}()
	if att.budgetID == nil {
		// The current Job is not proof of which account owns an old reservation.
		return fmt.Errorf("nodeapi: attempt %q is missing its reservation budget snapshot", att.ID)
	}
	if att.MeasuredUsage == nil {
		return fmt.Errorf("nodeapi: attempt %q is missing terminal usage", att.ID)
	}
	settler, ok := s.deps.Entities.(attemptBudgetSettler)
	if !ok {
		return ErrNotImplemented
	}
	_, _, err = settler.SettleBudget(ctx, *att.budgetID, att.ID, *att.MeasuredUsage)
	return err
}
