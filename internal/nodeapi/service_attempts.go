package nodeapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi/cachepresign"
	domainoutputs "github.com/GroepOnline/Smart-load-orchestra/internal/outputs"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/sidecar"
	"github.com/GroepOnline/Smart-load-orchestra/internal/svctpl"
	"github.com/GroepOnline/Smart-load-orchestra/internal/wsticket"
	"github.com/redis/go-redis/v9"
)

func hashRequest(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (s *attemptQueryService) beginIdem(ctx context.Context, scope, key string, raw []byte) (redisstore.IdempotencyRecord, error) {
	if key == "" {
		return redisstore.IdempotencyRecord{}, fmt.Errorf("%w: Idempotency-Key is required", ErrBadRequest)
	}
	return s.svc.deps.Idempotency.Begin(ctx, s.svc.cfg.IdempotencyTenant, scope+":"+key, hashRequest(raw), "", "", s.svc.cfg.IdempotencyTTL)
}

func (s *attemptQueryService) commitIdem(ctx context.Context, scope, key string, raw []byte, status int, body []byte) error {
	return s.svc.commitIdemWithTTL(ctx, scope, key, raw, status, body, s.svc.cfg.IdempotencyTTL)
}

func (s *attemptQueryService) commitIdemWithTTL(ctx context.Context, scope, key string, raw []byte, status int, body []byte, ttl time.Duration) error {
	return s.svc.deps.Idempotency.Commit(ctx, s.svc.cfg.IdempotencyTenant, scope+":"+key, hashRequest(raw), status, "", body, ttl)
}

func (s *attemptQueryService) abortIdem(ctx context.Context, scope, key string, raw []byte) {
	_ = s.svc.deps.Idempotency.Abort(ctx, s.svc.cfg.IdempotencyTenant, scope+":"+key, hashRequest(raw))
}

func (s *attemptQueryService) loadSystem(ctx context.Context, sysID string) (domain.System, error) {
	raw, _, err := s.svc.deps.Entities.Load(ctx, domain.KindSystem, sysID)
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

func (s *attemptQueryService) cmd(ctx context.Context, key string) (redis.Cmdable, error) {
	return s.svc.deps.Slots.Cmdable(ctx, key)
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

func (s *attemptQueryService) readAttempt(ctx context.Context, poolID, attemptID string) (Attempt, error) {
	key, err := redisstore.PoolAttemptKey(poolID, attemptID)
	if err != nil {
		return Attempt{}, err
	}
	c, err := s.svc.cmd(ctx, key)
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
	if v := fields["cache_telemetry"]; v != "" {
		ct, err := cachepresign.ParseAttemptCacheTelemetry(v, attemptID)
		if err != nil {
			return err
		}
		out.CacheTelemetry = ct
	}
	if v := fields["outcome_class"]; v != "" {
		class := domain.OutcomeClass(v)
		if !class.Valid() {
			return fmt.Errorf("nodeapi: attempt %q has invalid outcome class %q", attemptID, v)
		}
		out.OutcomeClass = &class
	}
	if v := fields["outputs_json"]; v != "" {
		outputs, err := domainoutputs.DecodeJSON(v)
		if err != nil {
			return fmt.Errorf("nodeapi: attempt %q has invalid outputs: %w", attemptID, err)
		}
		out.Outputs = outputs
	}
	ev, err := cachepresign.ParseAttemptEvidence(fields, attemptID)
	if err != nil {
		return err
	}
	out.AttemptEvidence = ev
	return validateAttemptOutcomeEvidence(attemptID, out)
}

// GetAttemptJob returns the canonical job impact for a live claimed or
// running attempt held by systemID. Terminal or expired attempts do not expose
// execution input because a stale holder must not start or restart work from
// it.
func (s *attemptQueryService) GetAttemptJob(ctx context.Context, sysID, attemptID string) (AttemptJob, error) {
	sys, err := s.svc.systemAndPool(ctx, sysID)
	if err != nil {
		return AttemptJob{}, err
	}
	att, err := s.svc.readAttempt(ctx, sys.PoolID, attemptID)
	if err != nil {
		return AttemptJob{}, err
	}
	if att.SystemID != sysID {
		return AttemptJob{}, fmt.Errorf("%w: attempt %q is not held by system %q", ErrForbidden, attemptID, sysID)
	}
	if att.State != domain.AttemptClaimed && att.State != domain.AttemptRunning {
		return AttemptJob{}, fmt.Errorf("%w: attempt %q is not claimed or running", ErrConflict, attemptID)
	}
	if att.LeaseExpiresAtMs <= s.svc.deps.Store.NowMs() {
		return AttemptJob{}, fmt.Errorf("%w: attempt %q lease is expired", ErrConflict, attemptID)
	}
	raw, _, err := s.svc.deps.Entities.Load(ctx, domain.KindJob, att.JobID)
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
		return AttemptJob{}, fmt.Errorf("%w: bind system toolchain capabilities: %w", ErrUnprocessable, err)
	}
	pol, err := s.svc.resolveAttemptJobPolicy(ctx, sys.PoolID, job, att.IsolationClass)
	if err != nil {
		return AttemptJob{}, err
	}
	return AttemptJob{
		JobID: job.ID, SourceID: job.SourceID, ProfileID: job.ProfileID, TrustTier: job.TrustTier, HandoffMode: job.HandoffMode,
		CancelRequested: att.cancelRequested, Resources: pol.resources, CachePolicy: pol.cachePolicy, Cache: pol.cache,
		IsolationSpec: pol.isolationSpec, RunnerImageMaxAgeDays: pol.imageMaxAgeDays,
		ServiceRefs: slices.Clone(job.ServiceRefs), ServiceTemplates: pol.serviceTemplates, DependsOn: job.DependsOn,
		ResolvedOutputs: job.ResolvedOutputs.Clone(), Impact: *job.Impact, ToolchainBindings: bindings,
		TriggerContext: job.TriggerContext.Clone(), Services: sidecar.CloneServiceContainers(job.Services),
	}, nil
}

type attemptJobPolicy struct {
	resources        *domain.Resources
	cachePolicy      string
	cache            *AttemptCacheConfig
	isolationSpec    map[string]any
	imageMaxAgeDays  int64
	serviceTemplates map[string]domain.ServiceTemplate
}

func (s *attemptQueryService) resolveAttemptJobPolicy(ctx context.Context, poolID string, job domain.Job, isolationClass string) (attemptJobPolicy, error) {
	var pol attemptJobPolicy
	var profile *domain.ExecutionProfile
	raw, _, err := s.svc.deps.Entities.Load(ctx, domain.KindExecutionProfile, job.ProfileID)
	if err != nil {
		if !errors.Is(err, redisstore.ErrNotFound) {
			return attemptJobPolicy{}, fmt.Errorf("nodeapi: load execution profile %q: %w", job.ProfileID, err)
		}
		if len(job.ServiceRefs) > 0 {
			return attemptJobPolicy{}, fmt.Errorf("%w: execution profile %q not found for service_refs", ErrUnprocessable, job.ProfileID)
		}
	} else {
		var loaded domain.ExecutionProfile
		if err := json.Unmarshal(raw, &loaded); err != nil {
			return attemptJobPolicy{}, fmt.Errorf("nodeapi: decode execution profile %q: %w", job.ProfileID, err)
		}
		profile = &loaded
		pol.resources = svctpl.CloneResources(loaded.DefaultResources)
		pol.cachePolicy = loaded.CachePolicy
		if spec := loaded.SpecsByIsolation[isolationClass]; len(spec) > 0 {
			pol.isolationSpec = spec
		}
		if resolved, err := svctpl.ResolveSelected(job.ServiceRefs, loaded.ServiceTemplates); err != nil {
			return attemptJobPolicy{}, fmt.Errorf("%w: %w", ErrUnprocessable, err)
		} else if len(resolved) > 0 {
			pol.serviceTemplates = resolved
		}
	}
	if job.ResourcesOverride != nil {
		pol.resources = svctpl.CloneResources(*job.ResourcesOverride)
	}
	store, err := cachepresign.ResolveAttemptCacheStore(ctx, s.svc.deps.Entities, poolID, profile)
	if err != nil {
		return attemptJobPolicy{}, err
	}
	pol.cache = cachepresign.ConfigFromStore(store, job.TrustTier)
	if rawPols, _, scanErr := s.svc.deps.Entities.Scan(ctx, domain.KindPlatformPolicy, "", 1); scanErr == nil && len(rawPols) > 0 {
		var platPol domain.PlatformPolicy
		if json.Unmarshal(rawPols[0], &platPol) == nil && platPol.RunnerImageMaxAgeDays > 0 {
			pol.imageMaxAgeDays = platPol.RunnerImageMaxAgeDays
		}
	}
	return pol, nil
}

// IssueTicket mints a one-time channel ticket for an online system under the
// Idempotency-Key saga. The ticket subject is the system ID, so a ticket can
// never be replayed against another system's channel.
func (s *attemptQueryService) IssueTicket(ctx context.Context, sysID, idemKey string) (wsticket.Record, int, []byte, error) {
	rawBody := []byte("ws-ticket:" + sysID)
	rec, err := s.svc.beginIdem(ctx, "ws-ticket", idemKey, rawBody)
	if err != nil {
		return wsticket.Record{}, 0, nil, err
	}
	replay := rec.Outcome == redisstore.IdemReplay
	sys, err := s.svc.loadSystem(ctx, sysID)
	if err == nil && sys.Status != domain.SystemOnline {
		err = fmt.Errorf("%w: system is not online", ErrConflict)
	}
	if err != nil {
		if !replay {
			s.svc.abortIdem(ctx, "ws-ticket", idemKey, rawBody)
		}
		return wsticket.Record{}, 0, nil, err
	}
	if replay {
		return wsticket.Record{}, rec.StatusCode, rec.Body, nil
	}
	ticket, err := s.svc.deps.Tickets.Issue(ctx, sysID, s.svc.cfg.TicketTTL)
	if err != nil {
		s.svc.abortIdem(ctx, "ws-ticket", idemKey, rawBody)
		return wsticket.Record{}, 0, nil, err
	}
	body, err := json.Marshal(struct {
		ExpiresAt time.Time `json:"expires_at"`
		Ticket    string    `json:"ticket"`
	}{ExpiresAt: ticket.ExpiresAt, Ticket: ticket.Token})
	if err != nil {
		return wsticket.Record{}, 0, nil, err
	}
	if err := s.svc.commitIdem(ctx, "ws-ticket", idemKey, rawBody, 200, body); err != nil {
		return wsticket.Record{}, 0, nil, err
	}
	return ticket, 200, body, nil
}

// ConsumeTicket atomically consumes a ticket and binds it to sysID.
func (s *attemptQueryService) ConsumeTicket(ctx context.Context, sysID, token string) error {
	if sysID == "" || token == "" {
		return ErrBadRequest
	}
	rec, err := s.svc.deps.Tickets.Consume(ctx, token)
	if err != nil {
		if errors.Is(err, wsticket.ErrNotFound) {
			return ErrForbidden
		}
		return err
	}
	if rec.Subject != sysID {
		return ErrForbidden
	}
	if !rec.ExpiresAt.After(s.svc.deps.Clock.Now()) {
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

func (s *attemptQueryService) translateLeaseFailure(ctx context.Context, scope, key string, rawBody []byte, err error) error {
	if leaseValidationFailure(err) {
		s.svc.abortIdem(ctx, scope, key, rawBody)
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
		return fmt.Errorf("%w: %w", ErrConflict, err)
	default:
		return err
	}
}

// attemptBudgetID reads the immutable dispatch snapshot. Legacy attempts fall
// back to the job document because they were created without that snapshot.
func (s *attemptQueryService) attemptBudgetID(ctx context.Context, att Attempt) (string, error) {
	if att.budgetID != nil {
		return *att.budgetID, nil
	}
	if att.JobID == "" {
		return "", nil
	}
	raw, _, err := s.svc.deps.Entities.Load(ctx, domain.KindJob, att.JobID)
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

func (s *attemptQueryService) releaseAttemptBudget(ctx context.Context, att Attempt) error {
	budgetID, err := s.svc.attemptBudgetID(ctx, att)
	if err != nil || budgetID == "" {
		return err
	}
	_, err = s.svc.deps.Store.BudgetRelease(ctx, budgetID, att.ID, s.svc.cfg.WritePin)
	if err != nil {
		return fmt.Errorf("nodeapi: release attempt budget: %w", err)
	}
	return nil
}

func (s *attemptQueryService) extendAttemptBudget(ctx context.Context, att Attempt, expiresAtMs int64) error {
	budgetID, err := s.svc.attemptBudgetID(ctx, att)
	if err != nil || budgetID == "" {
		return err
	}
	_, err = s.svc.deps.Store.ExtendBudgetReservation(ctx, budgetID, att.ID, expiresAtMs, s.svc.cfg.WritePin)
	if err != nil {
		return fmt.Errorf("nodeapi: extend attempt budget: %w", err)
	}
	return nil
}

func (s *attemptQueryService) protectAttemptBudget(ctx context.Context, att Attempt, expiresAtMs int64) error {
	budgetID, err := s.svc.attemptBudgetID(ctx, att)
	if err != nil || budgetID == "" {
		return err
	}
	_, err = s.svc.deps.Store.ProtectBudgetReservation(ctx, budgetID, att.ID, expiresAtMs, s.svc.cfg.WritePin)
	if err != nil {
		return fmt.Errorf("nodeapi: protect attempt budget: %w", err)
	}
	return nil
}

type attemptBudgetSettler interface {
	SettleBudget(ctx context.Context, budgetID, reservationID string, actualUnits int64) (bool, int64, error)
}

// BudgetSettlementCounts reports settlement calls by result, including retries.
func (s *attemptQueryService) BudgetSettlementCounts() (settled, failed uint64) {
	return s.settlement.ok.Load(), s.settlement.errors.Load()
}

// CredentialRevocationCounts reports best-effort credential revocation calls
// by result across attempt completions and lease reapings.
func (s *attemptQueryService) CredentialRevocationCounts() (revoked, failed uint64) {
	return s.svc.revoke.ok.Load(), s.svc.revoke.errors.Load()
}

func (s *attemptQueryService) settleAttemptBudget(ctx context.Context, att Attempt) (err error) {
	if att.budgetID != nil && *att.budgetID == "" {
		return nil
	}
	defer func() {
		if err != nil {
			s.settlement.errors.Add(1)
			return
		}
		s.settlement.ok.Add(1)
	}()
	if att.budgetID == nil {
		// The current Job is not proof of which account owns an old reservation.
		return fmt.Errorf("nodeapi: attempt %q is missing its reservation budget snapshot", att.ID)
	}
	if att.MeasuredUsage == nil {
		return fmt.Errorf("nodeapi: attempt %q is missing terminal usage", att.ID)
	}
	settler, ok := s.svc.deps.Entities.(attemptBudgetSettler)
	if !ok {
		return ErrNotImplemented
	}
	_, _, err = settler.SettleBudget(ctx, *att.budgetID, att.ID, *att.MeasuredUsage)
	return err
}
