package nodeapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/wsticket"
	"github.com/redis/go-redis/v9"
)

// Config carries Class-C node-plane policy. No operational timer or limit is
// defaulted here; chef-server injects bootstrap/policy values explicitly.
type Config struct {
	AcceptLeaseTTL          time.Duration
	RunningLeaseTTL         time.Duration
	IdempotencyTTL          time.Duration
	IdempotencyTenant       string
	TicketTTL               time.Duration
	TicketTenant            string
	ChannelPollInterval     time.Duration
	SettlementRetryInterval time.Duration
	SettlementScanPageSize  int
	ChannelPageLimit        int
	ReaperBatchSize         int
	MaxBodyBytes            int64
	MaxLogMessages          int
	MaxLogMessageBytes      int64
	MaxStoredLogLines       int64
	LogRetentionTTL         time.Duration
	EventShardCount         int
	WritePin                redisstore.Pin
	Logger                  *slog.Logger
}

func (c Config) validate() error {
	checks := []struct {
		invalid bool
		msg     string
	}{
		{c.AcceptLeaseTTL < time.Millisecond, "nodeapi: accept lease TTL must be positive"},
		{c.RunningLeaseTTL < time.Millisecond, "nodeapi: running lease TTL must be positive"},
		{c.IdempotencyTTL < time.Millisecond, "nodeapi: idempotency TTL must be positive"},
		{c.IdempotencyTenant == "", "nodeapi: idempotency tenant is required"},
		{c.TicketTTL < time.Millisecond, "nodeapi: ticket TTL must be positive"},
		{c.TicketTenant == "", "nodeapi: ticket tenant is required"},
		{c.ChannelPollInterval < time.Millisecond, "nodeapi: channel poll interval must be positive"},
		{c.SettlementRetryInterval < time.Millisecond, "nodeapi: settlement retry interval must be positive"},
		{c.SettlementScanPageSize < 1, "nodeapi: settlement scan page size must be positive"},
		{c.ChannelPageLimit < 1, "nodeapi: channel page limit must be positive"},
		{c.ReaperBatchSize < 1, "nodeapi: reaper batch size must be positive"},
		{c.MaxBodyBytes < 1, "nodeapi: max body bytes must be positive"},
		{c.MaxLogMessages < 1, "nodeapi: max log messages must be positive"},
		{c.MaxLogMessageBytes < 1, "nodeapi: max log message bytes must be positive"},
		{c.MaxStoredLogLines < 1, "nodeapi: max stored log lines must be positive"},
		{c.LogRetentionTTL < time.Millisecond, "nodeapi: log retention TTL must be positive"},
		{!domain.ValidEventShardCount(c.EventShardCount), fmt.Sprintf("nodeapi: event shard count must be between 1 and %d", domain.EventShardCount)},
	}
	for _, check := range checks {
		if check.invalid {
			return errors.New(check.msg)
		}
	}
	return nil
}

// Dependencies are the production ports the node plane uses. The lease
// mutations themselves stay inside redisstore Lua; entity documents remain in
// the control-plane entity store.
type Dependencies struct {
	Entities    domain.EntityStore
	Outbox      domain.EventOutbox
	Store       *redisstore.Store
	Slots       redisstore.SlotClientProvider
	Idempotency *redisstore.IdempotencyStore
	Tickets     wsticket.Store
	Clock       domain.Clock
	IDs         *domain.ULIDGenerator
}

func (d Dependencies) validate() error {
	switch {
	case d.Entities == nil:
		return errors.New("nodeapi: nil entity store")
	case d.Outbox == nil:
		return errors.New("nodeapi: nil event outbox")
	case d.Store == nil:
		return errors.New("nodeapi: nil redis store")
	case d.Slots == nil:
		return errors.New("nodeapi: nil slot client provider")
	case d.Idempotency == nil:
		return errors.New("nodeapi: nil idempotency store")
	case d.Tickets == nil:
		return errors.New("nodeapi: nil ticket store")
	case d.Clock == nil:
		return errors.New("nodeapi: nil clock")
	case d.IDs == nil:
		return errors.New("nodeapi: nil ID generator")
	default:
		return nil
	}
}

// Service is the transport-neutral plane-2 application service.
type Service struct {
	budgetActionMu     sync.Mutex
	budgetActionCursor string
	cfg                Config
	deps               Dependencies

	settlementOK     atomic.Uint64
	settlementErrors atomic.Uint64
}

func NewService(cfg Config, deps Dependencies) (*Service, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if err := deps.validate(); err != nil {
		return nil, err
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Service{cfg: cfg, deps: deps}, nil
}

var (
	ErrNotFound       = errors.New("nodeapi: not found")
	ErrForbidden      = errors.New("nodeapi: forbidden")
	ErrConflict       = errors.New("nodeapi: conflict")
	ErrBadRequest     = errors.New("nodeapi: bad request")
	ErrUnprocessable  = errors.New("nodeapi: unprocessable entity")
	ErrIdempotency    = errors.New("nodeapi: idempotency key conflict")
	ErrNotImplemented = errors.New("nodeapi: backing service unavailable")
)

type Enrollment struct {
	ID           string                    `json:"id"`
	Capabilities []string                  `json:"capabilities"`
	Resources    domain.Resources          `json:"resources"`
	Status       domain.RegistrationStatus `json:"status"`
	SystemID     *string                   `json:"system_id,omitempty"`
	CreatedAt    time.Time                 `json:"created_at"`
	UpdatedAt    time.Time                 `json:"updated_at"`
	Revision     int64                     `json:"revision"`
}

// AttemptJob is the exact execution identity exposed to the current lease
// holder. It deliberately carries no secret material and no execution result;
// it is input provenance only.
type AttemptJob struct {
	JobID             string                    `json:"job_id"`
	SourceID          string                    `json:"source_id"`
	ProfileID         string                    `json:"profile_id"`
	TrustTier         string                    `json:"trust_tier"`
	HandoffMode       domain.HandoffMode        `json:"handoff_mode"`
	CancelRequested   bool                      `json:"cancel_requested,omitempty"`
	Impact            domain.JobImpact          `json:"impact"`
	ToolchainBindings []domain.ToolchainBinding `json:"toolchain_bindings,omitempty"`
}

type Attempt struct {
	budgetAction       string
	cancelRequested    bool
	budgetID           *string // Nil denotes a legacy attempt without reservation ownership.
	claimedAtMs        int64
	renewedAtMs        int64
	reconciledAtMs     int64
	ID                 string               `json:"id"`
	JobID              string               `json:"job_id"`
	SystemID           string               `json:"system_id"`
	PoolID             string               `json:"-"`
	FenceToken         int64                `json:"fence_token"`
	LeaseExpiresAtMs   int64                `json:"lease_expires_at_ms"`
	CancelRequested    *bool                `json:"cancel_requested,omitempty"`
	HandoffMode        domain.HandoffMode   `json:"handoff_mode"`
	IsolationClass     string               `json:"isolation_class"`
	EstimatedUnits     int64                `json:"estimated_units"`
	MeasuredUsage      *int64               `json:"measured_usage,omitempty"`
	MeasuredDurationMS *int64               `json:"measured_duration_ms,omitempty"`
	LogComplete        *bool                `json:"log_complete,omitempty"`
	ExecutorDigest     *string              `json:"executor_digest,omitempty"`
	State              domain.AttemptState  `json:"state"`
	OutcomeClass       *domain.OutcomeClass `json:"outcome_class,omitempty"`
	Revision           int64                `json:"revision"`
	CreatedAt          time.Time            `json:"created_at"`
	UpdatedAt          time.Time            `json:"updated_at"`
	SchemaVersion      string               `json:"schema_version"`
}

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
	return s.deps.Idempotency.Commit(ctx, s.cfg.IdempotencyTenant, scope+":"+key, hashRequest(raw), status, "", body, s.cfg.IdempotencyTTL)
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
	if len(fields) == 0 || fields["state"] == "" {
		return Attempt{}, fmt.Errorf("%w: attempt %q", ErrNotFound, attemptID)
	}
	out := Attempt{
		SchemaVersion:    string(domain.SchemaV1),
		ID:               attemptID,
		budgetAction:     fields["budget_action"],
		claimedAtMs:      parseInt(fields["claimed_ms"]),
		renewedAtMs:      parseInt(fields["renewed_ms"]),
		reconciledAtMs:   parseInt(fields["reconciled_ms"]),
		PoolID:           poolID,
		JobID:            fields["job"],
		SystemID:         fields["sys"],
		FenceToken:       parseInt(fields["fence"]),
		LeaseExpiresAtMs: parseInt(fields["lease_exp"]),
		HandoffMode:      domain.HandoffMode(fields["kind"]),
		IsolationClass:   fields["isolation"],
		EstimatedUnits:   parseInt(fields["estimated_units"]),
		State:            domain.AttemptState(fields["state"]),
		Revision:         parseInt(fields["revision"]),
		CreatedAt:        msTime(parseInt(fields["created_ms"])),
		UpdatedAt:        msTime(parseInt(fields["updated_ms"])),
	}
	return out, applyAttemptOptionalEvidence(fields, attemptID, &out)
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
	if rec.Outcome == redisstore.IdemReplay {
		return wsticket.Record{}, rec.StatusCode, rec.Body, nil
	}
	sys, err := s.loadSystem(ctx, sysID)
	if err != nil {
		s.abortIdem(ctx, "ws-ticket", idemKey, rawBody)
		return wsticket.Record{}, 0, nil, err
	}
	if sys.Status != domain.SystemOnline {
		s.abortIdem(ctx, "ws-ticket", idemKey, rawBody)
		return wsticket.Record{}, 0, nil, fmt.Errorf("%w: system is not online", ErrConflict)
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

// OfferedAttempts reads the active unexpired pool lease projection for work
// assigned to this system. The canonical entity record is dispatch evidence,
// not the live lease state; using it here would re-offer terminal attempts forever.
func (s *Service) OfferedAttempts(ctx context.Context, sysID string) ([]Attempt, error) {
	sys, err := s.systemAndPool(ctx, sysID)
	if err != nil {
		return nil, err
	}
	leasesKey, err := redisstore.PoolLeasesKey(sys.PoolID)
	if err != nil {
		return nil, err
	}
	c, err := s.cmd(ctx, leasesKey)
	if err != nil {
		return nil, err
	}
	out := make([]Attempt, 0)
	offset := int64(0)
	nowMs := s.deps.Store.NowMs()
	for len(out) < s.cfg.ChannelPageLimit {
		ids, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
			Key:     leasesKey,
			Start:   "(" + strconv.FormatInt(nowMs, 10),
			Stop:    "+inf",
			ByScore: true,
			Offset:  offset,
			Count:   int64(s.cfg.ChannelPageLimit),
		}).Result()
		if err != nil {
			return nil, fmt.Errorf("nodeapi: scan active leases: %w", err)
		}
		if len(ids) == 0 {
			break
		}
		offset += int64(len(ids))
		for _, attemptID := range ids {
			projection, err := s.readAttempt(ctx, sys.PoolID, attemptID)
			if errors.Is(err, ErrNotFound) {
				continue
			}
			if err != nil {
				return nil, err
			}
			if projection.SystemID != sysID || projection.State != domain.AttemptOffered {
				continue
			}
			out = append(out, projection)
			if len(out) >= s.cfg.ChannelPageLimit {
				break
			}
		}
		if len(ids) < s.cfg.ChannelPageLimit {
			break
		}
	}
	return out, nil
}

func (s *Service) ChannelPollInterval() time.Duration { return s.cfg.ChannelPollInterval }

func (s *Service) MaxBodyBytes() int64 { return s.cfg.MaxBodyBytes }

// EnrollNode creates a registration document. Approval/binding to a System is
// deliberately control-plane work; the node plane never self-promotes.
func (s *Service) EnrollNode(ctx context.Context, idemKey string, rawBody []byte, capabilities []string, resources domain.Resources) (Enrollment, int, []byte, error) {
	rec, err := s.beginIdem(ctx, "enroll", idemKey, rawBody)
	if err != nil {
		return Enrollment{}, 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		var replayed Enrollment
		if err := json.Unmarshal(rec.Body, &replayed); err != nil {
			return Enrollment{}, 0, nil, fmt.Errorf("nodeapi: decode enrollment replay: %w", err)
		}
		return replayed, rec.StatusCode, rec.Body, nil
	}
	if len(capabilities) == 0 || resources.CPUMillis < 1 || resources.MemoryBytes < 1 {
		s.abortIdem(ctx, "enroll", idemKey, rawBody)
		return Enrollment{}, 0, nil, fmt.Errorf("%w: capabilities and positive cpu/memory resources are required", ErrUnprocessable)
	}
	id, err := s.deps.IDs.NewEntityID(domain.KindRegistration)
	if err != nil {
		return Enrollment{}, 0, nil, err
	}
	now := s.deps.Clock.Now().UTC()
	reg := domain.Registration{
		Envelope:     domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Status:       domain.RegistrationPending,
		Resources:    resources,
		Capabilities: append([]string(nil), capabilities...),
	}
	raw, err := json.Marshal(reg)
	if err != nil {
		return Enrollment{}, 0, nil, err
	}
	if err := s.deps.Entities.Create(ctx, domain.KindRegistration, raw); err != nil {
		s.abortIdem(ctx, "enroll", idemKey, rawBody)
		return Enrollment{}, 0, nil, err
	}
	body, _ := json.Marshal(reg)
	if err := s.commitIdem(ctx, "enroll", idemKey, rawBody, 201, body); err != nil {
		return Enrollment{}, 0, nil, err
	}
	return enrollmentFromDomain(reg), 201, body, nil
}

func enrollmentFromDomain(reg domain.Registration) Enrollment {
	return Enrollment{
		ID:           reg.ID,
		Capabilities: append([]string(nil), reg.Capabilities...),
		Resources:    reg.Resources,
		Status:       reg.Status,
		SystemID:     reg.SystemID,
		CreatedAt:    reg.CreatedAt,
		UpdatedAt:    reg.UpdatedAt,
		Revision:     reg.Revision,
	}
}

func (s *Service) GetEnrollment(ctx context.Context, regID string) (Enrollment, error) {
	raw, _, err := s.deps.Entities.Load(ctx, domain.KindRegistration, regID)
	if err != nil {
		return Enrollment{}, fmt.Errorf("%w: registration %q", ErrNotFound, regID)
	}
	var reg domain.Registration
	if err := json.Unmarshal(raw, &reg); err != nil {
		return Enrollment{}, fmt.Errorf("nodeapi: decode registration: %w", err)
	}
	return enrollmentFromDomain(reg), nil
}

// Heartbeat validates the bound system and projects live capacity into the
// pool system hash used by lease Lua. Entity status remains control-owned.
func (s *Service) Heartbeat(ctx context.Context, sysID, idemKey string, rawBody []byte, availableSlots int64, resources domain.Resources) (int, []byte, error) {
	if availableSlots < 0 || resources.CPUMillis < 1 || resources.MemoryBytes < 1 {
		return 0, nil, fmt.Errorf("%w: invalid heartbeat capacity", ErrUnprocessable)
	}
	rec, err := s.beginIdem(ctx, "heartbeat/"+sysID, idemKey, rawBody)
	if err != nil {
		return 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return rec.StatusCode, rec.Body, nil
	}
	sys, err := s.loadSystem(ctx, sysID)
	if err != nil {
		s.abortIdem(ctx, "heartbeat/"+sysID, idemKey, rawBody)
		return 0, nil, err
	}
	if err := s.deps.Store.ProjectHeartbeat(ctx, sys.PoolID, sysID, sys.Status, availableSlots, resources, s.cfg.WritePin); err != nil {
		return 0, nil, fmt.Errorf("nodeapi: heartbeat projection: %w", err)
	}
	body, _ := json.Marshal(map[string]string{"id": sysID, "state": "accepted"})
	if err := s.commitIdem(ctx, "heartbeat/"+sysID, idemKey, rawBody, 202, body); err != nil {
		return 0, nil, err
	}
	return 202, body, nil
}

func (s *Service) systemAndPool(ctx context.Context, sysID string) (domain.System, error) {
	sys, err := s.loadSystem(ctx, sysID)
	if err != nil {
		return sys, err
	}
	if sys.PoolID == "" {
		return sys, fmt.Errorf("%w: system has no pool", ErrConflict)
	}
	return sys, nil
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

func (s *Service) ClaimLease(ctx context.Context, sysID, idemKey string, rawBody []byte, attemptID string) (Attempt, int, []byte, error) {
	if attemptID == "" {
		return Attempt{}, 0, nil, fmt.Errorf("%w: attempt_id is required", ErrUnprocessable)
	}
	rec, err := s.beginIdem(ctx, "claim/"+sysID, idemKey, rawBody)
	if err != nil {
		return Attempt{}, 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return Attempt{}, rec.StatusCode, rec.Body, nil
	}
	sys, err := s.systemAndPool(ctx, sysID)
	if err != nil {
		s.abortIdem(ctx, "claim/"+sysID, idemKey, rawBody)
		return Attempt{}, 0, nil, err
	}
	if sys.Status != domain.SystemOnline {
		s.abortIdem(ctx, "claim/"+sysID, idemKey, rawBody)
		return Attempt{}, 0, nil, fmt.Errorf("%w: system is not online", ErrConflict)
	}
	before, err := s.readAttempt(ctx, sys.PoolID, attemptID)
	if err != nil {
		s.abortIdem(ctx, "claim/"+sysID, idemKey, rawBody)
		return Attempt{}, 0, nil, err
	}
	leaseExpiresAt, err := s.deps.Store.LeaseExpiryMs(s.cfg.RunningLeaseTTL)
	if err != nil {
		s.abortIdem(ctx, "claim/"+sysID, idemKey, rawBody)
		return Attempt{}, 0, nil, err
	}
	if before.State == domain.AttemptOffered {
		var preflightErr error
		switch {
		case before.SystemID != "" && before.SystemID != sysID:
			preflightErr = redisstore.ErrNotHolder
		case before.LeaseExpiresAtMs <= s.deps.Store.NowMs():
			preflightErr = redisstore.ErrNoLease
		}
		if preflightErr != nil {
			return Attempt{}, 0, nil, s.translateLeaseFailure(ctx, "claim/"+sysID, idemKey, rawBody, preflightErr)
		}
		if err := s.protectAttemptBudget(ctx, before, leaseExpiresAt); err != nil {
			s.abortIdem(ctx, "claim/"+sysID, idemKey, rawBody)
			return Attempt{}, 0, nil, translateLeaseErr(err)
		}
	}
	// Bind recovery to this exact request, not merely to the assigned system.
	claimRequest := hashRequest([]byte(hashRequest([]byte(idemKey)) + hashRequest(rawBody)))
	_, _, err = s.deps.Store.ClaimAttemptWithRecoveryAt(ctx, sys.PoolID, sysID, attemptID, leaseExpiresAt, claimRequest, s.cfg.WritePin)
	if err != nil {
		return Attempt{}, 0, nil, s.translateLeaseFailure(ctx, "claim/"+sysID, idemKey, rawBody, err)
	}
	return s.finishLeaseMutation(ctx, sys.PoolID, attemptID, "claim/"+sysID, idemKey, rawBody)
}

func (s *Service) RenewLease(ctx context.Context, sysID, attemptID string, fence int64, idemKey string, rawBody []byte) (Attempt, int, []byte, error) {
	rec, err := s.beginIdem(ctx, "renew/"+attemptID, idemKey, rawBody)
	if err != nil {
		return Attempt{}, 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return Attempt{}, rec.StatusCode, rec.Body, nil
	}
	sys, err := s.systemAndPool(ctx, sysID)
	if err != nil {
		s.abortIdem(ctx, "renew/"+attemptID, idemKey, rawBody)
		return Attempt{}, 0, nil, err
	}
	before, err := s.readAttempt(ctx, sys.PoolID, attemptID)
	if err != nil {
		s.abortIdem(ctx, "renew/"+attemptID, idemKey, rawBody)
		return Attempt{}, 0, nil, err
	}
	var preflightErr error
	switch {
	case before.FenceToken != fence:
		preflightErr = redisstore.ErrFenceMismatch
	case before.SystemID != sysID:
		preflightErr = redisstore.ErrNotHolder
	case before.State != domain.AttemptClaimed && before.State != domain.AttemptRunning:
		preflightErr = redisstore.ErrAttemptState
	case before.LeaseExpiresAtMs <= s.deps.Store.NowMs():
		preflightErr = redisstore.ErrNoLease
	}
	if preflightErr != nil {
		return Attempt{}, 0, nil, s.translateLeaseFailure(ctx, "renew/"+attemptID, idemKey, rawBody, preflightErr)
	}
	leaseExpiresAt, err := s.deps.Store.LeaseExpiryMs(s.cfg.RunningLeaseTTL)
	if err != nil {
		s.abortIdem(ctx, "renew/"+attemptID, idemKey, rawBody)
		return Attempt{}, 0, nil, err
	}
	if err := s.protectAttemptBudget(ctx, before, leaseExpiresAt); err != nil {
		s.abortIdem(ctx, "renew/"+attemptID, idemKey, rawBody)
		return Attempt{}, 0, nil, translateLeaseErr(err)
	}
	_, err = s.deps.Store.RenewLeaseAt(ctx, sys.PoolID, sysID, attemptID, fence, leaseExpiresAt, s.cfg.WritePin)
	if err != nil {
		return Attempt{}, 0, nil, s.translateLeaseFailure(ctx, "renew/"+attemptID, idemKey, rawBody, err)
	}
	return s.finishLeaseMutation(ctx, sys.PoolID, attemptID, "renew/"+attemptID, idemKey, rawBody)
}

func (s *Service) finishLeaseMutation(ctx context.Context, poolID, attemptID, scope, idemKey string, rawBody []byte) (Attempt, int, []byte, error) {
	att, err := s.readAttempt(ctx, poolID, attemptID)
	if err != nil {
		s.abortIdem(ctx, scope, idemKey, rawBody)
		return Attempt{}, 0, nil, err
	}
	att.CancelRequested = &att.cancelRequested
	// Only a validated lease mutation can extend the budget reservation.
	if err := s.extendAttemptBudget(ctx, att, att.LeaseExpiresAtMs); err != nil {
		s.abortIdem(ctx, scope, idemKey, rawBody)
		return Attempt{}, 0, nil, translateLeaseErr(err)
	}
	body, err := json.Marshal(att)
	if err != nil {
		return Attempt{}, 0, nil, err
	}
	if err := s.commitIdem(ctx, scope, idemKey, rawBody, 200, body); err != nil {
		s.abortIdem(ctx, scope, idemKey, rawBody)
		return Attempt{}, 0, nil, err
	}
	return att, 200, body, nil
}

func normalizeOutcomeClass(exitCode int64, raw string) (domain.OutcomeClass, error) {
	if raw == "" {
		if exitCode == 0 {
			return domain.OutcomeClassPassed, nil
		}
		return domain.OutcomeClassFailed, nil
	}
	class := domain.OutcomeClass(raw)
	if !class.Valid() {
		return "", fmt.Errorf("%w: outcome_class must be passed, failed, skipped, cancelled, superseded, timed_out, infra_error or missing_evidence", ErrUnprocessable)
	}
	if class == domain.OutcomeClassPassed && exitCode != 0 {
		return "", fmt.Errorf("%w: outcome_class passed requires exit_code 0", ErrUnprocessable)
	}
	return class, nil
}

func outcomeForExit(exitCode int64) redisstore.Outcome {
	class, err := normalizeOutcomeClass(exitCode, "")
	if err != nil || class == domain.OutcomeClassPassed {
		return redisstore.OutcomeSucceeded
	}
	return redisstore.OutcomeFailed
}

func completionMeasuredUsage(before Attempt, measuredUsage *int64) (int64, error) {
	if measuredUsage == nil {
		return before.EstimatedUnits, nil
	}
	if *measuredUsage < 0 || *measuredUsage > 1<<53-1 {
		return 0, fmt.Errorf("%w: measured_usage must be between 0 and 9007199254740991", ErrUnprocessable)
	}
	return *measuredUsage, nil
}

func completionMeasuredDurationMS(measuredDurationMS *int64) (*int64, error) {
	if measuredDurationMS == nil {
		return nil, nil
	}
	if *measuredDurationMS < 0 || *measuredDurationMS > 1<<53-1 {
		return nil, fmt.Errorf("%w: measured_duration_ms must be between 0 and 9007199254740991", ErrUnprocessable)
	}
	return measuredDurationMS, nil
}

func (s *Service) legacyCompletionBudget(ctx context.Context, before Attempt, sysID string, fence int64) (string, error) {
	if before.budgetID != nil || before.FenceToken != fence || before.SystemID != sysID {
		return "", nil
	}
	return s.attemptBudgetID(ctx, before)
}

func (s *Service) logDeferredSettlement(ctx context.Context, att Attempt, err error) {
	if err == nil {
		return
	}
	budgetID := ""
	if att.budgetID != nil {
		budgetID = *att.budgetID
	}
	s.cfg.Logger.WarnContext(ctx, "attempt budget settlement deferred", "attempt_id", att.ID, "budget_id", budgetID, "error", err)
}

func (s *Service) CompleteAttempt(ctx context.Context, sysID, attemptID string, fence int64, exitCode int64, measuredUsage *int64, idemKey string, rawBody []byte) (Attempt, int, []byte, error) {
	return s.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, fence, exitCode, "", "", measuredUsage, nil, nil, idemKey, rawBody)
}

func (s *Service) CompleteAttemptWithOutcomeClass(ctx context.Context, sysID, attemptID string, fence int64, exitCode int64, outcomeClassRaw string, executorDigest string, measuredUsage *int64, measuredDurationMS *int64, logComplete *bool, idemKey string, rawBody []byte) (Attempt, int, []byte, error) {
	scope := "complete/" + attemptID
	rec, err := s.beginIdem(ctx, scope, idemKey, rawBody)
	if err != nil {
		return Attempt{}, 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return Attempt{}, rec.StatusCode, rec.Body, nil
	}
	sys, err := s.systemAndPool(ctx, sysID)
	if err != nil {
		s.abortIdem(ctx, scope, idemKey, rawBody)
		return Attempt{}, 0, nil, err
	}
	before, err := s.readAttempt(ctx, sys.PoolID, attemptID)
	if err != nil {
		s.abortIdem(ctx, scope, idemKey, rawBody)
		return Attempt{}, 0, nil, err
	}
	outcomeClass, err := normalizeOutcomeClass(exitCode, outcomeClassRaw)
	if err != nil {
		s.abortIdem(ctx, scope, idemKey, rawBody)
		return Attempt{}, 0, nil, err
	}
	if executorDigest != "" && !domain.ValidSHA256Digest(executorDigest) {
		s.abortIdem(ctx, scope, idemKey, rawBody)
		return Attempt{}, 0, nil, fmt.Errorf("%w: executor_digest must use sha256:<64 lowercase hex>", ErrUnprocessable)
	}
	measured, err := completionMeasuredUsage(before, measuredUsage)
	if err != nil {
		s.abortIdem(ctx, scope, idemKey, rawBody)
		return Attempt{}, 0, nil, err
	}
	measuredDuration, err := completionMeasuredDurationMS(measuredDurationMS)
	if err != nil {
		s.abortIdem(ctx, scope, idemKey, rawBody)
		return Attempt{}, 0, nil, err
	}
	// Legacy ownership lives in a different slot. Resolve it before the
	// fenced completion records both the snapshot and the settlement intent.
	legacyBudgetID, err := s.legacyCompletionBudget(ctx, before, sysID, fence)
	if err != nil {
		s.abortIdem(ctx, scope, idemKey, rawBody)
		return Attempt{}, 0, nil, err
	}
	if err := s.deps.Store.CompleteAttemptWithLegacyBudgetEvidence(ctx, sys.PoolID, sysID, attemptID, fence, redisstore.Outcome(outcomeClass.TerminalAttemptState()), outcomeClass, strconv.FormatInt(exitCode, 10), executorDigest, measured, measuredDuration, logComplete, legacyBudgetID, s.cfg.WritePin); err != nil {
		return Attempt{}, 0, nil, s.translateLeaseFailure(ctx, scope, idemKey, rawBody, err)
	}
	att, err := s.readAttempt(ctx, sys.PoolID, attemptID)
	if err != nil {
		s.abortIdem(ctx, scope, idemKey, rawBody)
		return Attempt{}, 0, nil, err
	}
	// Terminal replays must settle the amount stored by the first completion.
	s.logDeferredSettlement(ctx, att, s.settleAttemptBudget(ctx, att))
	body, err := json.Marshal(att)
	if err != nil {
		return Attempt{}, 0, nil, err
	}
	if err := s.commitIdem(ctx, scope, idemKey, rawBody, 200, body); err != nil {
		s.abortIdem(ctx, scope, idemKey, rawBody)
		return Attempt{}, 0, nil, err
	}
	return att, 200, body, nil
}

type attemptBudgetSettler interface {
	SettleBudget(ctx context.Context, budgetID, reservationID string, actualUnits int64) (bool, int64, error)
}

// BudgetSettlementCounts reports settlement calls by result, including retries.
func (s *Service) BudgetSettlementCounts() (settled, failed uint64) {
	return s.settlementOK.Load(), s.settlementErrors.Load()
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

// AppendAttemptLogs validates the live lease and appends the bounded log
// batch atomically in the pool slot. The append is keyed monotonically by the
// runner-supplied offset, making exact replays converge on the same fields.
func (s *Service) validateLogBatch(offset int64, messages []string) error {
	if offset < 0 || len(messages) == 0 {
		return fmt.Errorf("%w: offset must be >= 0 and messages non-empty", ErrUnprocessable)
	}
	if len(messages) > s.cfg.MaxLogMessages {
		return fmt.Errorf("%w: too many log messages", ErrUnprocessable)
	}
	for _, msg := range messages {
		if int64(len(msg)) > s.cfg.MaxLogMessageBytes {
			return fmt.Errorf("%w: log message exceeds max bytes", ErrUnprocessable)
		}
	}
	if offset > math.MaxInt64-int64(len(messages)) {
		return fmt.Errorf("%w: log offset overflow", ErrUnprocessable)
	}
	return nil
}

func (s *Service) AppendAttemptLogs(ctx context.Context, sysID, attemptID string, fence, offset int64, messages []string, idemKey string, rawBody []byte) error {
	if err := s.validateLogBatch(offset, messages); err != nil {
		return err
	}
	rec, err := s.beginIdem(ctx, "logs/"+attemptID, idemKey, rawBody)
	if err != nil {
		return err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return nil
	}
	sys, err := s.systemAndPool(ctx, sysID)
	if err != nil {
		s.abortIdem(ctx, "logs/"+attemptID, idemKey, rawBody)
		return err
	}
	if err := s.deps.Store.AppendAttemptLogs(ctx, sys.PoolID, sysID, attemptID, fence, offset, messages, s.cfg.MaxStoredLogLines, s.cfg.LogRetentionTTL, s.cfg.WritePin); err != nil {
		return s.translateLeaseFailure(ctx, "logs/"+attemptID, idemKey, rawBody, err)
	}
	body, _ := json.Marshal(map[string]string{"id": attemptID, "state": "accepted"})
	return s.commitIdem(ctx, "logs/"+attemptID, idemKey, rawBody, 202, body)
}
