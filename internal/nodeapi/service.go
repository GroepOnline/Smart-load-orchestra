package nodeapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/redis/go-redis/v9"
)

// Config carries Class-C node-plane policy. No operational timer or limit is
// defaulted here; chef-server injects bootstrap/policy values explicitly.
type Config struct {
	AcceptLeaseTTL         time.Duration
	RunningLeaseTTL        time.Duration
	IdempotencyInflightTTL time.Duration
	IdempotencyDoneTTL     time.Duration
	IdempotencyTenant      string
	MaxBodyBytes           int64
	MaxLogMessages         int
	MaxLogMessageBytes     int64
	MaxStoredLogLines      int64
	LogRetentionTTL        time.Duration
	WritePin               redisstore.Pin
}

func (c Config) validate() error {
	switch {
	case c.AcceptLeaseTTL < time.Millisecond:
		return errors.New("nodeapi: accept lease TTL must be positive")
	case c.RunningLeaseTTL < time.Millisecond:
		return errors.New("nodeapi: running lease TTL must be positive")
	case c.IdempotencyInflightTTL < time.Millisecond:
		return errors.New("nodeapi: idempotency inflight TTL must be positive")
	case c.IdempotencyDoneTTL < time.Millisecond:
		return errors.New("nodeapi: idempotency done TTL must be positive")
	case c.IdempotencyTenant == "":
		return errors.New("nodeapi: idempotency tenant is required")
	case c.MaxBodyBytes < 1:
		return errors.New("nodeapi: max body bytes must be positive")
	case c.MaxLogMessages < 1:
		return errors.New("nodeapi: max log messages must be positive")
	case c.MaxLogMessageBytes < 1:
		return errors.New("nodeapi: max log message bytes must be positive")
	case c.MaxStoredLogLines < 1:
		return errors.New("nodeapi: max stored log lines must be positive")
	case c.LogRetentionTTL < time.Millisecond:
		return errors.New("nodeapi: log retention TTL must be positive")
	default:
		return nil
	}
}

// Dependencies are the production ports the node plane uses. The lease
// mutations themselves stay inside redisstore Lua; entity documents remain in
// the control-plane entity store.
type Dependencies struct {
	Entities    domain.EntityStore
	Store       *redisstore.Store
	Slots       redisstore.SlotClientProvider
	Idempotency *redisstore.IdempotencyStore
	Clock       domain.Clock
	IDs         *domain.ULIDGenerator
}

func (d Dependencies) validate() error {
	switch {
	case d.Entities == nil:
		return errors.New("nodeapi: nil entity store")
	case d.Store == nil:
		return errors.New("nodeapi: nil redis store")
	case d.Slots == nil:
		return errors.New("nodeapi: nil slot client provider")
	case d.Idempotency == nil:
		return errors.New("nodeapi: nil idempotency store")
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
	cfg  Config
	deps Dependencies
}

func NewService(cfg Config, deps Dependencies) (*Service, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if err := deps.validate(); err != nil {
		return nil, err
	}
	return &Service{cfg: cfg, deps: deps}, nil
}

var (
	ErrNotFound            = errors.New("nodeapi: not found")
	ErrForbidden           = errors.New("nodeapi: forbidden")
	ErrConflict            = errors.New("nodeapi: conflict")
	ErrBadRequest          = errors.New("nodeapi: bad request")
	ErrUnprocessable       = errors.New("nodeapi: unprocessable entity")
	ErrIdempotency         = errors.New("nodeapi: idempotency key conflict")
	ErrNotImplemented      = errors.New("nodeapi: backing service unavailable")
	ErrNotHolder           = fmt.Errorf("%w: not lease holder", ErrForbidden)
	ErrSystemNotOnline     = fmt.Errorf("%w: system not online", ErrConflict)
	ErrAttemptNotClaimable = fmt.Errorf("%w: attempt not claimable", ErrConflict)
	ErrAttemptState        = fmt.Errorf("%w: attempt in unexpected state", ErrConflict)
	ErrNoLease             = fmt.Errorf("%w: attempt has no active lease", ErrConflict)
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

type Attempt struct {
	ID               string              `json:"id"`
	JobID            string              `json:"job_id"`
	SystemID         string              `json:"system_id"`
	PoolID           string              `json:"-"`
	FenceToken       int64               `json:"fence_token"`
	LeaseExpiresAtMs int64               `json:"lease_expires_at_ms"`
	HandoffMode      domain.HandoffMode  `json:"handoff_mode"`
	IsolationClass   string              `json:"isolation_class"`
	EstimatedUnits   int64               `json:"estimated_units"`
	MeasuredUsage    *int64              `json:"measured_usage,omitempty"`
	State            domain.AttemptState `json:"state"`
	Revision         int64               `json:"revision"`
	CreatedAt        time.Time           `json:"created_at"`
	UpdatedAt        time.Time           `json:"updated_at"`
	SchemaVersion    string              `json:"schema_version"`
}

func hashRequest(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (s *Service) beginIdem(ctx context.Context, scope, key string, raw []byte, resourceID, poolID string) (redisstore.IdempotencyRecord, error) {
	if key == "" {
		return redisstore.IdempotencyRecord{}, fmt.Errorf("%w: Idempotency-Key is required", ErrBadRequest)
	}
	rec, err := s.deps.Idempotency.Begin(ctx, s.cfg.IdempotencyTenant, scope+":"+key, hashRequest(raw), resourceID, poolID, s.cfg.IdempotencyInflightTTL)
	if err != nil {
		return rec, err
	}
	return rec, nil
}

func (s *Service) commitIdem(ctx context.Context, scope, key string, raw []byte, status int, body []byte) error {
	return s.deps.Idempotency.Commit(ctx, s.cfg.IdempotencyTenant, scope+":"+key, hashRequest(raw), status, "", body, s.cfg.IdempotencyDoneTTL)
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
		return domain.System{}, err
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
	if len(fields) == 0 {
		return Attempt{}, fmt.Errorf("%w: attempt %q", ErrNotFound, attemptID)
	}
	out := Attempt{
		SchemaVersion:    string(domain.SchemaV1),
		ID:               attemptID,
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
	if v := fields["measured_usage"]; v != "" {
		n := parseInt(v)
		out.MeasuredUsage = &n
	}
	return out, nil
}

func validateEnrollmentInput(capabilities []string, resources domain.Resources) error {
	if len(capabilities) == 0 || resources.CPUMillis < 1 || resources.MemoryBytes < 1 {
		return fmt.Errorf("%w: capabilities and positive cpu/memory resources are required", ErrUnprocessable)
	}
	return nil
}

func (s *Service) recoverEnrollment(ctx context.Context, scope, idemKey string, rawBody []byte, id string, recovering bool) (Enrollment, []byte, bool, error) {
	if !recovering {
		return Enrollment{}, nil, false, nil
	}
	existingRaw, _, err := s.deps.Entities.Load(ctx, domain.KindRegistration, id)
	if errors.Is(err, redisstore.ErrNotFound) {
		return Enrollment{}, nil, false, nil
	}
	if err != nil {
		return Enrollment{}, nil, false, err
	}
	var existing domain.Registration
	if err := json.Unmarshal(existingRaw, &existing); err != nil {
		return Enrollment{}, nil, false, fmt.Errorf("nodeapi: decode recovered registration: %w", err)
	}
	if err := s.commitIdem(ctx, scope, idemKey, rawBody, 201, existingRaw); err != nil {
		return Enrollment{}, nil, false, err
	}
	return enrollmentFromDomain(existing), existingRaw, true, nil
}

// EnrollNode creates a registration document. Approval/binding to a System is
// deliberately control-plane work; the node plane never self-promotes.
func (s *Service) EnrollNode(ctx context.Context, idemKey string, rawBody []byte, capabilities []string, resources domain.Resources) (Enrollment, int, []byte, error) {
	const scope = "enroll"
	if err := validateEnrollmentInput(capabilities, resources); err != nil {
		return Enrollment{}, 0, nil, err
	}
	candidateID, err := s.deps.IDs.NewEntityID(domain.KindRegistration)
	if err != nil {
		return Enrollment{}, 0, nil, err
	}
	rec, err := s.beginIdem(ctx, scope, idemKey, rawBody, candidateID, "")
	if err != nil {
		return Enrollment{}, 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return Enrollment{}, rec.StatusCode, rec.Body, nil
	}
	committed := false
	sideEffectFree := true
	defer func() {
		if !committed && sideEffectFree {
			s.abortIdem(ctx, scope, idemKey, rawBody)
		}
	}()
	id := candidateID
	if rec.ResourceID != "" {
		id = rec.ResourceID
	}
	recovered, recoveredRaw, ok, err := s.recoverEnrollment(ctx, scope, idemKey, rawBody, id, rec.Outcome == redisstore.IdemRecover)
	if err != nil {
		sideEffectFree = false
		return Enrollment{}, 0, nil, err
	}
	if ok {
		committed = true
		return recovered, 201, recoveredRaw, nil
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
		if !errors.Is(err, redisstore.ErrAlreadyExists) {
			sideEffectFree = false
		}
		return Enrollment{}, 0, nil, err
	}
	sideEffectFree = false
	if err := s.commitIdem(ctx, scope, idemKey, rawBody, 201, raw); err != nil {
		return Enrollment{}, 0, nil, err
	}
	committed = true
	return enrollmentFromDomain(reg), 201, raw, nil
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
		if errors.Is(err, redisstore.ErrNotFound) {
			return Enrollment{}, fmt.Errorf("%w: registration %q", ErrNotFound, regID)
		}
		return Enrollment{}, err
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
	scope := "heartbeat/" + sysID
	rec, err := s.beginIdem(ctx, scope, idemKey, rawBody, sysID, "")
	if err != nil {
		return 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return rec.StatusCode, rec.Body, nil
	}
	committed := false
	sideEffectFree := true
	defer func() {
		if !committed && sideEffectFree {
			s.abortIdem(ctx, scope, idemKey, rawBody)
		}
	}()
	sys, err := s.systemAndPool(ctx, sysID)
	if err != nil {
		return 0, nil, err
	}
	if err := s.deps.Store.ProjectHeartbeat(ctx, sys.PoolID, sysID, sys.Status, availableSlots, resources, s.cfg.WritePin); err != nil {
		if !errors.Is(err, redisstore.ErrBadInput) {
			sideEffectFree = false
		}
		return 0, nil, fmt.Errorf("nodeapi: heartbeat projection: %w", err)
	}
	sideEffectFree = false
	body, err := json.Marshal(map[string]string{"id": sysID, "state": "accepted"})
	if err != nil {
		return 0, nil, err
	}
	if err := s.commitIdem(ctx, scope, idemKey, rawBody, 202, body); err != nil {
		return 0, nil, err
	}
	committed = true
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

func translateLeaseErr(err error) error {
	switch {
	case errors.Is(err, redisstore.ErrNoAttempt):
		return fmt.Errorf("%w: attempt", ErrNotFound)
	case errors.Is(err, redisstore.ErrFenceMismatch):
		return fmt.Errorf("%w: ERR_FENCE_MISMATCH", ErrConflict)
	case errors.Is(err, redisstore.ErrNotHolder):
		return fmt.Errorf("%w: not lease holder", ErrNotHolder)
	case errors.Is(err, redisstore.ErrSystemNotOnline):
		return fmt.Errorf("%w: system is not online", ErrSystemNotOnline)
	case errors.Is(err, redisstore.ErrAttemptNotClaimable):
		return fmt.Errorf("%w: attempt is not claimable", ErrAttemptNotClaimable)
	case errors.Is(err, redisstore.ErrAttemptState):
		return fmt.Errorf("%w: attempt is in unexpected state", ErrAttemptState)
	case errors.Is(err, redisstore.ErrNoLease):
		return fmt.Errorf("%w: attempt has no active lease", ErrNoLease)
	case errors.Is(err, redisstore.ErrLogLimit):
		return fmt.Errorf("%w: log storage limit exceeded", ErrUnprocessable)
	default:
		return err
	}
}

func (s *Service) ClaimLease(ctx context.Context, sysID, idemKey string, rawBody []byte, attemptID string) (Attempt, int, []byte, error) {
	if attemptID == "" {
		return Attempt{}, 0, nil, fmt.Errorf("%w: attempt_id is required", ErrUnprocessable)
	}
	scope := "claim/" + sysID
	rec, err := s.beginIdem(ctx, scope, idemKey, rawBody, attemptID, "")
	if err != nil {
		return Attempt{}, 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return Attempt{}, rec.StatusCode, rec.Body, nil
	}
	committed := false
	defer func() {
		if !committed {
			s.abortIdem(ctx, scope, idemKey, rawBody)
		}
	}()
	sys, err := s.systemAndPool(ctx, sysID)
	if err != nil {
		return Attempt{}, 0, nil, err
	}
	if sys.Status != domain.SystemOnline {
		return Attempt{}, 0, nil, fmt.Errorf("%w: system is not online", ErrConflict)
	}
	_, _, err = s.deps.Store.ClaimAttempt(ctx, sys.PoolID, sysID, attemptID, s.cfg.AcceptLeaseTTL, s.cfg.WritePin)
	if err != nil {
		return Attempt{}, 0, nil, translateLeaseErr(err)
	}
	att, err := s.readAttempt(ctx, sys.PoolID, attemptID)
	if err != nil {
		return Attempt{}, 0, nil, err
	}
	body, err := json.Marshal(att)
	if err != nil {
		return Attempt{}, 0, nil, err
	}
	if err := s.commitIdem(ctx, scope, idemKey, rawBody, 200, body); err != nil {
		return Attempt{}, 0, nil, err
	}
	committed = true
	return att, 200, body, nil
}

func (s *Service) RenewLease(ctx context.Context, sysID, attemptID string, fence int64, idemKey string, rawBody []byte) (Attempt, int, []byte, error) {
	scope := "renew/" + attemptID
	rec, err := s.beginIdem(ctx, scope, idemKey, rawBody, attemptID, "")
	if err != nil {
		return Attempt{}, 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return Attempt{}, rec.StatusCode, rec.Body, nil
	}
	committed := false
	defer func() {
		if !committed {
			s.abortIdem(ctx, scope, idemKey, rawBody)
		}
	}()
	sys, err := s.systemAndPool(ctx, sysID)
	if err != nil {
		return Attempt{}, 0, nil, err
	}
	_, err = s.deps.Store.RenewLease(ctx, sys.PoolID, sysID, attemptID, fence, s.cfg.RunningLeaseTTL, s.cfg.WritePin)
	if err != nil {
		return Attempt{}, 0, nil, translateLeaseErr(err)
	}
	att, err := s.readAttempt(ctx, sys.PoolID, attemptID)
	if err != nil {
		return Attempt{}, 0, nil, err
	}
	body, err := json.Marshal(att)
	if err != nil {
		return Attempt{}, 0, nil, err
	}
	if err := s.commitIdem(ctx, scope, idemKey, rawBody, 200, body); err != nil {
		return Attempt{}, 0, nil, err
	}
	committed = true
	return att, 200, body, nil
}

func outcomeForExit(exitCode int64) redisstore.Outcome {
	if exitCode == 0 {
		return redisstore.OutcomeSucceeded
	}
	return redisstore.OutcomeFailed
}

func (s *Service) CompleteAttempt(ctx context.Context, sysID, attemptID string, fence int64, exitCode int64, idemKey string, rawBody []byte) (Attempt, int, []byte, error) {
	scope := "complete/" + attemptID
	rec, err := s.beginIdem(ctx, scope, idemKey, rawBody, attemptID, "")
	if err != nil {
		return Attempt{}, 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return Attempt{}, rec.StatusCode, rec.Body, nil
	}
	committed := false
	defer func() {
		if !committed {
			s.abortIdem(ctx, scope, idemKey, rawBody)
		}
	}()
	sys, err := s.systemAndPool(ctx, sysID)
	if err != nil {
		return Attempt{}, 0, nil, err
	}
	if err := s.deps.Store.CompleteAttempt(ctx, sys.PoolID, sysID, attemptID, fence, outcomeForExit(exitCode), strconv.FormatInt(exitCode, 10), s.cfg.WritePin); err != nil {
		return Attempt{}, 0, nil, translateLeaseErr(err)
	}
	att, err := s.readAttempt(ctx, sys.PoolID, attemptID)
	if err != nil {
		return Attempt{}, 0, nil, err
	}
	body, err := json.Marshal(att)
	if err != nil {
		return Attempt{}, 0, nil, err
	}
	if err := s.commitIdem(ctx, scope, idemKey, rawBody, 200, body); err != nil {
		return Attempt{}, 0, nil, err
	}
	committed = true
	return att, 200, body, nil
}

func logMutationRejected(err error) bool {
	for _, sentinel := range []error{
		redisstore.ErrBadInput, redisstore.ErrNoAttempt, redisstore.ErrFenceMismatch,
		redisstore.ErrNotHolder, redisstore.ErrAttemptState, redisstore.ErrNoLease,
		redisstore.ErrLogLimit,
	} {
		if errors.Is(err, sentinel) {
			return true
		}
	}
	return false
}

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

// AppendAttemptLogs validates the live lease and appends the bounded log
// batch atomically in the pool slot. The append is keyed monotonically by the
// runner-supplied offset, making exact replays converge on the same fields.
func (s *Service) AppendAttemptLogs(ctx context.Context, sysID, attemptID string, fence, offset int64, messages []string, idemKey string, rawBody []byte) error {
	if err := s.validateLogBatch(offset, messages); err != nil {
		return err
	}
	scope := "logs/" + attemptID
	rec, err := s.beginIdem(ctx, scope, idemKey, rawBody, attemptID, "")
	if err != nil {
		return err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return nil
	}
	committed := false
	sideEffectFree := true
	defer func() {
		if !committed && sideEffectFree {
			s.abortIdem(ctx, scope, idemKey, rawBody)
		}
	}()
	sys, err := s.systemAndPool(ctx, sysID)
	if err != nil {
		return err
	}
	err = s.deps.Store.AppendAttemptLogs(ctx, sys.PoolID, sysID, attemptID, fence, offset, messages, s.cfg.MaxStoredLogLines, s.cfg.LogRetentionTTL, s.cfg.WritePin)
	if err != nil {
		if !logMutationRejected(err) {
			sideEffectFree = false
		}
		return translateLeaseErr(err)
	}
	sideEffectFree = false
	body, err := json.Marshal(map[string]string{"id": attemptID, "state": "accepted"})
	if err != nil {
		return err
	}
	if err := s.commitIdem(ctx, scope, idemKey, rawBody, 202, body); err != nil {
		return err
	}
	committed = true
	return nil
}
