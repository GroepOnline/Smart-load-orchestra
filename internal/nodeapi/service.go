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
	AcceptLeaseTTL    time.Duration
	RunningLeaseTTL   time.Duration
	IdempotencyTTL    time.Duration
	IdempotencyTenant string
	MaxBodyBytes      int64
	WritePin          redisstore.Pin
}

func (c Config) validate() error {
	switch {
	case c.AcceptLeaseTTL < time.Millisecond:
		return errors.New("nodeapi: accept lease TTL must be positive")
	case c.RunningLeaseTTL < time.Millisecond:
		return errors.New("nodeapi: running lease TTL must be positive")
	case c.IdempotencyTTL < time.Millisecond:
		return errors.New("nodeapi: idempotency TTL must be positive")
	case c.IdempotencyTenant == "":
		return errors.New("nodeapi: idempotency tenant is required")
	case c.MaxBodyBytes < 1:
		return errors.New("nodeapi: max body bytes must be positive")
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
		return domain.System{}, fmt.Errorf("%w: system %q", ErrNotFound, sysID)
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

// EnrollNode creates a registration document. Approval/binding to a System is
// deliberately control-plane work; the node plane never self-promotes.
func (s *Service) EnrollNode(ctx context.Context, idemKey string, rawBody []byte, capabilities []string, resources domain.Resources) (Enrollment, int, []byte, error) {
	const scope = "enroll"
	rec, err := s.beginIdem(ctx, scope, idemKey, rawBody)
	if err != nil {
		return Enrollment{}, 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return Enrollment{}, rec.StatusCode, rec.Body, nil
	}
	committed := false
	defer func() {
		if !committed {
			s.abortIdem(ctx, scope, idemKey, rawBody)
		}
	}()
	if len(capabilities) == 0 || resources.CPUMillis < 1 || resources.MemoryBytes < 1 {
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
		return Enrollment{}, 0, nil, err
	}
	body, _ := json.Marshal(reg)
	if err := s.commitIdem(ctx, scope, idemKey, rawBody, 201, body); err != nil {
		return Enrollment{}, 0, nil, err
	}
	committed = true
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
	scope := "heartbeat/" + sysID
	rec, err := s.beginIdem(ctx, scope, idemKey, rawBody)
	if err != nil {
		return 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return rec.StatusCode, rec.Body, nil
	}
	committed := false
	defer func() {
		if !committed {
			s.abortIdem(ctx, scope, idemKey, rawBody)
		}
	}()
	sys, err := s.loadSystem(ctx, sysID)
	if err != nil {
		return 0, nil, err
	}
	key, err := redisstore.PoolSystemKey(sys.PoolID, sysID)
	if err != nil {
		return 0, nil, err
	}
	c, err := s.cmd(ctx, key)
	if err != nil {
		return 0, nil, err
	}
	now := s.deps.Clock.Now().UnixMilli()
	fields := map[string]any{
		"status":          string(sys.Status),
		"available_slots": availableSlots,
		"cpu_millis":      resources.CPUMillis,
		"memory_bytes":    resources.MemoryBytes,
		"heartbeat_ms":    now,
	}
	if resources.DiskBytes != nil {
		fields["disk_bytes"] = *resources.DiskBytes
	}
	if err := c.HSet(ctx, key, fields).Err(); err != nil {
		return 0, nil, fmt.Errorf("nodeapi: heartbeat projection: %w", err)
	}
	body, _ := json.Marshal(map[string]string{"id": sysID, "state": "accepted"})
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
		return fmt.Errorf("%w: not lease holder", ErrForbidden)
	case errors.Is(err, redisstore.ErrSystemNotOnline),
		errors.Is(err, redisstore.ErrAttemptNotClaimable),
		errors.Is(err, redisstore.ErrAttemptState),
		errors.Is(err, redisstore.ErrNoLease):
		return fmt.Errorf("%w: %v", ErrConflict, err)
	default:
		return err
	}
}

func (s *Service) ClaimLease(ctx context.Context, sysID, idemKey string, rawBody []byte, attemptID string) (Attempt, int, []byte, error) {
	if attemptID == "" {
		return Attempt{}, 0, nil, fmt.Errorf("%w: attempt_id is required", ErrUnprocessable)
	}
	scope := "claim/" + sysID
	rec, err := s.beginIdem(ctx, scope, idemKey, rawBody)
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
	rec, err := s.beginIdem(ctx, scope, idemKey, rawBody)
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
	rec, err := s.beginIdem(ctx, scope, idemKey, rawBody)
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

// AppendAttemptLogs validates the live lease before appending the bounded log
// batch into the pool slot. The append itself is keyed monotonically by the
// runner-supplied offset, making exact replays converge on the same fields.
func validateLogMutation(att Attempt, sysID string, fence, nowMs int64) error {
	if att.FenceToken != fence {
		return fmt.Errorf("%w: ERR_FENCE_MISMATCH", ErrConflict)
	}
	if att.SystemID != sysID {
		return fmt.Errorf("%w: not lease holder", ErrForbidden)
	}
	if att.State != domain.AttemptClaimed && att.State != domain.AttemptRunning {
		return fmt.Errorf("%w: attempt is not mutable", ErrConflict)
	}
	if att.LeaseExpiresAtMs <= nowMs {
		return fmt.Errorf("%w: lease expired", ErrConflict)
	}
	return nil
}

func (s *Service) AppendAttemptLogs(ctx context.Context, sysID, attemptID string, fence, offset int64, messages []string, idemKey string, rawBody []byte) error {
	if offset < 0 || len(messages) == 0 {
		return fmt.Errorf("%w: offset must be >= 0 and messages non-empty", ErrUnprocessable)
	}
	if offset > math.MaxInt64-int64(len(messages)) {
		return fmt.Errorf("%w: log offset overflow", ErrUnprocessable)
	}
	scope := "logs/" + attemptID
	rec, err := s.beginIdem(ctx, scope, idemKey, rawBody)
	if err != nil {
		return err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return nil
	}
	committed := false
	defer func() {
		if !committed {
			s.abortIdem(ctx, scope, idemKey, rawBody)
		}
	}()
	sys, err := s.systemAndPool(ctx, sysID)
	if err != nil {
		return err
	}
	att, err := s.readAttempt(ctx, sys.PoolID, attemptID)
	if err != nil {
		return err
	}
	nowMs := s.deps.Clock.Now().UnixMilli()
	if err := validateLogMutation(att, sysID, fence, nowMs); err != nil {
		return err
	}
	key, err := redisstore.PoolAttemptKey(sys.PoolID, attemptID)
	if err != nil {
		return err
	}
	logKey := key + ":logs"
	c, err := s.cmd(ctx, key)
	if err != nil {
		return err
	}
	fields := make([]any, 0, len(messages)*2)
	for i, msg := range messages {
		fields = append(fields, strconv.FormatInt(offset+int64(i), 10), msg)
	}
	if err := c.HSet(ctx, logKey, fields...).Err(); err != nil {
		return fmt.Errorf("nodeapi: append logs: %w", err)
	}
	body, _ := json.Marshal(map[string]string{"id": attemptID, "state": "accepted"})
	if err := s.commitIdem(ctx, scope, idemKey, rawBody, 202, body); err != nil {
		return err
	}
	committed = true
	return nil
}
