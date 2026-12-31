package nodeapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type registrationStatusIndexer interface {
	SyncRegistrationStatusIndex(ctx context.Context, id string, status domain.RegistrationStatus) error
}

func enrollmentIdemScope(subject string) string {
	sum := sha256.Sum256([]byte(subject))
	return "enroll/" + hex.EncodeToString(sum[:])
}

// EnrollNode creates a registration document. Approval/binding to a System is
// deliberately control-plane work; the node plane never self-promotes.
func (s *enrollmentService) EnrollNode(ctx context.Context, subject, idemKey string, rawBody []byte, capabilities []string, resources domain.Resources) (Enrollment, int, []byte, error) {
	if strings.TrimSpace(subject) == "" {
		return Enrollment{}, 0, nil, fmt.Errorf("%w: caller subject is required", ErrForbidden)
	}
	if idemKey == "" {
		return Enrollment{}, 0, nil, fmt.Errorf("%w: Idempotency-Key is required", ErrBadRequest)
	}
	candidateID, err := s.svc.deps.IDs.NewEntityID(domain.KindRegistration)
	if err != nil {
		return Enrollment{}, 0, nil, err
	}
	scope := enrollmentIdemScope(subject)
	rec, err := s.svc.deps.Idempotency.Begin(ctx, s.svc.cfg.IdempotencyTenant, scope+":"+idemKey, hashRequest(rawBody), candidateID, "", s.svc.cfg.IdempotencyTTL)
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
	if err := validateEnrollmentRequest(capabilities, resources); err != nil {
		s.svc.abortIdem(ctx, scope, idemKey, rawBody)
		return Enrollment{}, 0, nil, err
	}
	regID := candidateID
	if rec.ResourceID != "" {
		regID = rec.ResourceID
	}
	reg, created, err := s.svc.createOrRecoverRegistration(ctx, regID, subject, rec.Outcome == redisstore.IdemRecover, capabilities, resources)
	if err != nil {
		if rec.Outcome != redisstore.IdemRecover {
			s.svc.abortIdem(ctx, scope, idemKey, rawBody)
		}
		return Enrollment{}, 0, nil, err
	}
	if err := s.svc.syncRegistrationStatusIndex(ctx, reg, created, scope, idemKey, rawBody); err != nil {
		return Enrollment{}, 0, nil, err
	}
	body, err := json.Marshal(reg)
	if err != nil {
		return Enrollment{}, 0, nil, err
	}
	if err := s.svc.commitIdem(ctx, scope, idemKey, rawBody, 201, body); err != nil {
		return Enrollment{}, 0, nil, err
	}
	return enrollmentFromDomain(reg), 201, body, nil
}

func validateEnrollmentRequest(capabilities []string, resources domain.Resources) error {
	if len(capabilities) == 0 || resources.CPUMillis < 1 || resources.MemoryBytes < 1 {
		return fmt.Errorf("%w: capabilities and positive cpu/memory resources are required", ErrUnprocessable)
	}
	return nil
}

func (s *enrollmentService) syncRegistrationStatusIndex(ctx context.Context, reg domain.Registration, created bool, scope, idemKey string, rawBody []byte) error {
	indexer, ok := s.svc.deps.Entities.(registrationStatusIndexer)
	if !ok {
		return nil
	}
	if err := indexer.SyncRegistrationStatusIndex(ctx, reg.ID, reg.Status); err != nil {
		if created {
			s.svc.compensateFailedEnrollment(ctx, reg, scope, idemKey, rawBody, err)
		}
		return err
	}
	return nil
}

func (s *enrollmentService) createOrRecoverRegistration(ctx context.Context, regID, subject string, recovering bool, capabilities []string, resources domain.Resources) (domain.Registration, bool, error) {
	if recovering {
		raw, _, err := s.svc.deps.Entities.Load(ctx, domain.KindRegistration, regID)
		if err == nil {
			var existing domain.Registration
			if err := json.Unmarshal(raw, &existing); err != nil {
				return domain.Registration{}, false, fmt.Errorf("nodeapi: decode recovered registration %q: %w", regID, err)
			}
			return existing, false, nil
		}
		if !errors.Is(err, redisstore.ErrNotFound) {
			return domain.Registration{}, false, err
		}
	}
	now := s.svc.deps.Clock.Now().UTC()
	reg := domain.Registration{
		ID: regID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		Status:           domain.RegistrationPending,
		Resources:        resources,
		Capabilities:     append([]string(nil), capabilities...),
		EnrollingSubject: subject,
	}
	raw, err := json.Marshal(reg)
	if err != nil {
		return domain.Registration{}, false, err
	}
	if err := s.svc.deps.Entities.Create(ctx, domain.KindRegistration, raw); err != nil {
		return domain.Registration{}, false, err
	}
	return reg, true, nil
}

func (s *enrollmentService) compensateFailedEnrollment(ctx context.Context, reg domain.Registration, scope, idemKey string, rawBody []byte, syncErr error) {
	if removeErr := s.svc.deps.Entities.Remove(ctx, domain.KindRegistration, reg.ID, reg.Revision); removeErr != nil && !errors.Is(removeErr, redisstore.ErrNotFound) {
		s.svc.cfg.Logger.Warn("nodeapi: failed to roll back registration after status index sync error",
			"registration_id", reg.ID,
			"sync_error", syncErr,
			"rollback_error", removeErr,
		)
		return
	}
	s.svc.abortIdem(ctx, scope, idemKey, rawBody)
}

func enrollmentFromDomain(reg domain.Registration) Enrollment {
	return Enrollment{
		ID:               reg.ID,
		Capabilities:     append([]string(nil), reg.Capabilities...),
		Resources:        reg.Resources,
		Status:           reg.Status,
		SystemID:         reg.SystemID,
		EnrollingSubject: reg.EnrollingSubject,
		CreatedAt:        reg.CreatedAt,
		UpdatedAt:        reg.UpdatedAt,
		Revision:         reg.Revision,
	}
}

func (s *enrollmentService) GetEnrollment(ctx context.Context, subject, regID string) (Enrollment, error) {
	if strings.TrimSpace(subject) == "" {
		return Enrollment{}, fmt.Errorf("%w: caller subject is required", ErrForbidden)
	}
	raw, _, err := s.svc.deps.Entities.Load(ctx, domain.KindRegistration, regID)
	if err != nil {
		return Enrollment{}, fmt.Errorf("%w: registration %q", ErrNotFound, regID)
	}
	var reg domain.Registration
	if err := json.Unmarshal(raw, &reg); err != nil {
		return Enrollment{}, fmt.Errorf("nodeapi: decode registration: %w", err)
	}
	if reg.EnrollingSubject == "" || reg.EnrollingSubject != subject {
		return Enrollment{}, fmt.Errorf("%w: registration %q", ErrForbidden, regID)
	}
	return enrollmentFromDomain(reg), nil
}

// Heartbeat validates the bound system and projects live capacity into the
// pool system hash used by lease Lua. Entity status remains control-owned.
func (s *enrollmentService) Heartbeat(ctx context.Context, sysID, idemKey string, rawBody []byte, availableSlots int64, resources domain.Resources) (int, []byte, error) {
	return s.svc.HeartbeatWithPSI(ctx, sysID, idemKey, rawBody, availableSlots, resources, nil)
}

// HeartbeatWithPSI validates the bound system and projects live capacity plus
// optional Linux PSI telemetry into the pool system hash.
func (s *enrollmentService) HeartbeatWithPSI(ctx context.Context, sysID, idemKey string, rawBody []byte, availableSlots int64, resources domain.Resources, psi *redisstore.HeartbeatPSI) (int, []byte, error) {
	return s.svc.HeartbeatWithTelemetry(ctx, sysID, idemKey, rawBody, availableSlots, resources, psi, nil)
}

// HeartbeatWithTelemetry validates the bound system and projects live capacity,
// optional Linux PSI telemetry, and optional cached OCI image digests into the
// pool system hash.
func (s *enrollmentService) HeartbeatWithTelemetry(ctx context.Context, sysID, idemKey string, rawBody []byte, availableSlots int64, resources domain.Resources, psi *redisstore.HeartbeatPSI, cachedImageDigests []string) (int, []byte, error) {
	if availableSlots < 0 || resources.CPUMillis < 1 || resources.MemoryBytes < 1 {
		return 0, nil, fmt.Errorf("%w: invalid heartbeat capacity", ErrUnprocessable)
	}
	rec, err := s.svc.beginIdem(ctx, "heartbeat/"+sysID, idemKey, rawBody)
	if err != nil {
		return 0, nil, err
	}
	replay := rec.Outcome == redisstore.IdemReplay
	sys, err := s.svc.loadSystem(ctx, sysID)
	if err != nil {
		if !replay {
			s.svc.abortIdem(ctx, "heartbeat/"+sysID, idemKey, rawBody)
		}
		return 0, nil, err
	}
	if replay {
		return rec.StatusCode, rec.Body, nil
	}
	if err := s.svc.deps.Store.ProjectHeartbeatWithTelemetry(ctx, sys.PoolID, sysID, sys.Status, availableSlots, resources, psi, cachedImageDigests, s.svc.cfg.WritePin); err != nil {
		if errors.Is(err, redisstore.ErrBadInput) {
			s.svc.abortIdem(ctx, "heartbeat/"+sysID, idemKey, rawBody)
			return 0, nil, fmt.Errorf("%w: invalid heartbeat telemetry", ErrUnprocessable)
		}
		return 0, nil, fmt.Errorf("nodeapi: heartbeat projection: %w", err)
	}
	body, _ := json.Marshal(map[string]string{"id": sysID, "state": "accepted"})
	if err := s.svc.commitIdem(ctx, "heartbeat/"+sysID, idemKey, rawBody, 202, body); err != nil {
		return 0, nil, err
	}
	return 202, body, nil
}

func (s *enrollmentService) systemAndPool(ctx context.Context, sysID string) (domain.System, error) {
	sys, err := s.svc.loadSystem(ctx, sysID)
	if err != nil {
		return sys, err
	}
	if sys.PoolID == "" {
		return sys, fmt.Errorf("%w: system has no pool", ErrConflict)
	}
	return sys, nil
}
