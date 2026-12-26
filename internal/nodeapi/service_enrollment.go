package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type registrationStatusIndexer interface {
	SyncRegistrationStatusIndex(ctx context.Context, id string, status domain.RegistrationStatus) error
}

// EnrollNode creates a registration document. Approval/binding to a System is
// deliberately control-plane work; the node plane never self-promotes.
func (s *Service) EnrollNode(ctx context.Context, idemKey string, rawBody []byte, capabilities []string, resources domain.Resources) (Enrollment, int, []byte, error) {
	if idemKey == "" {
		return Enrollment{}, 0, nil, fmt.Errorf("%w: Idempotency-Key is required", ErrBadRequest)
	}
	candidateID, err := s.deps.IDs.NewEntityID(domain.KindRegistration)
	if err != nil {
		return Enrollment{}, 0, nil, err
	}
	rec, err := s.deps.Idempotency.Begin(ctx, s.cfg.IdempotencyTenant, "enroll:"+idemKey, hashRequest(rawBody), candidateID, "", s.cfg.IdempotencyTTL)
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
		s.abortIdem(ctx, "enroll", idemKey, rawBody)
		return Enrollment{}, 0, nil, err
	}
	regID := candidateID
	if rec.ResourceID != "" {
		regID = rec.ResourceID
	}
	reg, created, err := s.createOrRecoverRegistration(ctx, regID, rec.Outcome == redisstore.IdemRecover, capabilities, resources)
	if err != nil {
		if rec.Outcome != redisstore.IdemRecover {
			s.abortIdem(ctx, "enroll", idemKey, rawBody)
		}
		return Enrollment{}, 0, nil, err
	}
	if err := s.syncRegistrationStatusIndex(ctx, reg, created, idemKey, rawBody); err != nil {
		return Enrollment{}, 0, nil, err
	}
	body, err := json.Marshal(reg)
	if err != nil {
		return Enrollment{}, 0, nil, err
	}
	if err := s.commitIdem(ctx, "enroll", idemKey, rawBody, 201, body); err != nil {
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

func (s *Service) syncRegistrationStatusIndex(ctx context.Context, reg domain.Registration, created bool, idemKey string, rawBody []byte) error {
	indexer, ok := s.deps.Entities.(registrationStatusIndexer)
	if !ok {
		return nil
	}
	if err := indexer.SyncRegistrationStatusIndex(ctx, reg.ID, reg.Status); err != nil {
		if created {
			s.compensateFailedEnrollment(ctx, reg, idemKey, rawBody, err)
		}
		return err
	}
	return nil
}

func (s *Service) createOrRecoverRegistration(ctx context.Context, regID string, recovering bool, capabilities []string, resources domain.Resources) (domain.Registration, bool, error) {
	if recovering {
		raw, _, err := s.deps.Entities.Load(ctx, domain.KindRegistration, regID)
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
	now := s.deps.Clock.Now().UTC()
	reg := domain.Registration{
		Envelope:     domain.Envelope{ID: regID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Status:       domain.RegistrationPending,
		Resources:    resources,
		Capabilities: append([]string(nil), capabilities...),
	}
	raw, err := json.Marshal(reg)
	if err != nil {
		return domain.Registration{}, false, err
	}
	if err := s.deps.Entities.Create(ctx, domain.KindRegistration, raw); err != nil {
		return domain.Registration{}, false, err
	}
	return reg, true, nil
}

func (s *Service) compensateFailedEnrollment(ctx context.Context, reg domain.Registration, idemKey string, rawBody []byte, syncErr error) {
	if removeErr := s.deps.Entities.Remove(ctx, domain.KindRegistration, reg.ID, reg.Revision); removeErr != nil && !errors.Is(removeErr, redisstore.ErrNotFound) {
		s.cfg.Logger.Warn("nodeapi: failed to roll back registration after status index sync error",
			"registration_id", reg.ID,
			"sync_error", syncErr,
			"rollback_error", removeErr,
		)
		return
	}
	s.abortIdem(ctx, "enroll", idemKey, rawBody)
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
	replay := rec.Outcome == redisstore.IdemReplay
	sys, err := s.loadSystem(ctx, sysID)
	if err != nil {
		if !replay {
			s.abortIdem(ctx, "heartbeat/"+sysID, idemKey, rawBody)
		}
		return 0, nil, err
	}
	if replay {
		return rec.StatusCode, rec.Body, nil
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
