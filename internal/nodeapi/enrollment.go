package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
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

type registrationStatusIndexer interface {
	SyncRegistrationStatusIndex(ctx context.Context, id string, status domain.RegistrationStatus) error
}

// EnrollNode creates a registration document bound to subject. Approval/binding
// to a System is deliberately control-plane work; the node plane never
// self-promotes.
func (s *Service) EnrollNode(ctx context.Context, subject, idemKey string, rawBody []byte, capabilities []string, resources domain.Resources) (Enrollment, int, []byte, error) {
	if subject == "" {
		return Enrollment{}, 0, nil, ErrForbidden
	}
	// Use a separate namespace from legacy enroll:<key> entries. A fixed-width
	// digest prevents delimiters in subjects and keys from overlapping.
	scope := "enroll/" + hashRequest([]byte(subject))
	if idemKey == "" {
		return Enrollment{}, 0, nil, fmt.Errorf("%w: Idempotency-Key is required", ErrBadRequest)
	}
	candidateID, err := s.deps.IDs.NewEntityID(domain.KindRegistration)
	if err != nil {
		return Enrollment{}, 0, nil, err
	}
	rec, err := s.deps.Idempotency.Begin(ctx, s.cfg.IdempotencyTenant, scope+":"+idemKey, hashRequest(rawBody), candidateID, "", s.cfg.IdempotencyTTL)
	if err != nil {
		return Enrollment{}, 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		replayed, err := ownedEnrollment(rec.Body, subject)
		if err != nil {
			return Enrollment{}, 0, nil, err
		}
		return replayed, rec.StatusCode, rec.Body, nil
	}
	if len(capabilities) == 0 || resources.CPUMillis < 1 || resources.MemoryBytes < 1 {
		s.abortIdem(ctx, scope, idemKey, rawBody)
		return Enrollment{}, 0, nil, fmt.Errorf("%w: capabilities and positive cpu/memory resources are required", ErrUnprocessable)
	}
	enrolled, reg, raw, created, err := s.persistEnrollment(ctx, rec, subject, capabilities, resources)
	if err != nil {
		return Enrollment{}, 0, nil, err
	}
	if err := s.syncRegistrationStatusIndex(ctx, reg, created, scope, idemKey, rawBody); err != nil {
		return Enrollment{}, 0, nil, err
	}
	if err := s.commitIdem(ctx, scope, idemKey, rawBody, 202, raw); err != nil {
		return Enrollment{}, 0, nil, err
	}
	return enrolled, 202, raw, nil
}

// Keep the ID allocated by Begin across crashes between Create and Commit.
func (s *Service) persistEnrollment(ctx context.Context, rec redisstore.IdempotencyRecord, subject string, capabilities []string, resources domain.Resources) (Enrollment, domain.Registration, []byte, bool, error) {
	if rec.Outcome == redisstore.IdemRecover {
		existing, _, err := s.deps.Entities.Load(ctx, domain.KindRegistration, rec.ResourceID)
		if err == nil {
			recovered, reg, err := ownedEnrollmentWithDomain(existing, subject)
			return recovered, reg, existing, false, err
		}
		if !errors.Is(err, redisstore.ErrNotFound) {
			return Enrollment{}, domain.Registration{}, nil, false, err
		}
	}
	now := s.deps.Clock.Now().UTC()
	reg := domain.Registration{
		Envelope:     domain.Envelope{ID: rec.ResourceID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		OwnerSubject: subject,
		Status:       domain.RegistrationPending,
		Resources:    resources,
		Capabilities: append([]string(nil), capabilities...),
	}
	raw, err := json.Marshal(reg)
	if err != nil {
		return Enrollment{}, domain.Registration{}, nil, false, err
	}
	if err := s.deps.Entities.Create(ctx, domain.KindRegistration, raw); err != nil {
		// A transport failure can arrive after the write. Keep the ID for recovery.
		return Enrollment{}, domain.Registration{}, nil, false, err
	}
	return enrollmentFromDomain(reg), reg, raw, true, nil
}

func (s *Service) syncRegistrationStatusIndex(ctx context.Context, reg domain.Registration, created bool, scope, idemKey string, rawBody []byte) error {
	indexer, ok := s.deps.Entities.(registrationStatusIndexer)
	if !ok {
		return nil
	}
	if err := indexer.SyncRegistrationStatusIndex(ctx, reg.ID, reg.Status); err != nil {
		if created {
			s.compensateFailedEnrollment(ctx, reg, scope, idemKey, rawBody, err)
		}
		return err
	}
	return nil
}

func (s *Service) compensateFailedEnrollment(ctx context.Context, reg domain.Registration, scope, idemKey string, rawBody []byte, syncErr error) {
	if removeErr := s.deps.Entities.Remove(ctx, domain.KindRegistration, reg.ID, reg.Revision); removeErr != nil && !errors.Is(removeErr, redisstore.ErrNotFound) {
		s.cfg.Logger.Warn("nodeapi: failed to roll back registration after status index sync error",
			"registration_id", reg.ID,
			"sync_error", syncErr,
			"rollback_error", removeErr,
		)
		return
	}
	s.abortIdem(ctx, scope, idemKey, rawBody)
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

func (s *Service) GetEnrollment(ctx context.Context, subject, regID string) (Enrollment, error) {
	if subject == "" {
		return Enrollment{}, ErrForbidden
	}
	raw, _, err := s.deps.Entities.Load(ctx, domain.KindRegistration, regID)
	if errors.Is(err, redisstore.ErrNotFound) || errors.Is(err, redisstore.ErrKey) {
		return Enrollment{}, ErrNotFound
	}
	if err != nil {
		return Enrollment{}, fmt.Errorf("nodeapi: load registration: %w", err)
	}
	// A caller must not be able to distinguish a foreign ID from a missing one.
	enrollment, err := ownedEnrollment(raw, subject)
	if errors.Is(err, ErrForbidden) {
		return Enrollment{}, ErrNotFound
	}
	return enrollment, err
}

func ownedEnrollment(raw []byte, subject string) (Enrollment, error) {
	enrolled, _, err := ownedEnrollmentWithDomain(raw, subject)
	return enrolled, err
}

func ownedEnrollmentWithDomain(raw []byte, subject string) (Enrollment, domain.Registration, error) {
	var reg domain.Registration
	if err := json.Unmarshal(raw, &reg); err != nil {
		return Enrollment{}, domain.Registration{}, fmt.Errorf("nodeapi: decode registration: %w", err)
	}
	if subject == "" || reg.OwnerSubject != subject {
		return Enrollment{}, domain.Registration{}, ErrForbidden
	}
	return enrollmentFromDomain(reg), reg, nil
}
