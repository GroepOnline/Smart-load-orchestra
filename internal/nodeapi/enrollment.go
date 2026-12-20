package nodeapi

import (
	"context"
	"encoding/json"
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
	rec, err := s.beginIdem(ctx, scope, idemKey, rawBody)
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
	id, err := s.deps.IDs.NewEntityID(domain.KindRegistration)
	if err != nil {
		s.abortIdem(ctx, scope, idemKey, rawBody)
		return Enrollment{}, 0, nil, err
	}
	now := s.deps.Clock.Now().UTC()
	reg := domain.Registration{
		Envelope:     domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		OwnerSubject: subject,
		Status:       domain.RegistrationPending,
		Resources:    resources,
		Capabilities: append([]string(nil), capabilities...),
	}
	raw, err := json.Marshal(reg)
	if err != nil {
		s.abortIdem(ctx, scope, idemKey, rawBody)
		return Enrollment{}, 0, nil, err
	}
	if err := s.deps.Entities.Create(ctx, domain.KindRegistration, raw); err != nil {
		s.abortIdem(ctx, scope, idemKey, rawBody)
		return Enrollment{}, 0, nil, err
	}
	if err := s.commitIdem(ctx, scope, idemKey, rawBody, 202, raw); err != nil {
		return Enrollment{}, 0, nil, err
	}
	return enrollmentFromDomain(reg), 202, raw, nil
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
	if err != nil {
		return Enrollment{}, fmt.Errorf("%w: registration %q", ErrNotFound, regID)
	}
	return ownedEnrollment(raw, subject)
}

func ownedEnrollment(raw []byte, subject string) (Enrollment, error) {
	var reg domain.Registration
	if err := json.Unmarshal(raw, &reg); err != nil {
		return Enrollment{}, fmt.Errorf("nodeapi: decode registration: %w", err)
	}
	if subject == "" || reg.OwnerSubject != subject {
		return Enrollment{}, ErrForbidden
	}
	return enrollmentFromDomain(reg), nil
}
