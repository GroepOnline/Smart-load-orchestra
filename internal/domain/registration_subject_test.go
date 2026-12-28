package domain

import (
	"testing"
	"time"
)

func TestRegistrationValidateEnrollingSubject(t *testing.T) {
	now := time.Date(2026, 4, 15, 12, 0, 0, 0, time.UTC)
	base := func(subject string) *Registration {
		return &Registration{
			Envelope: Envelope{
				ID:            "reg_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				SchemaVersion: SchemaV1,
				Revision:      1,
				CreatedAt:     now,
				UpdatedAt:     now,
			},
			Status:           RegistrationPending,
			Resources:        Resources{CPUMillis: 1000, MemoryBytes: 1024},
			Capabilities:     []string{"linux"},
			EnrollingSubject: subject,
		}
	}

	if err := base("").Validate(); err != nil {
		t.Fatalf("legacy registration without enrolling_subject failed validation: %v", err)
	}
	if err := base("node:cluster-a:runner-1").Validate(); err != nil {
		t.Fatalf("registration with enrolling_subject failed validation: %v", err)
	}
	if err := base("   ").Validate(); err == nil {
		t.Fatal("registration with blank enrolling_subject unexpectedly passed validation")
	}
}
