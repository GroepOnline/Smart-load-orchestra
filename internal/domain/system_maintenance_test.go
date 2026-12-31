package domain

import (
	"strings"
	"testing"
	"time"
)

func validMaintenanceSystem() System {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	sys := System{
		AdapterTypeID:      "adt_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		PoolID:             "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Tier:               1,
		Resources:          Resources{CPUMillis: 4000, MemoryBytes: 4096},
		SupportedIsolation: []string{"container"},
		HandoffModes:       []HandoffMode{HandoffJITEphemeral},
		Capabilities:       []string{"linux"},
		Labels:             []string{"prod"},
		TrustPolicy:        "strict",
		MaxConcurrency:     4,
		Status:             SystemDraining,

		ID:            "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		SchemaVersion: SchemaV1,
		Revision:      1,
		CreatedAt:     now,
		UpdatedAt:     now}
	return sys
}

func TestSystemValidateMaintenanceFields(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 6, 1, 12, 5, 0, 0, time.UTC)
	nonUTC := time.Date(2026, 6, 1, 14, 5, 0, 0, time.FixedZone("CEST", 2*3600))

	t.Run("valid_maintenance_fields", func(t *testing.T) {
		sys := validMaintenanceSystem()
		reason := strings.Repeat("é", 512)
		force := true
		sys.MaintenanceReason = &reason
		sys.DrainDeadlineAt = &now
		sys.DrainForce = &force
		if err := sys.Validate(); err != nil {
			t.Fatalf("Validate() unexpected error: %v", err)
		}
	})

	t.Run("empty_maintenance_reason_rejected", func(t *testing.T) {
		sys := validMaintenanceSystem()
		empty := ""
		sys.MaintenanceReason = &empty
		if err := sys.Validate(); err == nil {
			t.Fatal("expected error for empty maintenance_reason")
		}
	})

	t.Run("whitespace_maintenance_reason_rejected", func(t *testing.T) {
		sys := validMaintenanceSystem()
		ws := "   \t\n "
		sys.MaintenanceReason = &ws
		if err := sys.Validate(); err == nil {
			t.Fatal("expected error for whitespace maintenance_reason")
		}
	})

	t.Run("overlong_maintenance_reason_rejected", func(t *testing.T) {
		sys := validMaintenanceSystem()
		long := strings.Repeat("é", 513)
		sys.MaintenanceReason = &long
		if err := sys.Validate(); err == nil {
			t.Fatal("expected error for >512 rune maintenance_reason")
		}
	})

	t.Run("non_utc_drain_deadline_rejected", func(t *testing.T) {
		sys := validMaintenanceSystem()
		sys.DrainDeadlineAt = &nonUTC
		if err := sys.Validate(); err == nil {
			t.Fatal("expected error for non-UTC drain_deadline_at")
		}
	})

	t.Run("zero_drain_deadline_rejected", func(t *testing.T) {
		sys := validMaintenanceSystem()
		zero := time.Time{}
		sys.DrainDeadlineAt = &zero
		if err := sys.Validate(); err == nil {
			t.Fatal("expected error for zero drain_deadline_at")
		}
	})
}
