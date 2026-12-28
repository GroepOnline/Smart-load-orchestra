package domain

import (
	"errors"
	"testing"
	"time"
)

func validTestSchedule() Schedule {
	now := time.Date(2026, 5, 10, 0, 0, 0, 0, time.UTC)
	next := now.Add(2 * time.Hour)
	return Schedule{
		Envelope: Envelope{
			ID:            "sch_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			SchemaVersion: SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		Name:           "nightly-scan",
		CronExpression: "0 2 * * *",
		Timezone:       "UTC",
		JobTemplate: ScheduleJobTemplate{
			TenantID:       "tenant-a",
			PoolID:         "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			SourceID:       "src_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			ProfileID:      "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			Priority:       10,
			TrustTier:      "trusted",
			HandoffMode:    HandoffJITEphemeral,
			EstimatedUnits: 1,
		},
		Paused:           false,
		OverlapPolicy:    OverlapSkip,
		CatchupWindowSec: 300,
		NextRunAt:        &next,
	}
}

func TestScheduleValidateAndDueAt(t *testing.T) {
	s := validTestSchedule()
	if err := s.Validate(); err != nil {
		t.Fatalf("valid schedule rejected: %v", err)
	}
	if due := s.DueAt(); due == nil || !due.Equal(*s.NextRunAt) {
		t.Fatalf("DueAt = %v, want %v", due, s.NextRunAt)
	}

	// Buffered earlier than next_run_at takes precedence for DueAt.
	buf := s.NextRunAt.Add(-time.Hour)
	s.BufferedScheduledAt = &buf
	if err := s.Validate(); err != nil {
		t.Fatalf("buffered schedule rejected: %v", err)
	}
	if due := s.DueAt(); due == nil || !due.Equal(buf) {
		t.Fatalf("buffered DueAt = %v, want %v", due, buf)
	}

	// Paused schedule has nil DueAt.
	s.Paused = true
	if due := s.DueAt(); due != nil {
		t.Fatalf("paused DueAt = %v, want nil", due)
	}
}

func TestScheduleValidateRejectsInvalidFields(t *testing.T) {
	nonUTC := time.Date(2026, 5, 10, 2, 0, 0, 0, time.FixedZone("CET", 3600))
	badJobID := "not-a-job"
	badBudgetID := "not-a-budget"
	cases := []struct {
		name   string
		mutate func(*Schedule)
	}{
		{"bad cron", func(s *Schedule) { s.CronExpression = "invalid" }},
		{"empty timezone", func(s *Schedule) { s.Timezone = "" }},
		{"bad timezone", func(s *Schedule) { s.Timezone = "Mars/Olympus" }},
		{"bad overlap policy", func(s *Schedule) { s.OverlapPolicy = "EXPLODE" }},
		{"negative catchup", func(s *Schedule) { s.CatchupWindowSec = -1 }},
		{"non-UTC next_run_at", func(s *Schedule) { s.NextRunAt = &nonUTC }},
		{"non-UTC last_run_at", func(s *Schedule) { s.LastRunAt = &nonUTC }},
		{"non-UTC buffered", func(s *Schedule) { s.BufferedScheduledAt = &nonUTC }},
		{"bad last_job_id", func(s *Schedule) { s.LastJobID = &badJobID }},
		{"empty tenant_id", func(s *Schedule) { s.JobTemplate.TenantID = "" }},
		{"bad pool_id", func(s *Schedule) { s.JobTemplate.PoolID = "bad" }},
		{"bad source_id", func(s *Schedule) { s.JobTemplate.SourceID = "bad" }},
		{"bad profile_id", func(s *Schedule) { s.JobTemplate.ProfileID = "bad" }},
		{"negative priority", func(s *Schedule) { s.JobTemplate.Priority = -1 }},
		{"empty trust_tier", func(s *Schedule) { s.JobTemplate.TrustTier = "" }},
		{"bad handoff_mode", func(s *Schedule) { s.JobTemplate.HandoffMode = "bogus" }},
		{"zero estimated_units", func(s *Schedule) { s.JobTemplate.EstimatedUnits = 0 }},
		{"bad budget_id", func(s *Schedule) { s.JobTemplate.BudgetID = &badBudgetID }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := validTestSchedule()
			tc.mutate(&s)
			if err := s.Validate(); !errors.Is(err, ErrValidation) {
				t.Fatalf("got %v, want ErrValidation", err)
			}
		})
	}
}
