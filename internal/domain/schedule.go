package domain

import (
	"fmt"
	"strings"
	"time"
)

// ScheduleOverlapPolicy controls how a Schedule handles a due fire when its
// previous job is still active (queued, dispatching, running, or reconciling).
type ScheduleOverlapPolicy string

const (
	OverlapSkip        ScheduleOverlapPolicy = "SKIP"
	OverlapAllow       ScheduleOverlapPolicy = "ALLOW"
	OverlapCancelOther ScheduleOverlapPolicy = "CANCEL_OTHER"
	OverlapBufferOne   ScheduleOverlapPolicy = "BUFFER_ONE"
)

// Valid reports whether p is a recognized ScheduleOverlapPolicy.
func (p ScheduleOverlapPolicy) Valid() bool {
	switch p {
	case OverlapSkip, OverlapAllow, OverlapCancelOther, OverlapBufferOne:
		return true
	default:
		return false
	}
}

// ScheduleJobTemplate holds the immutable job creation parameters stamped onto
// each Job admitted by a Schedule.
type ScheduleJobTemplate struct {
	TenantID          string      `json:"tenant_id"`
	PoolID            string      `json:"pool_id"`
	SourceID          string      `json:"source_id"`
	ProfileID         string      `json:"profile_id"`
	Priority          int64       `json:"priority"`
	TrustTier         string      `json:"trust_tier"`
	HandoffMode       HandoffMode `json:"handoff_mode"`
	EstimatedUnits    int64       `json:"estimated_units"`
	ResourcesOverride *Resources  `json:"resources_override,omitempty"`
	BudgetID          *string     `json:"budget_id,omitempty"`
}

// Validate checks every ScheduleJobTemplate field against domain invariants.
func (t *ScheduleJobTemplate) Validate() error {
	if strings.TrimSpace(t.TenantID) == "" {
		return fmt.Errorf("%w: job_template.tenant_id is required", ErrValidation)
	}
	if err := checkRef(KindSchedule, "job_template.pool_id", t.PoolID, KindPool); err != nil {
		return err
	}
	if err := checkRef(KindSchedule, "job_template.source_id", t.SourceID, KindSource); err != nil {
		return err
	}
	if err := checkRef(KindSchedule, "job_template.profile_id", t.ProfileID, KindExecutionProfile); err != nil {
		return err
	}
	if t.Priority < 0 {
		return fmt.Errorf("%w: job_template.priority must be >= 0", ErrValidation)
	}
	if strings.TrimSpace(t.TrustTier) == "" {
		return fmt.Errorf("%w: job_template.trust_tier is required", ErrValidation)
	}
	if !t.HandoffMode.Valid() {
		return fmt.Errorf("%w: invalid job_template.handoff_mode %q", ErrValidation, t.HandoffMode)
	}
	if t.EstimatedUnits < 1 {
		return fmt.Errorf("%w: job_template.estimated_units must be >= 1", ErrValidation)
	}
	if t.ResourcesOverride != nil {
		if err := checkResources(KindSchedule, "job_template.resources_override", *t.ResourcesOverride); err != nil {
			return err
		}
	}
	return checkOptRef(KindSchedule, "job_template.budget_id", t.BudgetID, KindBudget)
}

// Schedule is a native recurring job schedule (sch_).
type Schedule struct {
	Envelope
	Name                string                `json:"name,omitempty"`
	CronExpression      string                `json:"cron_expression"`
	Timezone            string                `json:"timezone"`
	JobTemplate         ScheduleJobTemplate   `json:"job_template"`
	Paused              bool                  `json:"paused"`
	OverlapPolicy       ScheduleOverlapPolicy `json:"overlap_policy"`
	CatchupWindowSec    int64                 `json:"catchup_window_sec"`
	NextRunAt           *time.Time            `json:"next_run_at,omitempty"`
	LastRunAt           *time.Time            `json:"last_run_at,omitempty"`
	LastJobID           *string               `json:"last_job_id,omitempty"`
	BufferedScheduledAt *time.Time            `json:"buffered_scheduled_at,omitempty"`
}

// Validate checks Schedule envelope, cron expression, IANA timezone, job
// template, overlap policy, and optional timestamps/references.
func (s *Schedule) Validate() error {
	if err := s.validateKind(KindSchedule); err != nil {
		return err
	}
	if _, err := ParseCron(s.CronExpression); err != nil {
		return err
	}
	if strings.TrimSpace(s.Timezone) == "" {
		return fmt.Errorf("%w: timezone is required", ErrValidation)
	}
	if _, err := time.LoadLocation(s.Timezone); err != nil {
		return fmt.Errorf("%w: invalid IANA timezone %q: %v", ErrValidation, s.Timezone, err)
	}
	if err := s.JobTemplate.Validate(); err != nil {
		return err
	}
	if !s.OverlapPolicy.Valid() {
		return fmt.Errorf("%w: invalid overlap_policy %q", ErrValidation, s.OverlapPolicy)
	}
	if s.CatchupWindowSec < 0 {
		return fmt.Errorf("%w: catchup_window_sec must be >= 0", ErrValidation)
	}
	if s.NextRunAt != nil {
		if err := checkUTC(*s.NextRunAt); err != nil {
			return invalid(KindSchedule, "next_run_at", err.Error())
		}
	}
	if s.LastRunAt != nil {
		if err := checkUTC(*s.LastRunAt); err != nil {
			return invalid(KindSchedule, "last_run_at", err.Error())
		}
	}
	if s.BufferedScheduledAt != nil {
		if err := checkUTC(*s.BufferedScheduledAt); err != nil {
			return invalid(KindSchedule, "buffered_scheduled_at", err.Error())
		}
	}
	return checkOptRef(KindSchedule, "last_job_id", s.LastJobID, KindJob)
}

// NextFireAfter computes the next UTC fire time strictly after `after` using
// the schedule's cron expression and IANA timezone.
func (s *Schedule) NextFireAfter(after time.Time) (time.Time, error) {
	spec, err := ParseCron(s.CronExpression)
	if err != nil {
		return time.Time{}, err
	}
	loc, err := time.LoadLocation(s.Timezone)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: invalid IANA timezone %q: %v", ErrValidation, s.Timezone, err)
	}
	return spec.Next(after, loc)
}

// DueAt returns the earliest timestamp at which the scheduler should inspect
// this schedule (accounting for any buffered run under BUFFER_ONE), or nil if
// paused with no active schedule.
func (s *Schedule) DueAt() *time.Time {
	if s.Paused {
		return nil
	}
	if s.BufferedScheduledAt != nil && (s.NextRunAt == nil || s.BufferedScheduledAt.Before(*s.NextRunAt)) {
		t := s.BufferedScheduledAt.UTC()
		return &t
	}
	if s.NextRunAt != nil {
		t := s.NextRunAt.UTC()
		return &t
	}
	return nil
}
