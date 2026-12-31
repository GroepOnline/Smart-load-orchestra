package domain

import (
	"math"
	"testing"
	"time"
)

func i64Ptr(v int64) *int64     { return &v }
func f64Ptr(v float64) *float64 { return &v }

func TestRetryPolicyValidationBounds(t *testing.T) {
	valid := &RetryPolicy{
		MaxAttempts:             3,
		InitialDelayMs:          i64Ptr(1000),
		BackoffMultiplier:       f64Ptr(2.0),
		MaxDelayMs:              i64Ptr(60_000),
		JitterRatio:             f64Ptr(0.2),
		RetryableOutcomeClasses: []OutcomeClass{OutcomeClassInfraError, OutcomeClassTimedOut},
	}
	if err := valid.Validate(KindJob, "retry_policy"); err != nil {
		t.Fatalf("valid policy rejected: %v", err)
	}

	cases := []struct {
		name   string
		policy *RetryPolicy
	}{
		{"max_attempts_zero", &RetryPolicy{MaxAttempts: 0}},
		{"max_attempts_too_high", &RetryPolicy{MaxAttempts: MaxRetryAttempts + 1}},
		{"initial_delay_negative", &RetryPolicy{MaxAttempts: 2, InitialDelayMs: i64Ptr(-1)}},
		{"initial_delay_too_high", &RetryPolicy{MaxAttempts: 2, InitialDelayMs: i64Ptr(MaxRetryDelayMs + 1)}},
		{"max_delay_negative", &RetryPolicy{MaxAttempts: 2, MaxDelayMs: i64Ptr(-1)}},
		{"max_delay_too_high", &RetryPolicy{MaxAttempts: 2, MaxDelayMs: i64Ptr(MaxRetryDelayMs + 1)}},
		{"max_less_than_initial", &RetryPolicy{MaxAttempts: 2, InitialDelayMs: i64Ptr(5000), MaxDelayMs: i64Ptr(1000)}},
		{"multiplier_below_one", &RetryPolicy{MaxAttempts: 2, BackoffMultiplier: f64Ptr(0.5)}},
		{"multiplier_above_max", &RetryPolicy{MaxAttempts: 2, BackoffMultiplier: f64Ptr(MaxRetryBackoffMultiplier + 0.1)}},
		{"multiplier_nan", &RetryPolicy{MaxAttempts: 2, BackoffMultiplier: f64Ptr(math.NaN())}},
		{"multiplier_inf", &RetryPolicy{MaxAttempts: 2, BackoffMultiplier: f64Ptr(math.Inf(1))}},
		{"jitter_negative", &RetryPolicy{MaxAttempts: 2, JitterRatio: f64Ptr(-0.1)}},
		{"jitter_above_one", &RetryPolicy{MaxAttempts: 2, JitterRatio: f64Ptr(1.1)}},
		{"jitter_nan", &RetryPolicy{MaxAttempts: 2, JitterRatio: f64Ptr(math.NaN())}},
		{"empty_classes", &RetryPolicy{MaxAttempts: 2, RetryableOutcomeClasses: []OutcomeClass{}}},
		{"invalid_class", &RetryPolicy{MaxAttempts: 2, RetryableOutcomeClasses: []OutcomeClass{OutcomeClassPassed}}},
		{"duplicate_class", &RetryPolicy{MaxAttempts: 2, RetryableOutcomeClasses: []OutcomeClass{OutcomeClassInfraError, OutcomeClassInfraError}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.policy.Validate(KindJob, "retry_policy"); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestRetryPolicyShouldRetryAndNextDelay(t *testing.T) {
	var nilPolicy *RetryPolicy
	if nilPolicy.EffectiveMaxAttempts() != 1 {
		t.Fatalf("nil EffectiveMaxAttempts = %d, want 1", nilPolicy.EffectiveMaxAttempts())
	}
	if nilPolicy.ShouldRetry(OutcomeClassInfraError) {
		t.Fatal("nil policy must not retry")
	}

	defaultClasses := &RetryPolicy{
		MaxAttempts:       4,
		InitialDelayMs:    i64Ptr(1000),
		BackoffMultiplier: f64Ptr(2.0),
		MaxDelayMs:        i64Ptr(3000),
		JitterRatio:       f64Ptr(0.5),
	}
	if !defaultClasses.ShouldRetry(OutcomeClassInfraError) || !defaultClasses.ShouldRetry(OutcomeClassTimedOut) {
		t.Fatal("default retryable classes should allow infra_error and timed_out")
	}
	if defaultClasses.ShouldRetry(OutcomeClassFailed) || defaultClasses.ShouldRetry(OutcomeClassMissingEvidence) {
		t.Fatal("default retryable classes should not allow failed or missing_evidence")
	}

	// Unjittered exponential progression capped at max_delay_ms.
	if got := defaultClasses.NextDelay(0, func() float64 { return 1.0 }); got != 1000*time.Millisecond {
		t.Fatalf("retryIdx=0 delay=%v, want 1s", got)
	}
	if got := defaultClasses.NextDelay(1, func() float64 { return 1.0 }); got != 2000*time.Millisecond {
		t.Fatalf("retryIdx=1 delay=%v, want 2s", got)
	}
	if got := defaultClasses.NextDelay(2, func() float64 { return 1.0 }); got != 3000*time.Millisecond {
		t.Fatalf("retryIdx=2 delay=%v, want 3s cap", got)
	}
	// Bounded jitter with jitter_ratio=0.5 scales down to [0.5*delay, delay].
	if got := defaultClasses.NextDelay(1, func() float64 { return 0.0 }); got != 1000*time.Millisecond {
		t.Fatalf("retryIdx=1 min jitter=%v, want 1s", got)
	}
	if got := defaultClasses.NextDelay(1, func() float64 { return 0.5 }); got != 1500*time.Millisecond {
		t.Fatalf("retryIdx=1 mid jitter=%v, want 1.5s", got)
	}
}

func TestJobFSMRetryWaitTransitions(t *testing.T) {
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	nextRetry := now.Add(5 * time.Second)
	job := Job{
		ID: "job_01ARZ3NDEKTSV4RRFFQ69G5FAV", SchemaVersion: SchemaV1, Revision: 1,
		CreatedAt: now, UpdatedAt: now,
		TenantID: "t1", PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		SourceID: "src_01ARZ3NDEKTSV4RRFFQ69G5FAV", ProfileID: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Priority: 1, TrustTier: "trusted", HandoffMode: HandoffJITEphemeral,
		EstimatedUnits: 1, IdempotencyKey: "k1", State: JobRunning,
	}
	if err := job.Apply(JobWaitRetry); err != nil {
		t.Fatalf("running -> wait_retry failed: %v", err)
	}
	if job.State != JobRetryWait {
		t.Fatalf("state=%s, want retry_wait", job.State)
	}
	if err := job.Validate(); err == nil {
		t.Fatal("retry_wait without next_retry_at must fail validation")
	}
	job.AttemptCount = 1
	job.NextRetryAt = &nextRetry
	if err := job.Validate(); err != nil {
		t.Fatalf("valid retry_wait job rejected: %v", err)
	}
	if err := job.Apply(JobRequeue); err != nil {
		t.Fatalf("retry_wait -> requeue failed: %v", err)
	}
	if job.State != JobQueued {
		t.Fatalf("state=%s, want queued", job.State)
	}
	if err := job.Validate(); err == nil {
		t.Fatal("queued job with next_retry_at must fail validation")
	}
	job.NextRetryAt = nil
	if err := job.Validate(); err != nil {
		t.Fatalf("valid requeued job rejected: %v", err)
	}

	// Cancel from retry_wait.
	job.State = JobRetryWait
	if err := job.Apply(JobCancel); err != nil {
		t.Fatalf("retry_wait -> cancel failed: %v", err)
	}
	if job.State != JobCancelled {
		t.Fatalf("state=%s, want cancelled", job.State)
	}
}

func TestDeterministicNumberedEntityIDCompatAndOrdering(t *testing.T) {
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	legacy := DeterministicEntityID(KindAttempt, "control-dispatch-attempt-v1", jobID)
	first := DeterministicNumberedEntityID(KindAttempt, 1, "control-dispatch-attempt-v1", jobID)
	if first != legacy {
		t.Fatalf("seq=1 mismatch: got %q, want %q", first, legacy)
	}
	prev := first
	for seq := int64(2); seq <= 5; seq++ {
		cur := DeterministicNumberedEntityID(KindAttempt, seq, "control-dispatch-attempt-v1", jobID)
		if err := ValidateEntityID(KindAttempt, cur); err != nil {
			t.Fatalf("seq=%d invalid id %q: %v", seq, cur, err)
		}
		if !(prev < cur) {
			t.Fatalf("attempt IDs must be strictly increasing lexicographically: seq=%d prev=%q cur=%q", seq, prev, cur)
		}
		prev = cur
	}
}
