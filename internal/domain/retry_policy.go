package domain

import (
	"fmt"
	"math"
	"slices"
	"time"
)

// Hard upper bounds enforced at schema and domain validation time to prevent
// unbounded retry storms.
const (
	MaxRetryAttempts          int64   = 10
	MaxRetryDelayMs           int64   = 3_600_000
	MaxRetryBackoffMultiplier float64 = 10.0

	defaultRetryInitialDelayMs    int64   = 1_000
	defaultRetryBackoffMultiplier float64 = 2.0
)

// JobRetryState groups retry policy and in-place retry tracking fields embedded
// on Job so wire JSON remains flat while keeping Job within struct-field budgets.
type JobRetryState struct {
	RetryPolicy  *RetryPolicy `json:"retry_policy,omitempty"`
	AttemptCount int64        `json:"attempt_count,omitempty"`
	NextRetryAt  *time.Time   `json:"next_retry_at,omitempty"`
	RetryOfJobID *string      `json:"retry_of_job_id,omitempty"`
}

// RetryPolicy configures bounded in-place automatic retries with exponential
// backoff and optional jitter for transient attempt failures.
type RetryPolicy struct {
	MaxAttempts             int64          `json:"max_attempts"`
	InitialDelayMs          *int64         `json:"initial_delay_ms,omitempty"`
	BackoffMultiplier       *float64       `json:"backoff_multiplier,omitempty"`
	MaxDelayMs              *int64         `json:"max_delay_ms,omitempty"`
	JitterRatio             *float64       `json:"jitter_ratio,omitempty"`
	RetryableOutcomeClasses []OutcomeClass `json:"retryable_outcome_classes,omitempty"`
}

// IsRetryableOutcomeClass reports whether c is a failure outcome class allowed
// in RetryPolicy.RetryableOutcomeClasses.
func IsRetryableOutcomeClass(c OutcomeClass) bool {
	switch c {
	case OutcomeClassFailed, OutcomeClassTimedOut, OutcomeClassInfraError, OutcomeClassMissingEvidence:
		return true
	default:
		return false
	}
}

// Validate checks hard bounds and semantic invariants on a RetryPolicy.
func (p *RetryPolicy) Validate(kind EntityKind, field string) error {
	if p == nil {
		return nil
	}
	if p.MaxAttempts < 1 || p.MaxAttempts > MaxRetryAttempts {
		return invalid(kind, field+".max_attempts", fmt.Sprintf("must be between 1 and %d", MaxRetryAttempts))
	}
	if err := p.validateDelayBounds(kind, field); err != nil {
		return err
	}
	if err := p.validateFactorBounds(kind, field); err != nil {
		return err
	}
	return p.validateOutcomeClasses(kind, field)
}

func (p *RetryPolicy) validateDelayBounds(kind EntityKind, field string) error {
	if p.InitialDelayMs != nil && (*p.InitialDelayMs < 0 || *p.InitialDelayMs > MaxRetryDelayMs) {
		return invalid(kind, field+".initial_delay_ms", fmt.Sprintf("must be between 0 and %d", MaxRetryDelayMs))
	}
	if p.MaxDelayMs != nil && (*p.MaxDelayMs < 0 || *p.MaxDelayMs > MaxRetryDelayMs) {
		return invalid(kind, field+".max_delay_ms", fmt.Sprintf("must be between 0 and %d", MaxRetryDelayMs))
	}
	if p.MaxDelayMs != nil {
		initialDelayMs := defaultRetryInitialDelayMs
		if p.InitialDelayMs != nil {
			initialDelayMs = *p.InitialDelayMs
		}
		if *p.MaxDelayMs < initialDelayMs {
			return invalid(kind, field+".max_delay_ms", "must be >= initial_delay_ms")
		}
	}
	return nil
}

func (p *RetryPolicy) validateFactorBounds(kind EntityKind, field string) error {
	if p.BackoffMultiplier != nil {
		v := *p.BackoffMultiplier
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 1.0 || v > MaxRetryBackoffMultiplier {
			return invalid(kind, field+".backoff_multiplier", fmt.Sprintf("must be between 1 and %.0f", MaxRetryBackoffMultiplier))
		}
	}
	if p.JitterRatio != nil {
		v := *p.JitterRatio
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0.0 || v > 1.0 {
			return invalid(kind, field+".jitter_ratio", "must be between 0 and 1")
		}
	}
	return nil
}

func (p *RetryPolicy) validateOutcomeClasses(kind EntityKind, field string) error {
	if p.RetryableOutcomeClasses == nil {
		return nil
	}
	if len(p.RetryableOutcomeClasses) == 0 {
		return invalid(kind, field+".retryable_outcome_classes", "must not be empty when specified")
	}
	seen := make(map[OutcomeClass]struct{}, len(p.RetryableOutcomeClasses))
	for i, c := range p.RetryableOutcomeClasses {
		if !IsRetryableOutcomeClass(c) {
			return invalid(kind, fmt.Sprintf("%s.retryable_outcome_classes[%d]", field, i), fmt.Sprintf("invalid retryable outcome class %q", c))
		}
		if _, dup := seen[c]; dup {
			return invalid(kind, fmt.Sprintf("%s.retryable_outcome_classes[%d]", field, i), fmt.Sprintf("duplicate outcome class %q", c))
		}
		seen[c] = struct{}{}
	}
	return nil
}

// Clone returns a deep copy of p, or nil when p is nil.
func (p *RetryPolicy) Clone() *RetryPolicy {
	if p == nil {
		return nil
	}
	cp := &RetryPolicy{MaxAttempts: p.MaxAttempts}
	if p.InitialDelayMs != nil {
		v := *p.InitialDelayMs
		cp.InitialDelayMs = &v
	}
	if p.BackoffMultiplier != nil {
		v := *p.BackoffMultiplier
		cp.BackoffMultiplier = &v
	}
	if p.MaxDelayMs != nil {
		v := *p.MaxDelayMs
		cp.MaxDelayMs = &v
	}
	if p.JitterRatio != nil {
		v := *p.JitterRatio
		cp.JitterRatio = &v
	}
	if len(p.RetryableOutcomeClasses) > 0 {
		cp.RetryableOutcomeClasses = append([]OutcomeClass(nil), p.RetryableOutcomeClasses...)
	}
	return cp
}

// EffectiveMaxAttempts returns MaxAttempts when configured or 1 when p is nil.
func (p *RetryPolicy) EffectiveMaxAttempts() int64 {
	if p == nil || p.MaxAttempts < 1 {
		return 1
	}
	return p.MaxAttempts
}

// ShouldRetry reports whether a failed attempt with outcome class c is eligible
// for automatic retry under p. When retryable_outcome_classes is omitted,
// transient runner classes (infra_error and timed_out) are retryable.
func (p *RetryPolicy) ShouldRetry(c OutcomeClass) bool {
	if p == nil || p.MaxAttempts <= 1 {
		return false
	}
	if len(p.RetryableOutcomeClasses) == 0 {
		return c == OutcomeClassInfraError || c == OutcomeClassTimedOut
	}
	return slices.Contains(p.RetryableOutcomeClasses, c)
}

// NextDelay computes the bounded jittered exponential backoff delay for
// zero-based retry gap retryIdx (0 after attempt 1 fails, 1 after attempt 2,
// etc.). randFloat64 must return a value in [0.0, 1.0); nil defaults to 1.0
// (no downward jitter).
func (p *RetryPolicy) NextDelay(retryIdx int64, randFloat64 func() float64) time.Duration {
	if p == nil {
		return 0
	}
	delayMs, maxMs := p.baseBackoffMs(retryIdx)
	if delayMs <= 0 || maxMs <= 0 {
		return 0
	}
	if p.JitterRatio != nil && *p.JitterRatio > 0 && randFloat64 != nil {
		delayMs = applyBackoffJitter(delayMs, *p.JitterRatio, randFloat64)
	}
	ms := min(max(int64(math.Round(delayMs)), 0), maxMs)
	return time.Duration(ms) * time.Millisecond
}

func (p *RetryPolicy) baseBackoffMs(retryIdx int64) (float64, int64) {
	initialMs := defaultRetryInitialDelayMs
	if p.InitialDelayMs != nil {
		initialMs = *p.InitialDelayMs
	}
	maxMs := MaxRetryDelayMs
	if p.MaxDelayMs != nil {
		maxMs = *p.MaxDelayMs
	}
	if initialMs <= 0 || maxMs <= 0 {
		return 0, maxMs
	}
	initialMs = min(initialMs, maxMs)
	mult := defaultRetryBackoffMultiplier
	if p.BackoffMultiplier != nil && *p.BackoffMultiplier >= 1.0 {
		mult = *p.BackoffMultiplier
	}
	delayMs := float64(initialMs)
	capMs := float64(maxMs)
	for range max(retryIdx, 0) {
		delayMs *= mult
		if math.IsInf(delayMs, 0) || delayMs >= capMs {
			return capMs, maxMs
		}
	}
	return min(delayMs, capMs), maxMs
}

func applyBackoffJitter(delayMs, jitterRatio float64, randFloat64 func() float64) float64 {
	sample := min(max(randFloat64(), 0.0), 1.0)
	// Bounded jitter in [delay * (1 - jitterRatio), delay].
	minMs := delayMs * (1.0 - jitterRatio)
	return minMs + (delayMs-minMs)*sample
}
