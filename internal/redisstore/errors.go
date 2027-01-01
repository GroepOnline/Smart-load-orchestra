package redisstore

import (
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"
)

// Store call failures. Script-side error replies (ERR_*) map onto these
// sentinels so callers can branch with errors.Is.
var (
	ErrBadInput             = errors.New("redisstore: invalid script input")
	ErrKey                  = errors.New("redisstore: bad key identifier")
	ErrPinConfig            = errors.New("redisstore: invalid durability pin")
	ErrDurabilityNotMet     = errors.New("redisstore: durability target not met")
	ErrSystemNotOnline      = errors.New("redisstore: system not online")
	ErrSystemNotEligible    = errors.New("redisstore: system does not satisfy dispatch admission")
	ErrSystemAtCapacity     = errors.New("redisstore: system at capacity")
	ErrNoAttempt            = errors.New("redisstore: attempt not found")
	ErrAttemptNotClaimable  = errors.New("redisstore: attempt not claimable")
	ErrAttemptExists        = errors.New("redisstore: attempt already exists")
	ErrAttemptConflict      = errors.New("redisstore: attempt conflicts with stored dispatch")
	ErrAttemptState         = errors.New("redisstore: attempt in unexpected state")
	ErrNoLease              = errors.New("redisstore: attempt has no active lease")
	ErrFenceMismatch        = errors.New("redisstore: fence token mismatch")
	ErrNotHolder            = errors.New("redisstore: not the lease holder")
	ErrBadOutcome           = errors.New("redisstore: unknown attempt outcome")
	ErrBadOutcomeClass      = errors.New("redisstore: unknown attempt outcome class")
	ErrOutcomeClassMismatch = errors.New("redisstore: outcome class does not match terminal outcome")
	ErrCancellationRequired = errors.New("redisstore: cancellation requires cancelled outcome evidence")
	ErrBadEstimate          = errors.New("redisstore: estimate must be a positive integer")
	ErrDupReservation       = errors.New("redisstore: reservation already exists")
	ErrNoReservation        = errors.New("redisstore: reservation not found")
	ErrBudgetExceeded       = errors.New("redisstore: budget exceeded")
	ErrBadActual            = errors.New("redisstore: actual must be a non-negative integer")
	ErrBadMeasuredUsage     = errors.New("redisstore: measured usage must be a non-negative integer")
)

var scriptErrorSentinels = []struct {
	prefix   string
	sentinel error
}{
	{"ERR_BAD_INPUT", ErrBadInput},
	{"ERR_SYSTEM_NOT_ONLINE", ErrSystemNotOnline},
	{"ERR_SYSTEM_NOT_ELIGIBLE", ErrSystemNotEligible},
	{"ERR_SYSTEM_AT_CAPACITY", ErrSystemAtCapacity},
	{"ERR_NO_ATTEMPT", ErrNoAttempt},
	{"ERR_ATTEMPT_NOT_CLAIMABLE", ErrAttemptNotClaimable},
	{"ERR_ATTEMPT_EXISTS", ErrAttemptExists},
	{"ERR_ATTEMPT_CONFLICT", ErrAttemptConflict},
	{"ERR_ATTEMPT_STATE", ErrAttemptState},
	{"ERR_NO_LEASE", ErrNoLease},
	{"ERR_FENCE_MISMATCH", ErrFenceMismatch},
	{"ERR_NOT_HOLDER", ErrNotHolder},
	{"ERR_BAD_OUTCOME", ErrBadOutcome},
	{"ERR_BAD_OUTCOME_CLASS", ErrBadOutcomeClass},
	{"ERR_OUTCOME_CLASS_MISMATCH", ErrOutcomeClassMismatch},
	{"ERR_CANCELLATION_REQUIRED", ErrCancellationRequired},
	{"ERR_BAD_EST", ErrBadEstimate},
	{"ERR_DUP_RESERVATION", ErrDupReservation},
	{"ERR_NO_RESERVATION", ErrNoReservation},
	{"ERR_BUDGET_EXCEEDED", ErrBudgetExceeded},
	{"ERR_BAD_ACTUAL", ErrBadActual},
	{"ERR_BAD_MEASURED_USAGE", ErrBadMeasuredUsage},
	{"ERR_BAD_MEASURED_DURATION", ErrBadInput},
	{"ERR_BAD_LOG_COMPLETE", ErrBadInput},
	{"ERR_BAD_CACHE_TELEMETRY", ErrBadInput},
}

// translate maps a script error reply onto its sentinel. Unknown errors pass
// through untouched.
func translate(err error) error {
	if err == nil {
		return nil
	}
	for _, candidate := range scriptErrorSentinels {
		if redis.HasErrorPrefix(err, candidate.prefix) {
			return fmt.Errorf("%w: %w", candidate.sentinel, err)
		}
	}
	return err
}
