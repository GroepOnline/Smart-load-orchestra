package redisstore

import (
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// Control-plane store error sentinels.
var (
	ErrAlreadyExists        = errors.New("redisstore: entity already exists")
	ErrNotFound             = errors.New("redisstore: entity not found")
	ErrRevisionMismatch     = errors.New("redisstore: revision mismatch")
	ErrPreconditionRequired = errors.New("redisstore: revision precondition required")
	ErrIdempotencyInflight  = errors.New("redisstore: idempotency key inflight")
	ErrIdempotencyMismatch  = errors.New("redisstore: idempotency payload mismatch")
	ErrLeaseHeld            = errors.New("redisstore: exclusive lease held by another holder")
	ErrTenantQuotaExceeded  = errors.New("redisstore: tenant quota exceeded")
	ErrConcurrencyConflict  = errors.New("redisstore: workflow concurrency group occupied")
	ErrAdmissionBarrierHeld = errors.New("redisstore: pull-request admission barrier held")
)

var controlScriptErrorSentinels = []struct {
	prefix   string
	sentinel error
}{
	{"ERR_ALREADY_EXISTS", ErrAlreadyExists},
	{"ERR_NOT_FOUND", ErrNotFound},
	{"ERR_REVISION_MISMATCH", ErrRevisionMismatch},
	{"ERR_IDEM_INFLIGHT", ErrIdempotencyInflight},
	{"ERR_IDEM_MISMATCH", ErrIdempotencyMismatch},
	{"ERR_LEASE_HELD", ErrLeaseHeld},
	{"ERR_QUOTA_EXCEEDED", ErrTenantQuotaExceeded},
	{"ERR_CONCURRENCY_CONFLICT", ErrConcurrencyConflict},
	{"ERR_ADMISSION_BARRIER_HELD", ErrAdmissionBarrierHeld},
	{"ERR_PR_ADMISSION_BARRIER", ErrAdmissionBarrierHeld},
	{"ERR_LEASE_EXPIRED", domain.ErrLeaseExpired},
}

func translateControl(err error) error {
	if err == nil {
		return nil
	}
	for _, candidate := range controlScriptErrorSentinels {
		if redis.HasErrorPrefix(err, candidate.prefix) {
			return fmt.Errorf("%w: %s", candidate.sentinel, err)
		}
	}
	return translate(err)
}
