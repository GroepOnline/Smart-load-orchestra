package control

import (
	"errors"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// ErrorCode identifies a canonical Plane 1 RFC 9457 Problem.code value.
type ErrorCode string

const (
	ErrCodeBadRequest           ErrorCode = "ERR_BAD_REQUEST"
	ErrCodeUnauthorized         ErrorCode = "ERR_UNAUTHORIZED"
	ErrCodeForbidden            ErrorCode = "ERR_FORBIDDEN"
	ErrCodeNotFound             ErrorCode = "ERR_NOT_FOUND"
	ErrCodeIdempotencyConflict  ErrorCode = "ERR_IDEMPOTENCY_CONFLICT"
	ErrCodeIdempotencyMismatch  ErrorCode = "ERR_IDEMPOTENCY_MISMATCH"
	ErrCodeStateConflict        ErrorCode = "ERR_STATE_CONFLICT"
	ErrCodeFenceMismatch        ErrorCode = "ERR_FENCE_MISMATCH"
	ErrCodeLeaseExpired         ErrorCode = "ERR_LEASE_EXPIRED"
	ErrCodePreconditionFailed   ErrorCode = "ERR_PRECONDITION_FAILED"
	ErrCodePreconditionRequired ErrorCode = "ERR_PRECONDITION_REQUIRED"
	ErrCodeRateLimited          ErrorCode = "ERR_RATE_LIMITED"
	ErrCodeUnprocessable        ErrorCode = "ERR_UNPROCESSABLE"
	ErrCodeBudgetExceeded       ErrorCode = "ERR_BUDGET_EXCEEDED"
	ErrCodeQuotaExceeded        ErrorCode = "ERR_QUOTA_EXCEEDED"
	ErrCodeServiceUnavailable   ErrorCode = "ERR_SERVICE_UNAVAILABLE"
	ErrCodeInternal             ErrorCode = "ERR_INTERNAL"
)

// ControlError is a transport-neutral application error carrying an HTTP
// status hint and canonical Problem.code.
type ControlError struct {
	Code       ErrorCode
	StatusHint int
	Title      string
	Detail     string
	Err        error
}

func (e *ControlError) Error() string {
	if e.Detail != "" {
		return fmt.Sprintf("%s (%d): %s", e.Code, e.StatusHint, e.Detail)
	}
	return fmt.Sprintf("%s (%d): %s", e.Code, e.StatusHint, e.Title)
}

func (e *ControlError) Unwrap() error { return e.Err }

// ApprovalRequiredError signals that a guarded mutation requires an approved
// Approval record and has created or located a pending Approval (202 Accepted).
type ApprovalRequiredError struct {
	Approval domain.Approval
}

func (e *ApprovalRequiredError) Error() string {
	return fmt.Sprintf("approval required: %s (%s) on %s", e.Approval.ID, e.Approval.Action, e.Approval.ResourceID)
}

// StatusCode returns 202 Accepted for guarded mutations pending approval.
func (*ApprovalRequiredError) StatusCode() int { return 202 }

// AsControlError unwraps a *ControlError if present in err's chain.
func AsControlError(err error) (*ControlError, bool) {
	if ce, ok := errors.AsType[*ControlError](err); ok {
		return ce, true
	}
	return nil, false
}

func newControlError(status int, code ErrorCode, title, detail string, cause error) error {
	return &ControlError{
		Code:       code,
		StatusHint: status,
		Title:      title,
		Detail:     detail,
		Err:        cause,
	}
}

func badRequest(detail string, cause error) error {
	return newControlError(400, ErrCodeBadRequest, "Bad Request", detail, cause)
}

func unauthorized(detail string) error {
	return newControlError(401, ErrCodeUnauthorized, "Unauthorized", detail, nil)
}

func forbidden(detail string) error {
	return newControlError(403, ErrCodeForbidden, "Forbidden", detail, nil)
}

func notFound(detail string, cause error) error {
	return newControlError(404, ErrCodeNotFound, "Not Found", detail, cause)
}

func conflict(code ErrorCode, detail string, cause error) error {
	return newControlError(409, code, "Conflict", detail, cause)
}

func preconditionFailed(detail string, cause error) error {
	return newControlError(412, ErrCodePreconditionFailed, "Precondition Failed", detail, cause)
}

func unprocessable(code ErrorCode, detail string, cause error) error {
	return newControlError(422, code, "Unprocessable Entity", detail, cause)
}

func preconditionRequired(detail string, cause error) error {
	return newControlError(428, ErrCodePreconditionRequired, "Precondition Required", detail, cause)
}

func tooManyRequests(code ErrorCode, detail string, cause error) error {
	return newControlError(429, code, "Limit Exceeded", detail, cause)
}

func serviceUnavailable(detail string, cause error) error {
	return newControlError(503, ErrCodeServiceUnavailable, "Service Unavailable", detail, cause)
}

func translateError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := AsControlError(err); ok {
		return err
	}
	if _, ok := errors.AsType[*ApprovalRequiredError](err); ok {
		return err
	}
	if mapped := translateBudgetStoreError(err); mapped != nil {
		return mapped
	}
	if mapped := translateStoreError(err); mapped != nil {
		return mapped
	}
	if mapped := translateDomainError(err); mapped != nil {
		return mapped
	}
	return err
}

func translateBudgetStoreError(err error) error {
	switch {
	case errors.Is(err, redisstore.ErrDupReservation):
		return conflict(ErrCodeStateConflict, "budget reservation already exists", err)
	case errors.Is(err, redisstore.ErrNoReservation):
		return conflict(ErrCodeStateConflict, "budget reservation not found", err)
	case errors.Is(err, redisstore.ErrBadEstimate), errors.Is(err, redisstore.ErrBadActual):
		return badRequest(err.Error(), err)
	default:
		return nil
	}
}

func translateDispatchStoreError(err error) error {
	switch {
	case errors.Is(err, redisstore.ErrSystemNotOnline), errors.Is(err, redisstore.ErrSystemNotEligible), errors.Is(err, redisstore.ErrSystemAtCapacity):
		return conflict(ErrCodeStateConflict, err.Error(), err)
	case errors.Is(err, redisstore.ErrAttemptConflict):
		return conflict(ErrCodeStateConflict, "deterministic dispatch attempt conflicts with stored pool state", err)
	default:
		return nil
	}
}

func translateAdmissionStoreError(err error) error {
	switch {
	case errors.Is(err, redisstore.ErrBudgetExceeded):
		return tooManyRequests(ErrCodeBudgetExceeded, "budget exceeded", err)
	case errors.Is(err, redisstore.ErrTenantQuotaExceeded):
		return tooManyRequests(ErrCodeQuotaExceeded, "tenant quota exceeded", err)
	case errors.Is(err, redisstore.ErrConcurrencyConflict):
		return conflict(ErrCodeStateConflict, "workflow concurrency group is occupied", err)
	case errors.Is(err, redisstore.ErrAdmissionBarrierHeld):
		return conflict(ErrCodeStateConflict, "pull-request cancellation admission barrier is active", err)
	default:
		return nil
	}
}

func translateStoreError(err error) error {
	if mapped := translateDispatchStoreError(err); mapped != nil {
		return mapped
	}
	if mapped := translateAdmissionStoreError(err); mapped != nil {
		return mapped
	}
	if idem, ok := redisstore.ClassifyIdempotencyError(err); ok {
		return newControlError(idem.Status, ErrorCode(idem.Code), idem.Title, idem.Detail, err)
	}
	switch {
	case errors.Is(err, redisstore.ErrNotFound):
		return notFound("resource not found", err)
	case errors.Is(err, redisstore.ErrAlreadyExists), errors.Is(err, redisstore.ErrRevisionMismatch):
		return preconditionFailed("resource revision or existence precondition failed", err)
	case errors.Is(err, redisstore.ErrPreconditionRequired):
		return preconditionRequired("If-Match precondition is required", err)
	case errors.Is(err, redisstore.ErrLeaseHeld):
		return conflict(ErrCodeStateConflict, "exclusive lease is currently held", err)
	case errors.Is(err, redisstore.ErrNoLease):
		return conflict(ErrCodeStateConflict, "exclusive lease is not held", err)
	case errors.Is(err, redisstore.ErrFenceMismatch):
		return conflict(ErrCodeFenceMismatch, "fence token mismatch", err)
	case errors.Is(err, redisstore.ErrNotHolder):
		return forbidden("caller is not the lease holder")
	case errors.Is(err, redisstore.ErrBadInput), errors.Is(err, redisstore.ErrKey):
		return badRequest(err.Error(), err)
	default:
		return nil
	}
}

func translateDomainError(err error) error {
	switch {
	case errors.Is(err, domain.ErrFenceMismatch):
		return conflict(ErrCodeFenceMismatch, "fence token mismatch", err)
	case errors.Is(err, domain.ErrLeaseExpired):
		return conflict(ErrCodeLeaseExpired, "lease expired", err)
	case errors.Is(err, domain.ErrIllegalTransition):
		return conflict(ErrCodeStateConflict, err.Error(), err)
	case errors.Is(err, domain.ErrValidation), errors.Is(err, domain.ErrInvalidULID),
		errors.Is(err, domain.ErrUnknownEntityKind), errors.Is(err, domain.ErrSchemaVersion),
		errors.Is(err, ilb.ErrAdmission), errors.Is(err, ilb.ErrDeadSelector):
		return unprocessable(ErrCodeUnprocessable, err.Error(), err)
	default:
		return nil
	}
}
