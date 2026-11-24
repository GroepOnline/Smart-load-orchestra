package domain

import (
	"errors"
	"fmt"
)

var (
	ErrValidation        = errors.New("domain validation failed")
	ErrIllegalTransition = errors.New("illegal state transition")
	ErrFenceMismatch     = errors.New("fence token mismatch")
	ErrLeaseExpired      = errors.New("lease or offer expired")
	ErrInvalidULID       = errors.New("invalid ULID")
	ErrUnknownEntityKind = errors.New("unknown entity kind")
	ErrSchemaVersion     = errors.New("missing or unsupported schema_version")
	ErrNoUpgradePath     = errors.New("no upgrade path registered")
	ErrDowngrade         = errors.New("schema downgrades are forbidden")
	ErrUpgradeCycle      = errors.New("upgrade path cycle detected")
)

// ValidationError reports a single broken schema invariant on an entity.
type ValidationError struct {
	Kind  EntityKind
	Field string
	Issue string
}

func (e *ValidationError) Error() string {
	return fmt.Sprintf("%s.%s: %s", e.Kind, e.Field, e.Issue)
}

func (e *ValidationError) Unwrap() error { return ErrValidation }

func invalid(kind EntityKind, field, issue string) error {
	return &ValidationError{Kind: kind, Field: field, Issue: issue}
}

// TransitionError reports an event that has no edge in a lifecycle FSM.
type TransitionError struct {
	Machine string
	From    string
	Event   string
}

func (e *TransitionError) Error() string {
	return fmt.Sprintf("%s: cannot apply %q in state %q", e.Machine, e.Event, e.From)
}

func (e *TransitionError) Unwrap() error { return ErrIllegalTransition }
