package redisstore

import (
	"context"
	"errors"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// ExclusiveLeaseStore implements domain.ExclusiveLeasePort over single-slot
// {tenant:exl} Valkey Lua scripts.
type ExclusiveLeaseStore struct {
	pin      DurabilityPin
	clock    domain.Clock
	writePin Pin
}

var _ domain.ExclusiveLeasePort = (*ExclusiveLeaseStore)(nil)

// NewExclusiveLeaseStore constructs an ExclusiveLeaseStore backed by pin and clock.
func NewExclusiveLeaseStore(pin DurabilityPin, clock domain.Clock, writePin Pin) (*ExclusiveLeaseStore, error) {
	if pin == nil {
		return nil, errors.New("redisstore: nil DurabilityPin")
	}
	if clock == nil {
		return nil, errors.New("redisstore: nil Clock")
	}
	if err := writePin.Validate(); err != nil {
		return nil, err
	}
	return &ExclusiveLeaseStore{pin: pin, clock: clock, writePin: writePin}, nil
}

func (s *ExclusiveLeaseStore) nowMs() int64 { return s.clock.Now().UnixMilli() }

// Acquire claims key for holderID behind fenceToken until expiresAt.
func (s *ExclusiveLeaseStore) Acquire(ctx context.Context, key, holderID string, fenceToken int64, expiresAt time.Time) (bool, error) {
	if holderID == "" || fenceToken < 1 || expiresAt.IsZero() {
		return false, ErrBadInput
	}
	leaseKey, err := ExclusiveLeaseKey(key)
	if err != nil {
		return false, err
	}
	reply, err := s.pin.Run(ctx, ControlExlAcquire,
		[]string{leaseKey, ExclusiveLeaseIndexKey()},
		[]any{s.nowMs(), expiresAt.UnixMilli(), key, holderID, fenceToken},
		s.writePin)
	if err != nil {
		return false, translateControl(err)
	}
	n, err := int64Reply(reply)
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// AcquireNext atomically allocates the next fence for key and claims it for
// holderID until expiresAt. Unlike Acquire it has no same-holder reentry mode:
// every invocation is a new lock owner and fails while any unexpired lease is held.
func (s *ExclusiveLeaseStore) AcquireNext(ctx context.Context, key, holderID string, expiresAt time.Time) (int64, error) {
	if holderID == "" || expiresAt.IsZero() {
		return 0, ErrBadInput
	}
	leaseKey, err := ExclusiveLeaseKey(key)
	if err != nil {
		return 0, err
	}
	reply, err := s.pin.Run(ctx, ControlExlAcquireNext,
		[]string{leaseKey, ExclusiveLeaseIndexKey()},
		[]any{s.nowMs(), expiresAt.UnixMilli(), key, holderID},
		s.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
}

// Renew extends a held lease under matching holderID and fenceToken.
func (s *ExclusiveLeaseStore) Renew(ctx context.Context, key, holderID string, fenceToken int64, expiresAt time.Time) error {
	if holderID == "" || fenceToken < 1 || expiresAt.IsZero() {
		return ErrBadInput
	}
	leaseKey, err := ExclusiveLeaseKey(key)
	if err != nil {
		return err
	}
	_, err = s.pin.Run(ctx, ControlExlRenew,
		[]string{leaseKey, ExclusiveLeaseIndexKey()},
		[]any{s.nowMs(), expiresAt.UnixMilli(), key, holderID, fenceToken},
		s.writePin)
	return translateControl(err)
}

// Verify checks atomically that key is still held by holderID under fenceToken
// and has not expired. It is read-only and does not require a WAITAOF write pin.
func (s *ExclusiveLeaseStore) Verify(ctx context.Context, key, holderID string, fenceToken int64) error {
	if holderID == "" || fenceToken < 1 {
		return ErrBadInput
	}
	leaseKey, err := ExclusiveLeaseKey(key)
	if err != nil {
		return err
	}
	_, err = s.pin.Run(ctx, ControlExlVerify,
		[]string{leaseKey},
		[]any{s.nowMs(), key, holderID, fenceToken},
		Pin{})
	return translateControl(err)
}

// Release releases a held lease under matching holderID and fenceToken.
func (s *ExclusiveLeaseStore) Release(ctx context.Context, key, holderID string, fenceToken int64) error {
	if holderID == "" || fenceToken < 1 {
		return ErrBadInput
	}
	leaseKey, err := ExclusiveLeaseKey(key)
	if err != nil {
		return err
	}
	_, err = s.pin.Run(ctx, ControlExlRelease,
		[]string{leaseKey, ExclusiveLeaseIndexKey()},
		[]any{s.nowMs(), key, holderID, fenceToken},
		s.writePin)
	return translateControl(err)
}

// ReapExpired expires up to limit leases whose expiration timestamp is <= now.
func (s *ExclusiveLeaseStore) ReapExpired(ctx context.Context, now time.Time, limit int64) (int64, error) {
	if limit < 1 {
		return 0, ErrBadInput
	}
	nowMs := now.UnixMilli()
	expKey := ExclusiveLeaseIndexKey()
	expired, err := s.pin.RangeByScore(ctx, expKey, nowMs, int(limit))
	if err != nil {
		return 0, err
	}
	if len(expired) == 0 {
		return 0, nil
	}
	keys := make([]string, 0, len(expired)+1)
	keys = append(keys, expKey)
	args := make([]any, 0, len(expired)+1)
	args = append(args, nowMs)
	for _, k := range expired {
		lk, err := ExclusiveLeaseKey(k)
		if err != nil {
			continue
		}
		keys = append(keys, lk)
		args = append(args, k)
	}
	if len(keys) == 1 {
		return 0, nil
	}
	reply, err := s.pin.Run(ctx, ControlExlReap, keys, args, s.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
}
