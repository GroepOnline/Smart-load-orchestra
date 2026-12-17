package redisstore

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// CredentialHandleStore persists AEAD-sealed revocation handles per attempt in
// slot-pinned Redis/Valkey hashes under "{tenant:cred}:handles:<attemptID>".
// Writes use DurabilityPin (with WAITAOF when configured); reads route to the
// slot primary via SlotClientProvider.
type CredentialHandleStore struct {
	slots    SlotClientProvider
	writePin Pin
}

// NewCredentialHandleStore constructs a CredentialHandleStore backed by slots
// and writePin.
func NewCredentialHandleStore(slots SlotClientProvider, writePin Pin) (*CredentialHandleStore, error) {
	if slots == nil {
		return nil, errors.New("redisstore: nil SlotClientProvider")
	}
	if err := writePin.Validate(); err != nil {
		return nil, err
	}
	return &CredentialHandleStore{slots: slots, writePin: writePin}, nil
}

// Put stores one sealed handle under "{tenant:cred}:handles:<attemptID>" with
// key expiry bounded by ttl.
func (s *CredentialHandleStore) Put(ctx context.Context, attemptID, handleID string, sealed []byte, ttl time.Duration) error {
	if handleID == "" || len(sealed) == 0 || ttl < time.Millisecond {
		return ErrBadInput
	}
	key, err := CredentialHandlesKey(attemptID)
	if err != nil {
		return err
	}
	encoded := base64.StdEncoding.EncodeToString(sealed)
	_, err = s.slots.Run(ctx, ControlCredHandlePut,
		[]string{key},
		[]any{handleID, encoded, ttl.Milliseconds()},
		s.writePin)
	return translateControl(err)
}

// Get loads one sealed handle for (attemptID, handleID). It returns
// (nil, false, nil) when the handle is absent.
func (s *CredentialHandleStore) Get(ctx context.Context, attemptID, handleID string) ([]byte, bool, error) {
	if handleID == "" {
		return nil, false, ErrBadInput
	}
	key, err := CredentialHandlesKey(attemptID)
	if err != nil {
		return nil, false, err
	}
	c, err := s.slots.Cmdable(ctx, key)
	if err != nil {
		return nil, false, err
	}
	raw, err := c.HGet(ctx, key, handleID).Result()
	if errors.Is(err, redis.Nil) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("redisstore: get credential handle: %w", err)
	}
	sealed, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		return nil, false, fmt.Errorf("redisstore: decode credential handle %q: %w", handleID, err)
	}
	return sealed, true, nil
}

// List returns all sealed handles stored for attemptID keyed by handleID.
func (s *CredentialHandleStore) List(ctx context.Context, attemptID string) (map[string][]byte, error) {
	key, err := CredentialHandlesKey(attemptID)
	if err != nil {
		return nil, err
	}
	c, err := s.slots.Cmdable(ctx, key)
	if err != nil {
		return nil, err
	}
	fields, err := c.HGetAll(ctx, key).Result()
	if err != nil {
		return nil, fmt.Errorf("redisstore: list credential handles: %w", err)
	}
	if len(fields) == 0 {
		return nil, nil
	}
	out := make(map[string][]byte, len(fields))
	for handleID, raw := range fields {
		sealed, err := base64.StdEncoding.DecodeString(raw)
		if err != nil {
			return nil, fmt.Errorf("redisstore: decode credential handle %q: %w", handleID, err)
		}
		out[handleID] = sealed
	}
	return out, nil
}

// Delete removes one confirmed revoked handle from attemptID's ledger hash.
func (s *CredentialHandleStore) Delete(ctx context.Context, attemptID, handleID string) error {
	if handleID == "" {
		return ErrBadInput
	}
	key, err := CredentialHandlesKey(attemptID)
	if err != nil {
		return err
	}
	_, err = s.slots.Run(ctx, ControlCredHandleDel,
		[]string{key},
		[]any{handleID},
		s.writePin)
	return translateControl(err)
}
