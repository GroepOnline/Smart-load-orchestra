package auth

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	sysclock "github.com/GroepOnline/Smart-load-orchestra/internal/clock"
)

// handleKeyRetentionTTL bounds in-memory retention of previously observed
// ledger decryption keys to the maximum possible lifetime of any live handle.
const handleKeyRetentionTTL = maxGitHubTokenLifetime + handleLedgerTTLBuffer

type retainedHandleKey struct {
	key         []byte
	retainUntil time.Time
}

func appendUniqueRetainedKey(dst []retainedHandleKey, key []byte, retainUntil time.Time) []retainedHandleKey {
	for _, existing := range dst {
		if slices.Equal(existing.key, key) {
			return dst
		}
	}
	return append(dst, retainedHandleKey{
		key:         slices.Clone(key),
		retainUntil: retainUntil,
	})
}

// HandleLedgerConfig configures a generic AEAD-sealed handle ledger backed by
// TokenHandleStore with live primary key rotation retention.
type HandleLedgerConfig[T any] struct {
	Resolver              *Resolver
	HandleStore           TokenHandleStore
	HandleKeyRef          SecretRef
	PreviousHandleKeyRefs []SecretRef
	HandleKeyBinding      string
	DefaultBinding        string
	Clock                 func() time.Time
	ScopePrefix           string
	ValidatePayload       func(T) error
	Label                 string
}

func (c HandleLedgerConfig[T]) label() string {
	if trimmed := strings.TrimSpace(c.Label); trimmed != "" {
		return trimmed
	}
	return "handle ledger"
}

func (c HandleLedgerConfig[T]) validate() error {
	label := c.label()
	if c.HandleStore != nil && isEmptySecretRef(c.HandleKeyRef) {
		return fmt.Errorf("%w: %s requires handle_key_ref when a handle store is configured", ErrInvalidSecretRef, label)
	}
	if isPartialSecretRef(c.HandleKeyRef) {
		return fmt.Errorf("%w: %s handle_key_ref requires both provider and external_uri", ErrInvalidSecretRef, label)
	}
	for _, prev := range c.PreviousHandleKeyRefs {
		if isEmptySecretRef(prev) || isPartialSecretRef(prev) {
			return fmt.Errorf("%w: %s previous handle key ref requires both provider and external_uri", ErrInvalidSecretRef, label)
		}
	}
	if c.Resolver == nil && (!isEmptySecretRef(c.HandleKeyRef) || len(c.PreviousHandleKeyRefs) > 0) {
		return fmt.Errorf("%w: %s requires an auth resolver for handle key refs", ErrInvalidSecretRef, label)
	}
	return nil
}

// HandleLedger owns handle-key validation, fallback MemoryTokenHandleStore
// bootstrap, in-memory rotated key retention, handle ID generation, AES-256-GCM
// sealing/opening with scoped AAD, and deterministic sorted revocation.
type HandleLedger[T any] struct {
	resolver              *Resolver
	store                 TokenHandleStore
	handleKeyRef          SecretRef
	previousHandleKeyRefs []SecretRef
	handleKeyBinding      string
	ephemeralHandleKey    []byte
	now                   func() time.Time
	scopePrefix           string
	validatePayload       func(T) error
	keyMu                 sync.RWMutex
	retainedHandleKeys    []retainedHandleKey
}

// NewHandleLedger validates cfg and constructs a HandleLedger[T]. When both
// HandleStore and HandleKeyRef are omitted, it bootstraps an in-memory
// TokenHandleStore with a process-local random AES-256 key.
func NewHandleLedger[T any](cfg HandleLedgerConfig[T]) (*HandleLedger[T], error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	clock := cfg.Clock
	if clock == nil {
		clock = sysclock.Now
	}
	store := cfg.HandleStore
	var ephemeralKey []byte
	if store == nil {
		store = NewMemoryTokenHandleStoreWithClock(clock)
		if isEmptySecretRef(cfg.HandleKeyRef) {
			var err error
			ephemeralKey, err = generateEphemeralHandleKey()
			if err != nil {
				return nil, err
			}
		}
	}
	binding := strings.TrimSpace(cfg.HandleKeyBinding)
	if binding == "" {
		binding = strings.TrimSpace(cfg.DefaultBinding)
	}
	return &HandleLedger[T]{
		resolver:              cfg.Resolver,
		store:                 store,
		handleKeyRef:          cfg.HandleKeyRef,
		previousHandleKeyRefs: slices.Clone(cfg.PreviousHandleKeyRefs),
		handleKeyBinding:      binding,
		ephemeralHandleKey:    ephemeralKey,
		now:                   clock,
		scopePrefix:           cfg.ScopePrefix,
		validatePayload:       cfg.ValidatePayload,
	}, nil
}

func (l *HandleLedger[T]) scope(attemptID string) string {
	if l.scopePrefix == "" {
		return attemptID
	}
	return l.scopePrefix + attemptID
}

func (l *HandleLedger[T]) rememberKeys(keys [][]byte) {
	now := l.now().UTC()
	retainUntil := now.Add(handleKeyRetentionTTL)
	l.keyMu.Lock()
	defer l.keyMu.Unlock()
	merged := make([]retainedHandleKey, 0, len(keys)+len(l.retainedHandleKeys))
	for _, k := range keys {
		merged = appendUniqueRetainedKey(merged, k, retainUntil)
	}
	for _, existing := range l.retainedHandleKeys {
		if !existing.retainUntil.After(now) {
			continue
		}
		merged = appendUniqueRetainedKey(merged, existing.key, existing.retainUntil)
	}
	l.retainedHandleKeys = merged
}

func (l *HandleLedger[T]) appendRetainedKeys(dst [][]byte) [][]byte {
	now := l.now().UTC()
	l.keyMu.RLock()
	defer l.keyMu.RUnlock()
	for _, entry := range l.retainedHandleKeys {
		if !entry.retainUntil.After(now) {
			continue
		}
		dst = appendUniqueKey(dst, entry.key)
	}
	return dst
}

func (l *HandleLedger[T]) resolveKeyringRef(ctx context.Context, ref SecretRef) ([][]byte, error) {
	resolved, err := l.resolver.Resolve(ctx, ref, l.handleKeyBinding)
	if err != nil {
		return nil, fmt.Errorf("auth: resolve handle ledger encryption key: %w", err)
	}
	return parseAEADKeyring(resolved.RevealBytes())
}

// ResolveKeys returns the active encryption key first, followed by fallback
// decryption keys from the configured keyring, PreviousHandleKeyRefs, and
// previously observed primary keys retained in memory across live rotation.
func (l *HandleLedger[T]) ResolveKeys(ctx context.Context) ([][]byte, error) {
	var keys [][]byte
	if len(l.ephemeralHandleKey) > 0 {
		keys = appendUniqueKey(keys, l.ephemeralHandleKey)
	} else {
		primaryKeys, err := l.resolveKeyringRef(ctx, l.handleKeyRef)
		if err != nil {
			return nil, err
		}
		for _, k := range primaryKeys {
			keys = appendUniqueKey(keys, k)
		}
		l.rememberKeys(primaryKeys)
	}
	for _, prevRef := range l.previousHandleKeyRefs {
		prevKeys, err := l.resolveKeyringRef(ctx, prevRef)
		if err != nil {
			return nil, err
		}
		for _, k := range prevKeys {
			keys = appendUniqueKey(keys, k)
		}
	}
	return l.appendRetainedKeys(keys), nil
}

// ValidateKeys verifies that the configured handle ledger encryption key and
// any PreviousHandleKeyRefs resolve and decode to valid 256-bit AES keys.
func (l *HandleLedger[T]) ValidateKeys(ctx context.Context) error {
	_, err := l.ResolveKeys(ctx)
	return err
}

// PutWithKey generates a handle ID, seals payload under key with scoped AAD,
// and stores it in TokenHandleStore for ttl.
func (l *HandleLedger[T]) PutWithKey(ctx context.Context, key []byte, attemptID string, payload T, ttl time.Duration) (string, error) {
	handleID, err := generateHandleID()
	if err != nil {
		return "", err
	}
	scope := l.scope(attemptID)
	sealed, err := sealHandlePayload(key, scope, payload)
	if err != nil {
		return "", err
	}
	if err := l.store.Put(ctx, scope, handleID, sealed, ttl); err != nil {
		return "", fmt.Errorf("auth: persist handle: %w", err)
	}
	return handleID, nil
}

// Put resolves the active handle key, seals payload, and persists it.
func (l *HandleLedger[T]) Put(ctx context.Context, attemptID string, payload T, ttl time.Duration) (string, error) {
	keys, err := l.ResolveKeys(ctx)
	if err != nil {
		return "", err
	}
	return l.PutWithKey(ctx, keys[0], attemptID, payload, ttl)
}

// Load retrieves and unseals one handle for (attemptID, handleID).
func (l *HandleLedger[T]) Load(ctx context.Context, attemptID, handleID string) (T, error) {
	var zero T
	if strings.TrimSpace(attemptID) == "" || strings.TrimSpace(handleID) == "" {
		return zero, fmt.Errorf("%w: attempt_id and handle_id are required", ErrInvalidSecretRef)
	}
	scope := l.scope(attemptID)
	sealed, ok, err := l.store.Get(ctx, scope, handleID)
	if err != nil {
		return zero, fmt.Errorf("auth: load handle: %w", err)
	}
	if !ok {
		return zero, fmt.Errorf("%w: handle %q", ErrSecretNotFound, handleID)
	}
	keys, err := l.ResolveKeys(ctx)
	if err != nil {
		return zero, err
	}
	return openHandlePayloadWithKeys(keys, scope, sealed, l.validatePayload)
}

func (l *HandleLedger[T]) revokeOne(
	ctx context.Context,
	keys [][]byte,
	scope, handleID string,
	sealed []byte,
	revokeFn func(ctx context.Context, payload T) error,
) error {
	payload, err := openHandlePayloadWithKeys(keys, scope, sealed, l.validatePayload)
	if err != nil {
		return fmt.Errorf("auth: unseal handle %s: %w", handleID, err)
	}
	if revokeFn != nil {
		if err := revokeFn(ctx, payload); err != nil {
			return fmt.Errorf("auth: revoke handle %s: %w", handleID, err)
		}
	}
	if err := l.store.Delete(ctx, scope, handleID); err != nil {
		return fmt.Errorf("auth: delete confirmed handle %s: %w", handleID, err)
	}
	return nil
}

// RevokeHandle loads, unseals, invokes revokeFn, and deletes one handle.
// Missing handles are treated as idempotent no-ops.
func (l *HandleLedger[T]) RevokeHandle(
	ctx context.Context,
	attemptID, handleID string,
	revokeFn func(ctx context.Context, payload T) error,
) error {
	if strings.TrimSpace(attemptID) == "" || strings.TrimSpace(handleID) == "" {
		return fmt.Errorf("%w: attempt_id and handle_id are required", ErrInvalidSecretRef)
	}
	scope := l.scope(attemptID)
	sealed, ok, err := l.store.Get(ctx, scope, handleID)
	if err != nil {
		return fmt.Errorf("auth: load handle: %w", err)
	}
	if !ok {
		return nil
	}
	keys, err := l.ResolveKeys(ctx)
	if err != nil {
		return err
	}
	return l.revokeOne(ctx, keys, scope, handleID, sealed, revokeFn)
}

// RevokeAll lists all handles for attemptID, revokes them in deterministic
// sorted handle-ID order, deletes only confirmed handles, and retains failed
// handles while returning RevocationOutcomeFailed.
func (l *HandleLedger[T]) RevokeAll(
	ctx context.Context,
	attemptID string,
	revokeFn func(ctx context.Context, payload T) error,
) (RevocationOutcome, error) {
	if strings.TrimSpace(attemptID) == "" {
		return RevocationOutcomeFailed, fmt.Errorf("%w: attempt_id is required", ErrInvalidSecretRef)
	}
	scope := l.scope(attemptID)
	sealedHandles, err := l.store.List(ctx, scope)
	if err != nil {
		return RevocationOutcomeFailed, fmt.Errorf("auth: list handles: %w", err)
	}
	if len(sealedHandles) == 0 {
		return RevocationOutcomeNoneIssued, nil
	}
	keys, err := l.ResolveKeys(ctx)
	if err != nil {
		return RevocationOutcomeFailed, err
	}
	ids := make([]string, 0, len(sealedHandles))
	for id := range sealedHandles {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	var errs []error
	for _, id := range ids {
		if err := l.revokeOne(ctx, keys, scope, id, sealedHandles[id], revokeFn); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		return RevocationOutcomeFailed, errors.Join(errs...)
	}
	return RevocationOutcomeRevoked, nil
}

func sealHandlePayload[T any](key []byte, aad string, payload T) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("auth: create handle cipher: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("auth: create handle gcm: %w", err)
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("auth: generate handle nonce: %w", err)
	}
	plain, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("auth: marshal handle payload: %w", err)
	}
	defer clear(plain)
	return gcm.Seal(nonce, nonce, plain, []byte(aad)), nil
}

func openHandlePayload[T any](key []byte, aad string, sealed []byte, validate func(T) error) (T, error) {
	var zero T
	block, err := aes.NewCipher(key)
	if err != nil {
		return zero, fmt.Errorf("auth: create handle cipher: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return zero, fmt.Errorf("auth: create handle gcm: %w", err)
	}
	minLen := gcm.NonceSize() + gcm.Overhead()
	if len(sealed) < minLen {
		return zero, errors.New("auth: sealed handle ciphertext truncated")
	}
	nonce, ciphertext := sealed[:gcm.NonceSize()], sealed[gcm.NonceSize():]
	plain, err := gcm.Open(nil, nonce, ciphertext, []byte(aad))
	if err != nil {
		return zero, fmt.Errorf("auth: decrypt handle payload: %w", err)
	}
	defer clear(plain)
	var payload T
	if err := json.Unmarshal(plain, &payload); err != nil {
		return zero, errors.New("auth: decrypted handle payload is malformed")
	}
	if validate != nil {
		if err := validate(payload); err != nil {
			return zero, err
		}
	}
	return payload, nil
}

func openHandlePayloadWithKeys[T any](keys [][]byte, aad string, sealed []byte, validate func(T) error) (T, error) {
	var zero T
	if len(keys) == 0 {
		return zero, errors.New("auth: no handle decryption keys available")
	}
	var lastErr error
	for _, key := range keys {
		payload, err := openHandlePayload[T](key, aad, sealed, nil)
		if err != nil {
			lastErr = err
			continue
		}
		if validate != nil {
			if err := validate(payload); err != nil {
				return zero, err
			}
		}
		return payload, nil
	}
	return zero, lastErr
}
