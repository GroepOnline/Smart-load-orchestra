package auth

import (
	"context"
	"fmt"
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

type handleKeyManagerConfig struct {
	resolver              *Resolver
	clock                 func() time.Time
	handleStore           TokenHandleStore
	handleKeyRef          SecretRef
	previousHandleKeyRefs []SecretRef
	handleKeyBinding      string
	fallbackBinding       string
}

type handleKeyManager struct {
	keyResolver           *Resolver
	keyNow                func() time.Time
	handleStore           TokenHandleStore
	handleKeyRef          SecretRef
	previousHandleKeyRefs []SecretRef
	handleKeyBinding      string
	ephemeralHandleKey    []byte
	keyMu                 sync.RWMutex
	retainedHandleKeys    []retainedHandleKey
}

func isEmptySecretRef(ref SecretRef) bool {
	return strings.TrimSpace(ref.Provider) == "" && strings.TrimSpace(ref.ExternalURI) == ""
}

func isPartialSecretRef(ref SecretRef) bool {
	p := strings.TrimSpace(ref.Provider) == ""
	u := strings.TrimSpace(ref.ExternalURI) == ""
	return p != u
}

func validateHandleKeyRefs(brokerName string, store TokenHandleStore, keyRef SecretRef, prevRefs []SecretRef) error {
	if store != nil && isEmptySecretRef(keyRef) {
		return fmt.Errorf("%w: %s requires handle_key_ref when a handle store is configured", ErrInvalidSecretRef, brokerName)
	}
	if isPartialSecretRef(keyRef) {
		return fmt.Errorf("%w: %s handle_key_ref requires both provider and external_uri", ErrInvalidSecretRef, brokerName)
	}
	for _, prev := range prevRefs {
		if isEmptySecretRef(prev) || isPartialSecretRef(prev) {
			return fmt.Errorf("%w: %s previous handle key ref requires both provider and external_uri", ErrInvalidSecretRef, brokerName)
		}
	}
	return nil
}

func newHandleKeyManager(cfg handleKeyManagerConfig) (*handleKeyManager, error) {
	clock := cfg.clock
	if clock == nil {
		clock = sysclock.Now
	}
	handleStore := cfg.handleStore
	var ephemeralKey []byte
	if handleStore == nil {
		handleStore = NewMemoryTokenHandleStoreWithClock(clock)
		if isEmptySecretRef(cfg.handleKeyRef) {
			var err error
			ephemeralKey, err = generateEphemeralHandleKey()
			if err != nil {
				return nil, err
			}
		}
	}
	handleKeyBinding := strings.TrimSpace(cfg.handleKeyBinding)
	if handleKeyBinding == "" {
		handleKeyBinding = strings.TrimSpace(cfg.fallbackBinding)
	}
	return &handleKeyManager{
		keyResolver:           cfg.resolver,
		keyNow:                clock,
		handleStore:           handleStore,
		handleKeyRef:          cfg.handleKeyRef,
		previousHandleKeyRefs: append([]SecretRef(nil), cfg.previousHandleKeyRefs...),
		handleKeyBinding:      handleKeyBinding,
		ephemeralHandleKey:    ephemeralKey,
	}, nil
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

func (m *handleKeyManager) rememberHandleKeys(keys [][]byte) {
	now := m.keyNow().UTC()
	retainUntil := now.Add(handleKeyRetentionTTL)
	m.keyMu.Lock()
	defer m.keyMu.Unlock()
	merged := make([]retainedHandleKey, 0, len(keys)+len(m.retainedHandleKeys))
	for _, k := range keys {
		merged = appendUniqueRetainedKey(merged, k, retainUntil)
	}
	for _, existing := range m.retainedHandleKeys {
		if !existing.retainUntil.After(now) {
			continue
		}
		merged = appendUniqueRetainedKey(merged, existing.key, existing.retainUntil)
	}
	m.retainedHandleKeys = merged
}

func (m *handleKeyManager) appendRetainedHandleKeys(dst [][]byte) [][]byte {
	now := m.keyNow().UTC()
	m.keyMu.RLock()
	defer m.keyMu.RUnlock()
	for _, entry := range m.retainedHandleKeys {
		if !entry.retainUntil.After(now) {
			continue
		}
		dst = appendUniqueKey(dst, entry.key)
	}
	return dst
}

func (m *handleKeyManager) resolveKeyringRef(ctx context.Context, ref SecretRef) ([][]byte, error) {
	resolved, err := m.keyResolver.Resolve(ctx, ref, m.handleKeyBinding)
	if err != nil {
		return nil, fmt.Errorf("auth: resolve handle ledger encryption key: %w", err)
	}
	return parseAEADKeyring(resolved.RevealBytes())
}

// resolveHandleKeys returns the active encryption key first, followed by any
// fallback decryption keys from the configured keyring, PreviousHandleKeyRefs,
// and previously observed keys retained in memory across live rotation.
func (m *handleKeyManager) resolveHandleKeys(ctx context.Context) ([][]byte, error) {
	var keys [][]byte
	if len(m.ephemeralHandleKey) > 0 {
		keys = appendUniqueKey(keys, m.ephemeralHandleKey)
	} else {
		primaryKeys, err := m.resolveKeyringRef(ctx, m.handleKeyRef)
		if err != nil {
			return nil, err
		}
		for _, k := range primaryKeys {
			keys = appendUniqueKey(keys, k)
		}
		m.rememberHandleKeys(primaryKeys)
	}
	for _, prevRef := range m.previousHandleKeyRefs {
		prevKeys, err := m.resolveKeyringRef(ctx, prevRef)
		if err != nil {
			return nil, err
		}
		for _, k := range prevKeys {
			keys = appendUniqueKey(keys, k)
		}
	}
	return m.appendRetainedHandleKeys(keys), nil
}

// ValidateHandleKey verifies that the configured handle ledger encryption key
// (and any PreviousHandleKeyRefs) resolves via auth.Resolver and decodes to
// valid 256-bit AES keys.
func (m *handleKeyManager) ValidateHandleKey(ctx context.Context) error {
	_, err := m.resolveHandleKeys(ctx)
	return err
}
