package auth

import (
	"context"
	"fmt"
	"slices"
	"time"
)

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

func (b *GitHubAppBroker) rememberHandleKeys(keys [][]byte) {
	now := b.now().UTC()
	retainUntil := now.Add(handleKeyRetentionTTL)
	b.keyMu.Lock()
	defer b.keyMu.Unlock()
	merged := make([]retainedHandleKey, 0, len(keys)+len(b.retainedHandleKeys))
	for _, k := range keys {
		merged = appendUniqueRetainedKey(merged, k, retainUntil)
	}
	for _, existing := range b.retainedHandleKeys {
		if !existing.retainUntil.After(now) {
			continue
		}
		merged = appendUniqueRetainedKey(merged, existing.key, existing.retainUntil)
	}
	b.retainedHandleKeys = merged
}

func (b *GitHubAppBroker) appendRetainedHandleKeys(dst [][]byte) [][]byte {
	now := b.now().UTC()
	b.keyMu.RLock()
	defer b.keyMu.RUnlock()
	for _, entry := range b.retainedHandleKeys {
		if !entry.retainUntil.After(now) {
			continue
		}
		dst = appendUniqueKey(dst, entry.key)
	}
	return dst
}

func (b *GitHubAppBroker) resolveKeyringRef(ctx context.Context, ref SecretRef) ([][]byte, error) {
	resolved, err := b.resolver.Resolve(ctx, ref, b.handleKeyBinding)
	if err != nil {
		return nil, fmt.Errorf("auth: resolve handle ledger encryption key: %w", err)
	}
	return parseAEADKeyring(resolved.RevealBytes())
}

// resolveHandleKeys returns the active encryption key first, followed by any
// fallback decryption keys from the configured keyring, PreviousHandleKeyRefs,
// and previously observed keys retained in memory across live rotation.
func (b *GitHubAppBroker) resolveHandleKeys(ctx context.Context) ([][]byte, error) {
	var keys [][]byte
	if len(b.ephemeralHandleKey) > 0 {
		keys = appendUniqueKey(keys, b.ephemeralHandleKey)
	} else {
		primaryKeys, err := b.resolveKeyringRef(ctx, b.handleKeyRef)
		if err != nil {
			return nil, err
		}
		for _, k := range primaryKeys {
			keys = appendUniqueKey(keys, k)
		}
		b.rememberHandleKeys(primaryKeys)
	}
	for _, prevRef := range b.previousHandleKeyRefs {
		prevKeys, err := b.resolveKeyringRef(ctx, prevRef)
		if err != nil {
			return nil, err
		}
		for _, k := range prevKeys {
			keys = appendUniqueKey(keys, k)
		}
	}
	return b.appendRetainedHandleKeys(keys), nil
}

// ValidateHandleKey verifies that the configured handle ledger encryption key
// (and any PreviousHandleKeyRefs) resolves via auth.Resolver and decodes to
// valid 256-bit AES keys.
func (b *GitHubAppBroker) ValidateHandleKey(ctx context.Context) error {
	_, err := b.resolveHandleKeys(ctx)
	return err
}
