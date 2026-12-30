package auth

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	sysclock "github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	// maxGitHubTokenLifetime bounds ledger handle retention to GitHub's 1-hour
	// server-side installation token lifetime.
	maxGitHubTokenLifetime = time.Hour
	// handleLedgerTTLBuffer gives attempt completion/reaping a short safety
	// buffer beyond the GitHub token's expiry.
	handleLedgerTTLBuffer = 5 * time.Minute
	aes256KeyBytes        = 32
)

// RevocationOutcome distinguishes confirmed revocation, absence of any minted
// handles, and revocation or store failures.
type RevocationOutcome string

const (
	// RevocationOutcomeRevoked means every stored handle for the attempt was
	// confirmed revoked and removed from the ledger.
	RevocationOutcomeRevoked RevocationOutcome = "revoked"
	// RevocationOutcomeNoneIssued means no handles existed in the ledger for
	// the attempt.
	RevocationOutcomeNoneIssued RevocationOutcome = "none_issued"
	// RevocationOutcomeFailed means at least one handle failed to load,
	// decrypt, revoke, or delete; failed handles remain in the ledger.
	RevocationOutcomeFailed RevocationOutcome = "failed"
)

// TokenHandleStore persists AEAD-sealed revocation handles per attempt so
// multi-mint, restart, and multi-replica revocation share durable state.
type TokenHandleStore interface {
	Put(ctx context.Context, attemptID, handleID string, sealed []byte, ttl time.Duration) error
	Get(ctx context.Context, attemptID, handleID string) ([]byte, bool, error)
	List(ctx context.Context, attemptID string) (map[string][]byte, error)
	Delete(ctx context.Context, attemptID, handleID string) error
}

type memoryHandleEntry struct {
	sealed    []byte
	expiresAt time.Time
}

// MemoryTokenHandleStore is a thread-safe in-memory TokenHandleStore intended
// for unit and local tests. Production chef-server wires redisstore.
type MemoryTokenHandleStore struct {
	mu      sync.Mutex
	clock   func() time.Time
	handles map[string]map[string]memoryHandleEntry
}

// NewMemoryTokenHandleStore constructs an empty MemoryTokenHandleStore using
// clock.Now as its clock.
func NewMemoryTokenHandleStore() *MemoryTokenHandleStore {
	return NewMemoryTokenHandleStoreWithClock(sysclock.Now)
}

// NewMemoryTokenHandleStoreWithClock constructs an empty MemoryTokenHandleStore
// using clock (defaulting to clock.Now when nil).
func NewMemoryTokenHandleStoreWithClock(clock func() time.Time) *MemoryTokenHandleStore {
	if clock == nil {
		clock = sysclock.Now
	}
	return &MemoryTokenHandleStore{
		clock:   clock,
		handles: make(map[string]map[string]memoryHandleEntry),
	}
}

func (m *MemoryTokenHandleStore) now() time.Time {
	if m.clock != nil {
		return m.clock()
	}
	return sysclock.Now()
}

// Put stores sealed bytes for (attemptID, handleID) with the given TTL.
func (m *MemoryTokenHandleStore) Put(_ context.Context, attemptID, handleID string, sealed []byte, ttl time.Duration) error {
	if strings.TrimSpace(attemptID) == "" || strings.TrimSpace(handleID) == "" || len(sealed) == 0 || ttl <= 0 {
		return fmt.Errorf("%w: invalid handle store put input", ErrInvalidSecretRef)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.handles == nil {
		m.handles = make(map[string]map[string]memoryHandleEntry)
	}
	byHandle := m.handles[attemptID]
	if byHandle == nil {
		byHandle = make(map[string]memoryHandleEntry)
		m.handles[attemptID] = byHandle
	}
	byHandle[handleID] = memoryHandleEntry{
		sealed:    slices.Clone(sealed),
		expiresAt: m.now().Add(ttl),
	}
	return nil
}

// Get returns the sealed bytes for (attemptID, handleID), if present and unexpired.
func (m *MemoryTokenHandleStore) Get(_ context.Context, attemptID, handleID string) ([]byte, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	byHandle := m.handles[attemptID]
	if byHandle == nil {
		return nil, false, nil
	}
	entry, ok := byHandle[handleID]
	if !ok {
		return nil, false, nil
	}
	if !entry.expiresAt.After(m.now()) {
		delete(byHandle, handleID)
		if len(byHandle) == 0 {
			delete(m.handles, attemptID)
		}
		return nil, false, nil
	}
	return slices.Clone(entry.sealed), true, nil
}

// List returns all unexpired sealed handles currently stored for attemptID.
func (m *MemoryTokenHandleStore) List(_ context.Context, attemptID string) (map[string][]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	byHandle := m.handles[attemptID]
	if len(byHandle) == 0 {
		return nil, nil
	}
	now := m.now()
	out := make(map[string][]byte, len(byHandle))
	for k, entry := range byHandle {
		if !entry.expiresAt.After(now) {
			delete(byHandle, k)
			continue
		}
		out[k] = slices.Clone(entry.sealed)
	}
	if len(byHandle) == 0 {
		delete(m.handles, attemptID)
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

// Delete removes handleID from attemptID's ledger.
func (m *MemoryTokenHandleStore) Delete(_ context.Context, attemptID, handleID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	byHandle := m.handles[attemptID]
	if byHandle == nil {
		return nil
	}
	delete(byHandle, handleID)
	if len(byHandle) == 0 {
		delete(m.handles, attemptID)
	}
	return nil
}

type sealedHandlePayload struct {
	Token     string    `json:"token"`
	ExpiresAt time.Time `json:"expires_at"`
}

func parseAEADKey(raw []byte) ([]byte, error) {
	if len(raw) == aes256KeyBytes {
		return slices.Clone(raw), nil
	}
	trimmed := strings.TrimSpace(string(raw))
	if len(trimmed) == aes256KeyBytes*2 {
		if decoded, err := hex.DecodeString(trimmed); err == nil && len(decoded) == aes256KeyBytes {
			return decoded, nil
		}
	}
	for _, enc := range []*base64.Encoding{
		base64.StdEncoding,
		base64.RawStdEncoding,
		base64.URLEncoding,
		base64.RawURLEncoding,
	} {
		if decoded, err := enc.DecodeString(trimmed); err == nil && len(decoded) == aes256KeyBytes {
			return decoded, nil
		}
	}
	return nil, fmt.Errorf("%w: handle ledger encryption key must be 32 bytes (raw, 64-char hex, or base64)", ErrInvalidSecretRef)
}

func appendUniqueKey(dst [][]byte, key []byte) [][]byte {
	for _, existing := range dst {
		if slices.Equal(existing, key) {
			return dst
		}
	}
	return append(dst, slices.Clone(key))
}

// parseAEADKeyring parses either a single 256-bit key (raw 32 bytes, 64-char
// hex, or base64) or a comma/newline-delimited keyring where the first key is
// used to seal new handles and all keys are tried when unsealing existing ones.
func parseAEADKeyring(raw []byte) ([][]byte, error) {
	if key, err := parseAEADKey(raw); err == nil {
		return [][]byte{key}, nil
	}
	parts := strings.FieldsFunc(strings.TrimSpace(string(raw)), func(r rune) bool {
		return r == ',' || r == '\n' || r == '\r'
	})
	if len(parts) == 0 {
		return nil, fmt.Errorf("%w: handle ledger encryption key must be 32 bytes (raw, 64-char hex, or base64)", ErrInvalidSecretRef)
	}
	keys := make([][]byte, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		key, err := parseAEADKey([]byte(part))
		if err != nil {
			return nil, err
		}
		keys = appendUniqueKey(keys, key)
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("%w: handle ledger encryption keyring is empty", ErrInvalidSecretRef)
	}
	return keys, nil
}

func generateEphemeralHandleKey() ([]byte, error) {
	key := make([]byte, aes256KeyBytes)
	if _, err := io.ReadFull(rand.Reader, key); err != nil {
		return nil, fmt.Errorf("auth: generate ephemeral handle key: %w", err)
	}
	return key, nil
}

func sealTokenHandle(key []byte, attemptID string, payload sealedHandlePayload) ([]byte, error) {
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
	return gcm.Seal(nonce, nonce, plain, []byte(attemptID)), nil
}

func openTokenHandle(key []byte, attemptID string, sealed []byte) (sealedHandlePayload, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return sealedHandlePayload{}, fmt.Errorf("auth: create handle cipher: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return sealedHandlePayload{}, fmt.Errorf("auth: create handle gcm: %w", err)
	}
	minLen := gcm.NonceSize() + gcm.Overhead()
	if len(sealed) < minLen {
		return sealedHandlePayload{}, errors.New("auth: sealed handle ciphertext truncated")
	}
	nonce, ciphertext := sealed[:gcm.NonceSize()], sealed[gcm.NonceSize():]
	plain, err := gcm.Open(nil, nonce, ciphertext, []byte(attemptID))
	if err != nil {
		return sealedHandlePayload{}, fmt.Errorf("auth: decrypt handle payload: %w", err)
	}
	var payload sealedHandlePayload
	if err := json.Unmarshal(plain, &payload); err != nil || strings.TrimSpace(payload.Token) == "" {
		return sealedHandlePayload{}, errors.New("auth: decrypted handle payload is malformed")
	}
	return payload, nil
}

func openTokenHandleWithKeys(keys [][]byte, attemptID string, sealed []byte) (sealedHandlePayload, error) {
	if len(keys) == 0 {
		return sealedHandlePayload{}, errors.New("auth: no handle decryption keys available")
	}
	var lastErr error
	for _, key := range keys {
		payload, err := openTokenHandle(key, attemptID, sealed)
		if err == nil {
			return payload, nil
		}
		lastErr = err
	}
	return sealedHandlePayload{}, lastErr
}

func generateHandleID() (string, error) {
	var buf [16]byte
	if _, err := io.ReadFull(rand.Reader, buf[:]); err != nil {
		return "", fmt.Errorf("auth: generate handle id: %w", err)
	}
	return "hdl_" + hex.EncodeToString(buf[:]), nil
}

func handleLedgerTTL(now, upstreamExpiresAt time.Time) time.Duration {
	ttl := min(max(upstreamExpiresAt.Sub(now), time.Second), maxGitHubTokenLifetime)
	return ttl + handleLedgerTTLBuffer
}
