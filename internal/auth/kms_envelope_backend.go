package auth

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// KMSEnvelopePayload is the canonical JSON envelope decrypted by the
// kms_envelope SecretRef backend.
type KMSEnvelopePayload struct {
	KeyID      string `json:"key_id"`
	WrappedDEK string `json:"wrapped_dek"`
	Nonce      string `json:"nonce"`
	Ciphertext string `json:"ciphertext"`
}

// KMSEnvelopeBackendConfig configures a read-only kms_envelope SecretRef
// backend. LoadEnvelope reads the raw JSON envelope for external_uri (for
// example from a file, env var, or inline URI), and UnwrapKey unwraps the
// envelope's 32-byte AES-256 data encryption key using keyID.
type KMSEnvelopeBackendConfig struct {
	LoadEnvelope   func(ctx context.Context, uri string) ([]byte, error)
	UnwrapKey      func(ctx context.Context, keyID string, wrappedDEK []byte) ([]byte, error)
	MaxSecretBytes int64
}

func (c KMSEnvelopeBackendConfig) validate() error {
	if c.LoadEnvelope == nil {
		return fmt.Errorf("%w: kms_envelope backend requires LoadEnvelope", ErrInvalidSecretRef)
	}
	if c.UnwrapKey == nil {
		return fmt.Errorf("%w: kms_envelope backend requires UnwrapKey", ErrInvalidSecretRef)
	}
	if c.MaxSecretBytes <= 0 {
		return fmt.Errorf("%w: kms_envelope max secret bytes must be positive", ErrInvalidSecretRef)
	}
	return nil
}

type kmsEnvelopeBackend struct {
	loadEnvelope func(ctx context.Context, uri string) ([]byte, error)
	unwrapKey    func(ctx context.Context, keyID string, wrappedDEK []byte) ([]byte, error)
	maxBytes     int64
}

// NewKMSEnvelopeBackend constructs a read-only auth.Backend for provider
// "kms_envelope". It unwraps the envelope DEK, decrypts the AES-256-GCM
// ciphertext with key_id as AAD, zeroes the DEK in memory, and enforces
// MaxSecretBytes.
func NewKMSEnvelopeBackend(cfg KMSEnvelopeBackendConfig) (Backend, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &kmsEnvelopeBackend{
		loadEnvelope: cfg.LoadEnvelope,
		unwrapKey:    cfg.UnwrapKey,
		maxBytes:     cfg.MaxSecretBytes,
	}, nil
}

func (*kmsEnvelopeBackend) Provider() string { return "kms_envelope" }

func (b *kmsEnvelopeBackend) Resolve(ctx context.Context, uri string) ([]byte, error) {
	trimmed := strings.TrimSpace(uri)
	if trimmed == "" || strings.ContainsRune(trimmed, 0) {
		return nil, fmt.Errorf("%w: invalid kms_envelope uri", ErrInvalidSecretRef)
	}
	rawEnvelope, err := b.loadEnvelope(ctx, trimmed)
	if err != nil {
		return nil, err
	}
	keyID, wrappedDEK, nonce, ciphertext, err := parseKMSEnvelope(rawEnvelope)
	if err != nil {
		return nil, err
	}
	dek, err := b.unwrapKey(ctx, keyID, wrappedDEK)
	if err != nil {
		return nil, fmt.Errorf("auth: unwrap kms envelope key %q: %w", keyID, err)
	}
	defer clear(dek)
	return decryptKMSEnvelope(dek, nonce, ciphertext, keyID, b.maxBytes)
}

func parseKMSEnvelope(rawEnvelope []byte) (string, []byte, []byte, []byte, error) {
	var env KMSEnvelopePayload
	if err := json.Unmarshal(rawEnvelope, &env); err != nil {
		return "", nil, nil, nil, fmt.Errorf("%w: decode kms envelope", ErrInvalidSecretRef)
	}
	keyID := strings.TrimSpace(env.KeyID)
	if keyID == "" || env.WrappedDEK == "" || env.Nonce == "" || env.Ciphertext == "" {
		return "", nil, nil, nil, fmt.Errorf("%w: kms envelope missing required fields", ErrInvalidSecretRef)
	}
	wrappedDEK, err := base64.StdEncoding.DecodeString(env.WrappedDEK)
	if err != nil || len(wrappedDEK) == 0 {
		return "", nil, nil, nil, fmt.Errorf("%w: invalid kms envelope wrapped_dek", ErrInvalidSecretRef)
	}
	nonce, err := base64.StdEncoding.DecodeString(env.Nonce)
	if err != nil {
		return "", nil, nil, nil, fmt.Errorf("%w: invalid kms envelope nonce", ErrInvalidSecretRef)
	}
	ciphertext, err := base64.StdEncoding.DecodeString(env.Ciphertext)
	if err != nil || len(ciphertext) == 0 {
		return "", nil, nil, nil, fmt.Errorf("%w: invalid kms envelope ciphertext", ErrInvalidSecretRef)
	}
	return keyID, wrappedDEK, nonce, ciphertext, nil
}

func decryptKMSEnvelope(dek, nonce, ciphertext []byte, keyID string, maxBytes int64) ([]byte, error) {
	if len(dek) != aes256KeyBytes {
		return nil, fmt.Errorf("%w: unwrapped kms DEK must be %d bytes", ErrInvalidSecretRef, aes256KeyBytes)
	}
	block, err := aes.NewCipher(dek)
	if err != nil {
		return nil, fmt.Errorf("auth: kms envelope cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("auth: kms envelope gcm: %w", err)
	}
	if len(nonce) != aead.NonceSize() {
		return nil, fmt.Errorf("%w: invalid kms envelope nonce size", ErrInvalidSecretRef)
	}
	plaintext, err := aead.Open(nil, nonce, ciphertext, []byte(keyID))
	if err != nil {
		return nil, fmt.Errorf("%w: decrypt kms envelope failed", ErrInvalidSecretRef)
	}
	if int64(len(plaintext)) > maxBytes {
		clear(plaintext)
		return nil, fmt.Errorf("%w: decrypted kms secret exceeds configured byte limit", ErrInvalidSecretRef)
	}
	return plaintext, nil
}

// NewStaticAESGCMKeyUnwrapper returns an UnwrapKey function that unwraps
// AES-256-GCM wrapped DEKs (nonce || ciphertext, AAD = keyID) using a static
// map of 32-byte key-encryption keys.
func NewStaticAESGCMKeyUnwrapper(keys map[string][]byte) (func(ctx context.Context, keyID string, wrappedDEK []byte) ([]byte, error), error) {
	if len(keys) == 0 {
		return nil, fmt.Errorf("%w: kms keyring requires at least one key", ErrInvalidSecretRef)
	}
	cloned := make(map[string][]byte, len(keys))
	for id, key := range keys {
		trimmed := strings.TrimSpace(id)
		if trimmed == "" || len(key) != aes256KeyBytes {
			return nil, fmt.Errorf("%w: invalid kms keyring entry %q", ErrInvalidSecretRef, id)
		}
		cloned[trimmed] = slices.Clone(key)
	}
	return func(_ context.Context, keyID string, wrappedDEK []byte) ([]byte, error) {
		kek, ok := cloned[strings.TrimSpace(keyID)]
		if !ok {
			return nil, fmt.Errorf("%w: kms key %q", ErrSecretNotFound, keyID)
		}
		block, err := aes.NewCipher(kek)
		if err != nil {
			return nil, err
		}
		aead, err := cipher.NewGCM(block)
		if err != nil {
			return nil, err
		}
		if len(wrappedDEK) <= aead.NonceSize() {
			return nil, fmt.Errorf("%w: truncated wrapped DEK", ErrInvalidSecretRef)
		}
		nonce := wrappedDEK[:aead.NonceSize()]
		ct := wrappedDEK[aead.NonceSize():]
		return aead.Open(nil, nonce, ct, []byte(keyID))
	}, nil
}
