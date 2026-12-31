package auth

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
)

func runtimeHandleScope(attemptID string) string {
	return "runtime-secrets:" + attemptID
}

func sealRuntimeBundle(key []byte, attemptID string, payload sealedRuntimeBundlePayload) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("auth: runtime handle cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("auth: runtime handle gcm: %w", err)
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	defer clear(raw)
	nonce := make([]byte, aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("auth: runtime handle nonce: %w", err)
	}
	ct := aead.Seal(nil, nonce, raw, []byte(runtimeHandleScope(attemptID)))
	out := make([]byte, len(nonce)+len(ct))
	copy(out, nonce)
	copy(out[len(nonce):], ct)
	return out, nil
}

func openRuntimeBundleWithKeys(keys [][]byte, attemptID string, sealed []byte) (sealedRuntimeBundlePayload, error) {
	var lastErr error
	for _, key := range keys {
		block, err := aes.NewCipher(key)
		if err != nil {
			lastErr = err
			continue
		}
		aead, err := cipher.NewGCM(block)
		if err != nil {
			lastErr = err
			continue
		}
		if len(sealed) <= aead.NonceSize() {
			return sealedRuntimeBundlePayload{}, fmt.Errorf("%w: truncated runtime handle payload", ErrInvalidSecretRef)
		}
		nonce := sealed[:aead.NonceSize()]
		ct := sealed[aead.NonceSize():]
		plain, err := aead.Open(nil, nonce, ct, []byte(runtimeHandleScope(attemptID)))
		if err != nil {
			lastErr = err
			continue
		}
		defer clear(plain)
		var payload sealedRuntimeBundlePayload
		if err := json.Unmarshal(plain, &payload); err != nil {
			return sealedRuntimeBundlePayload{}, fmt.Errorf("%w: decode runtime handle payload", ErrInvalidSecretRef)
		}
		return payload, nil
	}
	if lastErr == nil {
		lastErr = ErrInvalidSecretRef
	}
	return sealedRuntimeBundlePayload{}, fmt.Errorf("auth: decrypt runtime handle: %w", lastErr)
}
