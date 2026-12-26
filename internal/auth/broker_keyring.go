package auth

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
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

type githubAppSecretMaterial struct {
	AppID          string `json:"app_id"`
	InstallationID string `json:"installation_id"`
	PrivateKeyPEM  string `json:"private_key_pem"`
}

func parseRepositoryName(slug string) (string, error) {
	parts := strings.Split(strings.TrimSpace(slug), "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", fmt.Errorf("%w: repository must be in owner/repo format", ErrInvalidSecretRef)
	}
	if strings.ContainsAny(parts[0], " \t\r\n\x00") || strings.ContainsAny(parts[1], " \t\r\n\x00") {
		return "", fmt.Errorf("%w: repository slug contains invalid characters", ErrInvalidSecretRef)
	}
	return parts[1], nil
}

func validateInstallationID(id string) error {
	if id == "" || strings.ContainsAny(id, "/?# \t\r\n\x00") {
		return fmt.Errorf("%w: invalid github installation_id", ErrInvalidSecretRef)
	}
	return nil
}

const maxGitHubAppJWTDuration = 9 * time.Minute

func signGitHubAppJWT(secret githubAppSecretMaterial, now time.Time, leaseTTL time.Duration) (string, error) {
	key, err := jwt.ParseRSAPrivateKeyFromPEM([]byte(secret.PrivateKeyPEM))
	if err != nil {
		return "", fmt.Errorf("%w: invalid github app private key", ErrInvalidSecretRef)
	}
	ttl := leaseTTL
	if ttl > maxGitHubAppJWTDuration {
		ttl = maxGitHubAppJWTDuration
	}
	if ttl < time.Second {
		ttl = time.Second
	}
	claims := jwt.RegisteredClaims{
		Issuer:    secret.AppID,
		IssuedAt:  jwt.NewNumericDate(now.Add(-30 * time.Second)),
		ExpiresAt: jwt.NewNumericDate(now.Add(ttl)),
	}
	signed, err := jwt.NewWithClaims(jwt.SigningMethodRS256, claims).SignedString(key)
	if err != nil {
		return "", fmt.Errorf("auth: sign github app JWT: %w", err)
	}
	return signed, nil
}

func parseGitHubAppSecret(raw []byte) (githubAppSecretMaterial, error) {
	var mat githubAppSecretMaterial
	if err := json.Unmarshal(raw, &mat); err != nil {
		return githubAppSecretMaterial{}, fmt.Errorf("%w: decode github app secret material", ErrInvalidSecretRef)
	}
	mat.AppID = strings.TrimSpace(mat.AppID)
	mat.InstallationID = strings.TrimSpace(mat.InstallationID)
	mat.PrivateKeyPEM = strings.TrimSpace(mat.PrivateKeyPEM)
	if mat.AppID == "" || mat.PrivateKeyPEM == "" {
		return githubAppSecretMaterial{}, fmt.Errorf("%w: github app secret requires app_id, installation_id and private_key_pem", ErrInvalidSecretRef)
	}
	if err := validateInstallationID(mat.InstallationID); err != nil {
		return githubAppSecretMaterial{}, err
	}
	return mat, nil
}
