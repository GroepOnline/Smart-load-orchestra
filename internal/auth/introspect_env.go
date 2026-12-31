package auth

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// IntrospectAuthEnv holds introspection client authentication settings loaded
// from CHEF_AUTH_INTROSPECT_* environment variables.
type IntrospectAuthEnv struct {
	ClientID          string
	ClientSecret      string
	AuthMethod        string
	PrivateKeyPEM     []byte
	KeyID             string
	AssertionAudience string
	AssertionTTL      time.Duration
}

// ReadIntrospectAuthConfigFromEnv loads CHEF_AUTH_INTROSPECT_* authentication
// settings from the process environment, supporting client_secret_basic,
// client_secret_post, and RFC 7523 private_key_jwt.
func ReadIntrospectAuthConfigFromEnv() (IntrospectAuthEnv, error) {
	cfg := IntrospectAuthEnv{
		ClientID:          strings.TrimSpace(os.Getenv("CHEF_AUTH_INTROSPECT_CLIENT_ID")),
		AuthMethod:        strings.TrimSpace(os.Getenv("CHEF_AUTH_INTROSPECT_AUTH_METHOD")),
		KeyID:             strings.TrimSpace(os.Getenv("CHEF_AUTH_INTROSPECT_KEY_ID")),
		AssertionAudience: strings.TrimSpace(os.Getenv("CHEF_AUTH_INTROSPECT_ASSERTION_AUDIENCE")),
	}
	secret := strings.TrimRight(os.Getenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET"), " \t\r\n")
	file := strings.TrimSpace(os.Getenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE"))
	if secret != "" && file != "" {
		return IntrospectAuthEnv{}, fmt.Errorf("control plane: set only one of CHEF_AUTH_INTROSPECT_CLIENT_SECRET or CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE")
	}
	if secret != "" {
		cfg.ClientSecret = secret
	} else if file != "" {
		raw, readErr := readIntrospectSecretFileChecked("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE", file)
		if readErr != nil {
			return IntrospectAuthEnv{}, fmt.Errorf("control plane: %w", readErr)
		}
		secret := strings.TrimRight(string(raw), " \t\r\n")
		if secret == "" {
			return IntrospectAuthEnv{}, fmt.Errorf("control plane: CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE is empty")
		}
		cfg.ClientSecret = secret
	}
	keyPEM, err := readIntrospectPrivateKeyFromEnv()
	if err != nil {
		return IntrospectAuthEnv{}, err
	}
	cfg.PrivateKeyPEM = keyPEM
	ttl, err := readIntrospectAssertionTTLFromEnv()
	if err != nil {
		return IntrospectAuthEnv{}, err
	}
	cfg.AssertionTTL = ttl
	return cfg, nil
}

func readIntrospectPrivateKeyFromEnv() ([]byte, error) {
	keyInline := os.Getenv("CHEF_AUTH_INTROSPECT_PRIVATE_KEY_PEM")
	keyFile := strings.TrimSpace(os.Getenv("CHEF_AUTH_INTROSPECT_PRIVATE_KEY_FILE"))
	if strings.TrimSpace(keyInline) != "" && keyFile != "" {
		return nil, fmt.Errorf("control plane: set only one of CHEF_AUTH_INTROSPECT_PRIVATE_KEY_PEM or CHEF_AUTH_INTROSPECT_PRIVATE_KEY_FILE")
	}
	if keyFile != "" {
		raw, readErr := readIntrospectSecretFileChecked("CHEF_AUTH_INTROSPECT_PRIVATE_KEY_FILE", keyFile)
		if readErr != nil {
			return nil, fmt.Errorf("control plane: %w", readErr)
		}
		if strings.TrimSpace(string(raw)) == "" {
			return nil, fmt.Errorf("control plane: CHEF_AUTH_INTROSPECT_PRIVATE_KEY_FILE is empty")
		}
		return raw, nil
	}
	if strings.TrimSpace(keyInline) != "" {
		return []byte(keyInline), nil
	}
	return nil, nil
}

func readIntrospectAssertionTTLFromEnv() (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv("CHEF_AUTH_INTROSPECT_ASSERTION_TTL_SEC"))
	if raw == "" {
		return 0, nil
	}
	secs, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("control plane: invalid CHEF_AUTH_INTROSPECT_ASSERTION_TTL_SEC %q: %w", raw, err)
	}
	if secs <= 0 {
		return 0, fmt.Errorf("control plane: CHEF_AUTH_INTROSPECT_ASSERTION_TTL_SEC must be positive")
	}
	return time.Duration(secs) * time.Second, nil
}

func readIntrospectSecretFileChecked(envName, rawPath string) ([]byte, error) {
	trimmed := strings.TrimSpace(rawPath)
	if trimmed == "" {
		return nil, fmt.Errorf("%s must not be blank", envName)
	}
	if strings.ContainsRune(trimmed, 0) {
		return nil, fmt.Errorf("%s contains invalid NUL byte", envName)
	}
	if slices.Contains(strings.FieldsFunc(trimmed, func(r rune) bool { return r == '/' || r == '\\' }), "..") {
		return nil, fmt.Errorf("%s must not contain path traversal segments", envName)
	}
	clean := filepath.Clean(trimmed)
	info, err := os.Stat(clean) //nolint:gosec // reads operator-configured introspection secret file
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", envName, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s must reference a regular file", envName)
	}
	raw, err := os.ReadFile(clean) //nolint:gosec // reads operator-configured introspection secret file
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", envName, err)
	}
	return raw, nil
}
