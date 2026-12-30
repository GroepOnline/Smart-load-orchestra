package auth

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"time"
)

// Env variable names for Class-B OAuth machine credentials shared across
// chef-runner, chef-bridge, chef-cli, and public SDK consumers.
const (
	EnvAuthToken            = "CHEF_AUTH_TOKEN"     //nolint:gosec // constant names an environment variable or OAuth URN, not a secret
	EnvAuthTokenURL         = "CHEF_AUTH_TOKEN_URL" //nolint:gosec // constant names an environment variable or OAuth URN, not a secret
	EnvAuthClientID         = "CHEF_AUTH_CLIENT_ID"
	EnvAuthClientSecret     = "CHEF_AUTH_CLIENT_SECRET"      //nolint:gosec // constant names an environment variable or OAuth URN, not a secret
	EnvAuthClientSecretFile = "CHEF_AUTH_CLIENT_SECRET_FILE" //nolint:gosec // constant names an environment variable or OAuth URN, not a secret
	EnvAuthPrivateKeyFile   = "CHEF_AUTH_PRIVATE_KEY_FILE"
	EnvAuthPrivateKeyID     = "CHEF_AUTH_PRIVATE_KEY_ID"
	EnvAuthDPoPKeyFile      = "CHEF_AUTH_DPOP_KEY_FILE"
	EnvAuthMethod           = "CHEF_AUTH_METHOD"
	EnvAuthResource         = "CHEF_AUTH_RESOURCE"
	EnvAuthScope            = "CHEF_AUTH_SCOPE"
)

// TokenSourceEnvOptions overrides environment variables with CLI flags and
// configures the HTTP client identity for OAuth token exchanges.
type TokenSourceEnvOptions struct {
	TokenURL         string
	ClientID         string
	ClientSecret     string
	ClientSecretFile string
	PrivateKeyFile   string
	PrivateKeyID     string
	DPoPKeyFile      string
	AuthMethod       string
	Resource         string
	Scope            string
	StaticToken      string
	StaticTokenFile  string
	RequireToken     bool
	Component        string
	Version          string
	Timeout          time.Duration
	Client           Doer
	Clock            func() time.Time
}

// NewTokenSourceFromEnv resolves either an OAuthTokenSource (when TokenURL or
// CHEF_AUTH_TOKEN_URL is set) or a legacy StaticTokenSource (from StaticToken,
// StaticTokenFile, or CHEF_AUTH_TOKEN).
func NewTokenSourceFromEnv(opts TokenSourceEnvOptions) (TokenSource, error) {
	tokenURL := firstTrimmed(opts.TokenURL, os.Getenv(EnvAuthTokenURL))
	if tokenURL == "" {
		return resolveStaticTokenSource(opts)
	}
	clientID := firstTrimmed(opts.ClientID, os.Getenv(EnvAuthClientID))
	authMethod := firstTrimmed(opts.AuthMethod, os.Getenv(EnvAuthMethod))
	resource := firstTrimmed(opts.Resource, os.Getenv(EnvAuthResource))
	scope := firstTrimmed(opts.Scope, os.Getenv(EnvAuthScope))
	keyID := firstTrimmed(opts.PrivateKeyID, os.Getenv(EnvAuthPrivateKeyID))

	clientSecret, err := readOptionalSecret(opts.ClientSecret, opts.ClientSecretFile, EnvAuthClientSecret, EnvAuthClientSecretFile)
	if err != nil {
		return nil, err
	}
	keyPEM, err := readOptionalKeyFile(opts.PrivateKeyFile, EnvAuthPrivateKeyFile, "private key file flag")
	if err != nil {
		return nil, err
	}
	dpopKeyPEM, err := readOptionalKeyFile(opts.DPoPKeyFile, EnvAuthDPoPKeyFile, "dpop key file flag")
	if err != nil {
		return nil, err
	}
	return NewOAuthTokenSource(OAuthTokenSourceConfig{
		TokenURL:      tokenURL,
		ClientID:      clientID,
		AuthMethod:    authMethod,
		ClientSecret:  clientSecret,
		PrivateKeyPEM: keyPEM,
		DPoPKeyPEM:    dpopKeyPEM,
		KeyID:         keyID,
		Resource:      resource,
		Scope:         scope,
		Component:     opts.Component,
		Version:       opts.Version,
		Timeout:       opts.Timeout,
		Client:        opts.Client,
		Clock:         opts.Clock,
	})
}

func resolveStaticTokenSource(opts TokenSourceEnvOptions) (TokenSource, error) {
	if tok := strings.TrimSpace(opts.StaticToken); tok != "" {
		return NewStaticTokenSource(tok), nil
	}
	if file := strings.TrimSpace(opts.StaticTokenFile); file != "" {
		raw, err := os.ReadFile(file) //nolint:gosec // reads operator-configured credential or token file path
		if err != nil {
			return nil, fmt.Errorf("auth: read token file: %w", err)
		}
		tok := strings.TrimSpace(string(raw))
		if tok == "" {
			return nil, errors.New("auth: token file is empty")
		}
		return NewStaticTokenSource(tok), nil
	}
	if tok := strings.TrimSpace(os.Getenv(EnvAuthToken)); tok != "" {
		return NewStaticTokenSource(tok), nil
	}
	if opts.RequireToken {
		return nil, errors.New("auth: bearer token or OAuth token URL is required")
	}
	return NewStaticTokenSource(""), nil
}

func readOptionalSecret(flagVal, flagFile, envVal, envFile string) (string, error) {
	if v := strings.TrimRight(flagVal, " \t\r\n"); v != "" {
		return v, nil
	}
	if path := strings.TrimSpace(flagFile); path != "" {
		return readTrimmedSecretFile(path, "client secret file flag")
	}
	if v := strings.TrimRight(os.Getenv(envVal), " \t\r\n"); v != "" {
		return v, nil
	}
	if path := strings.TrimSpace(os.Getenv(envFile)); path != "" {
		return readTrimmedSecretFile(path, envFile)
	}
	return "", nil
}

func readTrimmedSecretFile(path, source string) (string, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // reads operator-configured credential or token file path
	if err != nil {
		return "", fmt.Errorf("auth: read %s: %w", source, err)
	}
	secret := strings.TrimRight(string(raw), " \t\r\n")
	if secret == "" {
		return "", fmt.Errorf("auth: %s is empty", source)
	}
	return secret, nil
}

func readOptionalKeyFile(flagFile, envFile, flagSource string) ([]byte, error) {
	path := strings.TrimSpace(flagFile)
	source := flagSource
	if path == "" {
		path = strings.TrimSpace(os.Getenv(envFile))
		source = envFile
	}
	if path == "" {
		return nil, nil
	}
	raw, err := os.ReadFile(path) //nolint:gosec // reads operator-configured credential or token file path
	if err != nil {
		return nil, fmt.Errorf("auth: read %s: %w", source, err)
	}
	if strings.TrimSpace(string(raw)) == "" {
		return nil, fmt.Errorf("auth: %s is empty", source)
	}
	return raw, nil
}

func firstTrimmed(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
