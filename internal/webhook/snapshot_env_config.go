package webhook

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

// SnapshotPushOAuthConfig holds optional OAuth 2.1 client credentials settings
// for attaching a Bearer token to snapshot push deliveries.
type SnapshotPushOAuthConfig struct {
	TokenURL               string
	ClientID               string
	AuthMethod             string
	ClientSecret           string
	ClientSecretAuthMethod string
	PrivateKeyPEM          []byte
	KeyID                  string
	Audience               string
	Resource               string
	Scope                  string
}

// LoadSnapshotPushHeadersFromEnv loads CHEF_STATUS_PUSH_HEADERS and
// CHEF_STATUS_PUSH_HEADER_FILES from the process environment.
func LoadSnapshotPushHeadersFromEnv() (headers, headerFiles map[string]string, err error) {
	if raw := strings.TrimSpace(os.Getenv("CHEF_STATUS_PUSH_HEADERS")); raw != "" {
		headers, err = parseSnapshotHeaderMapEnv("CHEF_STATUS_PUSH_HEADERS", raw)
		if err != nil {
			return nil, nil, err
		}
	}
	if raw := strings.TrimSpace(os.Getenv("CHEF_STATUS_PUSH_HEADER_FILES")); raw != "" {
		parsedFiles, parseErr := parseSnapshotHeaderMapEnv("CHEF_STATUS_PUSH_HEADER_FILES", raw)
		if parseErr != nil {
			return nil, nil, parseErr
		}
		headerFiles = make(map[string]string, len(parsedFiles))
		for name, rawPath := range parsedFiles {
			cleanPath, pathErr := validateSnapshotPushHeaderFile("CHEF_STATUS_PUSH_HEADER_FILES", name, rawPath)
			if pathErr != nil {
				return nil, nil, pathErr
			}
			headerFiles[name] = cleanPath
		}
	}
	return headers, headerFiles, nil
}

func parseSnapshotHeaderMapEnv(envName, raw string) (map[string]string, error) {
	if strings.HasPrefix(raw, "{") {
		var parsed map[string]string
		if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
			return nil, fmt.Errorf("invalid %s JSON object: %w", envName, err)
		}
		if len(parsed) == 0 {
			return nil, fmt.Errorf("%s must not be an empty object", envName)
		}
		out := make(map[string]string, len(parsed))
		for rawName, rawVal := range parsed {
			name := strings.TrimSpace(rawName)
			val := strings.TrimSpace(rawVal)
			if name == "" || val == "" {
				return nil, fmt.Errorf("%s entry must have non-empty header name and value", envName)
			}
			if _, dup := out[name]; dup {
				return nil, fmt.Errorf("%s contains duplicate header %q", envName, name)
			}
			out[name] = val
		}
		return out, nil
	}
	parts := strings.Split(raw, ",")
	out := make(map[string]string, len(parts))
	for _, part := range parts {
		entry := strings.TrimSpace(part)
		if entry == "" {
			return nil, fmt.Errorf("%s contains an empty header entry", envName)
		}
		name, val, ok := strings.Cut(entry, "=")
		if !ok {
			return nil, fmt.Errorf("%s entry %q must use Header=Value format", envName, entry)
		}
		name = strings.TrimSpace(name)
		val = strings.TrimSpace(val)
		if name == "" || val == "" {
			return nil, fmt.Errorf("%s entry must have non-empty header name and value", envName)
		}
		if _, dup := out[name]; dup {
			return nil, fmt.Errorf("%s contains duplicate header %q", envName, name)
		}
		out[name] = val
	}
	return out, nil
}

func validateSnapshotPushHeaderFile(envName, headerName, rawPath string) (string, error) {
	raw, err := readSnapshotSecretFileChecked(envName+"["+headerName+"]", rawPath)
	if err != nil {
		return "", err
	}
	if strings.ContainsRune(string(raw), 0) {
		return "", fmt.Errorf("%s[%s] must not contain NUL bytes", envName, headerName)
	}
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || strings.ContainsAny(trimmed, "\r\n") {
		return "", fmt.Errorf("%s[%s] must contain a non-empty single-line value", envName, headerName)
	}
	return filepath.Clean(strings.TrimSpace(rawPath)), nil
}

func readSnapshotSecretFileChecked(envName, rawPath string) ([]byte, error) {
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
	info, err := os.Stat(clean) //nolint:gosec // reads operator-configured secret file
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", envName, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s must reference a regular file", envName)
	}
	raw, err := os.ReadFile(clean) //nolint:gosec // reads operator-configured secret file
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", envName, err)
	}
	return raw, nil
}

// LoadSnapshotPushOAuthFromEnv reads optional CHEF_STATUS_PUSH_OAUTH_* settings
// from the process environment.
func LoadSnapshotPushOAuthFromEnv() (*SnapshotPushOAuthConfig, error) {
	tokenURL := strings.TrimSpace(os.Getenv("CHEF_STATUS_PUSH_OAUTH_TOKEN_URL"))
	if tokenURL == "" {
		if anySnapshotPushOAuthExtraEnvSet() {
			return nil, fmt.Errorf("CHEF_STATUS_PUSH_OAUTH_TOKEN_URL is required when CHEF_STATUS_PUSH_OAUTH_* variables are set")
		}
		return nil, nil
	}
	clientSecret, err := readSnapshotPushOAuthSecretFromEnv()
	if err != nil {
		return nil, err
	}
	keyPEM, err := readSnapshotPushOAuthKeyFromEnv()
	if err != nil {
		return nil, err
	}
	return &SnapshotPushOAuthConfig{
		TokenURL:               tokenURL,
		ClientID:               strings.TrimSpace(os.Getenv("CHEF_STATUS_PUSH_OAUTH_CLIENT_ID")),
		AuthMethod:             strings.TrimSpace(os.Getenv("CHEF_STATUS_PUSH_OAUTH_AUTH_METHOD")),
		ClientSecret:           clientSecret,
		ClientSecretAuthMethod: strings.TrimSpace(os.Getenv("CHEF_STATUS_PUSH_OAUTH_CLIENT_SECRET_AUTH_METHOD")),
		PrivateKeyPEM:          keyPEM,
		KeyID:                  strings.TrimSpace(os.Getenv("CHEF_STATUS_PUSH_OAUTH_KEY_ID")),
		Audience:               strings.TrimSpace(os.Getenv("CHEF_STATUS_PUSH_OAUTH_AUDIENCE")),
		Resource:               strings.TrimSpace(os.Getenv("CHEF_STATUS_PUSH_OAUTH_RESOURCE")),
		Scope:                  strings.TrimSpace(os.Getenv("CHEF_STATUS_PUSH_OAUTH_SCOPE")),
	}, nil
}

func anySnapshotPushOAuthExtraEnvSet() bool {
	for _, name := range []string{
		"CHEF_STATUS_PUSH_OAUTH_CLIENT_ID",
		"CHEF_STATUS_PUSH_OAUTH_AUTH_METHOD",
		"CHEF_STATUS_PUSH_OAUTH_CLIENT_SECRET",
		"CHEF_STATUS_PUSH_OAUTH_CLIENT_SECRET_FILE",
		"CHEF_STATUS_PUSH_OAUTH_CLIENT_SECRET_AUTH_METHOD",
		"CHEF_STATUS_PUSH_OAUTH_PRIVATE_KEY_FILE",
		"CHEF_STATUS_PUSH_OAUTH_PRIVATE_KEY_PEM",
		"CHEF_STATUS_PUSH_OAUTH_KEY_ID",
		"CHEF_STATUS_PUSH_OAUTH_AUDIENCE",
		"CHEF_STATUS_PUSH_OAUTH_RESOURCE",
		"CHEF_STATUS_PUSH_OAUTH_SCOPE",
	} {
		if strings.TrimSpace(os.Getenv(name)) != "" {
			return true
		}
	}
	return false
}

func readSnapshotPushOAuthSecretFromEnv() (string, error) {
	secretInline := strings.TrimRight(os.Getenv("CHEF_STATUS_PUSH_OAUTH_CLIENT_SECRET"), " \t\r\n")
	secretFile := strings.TrimSpace(os.Getenv("CHEF_STATUS_PUSH_OAUTH_CLIENT_SECRET_FILE"))
	if secretInline != "" && secretFile != "" {
		return "", fmt.Errorf("set only one of CHEF_STATUS_PUSH_OAUTH_CLIENT_SECRET or CHEF_STATUS_PUSH_OAUTH_CLIENT_SECRET_FILE")
	}
	if secretFile == "" {
		return secretInline, nil
	}
	raw, err := readSnapshotSecretFileChecked("CHEF_STATUS_PUSH_OAUTH_CLIENT_SECRET_FILE", secretFile)
	if err != nil {
		return "", err
	}
	clientSecret := strings.TrimRight(string(raw), " \t\r\n")
	if clientSecret == "" {
		return "", fmt.Errorf("CHEF_STATUS_PUSH_OAUTH_CLIENT_SECRET_FILE is empty")
	}
	return clientSecret, nil
}

func readSnapshotPushOAuthKeyFromEnv() ([]byte, error) {
	keyFile := strings.TrimSpace(os.Getenv("CHEF_STATUS_PUSH_OAUTH_PRIVATE_KEY_FILE"))
	keyInline := os.Getenv("CHEF_STATUS_PUSH_OAUTH_PRIVATE_KEY_PEM")
	if strings.TrimSpace(keyInline) != "" && keyFile != "" {
		return nil, fmt.Errorf("set only one of CHEF_STATUS_PUSH_OAUTH_PRIVATE_KEY_PEM or CHEF_STATUS_PUSH_OAUTH_PRIVATE_KEY_FILE")
	}
	if keyFile != "" {
		raw, err := readSnapshotSecretFileChecked("CHEF_STATUS_PUSH_OAUTH_PRIVATE_KEY_FILE", keyFile)
		if err != nil {
			return nil, err
		}
		if strings.TrimSpace(string(raw)) == "" {
			return nil, fmt.Errorf("CHEF_STATUS_PUSH_OAUTH_PRIVATE_KEY_FILE is empty")
		}
		return raw, nil
	}
	if strings.TrimSpace(keyInline) != "" {
		return []byte(keyInline), nil
	}
	return nil, nil
}

// BuildSnapshotPushTokenSource constructs a pkgauth.TokenSource from cfg.
func BuildSnapshotPushTokenSource(cfg *SnapshotPushOAuthConfig, version string, timeout time.Duration) (pkgauth.TokenSource, error) {
	if cfg == nil {
		return nil, nil
	}
	ver := strings.TrimSpace(version)
	if ver == "" {
		ver = "dev"
	}
	ts, err := pkgauth.NewOAuthTokenSource(pkgauth.OAuthTokenSourceConfig{
		TokenURL:               cfg.TokenURL,
		ClientID:               cfg.ClientID,
		AuthMethod:             cfg.AuthMethod,
		ClientSecret:           cfg.ClientSecret,
		ClientSecretAuthMethod: cfg.ClientSecretAuthMethod,
		PrivateKeyPEM:          cfg.PrivateKeyPEM,
		KeyID:                  cfg.KeyID,
		Audience:               cfg.Audience,
		Resource:               cfg.Resource,
		Scope:                  cfg.Scope,
		Component:              "status-push",
		Version:                ver,
		Timeout:                timeout,
	})
	if err != nil {
		return nil, fmt.Errorf("snapshot push oauth token source: %w", err)
	}
	return ts, nil
}

// LoadSnapshotPushSecretsFromEnv reads snapshot push Standard Webhooks signing
// secret files and inline secrets from the process environment.
func LoadSnapshotPushSecretsFromEnv() ([]string, []string, error) {
	var (
		files   []string
		secrets []string
	)
	if raw := os.Getenv("CHEF_STATUS_PUSH_SECRET_FILE"); raw != "" {
		path, err := validateSnapshotPushSecretFile("CHEF_STATUS_PUSH_SECRET_FILE", raw)
		if err != nil {
			return nil, nil, err
		}
		files = append(files, path)
	}
	if raw := os.Getenv("CHEF_STATUS_PUSH_SECRET_FILES"); raw != "" {
		for part := range strings.SplitSeq(raw, ",") {
			path, err := validateSnapshotPushSecretFile("CHEF_STATUS_PUSH_SECRET_FILES", part)
			if err != nil {
				return nil, nil, err
			}
			files = append(files, path)
		}
	}
	if raw := os.Getenv("CHEF_STATUS_PUSH_SECRET"); raw != "" {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" || strings.ContainsAny(trimmed, "\r\n") {
			return nil, nil, fmt.Errorf("CHEF_STATUS_PUSH_SECRET must be a non-empty single-line secret")
		}
		secrets = append(secrets, trimmed)
	}
	if raw := os.Getenv("CHEF_STATUS_PUSH_SECRETS"); raw != "" {
		parsed, err := parseCommaSeparatedSnapshotSecrets("CHEF_STATUS_PUSH_SECRETS", raw)
		if err != nil {
			return nil, nil, err
		}
		secrets = append(secrets, parsed...)
	}
	return files, secrets, nil
}

func validateSnapshotPushSecretFile(envName, rawPath string) (string, error) {
	raw, err := readSnapshotSecretFileChecked(envName, rawPath)
	if err != nil {
		return "", err
	}
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || strings.ContainsAny(trimmed, "\r\n") {
		return "", fmt.Errorf("%s must contain a non-empty single-line secret", envName)
	}
	return filepath.Clean(strings.TrimSpace(rawPath)), nil
}

func parseCommaSeparatedSnapshotSecrets(envName, raw string) ([]string, error) {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		trimmed := strings.TrimSpace(part)
		if trimmed == "" {
			return nil, fmt.Errorf("%s contains an empty secret entry", envName)
		}
		out = append(out, trimmed)
	}
	return out, nil
}
