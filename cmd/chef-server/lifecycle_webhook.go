package main

import (
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

const lifecycleWebhookRoute = "/v1/control/webhooks/auth-lifecycle"

func readSecretFileChecked(envName, rawPath string) ([]byte, error) {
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
	info, err := os.Stat(clean) //nolint:gosec // server reads operator-configured webhook secret file
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", envName, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s must reference a regular file", envName)
	}
	raw, err := os.ReadFile(clean) //nolint:gosec // server reads operator-configured webhook secret file
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", envName, err)
	}
	return raw, nil
}

func readIntrospectAuthFromEnv() (clientID, clientSecret, authMethod string, err error) {
	clientID = strings.TrimSpace(os.Getenv("CHEF_AUTH_INTROSPECT_CLIENT_ID"))
	authMethod = strings.TrimSpace(os.Getenv("CHEF_AUTH_INTROSPECT_AUTH_METHOD"))
	if secret := strings.TrimRight(os.Getenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET"), " \t\r\n"); secret != "" {
		clientSecret = secret
	} else if file := strings.TrimSpace(os.Getenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE")); file != "" {
		raw, readErr := readSecretFileChecked("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE", file)
		if readErr != nil {
			return "", "", "", fmt.Errorf("control plane: %w", readErr)
		}
		secret := strings.TrimRight(string(raw), " \t\r\n")
		if secret == "" {
			return "", "", "", fmt.Errorf("control plane: CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE is empty")
		}
		clientSecret = secret
	}
	return clientID, clientSecret, authMethod, nil
}

// loadLifecycleWebhookSecretsFromEnv reads Standard Webhooks v1 signing secrets
// from Class-B environment variables or a read-only secret file. Leaving all
// variables empty disables the receiver; any non-empty configuration with empty
// entries or an unreadable/empty file fails closed.
func loadLifecycleWebhookSecretsFromEnv() ([]string, bool, error) {
	var (
		secrets    []string
		configured bool
	)
	if raw := os.Getenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS"); raw != "" {
		configured = true
		parsed, err := parseCommaSeparatedSecrets("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS", raw)
		if err != nil {
			return nil, true, err
		}
		secrets = append(secrets, parsed...)
	}
	if raw := os.Getenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRET"); raw != "" {
		configured = true
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			return nil, true, fmt.Errorf("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRET must not be blank")
		}
		secrets = append(secrets, trimmed)
	}
	if file := os.Getenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS_FILE"); file != "" {
		configured = true
		parsed, err := readSecretsFile(strings.TrimSpace(file))
		if err != nil {
			return nil, true, err
		}
		secrets = append(secrets, parsed...)
	}
	return secrets, configured, nil
}

func parseCommaSeparatedSecrets(envName, raw string) ([]string, error) {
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

func readSecretsFile(path string) ([]string, error) {
	raw, err := readSecretFileChecked("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS_FILE", path)
	if err != nil {
		return nil, err
	}
	var out []string
	for line := range strings.SplitSeq(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parsed, err := parseCommaSeparatedSecrets("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS_FILE", line)
		if err != nil {
			return nil, err
		}
		out = append(out, parsed...)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS_FILE is empty")
	}
	return out, nil
}

func lifecycleWebhookRevocationTTL(cfg controlPlaneFile, contract offlineContract) time.Duration {
	maxTTLSec := max(cfg.Auth.JWTMaxTTLSec, contract.NodeJWTMaxTTLSec)
	return time.Duration(maxTTLSec) * time.Second
}

func buildLifecycleWebhookHandlerFromPath(
	controlConfig string,
	contract offlineContract,
	denylist *auth.RevocationDenylist,
	store *auth.ValkeyRevocationStore,
	metrics *auth.RevocationMetrics,
	logger *slog.Logger,
) (http.Handler, error) {
	secrets, configured, err := loadLifecycleWebhookSecretsFromEnv()
	if err != nil {
		return nil, err
	}
	if !configured {
		return nil, nil
	}
	cfg, err := loadControlPlaneFile(controlConfig)
	if err != nil {
		return nil, err
	}
	ttl := lifecycleWebhookRevocationTTL(cfg, contract)
	return auth.NewLifecycleWebhookHandler(auth.LifecycleWebhookConfig{
		Secrets:       secrets,
		Denylist:      denylist,
		Store:         store,
		Metrics:       metrics,
		RevocationTTL: ttl,
		Logger:        logger,
	})
}

func mountLifecycleWebhook(mux *http.ServeMux, handlers planeHandlers) {
	if handlers.lifecycleWebhook != nil {
		mux.Handle(lifecycleWebhookRoute, handlers.lifecycleWebhook)
	}
}

func appendLifecycleWebhookAttrs(attrs []slog.Attr, handlers planeHandlers) []slog.Attr {
	enabled := handlers.lifecycleWebhook != nil
	attrs = append(attrs, slog.Bool("lifecycle_webhook", enabled))
	if enabled {
		attrs = append(attrs, slog.String("lifecycle_webhook_path", lifecycleWebhookRoute))
	}
	return attrs
}
