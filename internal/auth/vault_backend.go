package auth

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

// VaultBackendConfig configures a read-only Vault SecretRef backend. All
// operational timeouts and byte limits are Class-C data injected by the caller.
// Token is a Class-B trust root read from env or a read-only secret file; it is
// never logged or forwarded to workload runners.
type VaultBackendConfig struct {
	Address          string
	Token            string
	Component        string
	Version          string
	Timeout          time.Duration
	MaxResponseBytes int64
	Client           HTTPDoer
}

func validVaultAddress(addr string) bool {
	u, err := url.Parse(strings.TrimSpace(addr))
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") &&
		u.Hostname() != "" && u.User == nil && !strings.ContainsAny(addr, "?#")
}

func (c VaultBackendConfig) validate() error {
	if !validVaultAddress(c.Address) {
		return fmt.Errorf("%w: vault address must be a valid http(s) URL", ErrInvalidSecretRef)
	}
	if strings.TrimSpace(c.Token) == "" || strings.ContainsAny(c.Token, "\r\n\x00") {
		return fmt.Errorf("%w: vault token is required", ErrInvalidSecretRef)
	}
	if c.Timeout <= 0 {
		return fmt.Errorf("%w: vault timeout must be positive", ErrInvalidSecretRef)
	}
	if c.MaxResponseBytes <= 0 {
		return fmt.Errorf("%w: vault max response bytes must be positive", ErrInvalidSecretRef)
	}
	if c.Client == nil && strings.TrimSpace(c.Version) == "" {
		return fmt.Errorf("%w: vault client version is required", ErrInvalidSecretRef)
	}
	return nil
}

type vaultBackend struct {
	address    string
	token      string
	timeout    time.Duration
	maxBytes   int64
	client     HTTPDoer
	ownsClient bool
}

// Env variable names for Class-B Vault trust roots shared across chef-server
// (node and telemetry planes) and chef-relay.
const (
	EnvVaultAddr      = "CHEF_VAULT_ADDR"
	EnvVaultToken     = "CHEF_VAULT_TOKEN"
	EnvVaultTokenFile = "CHEF_VAULT_TOKEN_FILE"
)

// NewVaultBackendFromEnv constructs a Vault secret backend when CHEF_VAULT_ADDR
// is set in the process environment. When CHEF_VAULT_ADDR is empty it returns
// (nil, nil). When CHEF_VAULT_ADDR is set, either CHEF_VAULT_TOKEN or a
// non-empty CHEF_VAULT_TOKEN_FILE is required.
func NewVaultBackendFromEnv(timeout time.Duration, maxResponseBytes int64, component, version string) (Backend, error) {
	vaultAddr := strings.TrimSpace(os.Getenv(EnvVaultAddr))
	if vaultAddr == "" {
		return nil, nil
	}
	token, err := readOptionalSecret("", "", EnvVaultToken, EnvVaultTokenFile)
	if err != nil {
		return nil, err
	}
	if token == "" {
		return nil, fmt.Errorf("auth: %s requires %s or %s", EnvVaultAddr, EnvVaultToken, EnvVaultTokenFile)
	}
	return NewVaultBackend(VaultBackendConfig{
		Component:        component,
		Address:          vaultAddr,
		Token:            token,
		Version:          version,
		Timeout:          timeout,
		MaxResponseBytes: maxResponseBytes,
	})
}

// NewWebhookResolverFromEnv shares provider configuration between relay
// deliveries and telemetry replays. The caller owns the returned resolver.
func NewWebhookResolverFromEnv(timeout time.Duration, maxBytes int64, component, version string) (*Resolver, error) {
	vault, err := NewVaultBackendFromEnv(timeout, maxBytes, component, version)
	if err != nil {
		return nil, fmt.Errorf("auth: vault backend: %w", err)
	}
	cfg := ResolverConfig{FileRoot: os.Getenv("CHEF_SECRET_FILE_ROOT"), MaxSecretBytes: maxBytes}
	if vault != nil {
		cfg.Custom = []Backend{vault}
	}
	resolver, err := NewResolver(cfg)
	if err != nil {
		if closer, ok := vault.(io.Closer); ok {
			_ = closer.Close()
		}
		return nil, err
	}
	return resolver, nil
}

// NewVaultBackend constructs an auth.Backend for provider "vault". Outbound
// calls use internal/httpclient with circuit-breaker protection and the
// caller-supplied Class-C timeout.
func NewVaultBackend(cfg VaultBackendConfig) (Backend, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	client := cfg.Client
	ownsClient := false
	if client == nil {
		hc, err := httpclient.New(firstTrimmed(cfg.Component, "server"), cfg.Version)
		if err != nil {
			return nil, fmt.Errorf("auth: vault http client: %w", err)
		}
		hc.Timeout = cfg.Timeout
		hc.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		}
		client = hc
		ownsClient = true
	}
	return &vaultBackend{
		address:    strings.TrimRight(strings.TrimSpace(cfg.Address), "/"),
		token:      strings.TrimSpace(cfg.Token),
		timeout:    cfg.Timeout,
		maxBytes:   cfg.MaxResponseBytes,
		client:     client,
		ownsClient: ownsClient,
	}, nil
}

func (*vaultBackend) Provider() string { return "vault" }

// Close releases idle HTTP connections held by a Vault backend client that
// NewVaultBackend constructed. Caller-supplied clients are not closed.
func (b *vaultBackend) Close() error {
	if b == nil || b.client == nil || !b.ownsClient {
		return nil
	}
	if closer, ok := b.client.(io.Closer); ok {
		return closer.Close()
	}
	if ci, ok := b.client.(interface{ CloseIdleConnections() }); ok {
		ci.CloseIdleConnections()
	}
	return nil
}

func validateVaultURI(uri string) (string, error) {
	trimmed := strings.TrimPrefix(strings.TrimSpace(uri), "/")
	if trimmed == "" || strings.ContainsAny(trimmed, "\r\n\x00?#") {
		return "", fmt.Errorf("%w: invalid vault secret path", ErrInvalidSecretRef)
	}
	for _, seg := range strings.Split(trimmed, "/") {
		decoded, err := url.PathUnescape(seg)
		if err != nil || decoded == "" || decoded == "." || decoded == ".." || strings.ContainsAny(decoded, "/\\\r\n\x00") {
			return "", fmt.Errorf("%w: vault secret path contains invalid segment", ErrInvalidSecretRef)
		}
	}
	return trimmed, nil
}

func (b *vaultBackend) Resolve(ctx context.Context, uri string) ([]byte, error) {
	relPath, err := validateVaultURI(uri)
	if err != nil {
		return nil, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, b.timeout)
	defer cancel()
	endpoint := b.address + "/v1/" + relPath
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("auth: build vault request: %w", err)
	}
	req.Header.Set("X-Vault-Token", b.token)
	req.Header.Set("Accept", "application/json")
	res, err := b.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("auth: vault secret request failed: %w", err)
	}
	defer func() { _ = res.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(res.Body, b.maxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("auth: read vault response: %w", err)
	}
	if int64(len(raw)) > b.maxBytes {
		return nil, fmt.Errorf("%w: vault response exceeds configured byte limit", ErrInvalidSecretRef)
	}
	if res.StatusCode == http.StatusNotFound {
		return nil, fmt.Errorf("%w: %s", ErrSecretNotFound, uri)
	}
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("auth: vault returned HTTP %d", res.StatusCode)
	}
	return extractVaultSecretMaterial(raw)
}

func extractVaultSecretMaterial(raw []byte) ([]byte, error) {
	var envelope struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil || len(envelope.Data) == 0 {
		return nil, fmt.Errorf("%w: vault response missing data envelope", ErrInvalidSecretRef)
	}
	// Support KV v2 ({"data":{"data":{...}}}) as well as KV v1 / dynamic engines ({"data":{...}}).
	var kv2 struct {
		Data json.RawMessage `json:"data"`
	}
	payload := envelope.Data
	if err := json.Unmarshal(envelope.Data, &kv2); err == nil && len(kv2.Data) > 0 && kv2.Data[0] == '{' {
		payload = kv2.Data
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil || len(fields) == 0 {
		return nil, fmt.Errorf("%w: vault secret data must be a non-empty JSON object", ErrInvalidSecretRef)
	}
	if len(fields) == 1 {
		if rawVal, ok := fields["value"]; ok {
			var strVal string
			if err := json.Unmarshal(rawVal, &strVal); err == nil {
				return []byte(strVal), nil
			}
		}
	}
	return payload, nil
}
