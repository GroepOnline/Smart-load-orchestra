package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func validateControlPlaneAuthCache(cfg controlPlaneFile) error {
	if cfg.Auth.IntrospectionCacheTTLMS < 0 {
		return fmt.Errorf("control plane config auth.introspection_cache_ttl_ms must be non-negative")
	}
	if cfg.Auth.IntrospectionCacheMaxEntries < 0 {
		return fmt.Errorf("control plane config auth.introspection_cache_max_entries must be non-negative")
	}
	if cfg.Auth.IntrospectionCacheTTLMS > 0 && cfg.Auth.IntrospectionCacheMaxEntries < 1 {
		return fmt.Errorf("control plane config auth.introspection_cache_max_entries must be positive when auth.introspection_cache_ttl_ms > 0")
	}
	return nil
}

func buildIntrospectorFromEnv(cfg controlPlaneFile, client auth.Doer) (*auth.Introspector, error) {
	url := os.Getenv("CHEF_AUTH_INTROSPECT_URL")
	if url == "" {
		return nil, nil
	}
	clientID, clientSecret, authMethod, err := readIntrospectAuthFromEnv()
	if err != nil {
		return nil, err
	}
	return auth.NewIntrospector(auth.IntrospectorConfig{
		URL:                    url,
		Client:                 client,
		Timeout:                time.Duration(cfg.Auth.IntrospectionTimeoutMS) * time.Millisecond,
		MaxBodyBytes:           cfg.Auth.IntrospectionMaxBodyBytes,
		Audience:               cfg.Auth.Audience,
		CompatibilityAudiences: cfg.Auth.CompatibilityAudiences,
		ClientID:               clientID,
		ClientSecret:           clientSecret,
		AuthMethod:             authMethod,
	})
}

type valkeyRevocationChecker struct {
	pin    redisstore.SlotClientProvider
	prefix string
}

func (v valkeyRevocationChecker) IsRevoked(ctx context.Context, digest [sha256.Size]byte) (bool, error) {
	key := v.prefix + auth.TokenDigestHex(digest)
	cmd, err := v.pin.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	n, err := cmd.Exists(ctx, key).Result()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

func resolveRevocationKeyPrefix(cfg controlPlaneFile) string {
	if envPrefix := strings.TrimSpace(os.Getenv("CHEF_AUTH_REVOCATION_KEY_PREFIX")); envPrefix != "" {
		return envPrefix
	}
	return strings.TrimSpace(cfg.Auth.IntrospectionRevocationKeyPrefix)
}

func buildNodeIntrospectionCache(cfg controlPlaneFile, pin redisstore.SlotClientProvider) (*auth.IntrospectionCache, error) {
	if cfg.Auth.IntrospectionCacheTTLMS <= 0 {
		return nil, nil
	}
	var revocations auth.TokenRevocationChecker
	if prefix := resolveRevocationKeyPrefix(cfg); prefix != "" && pin != nil {
		revocations = valkeyRevocationChecker{pin: pin, prefix: prefix}
	}
	return auth.NewIntrospectionCache(auth.IntrospectionCacheConfig{
		TTL:         time.Duration(cfg.Auth.IntrospectionCacheTTLMS) * time.Millisecond,
		MaxEntries:  cfg.Auth.IntrospectionCacheMaxEntries,
		Revocations: revocations,
	})
}

func nodePlaneAuthenticatorWithPin(
	cfg controlPlaneFile,
	contract offlineContract,
	pin redisstore.SlotClientProvider,
) (auth.Authenticator, error) {
	issuer := os.Getenv("CHEF_BOOTSTRAP_OIDC_ISSUER")
	jwksURL := os.Getenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL")
	if issuer == "" || jwksURL == "" {
		return nil, fmt.Errorf("node plane requires CHEF_BOOTSTRAP_OIDC_ISSUER and CHEF_BOOTSTRAP_OIDC_JWKS_URL")
	}
	httpClient, err := httpclient.New("server", version)
	if err != nil {
		return nil, err
	}
	jwks, err := auth.NewHTTPJWKSSource(auth.HTTPJWKSSource{
		URL:              jwksURL,
		Client:           httpClient,
		Timeout:          time.Duration(cfg.Auth.JWKSTimeoutMS) * time.Millisecond,
		MaxDocumentBytes: cfg.Auth.JWKSMaxDocumentBytes,
		MaxKeys:          cfg.Auth.JWKSMaxKeys,
	})
	if err != nil {
		return nil, err
	}
	verifier, err := auth.NewVerifier(jwks, auth.VerifierConfig{
		Audience:               cfg.Auth.Audience,
		CompatibilityAudiences: cfg.Auth.CompatibilityAudiences,
		Issuer:                 issuer,
		MaxTokenTTL:            time.Duration(contract.NodeJWTMaxTTLSec) * time.Second,
		MinRefreshInterval:     time.Duration(cfg.Auth.JWKSMinRefreshIntervalMS) * time.Millisecond,
	})
	if err != nil {
		return nil, err
	}
	introspector, err := buildIntrospectorFromEnv(cfg, httpClient)
	if err != nil {
		return nil, err
	}
	if introspector == nil {
		return auth.NewNodeAuthenticator(verifier, nil)
	}
	cache, err := buildNodeIntrospectionCache(cfg, pin)
	if err != nil {
		return nil, err
	}
	return auth.NewNodeAuthenticatorWithIntrospection(verifier, nil, introspector, cache, auth.IsHighImpactNodeRoute)
}
