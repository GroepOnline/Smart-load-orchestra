package main

import (
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

func defaultedControlPlaneConfigPath(controlConfig string) string {
	if controlConfig == "" {
		return "configs/control-plane.json"
	}
	return controlConfig
}

func firstRevocationList(lists []*auth.SubjectRevocationList) *auth.SubjectRevocationList {
	for _, list := range lists {
		if list != nil {
			return list
		}
	}
	return nil
}

func sharedPlaneRevocations(planes []string, configPath string) (*auth.SubjectRevocationList, error) {
	if !slices.Contains(planes, domain.Control) || !slices.Contains(planes, domain.Telemetry) {
		return nil, nil
	}
	cfg, err := loadControlPlaneFile(configPath)
	if err != nil {
		return nil, err
	}
	return auth.NewSubjectRevocationList(time.Duration(cfg.Auth.JWTMaxTTLSec)*time.Second, nil), nil
}

func controlAuthenticator(cfg controlPlaneFile) (auth.Authenticator, error) {
	authn, _, err := controlAuthenticatorWithRevocations(cfg, nil)
	return authn, err
}

func controlAuthAndWebhook(cfg controlPlaneFile, shared *auth.SubjectRevocationList) (auth.Authenticator, http.Handler, error) {
	authn, revocations, err := controlAuthenticatorWithRevocations(cfg, shared)
	if err != nil {
		return nil, nil, err
	}
	webhookHandler, err := controlIdentityWebhook(cfg, revocations)
	if err != nil {
		return nil, nil, err
	}
	return authn, webhookHandler, nil
}

func controlAuthenticatorWithRevocations(cfg controlPlaneFile, shared *auth.SubjectRevocationList) (auth.Authenticator, *auth.SubjectRevocationList, error) {
	issuer := os.Getenv("CHEF_BOOTSTRAP_OIDC_ISSUER")
	jwksURL := os.Getenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL")
	if issuer == "" || jwksURL == "" {
		return nil, nil, fmt.Errorf("CHEF_BOOTSTRAP_OIDC_ISSUER and CHEF_BOOTSTRAP_OIDC_JWKS_URL are required for the control plane")
	}
	client, err := httpclient.New("server", version)
	if err != nil {
		return nil, nil, err
	}
	jwks, err := auth.NewHTTPJWKSSource(auth.HTTPJWKSSource{
		URL:              jwksURL,
		Client:           client,
		Timeout:          time.Duration(cfg.Auth.JWKSTimeoutMS) * time.Millisecond,
		MaxDocumentBytes: cfg.Auth.JWKSMaxDocumentBytes,
		MaxKeys:          cfg.Auth.JWKSMaxKeys,
	})
	if err != nil {
		return nil, nil, err
	}
	verifier, err := auth.NewVerifier(jwks, auth.VerifierConfig{
		Audience:               cfg.Auth.Audience,
		CompatibilityAudiences: cfg.Auth.CompatibilityAudiences,
		Issuer:                 issuer,
		MaxTokenTTL:            time.Duration(cfg.Auth.JWTMaxTTLSec) * time.Second,
		MinRefreshInterval:     time.Duration(cfg.Auth.JWKSMinRefreshIntervalMS) * time.Millisecond,
		Revocations:            shared,
	})
	if err != nil {
		return nil, nil, err
	}
	var introspector *auth.Introspector
	if url := os.Getenv("CHEF_AUTH_INTROSPECT_URL"); url != "" {
		clientID, clientSecret, authMethod, err := readIntrospectAuthFromEnv()
		if err != nil {
			return nil, nil, err
		}
		introspector, err = auth.NewIntrospector(auth.IntrospectorConfig{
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
		if err != nil {
			return nil, nil, err
		}
	}
	authn, err := auth.NewIntrospectingAuthenticator(introspector, verifier)
	if err != nil {
		return nil, nil, err
	}
	return authn, verifier.Revocations(), nil
}

func identityWebhookDedupeTTL(jwtMaxTTLSec int64) time.Duration {
	dedupeTTL := time.Duration(jwtMaxTTLSec) * time.Second
	if minReplayTTL := 2 * time.Duration(webhook.StandardWebhookToleranceSec) * time.Second; dedupeTTL < minReplayTTL {
		return minReplayTTL
	}
	return dedupeTTL
}

func controlIdentityWebhook(cfg controlPlaneFile, revocations *auth.SubjectRevocationList) (http.Handler, error) {
	return controlIdentityWebhookWithClock(cfg, revocations, nil)
}

func controlIdentityWebhookWithClock(cfg controlPlaneFile, revocations *auth.SubjectRevocationList, now func() time.Time) (http.Handler, error) {
	raw := strings.TrimSpace(os.Getenv("CHEF_IDENTITY_WEBHOOK_SECRETS"))
	if raw == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	secrets := make([]string, 0, len(parts))
	for _, p := range parts {
		if s := strings.TrimSpace(p); s != "" {
			secrets = append(secrets, s)
		}
	}
	if len(secrets) == 0 {
		return nil, nil
	}
	signer, err := webhook.NewSigner(secrets)
	if err != nil {
		return nil, fmt.Errorf("control plane identity webhook signer: %w", err)
	}
	return auth.NewIdentityWebhookHandler(auth.IdentityWebhookConfig{
		Verifier:         signer,
		Revocations:      revocations,
		MaxBodyBytes:     cfg.WAF.MaxBodyBytes,
		DedupeTTL:        identityWebhookDedupeTTL(cfg.Auth.JWTMaxTTLSec),
		DedupeMaxEntries: cfg.WAF.MaxEntries,
		Now:              now,
	})
}

func readIntrospectAuthFromEnv() (clientID, clientSecret, authMethod string, err error) {
	clientID = strings.TrimSpace(os.Getenv("CHEF_AUTH_INTROSPECT_CLIENT_ID"))
	authMethod = strings.TrimSpace(os.Getenv("CHEF_AUTH_INTROSPECT_AUTH_METHOD"))
	if secret := strings.TrimRight(os.Getenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET"), " \t\r\n"); secret != "" {
		clientSecret = secret
	} else if file := strings.TrimSpace(os.Getenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE")); file != "" {
		raw, readErr := os.ReadFile(file)
		if readErr != nil {
			return "", "", "", fmt.Errorf("control plane: read CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE: %w", readErr)
		}
		secret := strings.TrimRight(string(raw), " \t\r\n")
		if secret == "" {
			return "", "", "", fmt.Errorf("control plane: CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE is empty")
		}
		clientSecret = secret
	}
	return clientID, clientSecret, authMethod, nil
}
