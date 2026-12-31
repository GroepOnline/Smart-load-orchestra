package nodeapi

import (
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

type authRuntimeSecretBrokerAdapter struct {
	broker *auth.RuntimeSecretBroker
}

// NewAuthRuntimeSecretBrokerAdapter adapts *auth.RuntimeSecretBroker to the
// Plane 2 RuntimeSecretBroker, RuntimeSecretHandleLoader, and
// RuntimeSecretHandleRevoker interfaces.
func NewAuthRuntimeSecretBrokerAdapter(broker *auth.RuntimeSecretBroker) RuntimeSecretBroker {
	if broker == nil {
		return nil
	}
	return authRuntimeSecretBrokerAdapter{broker: broker}
}

// NewRuntimeSecretBrokerFromResolver builds and adapts an auth.RuntimeSecretBroker
// from a shared resolver, handle store, and handle key reference.
func NewRuntimeSecretBrokerFromResolver(resolver *auth.Resolver, binding string, handleStore auth.TokenHandleStore, handleKeyRef auth.SecretRef) (RuntimeSecretBroker, error) {
	if resolver == nil || handleStore == nil {
		return nil, nil
	}
	rt, err := auth.NewRuntimeSecretBroker(auth.RuntimeSecretBrokerConfig{
		Resolver:     resolver,
		Binding:      binding,
		HandleStore:  handleStore,
		HandleKeyRef: handleKeyRef,
	})
	if err != nil {
		return nil, fmt.Errorf("node plane: runtime secret broker: %w", err)
	}
	return NewAuthRuntimeSecretBrokerAdapter(rt), nil
}

func (a authRuntimeSecretBrokerAdapter) IssueRuntimeSecrets(ctx context.Context, req RuntimeSecretRequest) (IssuedRuntimeSecretBundle, error) {
	refs := make([]auth.RuntimeSecretRefInput, 0, len(req.SecretRefs))
	for _, ref := range req.SecretRefs {
		refs = append(refs, auth.RuntimeSecretRefInput{
			ID: ref.ID,
			SecretRef: auth.SecretRef{
				Provider:        string(ref.Provider),
				ExternalURI:     ref.ExternalURI,
				AllowedBindings: ref.AllowedBindings,
			},
		})
	}
	bundle, err := a.broker.IssueRuntimeSecrets(ctx, auth.RuntimeSecretRequest{
		AttemptID:  req.AttemptID,
		TrustTier:  req.TrustTier,
		Delivery:   auth.RuntimeSecretDelivery(req.Delivery),
		LeaseTTL:   req.LeaseTTL,
		SecretRefs: refs,
	})
	if err != nil {
		return IssuedRuntimeSecretBundle{}, err
	}
	return toNodeRuntimeSecretBundle(bundle), nil
}

func (a authRuntimeSecretBrokerAdapter) LoadRuntimeSecrets(ctx context.Context, attemptID, handleID string) (IssuedRuntimeSecretBundle, error) {
	bundle, err := a.broker.LoadRuntimeSecrets(ctx, attemptID, handleID)
	if err != nil {
		return IssuedRuntimeSecretBundle{}, err
	}
	return toNodeRuntimeSecretBundle(bundle), nil
}

func (a authRuntimeSecretBrokerAdapter) RevokeRuntimeSecretsWithOutcome(ctx context.Context, attemptID string) (RevocationOutcome, error) {
	outcome, err := a.broker.RevokeRuntimeSecretsWithOutcome(ctx, attemptID)
	switch outcome {
	case auth.RevocationOutcomeRevoked:
		return RevocationRevoked, err
	case auth.RevocationOutcomeNoneIssued:
		return RevocationNoneIssued, err
	default:
		return RevocationFailed, err
	}
}

func (a authRuntimeSecretBrokerAdapter) RevokeRuntimeSecretHandle(ctx context.Context, attemptID, handleID string) error {
	return a.broker.RevokeRuntimeSecretHandle(ctx, attemptID, handleID)
}

func toNodeRuntimeSecretBundle(bundle auth.MintedRuntimeSecretBundle) IssuedRuntimeSecretBundle {
	out := make([]RuntimeSecret, 0, len(bundle.Secrets))
	for _, item := range bundle.Secrets {
		out = append(out, RuntimeSecret{
			SecretRef: item.SecretRef,
			Name:      item.Name,
			Value:     item.Value,
			Delivery:  string(item.Delivery),
			ExpiresAt: item.ExpiresAt,
		})
	}
	return IssuedRuntimeSecretBundle{
		Secrets:   out,
		ExpiresAt: bundle.ExpiresAt,
		HandleID:  bundle.HandleID,
	}
}

// NewKMSEnvelopeBackendFromEnv builds an optional kms_envelope auth.Backend
// when CHEF_KMS_ENVELOPE_MASTER_KEY is configured in the environment.
func NewKMSEnvelopeBackendFromEnv(maxSecretBytes int64) (auth.Backend, error) {
	rawKey := strings.TrimSpace(os.Getenv("CHEF_KMS_ENVELOPE_MASTER_KEY"))
	if rawKey == "" {
		return nil, nil
	}
	keyBytes, err := base64.StdEncoding.DecodeString(rawKey)
	if err != nil {
		return nil, fmt.Errorf("node plane: decode CHEF_KMS_ENVELOPE_MASTER_KEY: %w", err)
	}
	keyID := strings.TrimSpace(os.Getenv("CHEF_KMS_ENVELOPE_KEY_ID"))
	if keyID == "" {
		keyID = "default"
	}
	unwrapper, err := auth.NewStaticAESGCMKeyUnwrapper(map[string][]byte{keyID: keyBytes})
	if err != nil {
		return nil, fmt.Errorf("node plane: kms envelope unwrapper: %w", err)
	}
	loadEnvelope := func(_ context.Context, uri string) ([]byte, error) {
		if envVal := strings.TrimSpace(os.Getenv(uri)); envVal != "" {
			return []byte(envVal), nil
		}
		if strings.HasPrefix(uri, "{") {
			return []byte(uri), nil
		}
		return nil, fmt.Errorf("%w: kms_envelope uri %q not found", auth.ErrSecretNotFound, uri)
	}
	return auth.NewKMSEnvelopeBackend(auth.KMSEnvelopeBackendConfig{
		LoadEnvelope:   loadEnvelope,
		UnwrapKey:      unwrapper,
		MaxSecretBytes: maxSecretBytes,
	})
}

// ReadVaultTokenFromEnv reads the Vault token from CHEF_VAULT_TOKEN or
// CHEF_VAULT_TOKEN_FILE.
func ReadVaultTokenFromEnv() (string, error) {
	if token := strings.TrimSpace(os.Getenv("CHEF_VAULT_TOKEN")); token != "" {
		return token, nil
	}
	if file := strings.TrimSpace(os.Getenv("CHEF_VAULT_TOKEN_FILE")); file != "" {
		raw, err := os.ReadFile(file) //nolint:gosec // server reads operator-specified vault token file
		if err != nil {
			return "", fmt.Errorf("node plane: read CHEF_VAULT_TOKEN_FILE: %w", err)
		}
		tok := strings.TrimSpace(string(raw))
		if tok == "" {
			return "", fmt.Errorf("node plane: CHEF_VAULT_TOKEN_FILE is empty")
		}
		return tok, nil
	}
	return "", fmt.Errorf("node plane: CHEF_VAULT_ADDR requires CHEF_VAULT_TOKEN or CHEF_VAULT_TOKEN_FILE")
}

// NewOptionalResolverBackendsFromEnv builds optional Vault and KMS envelope
// auth.Backends from server environment variables.
func NewOptionalResolverBackendsFromEnv(version string, timeout time.Duration, maxSecretBytes int64) ([]auth.Backend, error) {
	var custom []auth.Backend
	closeAll := func() {
		for _, b := range custom {
			if closer, ok := b.(io.Closer); ok {
				_ = closer.Close()
			}
		}
	}
	if vaultAddr := strings.TrimSpace(os.Getenv("CHEF_VAULT_ADDR")); vaultAddr != "" {
		token, err := ReadVaultTokenFromEnv()
		if err != nil {
			return nil, err
		}
		vb, err := auth.NewVaultBackend(auth.VaultBackendConfig{
			Address:          vaultAddr,
			Token:            token,
			Version:          version,
			Timeout:          timeout,
			MaxResponseBytes: maxSecretBytes,
		})
		if err != nil {
			return nil, fmt.Errorf("node plane: vault backend: %w", err)
		}
		custom = append(custom, vb)
	}
	kmsBackend, err := NewKMSEnvelopeBackendFromEnv(maxSecretBytes)
	if err != nil {
		closeAll()
		return nil, err
	}
	if kmsBackend != nil {
		custom = append(custom, kmsBackend)
	}
	return custom, nil
}
