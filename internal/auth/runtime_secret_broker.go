package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	sysclock "github.com/GroepOnline/Smart-load-orchestra/internal/clock"
)

const runtimeHandleScopePrefix = "runtime-secrets:"

// RuntimeSecretDelivery selects how a minted runtime secret is exposed to a
// workload process.
type RuntimeSecretDelivery string

const (
	RuntimeSecretDeliveryFile RuntimeSecretDelivery = "file"
	RuntimeSecretDeliveryEnv  RuntimeSecretDelivery = "env"
)

// RuntimeSecretBrokerConfig configures attempt-scoped runtime secret brokering
// across env, file, vault, and kms_envelope backends.
type RuntimeSecretBrokerConfig struct {
	Resolver              *Resolver
	Binding               string
	Clock                 func() time.Time
	HandleStore           TokenHandleStore
	HandleKeyRef          SecretRef
	PreviousHandleKeyRefs []SecretRef
	HandleKeyBinding      string
	RevokeLease           func(ctx context.Context, provider, leaseID string) error
}

func (c RuntimeSecretBrokerConfig) ledgerConfig(clock func() time.Time) HandleLedgerConfig[sealedRuntimeBundlePayload] {
	return HandleLedgerConfig[sealedRuntimeBundlePayload]{
		Resolver:              c.Resolver,
		HandleStore:           c.HandleStore,
		HandleKeyRef:          c.HandleKeyRef,
		PreviousHandleKeyRefs: c.PreviousHandleKeyRefs,
		HandleKeyBinding:      c.HandleKeyBinding,
		DefaultBinding:        c.Binding,
		Clock:                 clock,
		ScopePrefix:           runtimeHandleScopePrefix,
		Label:                 "runtime secret broker",
	}
}

func (c RuntimeSecretBrokerConfig) validate() error {
	if c.Resolver == nil {
		return fmt.Errorf("%w: runtime secret broker requires an auth resolver", ErrInvalidSecretRef)
	}
	if strings.TrimSpace(c.Binding) == "" {
		return fmt.Errorf("%w: runtime secret binding is required", ErrInvalidSecretRef)
	}
	return c.ledgerConfig(c.Clock).validate()
}

// RuntimeSecretRefInput binds one requested SecretRef entity to its resolved
// provider/URI/bindings for runtime secret issuance.
type RuntimeSecretRefInput struct {
	ID        string
	SecretRef SecretRef
}

// RuntimeSecretRequest carries validated attempt and SecretRef inputs for
// minting an attempt-scoped runtime secret bundle.
type RuntimeSecretRequest struct {
	AttemptID  string
	TrustTier  string
	SecretRefs []RuntimeSecretRefInput
	Delivery   RuntimeSecretDelivery
	LeaseTTL   time.Duration
}

// MintedRuntimeSecret is one attempt-scoped secret ready for env or tmpfs
// file delivery.
type MintedRuntimeSecret struct {
	SecretRef string                `json:"secret_ref"`
	Name      string                `json:"name"`
	Delivery  RuntimeSecretDelivery `json:"delivery"`
	Value     string                `json:"value"`
	ExpiresAt time.Time             `json:"expires_at"`
	Provider  string                `json:"-"`
	LeaseID   string                `json:"-"`
}

// MintedRuntimeSecretBundle is the lease-bounded set of runtime secrets issued
// for one attempt.
type MintedRuntimeSecretBundle struct {
	Secrets   []MintedRuntimeSecret
	ExpiresAt time.Time
	HandleID  string
}

type sealedRuntimeBundlePayload struct {
	ExpiresAt time.Time                  `json:"expires_at"`
	Secrets   []sealedRuntimeSecretEntry `json:"secrets"`
}

type sealedRuntimeSecretEntry struct {
	SecretRef string                `json:"secret_ref"`
	Name      string                `json:"name"`
	Delivery  RuntimeSecretDelivery `json:"delivery"`
	Value     string                `json:"value"`
	Provider  string                `json:"provider,omitempty"`
	LeaseID   string                `json:"lease_id,omitempty"`
}

// RuntimeSecretBroker resolves allowlisted SecretRefs via auth.Resolver,
// binds them to the attempt LeaseTTL, seals handles in TokenHandleStore for
// replay and revocation, and never logs plaintext secret values.
type RuntimeSecretBroker struct {
	resolver    *Resolver
	binding     string
	now         func() time.Time
	ledger      *HandleLedger[sealedRuntimeBundlePayload]
	revokeLease func(ctx context.Context, provider, leaseID string) error
}

// NewRuntimeSecretBroker validates cfg and builds a RuntimeSecretBroker.
func NewRuntimeSecretBroker(cfg RuntimeSecretBrokerConfig) (*RuntimeSecretBroker, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	clock := cfg.Clock
	if clock == nil {
		clock = sysclock.Now
	}
	ledger, err := NewHandleLedger(cfg.ledgerConfig(clock))
	if err != nil {
		return nil, err
	}
	return &RuntimeSecretBroker{
		resolver:    cfg.Resolver,
		binding:     strings.TrimSpace(cfg.Binding),
		now:         clock,
		ledger:      ledger,
		revokeLease: cfg.RevokeLease,
	}, nil
}

// ValidateHandleKey verifies that the configured handle ledger encryption key
// (and any PreviousHandleKeyRefs) resolves via auth.Resolver and decodes to
// valid 256-bit AES keys.
func (b *RuntimeSecretBroker) ValidateHandleKey(ctx context.Context) error {
	return b.ledger.ValidateKeys(ctx)
}

// ValidateHandleKey verifies that the configured handle ledger encryption key
// (and any PreviousHandleKeyRefs) resolves via auth.Resolver and decodes to
// valid 256-bit AES keys.
func (b *RuntimeSecretBroker) ValidateHandleKey(ctx context.Context) error {
	_, err := b.resolveHandleKeys(ctx)
	return err
}

type structuredRuntimeSecret struct {
	Value    string `json:"value"`
	Name     string `json:"name,omitempty"`
	Delivery string `json:"delivery,omitempty"`
	LeaseID  string `json:"lease_id,omitempty"`
}

func decodeRuntimeSecretMaterial(raw []byte, ref RuntimeSecretRefInput, defaultDelivery RuntimeSecretDelivery) (MintedRuntimeSecret, error) {
	delivery := defaultDelivery
	if delivery == "" {
		delivery = RuntimeSecretDeliveryFile
	}
	if delivery != RuntimeSecretDeliveryFile && delivery != RuntimeSecretDeliveryEnv {
		return MintedRuntimeSecret{}, fmt.Errorf("%w: invalid secret delivery mode %q", ErrInvalidSecretRef, delivery)
	}
	name := deriveRuntimeSecretName(ref.SecretRef.ExternalURI, ref.ID)
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return MintedRuntimeSecret{}, fmt.Errorf("%w: secret %q resolved to empty material", ErrInvalidSecretRef, ref.ID)
	}
	value := strings.TrimRight(string(raw), "\r\n")
	leaseID := ""
	if strings.HasPrefix(trimmed, "{") {
		var parsed structuredRuntimeSecret
		if err := json.Unmarshal(raw, &parsed); err == nil && parsed.Value != "" {
			value = parsed.Value
			if strings.TrimSpace(parsed.Name) != "" {
				name = strings.TrimSpace(parsed.Name)
			}
			if d := strings.TrimSpace(parsed.Delivery); d != "" {
				if d != string(RuntimeSecretDeliveryFile) && d != string(RuntimeSecretDeliveryEnv) {
					return MintedRuntimeSecret{}, fmt.Errorf("%w: invalid secret delivery %q", ErrInvalidSecretRef, d)
				}
				delivery = RuntimeSecretDelivery(d)
			}
			leaseID = strings.TrimSpace(parsed.LeaseID)
		}
	}
	return MintedRuntimeSecret{
		SecretRef: ref.ID,
		Name:      name,
		Delivery:  delivery,
		Value:     value,
		Provider:  ref.SecretRef.Provider,
		LeaseID:   leaseID,
	}, nil
}

func deriveRuntimeSecretName(externalURI, fallbackID string) string {
	base := filepath.Base(strings.TrimSpace(externalURI))
	base = strings.TrimSuffix(base, filepath.Ext(base))
	var out strings.Builder
	for i, r := range base {
		switch {
		case r >= 'A' && r <= 'Z', r >= 'a' && r <= 'z', r == '_':
			out.WriteRune(r)
		case r >= '0' && r <= '9':
			if i == 0 {
				out.WriteByte('_')
			}
			out.WriteRune(r)
		default:
			out.WriteByte('_')
		}
	}
	candidate := strings.Trim(out.String(), "_")
	if candidate == "" {
		return fallbackID
	}
	return candidate
}

// IssueRuntimeSecrets resolves each requested SecretRef via auth.Resolver,
// binds the bundle to LeaseTTL, seals it in TokenHandleStore, and returns it.
func (b *RuntimeSecretBroker) IssueRuntimeSecrets(ctx context.Context, req RuntimeSecretRequest) (MintedRuntimeSecretBundle, error) {
	if strings.TrimSpace(req.AttemptID) == "" || len(req.SecretRefs) == 0 {
		return MintedRuntimeSecretBundle{}, fmt.Errorf("%w: attempt_id and secret_refs are required", ErrInvalidSecretRef)
	}
	if strings.TrimSpace(req.TrustTier) != "trusted" {
		return MintedRuntimeSecretBundle{}, fmt.Errorf("%w: runtime secrets require trusted tier", ErrSecretBindingDenied)
	}
	if req.LeaseTTL <= 0 {
		return MintedRuntimeSecretBundle{}, fmt.Errorf("%w: lease TTL must be positive", ErrInvalidSecretRef)
	}
	aeadKeys, err := b.ledger.ResolveKeys(ctx)
	if err != nil {
		return MintedRuntimeSecretBundle{}, err
	}
	now := b.now().UTC()
	expiresAt := now.Add(req.LeaseTTL).UTC()
	secrets := make([]MintedRuntimeSecret, 0, len(req.SecretRefs))
	sealedEntries := make([]sealedRuntimeSecretEntry, 0, len(req.SecretRefs))
	for _, ref := range req.SecretRefs {
		resolved, err := b.resolver.Resolve(ctx, ref.SecretRef, b.binding)
		if err != nil {
			return MintedRuntimeSecretBundle{}, err
		}
		rawBytes := resolved.RevealBytes()
		entry, err := decodeRuntimeSecretMaterial(rawBytes, ref, req.Delivery)
		clear(rawBytes)
		if err != nil {
			return MintedRuntimeSecretBundle{}, err
		}
		entry.ExpiresAt = expiresAt
		secrets = append(secrets, entry)
		sealedEntries = append(sealedEntries, sealedRuntimeSecretEntry{
			SecretRef: entry.SecretRef,
			Name:      entry.Name,
			Delivery:  entry.Delivery,
			Value:     entry.Value,
			Provider:  entry.Provider,
			LeaseID:   entry.LeaseID,
		})
	}
	ttl := req.LeaseTTL + handleLedgerTTLBuffer
	handleID, err := b.ledger.PutWithKey(ctx, aeadKeys[0], req.AttemptID, sealedRuntimeBundlePayload{
		ExpiresAt: expiresAt,
		Secrets:   sealedEntries,
	}, ttl)
	if err != nil {
		return MintedRuntimeSecretBundle{}, fmt.Errorf("auth: persist runtime secret handle: %w", err)
	}
	return MintedRuntimeSecretBundle{
		Secrets:   secrets,
		ExpiresAt: expiresAt,
		HandleID:  handleID,
	}, nil
}

// LoadRuntimeSecrets reloads and unseals an issued runtime secret bundle for
// idempotent replay during a live lease.
func (b *RuntimeSecretBroker) LoadRuntimeSecrets(ctx context.Context, attemptID, handleID string) (MintedRuntimeSecretBundle, error) {
	payload, err := b.ledger.Load(ctx, attemptID, handleID)
	if err != nil {
		return MintedRuntimeSecretBundle{}, err
	}
	if !payload.ExpiresAt.IsZero() && !b.now().Before(payload.ExpiresAt) {
		return MintedRuntimeSecretBundle{}, fmt.Errorf("%w: handle %q expired", ErrSecretNotFound, handleID)
	}
	out := make([]MintedRuntimeSecret, 0, len(payload.Secrets))
	for _, entry := range payload.Secrets {
		out = append(out, MintedRuntimeSecret{
			SecretRef: entry.SecretRef,
			Name:      entry.Name,
			Delivery:  entry.Delivery,
			Value:     entry.Value,
			ExpiresAt: payload.ExpiresAt,
			Provider:  entry.Provider,
			LeaseID:   entry.LeaseID,
		})
	}
	return MintedRuntimeSecretBundle{
		Secrets:   out,
		ExpiresAt: payload.ExpiresAt,
		HandleID:  handleID,
	}, nil
}

// RevokeRuntimeSecretHandle revokes one sealed runtime secret handle.
func (b *RuntimeSecretBroker) RevokeRuntimeSecretHandle(ctx context.Context, attemptID, handleID string) error {
	return b.ledger.RevokeHandle(ctx, attemptID, handleID, b.revokeRuntimePayloadLeases)
}

// RevokeRuntimeSecretsWithOutcome revokes all runtime secret handles for
// attemptID and distinguishes confirmed revocation, none issued, and failure.
func (b *RuntimeSecretBroker) RevokeRuntimeSecretsWithOutcome(ctx context.Context, attemptID string) (RevocationOutcome, error) {
	return b.ledger.RevokeAll(ctx, attemptID, b.revokeRuntimePayloadLeases)
}

func (b *RuntimeSecretBroker) revokeRuntimePayloadLeases(ctx context.Context, payload sealedRuntimeBundlePayload) error {
	if b.revokeLease == nil {
		return nil
	}
	var errs []error
	for _, entry := range payload.Secrets {
		if entry.LeaseID == "" {
			continue
		}
		if err := b.revokeLease(ctx, entry.Provider, entry.LeaseID); err != nil {
			errs = append(errs, fmt.Errorf("auth: revoke runtime lease %s: %w", entry.SecretRef, err))
		}
	}
	return errors.Join(errs...)
}
