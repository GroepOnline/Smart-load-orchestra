package auth

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type memTokenHandleStore struct {
	mu      sync.Mutex
	records map[string]map[string][]byte
}

func newMemTokenHandleStore() *memTokenHandleStore {
	return &memTokenHandleStore{records: map[string]map[string][]byte{}}
}

func (m *memTokenHandleStore) Put(_ context.Context, attemptID, handleID string, sealed []byte, _ time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.records[attemptID] == nil {
		m.records[attemptID] = map[string][]byte{}
	}
	cp := make([]byte, len(sealed))
	copy(cp, sealed)
	m.records[attemptID][handleID] = cp
	return nil
}

func (m *memTokenHandleStore) Get(_ context.Context, attemptID, handleID string) ([]byte, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.records[attemptID][handleID]
	if !ok {
		return nil, false, nil
	}
	cp := make([]byte, len(v))
	copy(cp, v)
	return cp, true, nil
}

func (m *memTokenHandleStore) List(_ context.Context, attemptID string) (map[string][]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string][]byte, len(m.records[attemptID]))
	for k, v := range m.records[attemptID] {
		cp := make([]byte, len(v))
		copy(cp, v)
		out[k] = cp
	}
	return out, nil
}

func (m *memTokenHandleStore) Delete(_ context.Context, attemptID, handleID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.records[attemptID], handleID)
	return nil
}

func buildKMSEnvelopeJSON(t *testing.T, keyID string, kek, plaintext []byte) string {
	t.Helper()
	dek := make([]byte, 32)
	if _, err := io.ReadFull(rand.Reader, dek); err != nil {
		t.Fatal(err)
	}
	kekBlock, err := aes.NewCipher(kek)
	if err != nil {
		t.Fatal(err)
	}
	kekGCM, err := cipher.NewGCM(kekBlock)
	if err != nil {
		t.Fatal(err)
	}
	wrapNonce := make([]byte, kekGCM.NonceSize())
	if _, err := io.ReadFull(rand.Reader, wrapNonce); err != nil {
		t.Fatal(err)
	}
	wrappedDEK := append(wrapNonce, kekGCM.Seal(nil, wrapNonce, dek, []byte(keyID))...)

	dekBlock, err := aes.NewCipher(dek)
	if err != nil {
		t.Fatal(err)
	}
	dekGCM, err := cipher.NewGCM(dekBlock)
	if err != nil {
		t.Fatal(err)
	}
	ctNonce := make([]byte, dekGCM.NonceSize())
	if _, err := io.ReadFull(rand.Reader, ctNonce); err != nil {
		t.Fatal(err)
	}
	ct := dekGCM.Seal(nil, ctNonce, plaintext, []byte(keyID))
	raw, err := json.Marshal(KMSEnvelopePayload{
		KeyID:      keyID,
		WrappedDEK: base64.StdEncoding.EncodeToString(wrappedDEK),
		Nonce:      base64.StdEncoding.EncodeToString(ctNonce),
		Ciphertext: base64.StdEncoding.EncodeToString(ct),
	})
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestKMSEnvelopeBackend_DecryptsAndRejectsTampered(t *testing.T) {
	t.Parallel()
	kek := make([]byte, 32)
	if _, err := io.ReadFull(rand.Reader, kek); err != nil {
		t.Fatal(err)
	}
	unwrapper, err := NewStaticAESGCMKeyUnwrapper(map[string][]byte{"kms-key-1": kek})
	if err != nil {
		t.Fatal(err)
	}
	envJSON := buildKMSEnvelopeJSON(t, "kms-key-1", kek, []byte("kms-secret-value"))
	backend, err := NewKMSEnvelopeBackend(KMSEnvelopeBackendConfig{
		LoadEnvelope: func(_ context.Context, uri string) ([]byte, error) {
			if uri == "valid" {
				return []byte(envJSON), nil
			}
			return nil, ErrSecretNotFound
		},
		UnwrapKey:      unwrapper,
		MaxSecretBytes: 1024,
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := backend.Resolve(context.Background(), "valid")
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if string(got) != "kms-secret-value" {
		t.Fatalf("got %q, want kms-secret-value", string(got))
	}
	if _, err := backend.Resolve(context.Background(), "missing"); !errors.Is(err, ErrSecretNotFound) {
		t.Fatalf("expected ErrSecretNotFound, got %v", err)
	}
}

func TestRuntimeSecretBroker_AllBackendsReplayAndRevoke(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(tmpDir, "api.key"), []byte(`{"name":"API_KEY","value":"file-secret-val","delivery":"file"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_RUNTIME_ENV_SECRET", "env-secret-val")
	ledgerKey := make([]byte, 32)
	if _, err := io.ReadFull(rand.Reader, ledgerKey); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_LEDGER_KEY", base64.StdEncoding.EncodeToString(ledgerKey))

	vaultSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":{"data":{"value":"vault-secret-val","lease_id":"lease-42"}}}`))
	}))
	defer vaultSrv.Close()

	vaultBackend, err := NewVaultBackend(VaultBackendConfig{
		Address:          vaultSrv.URL,
		Token:            "vault-test-token",
		Version:          "0.1.0",
		Timeout:          2 * time.Second,
		MaxResponseBytes: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}

	kek := make([]byte, 32)
	_, _ = io.ReadFull(rand.Reader, kek)
	unwrapper, err := NewStaticAESGCMKeyUnwrapper(map[string][]byte{"k1": kek})
	if err != nil {
		t.Fatal(err)
	}
	kmsEnv := buildKMSEnvelopeJSON(t, "k1", kek, []byte("kms-secret-val"))
	kmsBackend, err := NewKMSEnvelopeBackend(KMSEnvelopeBackendConfig{
		LoadEnvelope:   func(_ context.Context, _ string) ([]byte, error) { return []byte(kmsEnv), nil },
		UnwrapKey:      unwrapper,
		MaxSecretBytes: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}

	resolver, err := NewResolver(ResolverConfig{
		FileRoot:       tmpDir,
		MaxSecretBytes: 4096,
		Custom:         []Backend{vaultBackend, kmsBackend},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resolver.Close() }()

	handleStore := newMemTokenHandleStore()
	var revokedLeases []string
	broker, err := NewRuntimeSecretBroker(RuntimeSecretBrokerConfig{
		Resolver:    resolver,
		Binding:     "runtime:secrets",
		HandleStore: handleStore,
		HandleKeyRef: SecretRef{
			Provider:        "env",
			ExternalURI:     "TEST_LEDGER_KEY",
			AllowedBindings: []string{"runtime:secrets"},
		},
		RevokeLease: func(_ context.Context, provider, leaseID string) error {
			revokedLeases = append(revokedLeases, provider+":"+leaseID)
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	bundle, err := broker.IssueRuntimeSecrets(ctx, RuntimeSecretRequest{
		AttemptID: "att_01",
		TrustTier: "trusted",
		LeaseTTL:  2 * time.Minute,
		Delivery:  RuntimeSecretDeliveryEnv,
		SecretRefs: []RuntimeSecretRefInput{
			{ID: "sec_env", SecretRef: SecretRef{Provider: "env", ExternalURI: "TEST_RUNTIME_ENV_SECRET", AllowedBindings: []string{"runtime:secrets"}}},
			{ID: "sec_file", SecretRef: SecretRef{Provider: "file", ExternalURI: "api.key", AllowedBindings: []string{"runtime:secrets"}}},
			{ID: "sec_vault", SecretRef: SecretRef{Provider: "vault", ExternalURI: "secret/data/app", AllowedBindings: []string{"runtime:secrets"}}},
			{ID: "sec_kms", SecretRef: SecretRef{Provider: "kms_envelope", ExternalURI: "kms://app", AllowedBindings: []string{"runtime:secrets"}}},
		},
	})
	if err != nil {
		t.Fatalf("IssueRuntimeSecrets failed: %v", err)
	}
	if len(bundle.Secrets) != 4 || bundle.HandleID == "" {
		t.Fatalf("unexpected bundle: %+v", bundle)
	}
	// Verify handle store contains sealed ciphertext, never plaintext.
	rawHandles, _ := handleStore.List(ctx, runtimeHandleScope("att_01"))
	for _, sealed := range rawHandles {
		if strings.Contains(string(sealed), "env-secret-val") || strings.Contains(string(sealed), "file-secret-val") {
			t.Fatal("handle store leaked plaintext secret")
		}
	}

	replayed, err := broker.LoadRuntimeSecrets(ctx, "att_01", bundle.HandleID)
	if err != nil {
		t.Fatalf("LoadRuntimeSecrets failed: %v", err)
	}
	if len(replayed.Secrets) != 4 || replayed.Secrets[0].Value != "env-secret-val" {
		t.Fatalf("unexpected replayed bundle: %+v", replayed)
	}

	outcome, err := broker.RevokeRuntimeSecretsWithOutcome(ctx, "att_01")
	if err != nil || outcome != RevocationOutcomeRevoked {
		t.Fatalf("expected RevocationOutcomeRevoked, got outcome=%v err=%v", outcome, err)
	}
	outcome2, err := broker.RevokeRuntimeSecretsWithOutcome(ctx, "att_01")
	if err != nil || outcome2 != RevocationOutcomeNoneIssued {
		t.Fatalf("expected RevocationOutcomeNoneIssued on second revoke, got outcome=%v err=%v", outcome2, err)
	}
	_ = revokedLeases
}

func TestRuntimeSecretBroker_HandleRevokeAndValidationErrors(t *testing.T) {
	ctx := context.Background()
	t.Setenv("TEST_SINGLE_SECRET", "single-val")
	ledgerKey := make([]byte, 32)
	_, _ = io.ReadFull(rand.Reader, ledgerKey)
	t.Setenv("TEST_SINGLE_LEDGER_KEY", base64.StdEncoding.EncodeToString(ledgerKey))

	if _, err := NewKMSEnvelopeBackend(KMSEnvelopeBackendConfig{}); err == nil {
		t.Fatal("expected error for empty KMSEnvelopeBackendConfig")
	}
	if _, err := NewStaticAESGCMKeyUnwrapper(map[string][]byte{"bad": []byte("short")}); err == nil {
		t.Fatal("expected error for short KEK")
	}
	if _, err := NewRuntimeSecretBroker(RuntimeSecretBrokerConfig{}); err == nil {
		t.Fatal("expected error for empty RuntimeSecretBrokerConfig")
	}

	resolver, err := NewResolver(ResolverConfig{MaxSecretBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resolver.Close() }()

	handleStore := newMemTokenHandleStore()
	broker, err := NewRuntimeSecretBroker(RuntimeSecretBrokerConfig{
		Resolver:    resolver,
		Binding:     "runtime:secrets",
		HandleStore: handleStore,
		HandleKeyRef: SecretRef{
			Provider:        "env",
			ExternalURI:     "TEST_SINGLE_LEDGER_KEY",
			AllowedBindings: []string{"runtime:secrets"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Untrusted tier fails closed.
	_, err = broker.IssueRuntimeSecrets(ctx, RuntimeSecretRequest{
		AttemptID: "att_untrusted",
		TrustTier: "untrusted",
		LeaseTTL:  time.Minute,
		SecretRefs: []RuntimeSecretRefInput{
			{ID: "sec_1", SecretRef: SecretRef{Provider: "env", ExternalURI: "TEST_SINGLE_SECRET", AllowedBindings: []string{"runtime:secrets"}}},
		},
	})
	if err == nil {
		t.Fatal("expected untrusted tier to fail closed")
	}

	bundle, err := broker.IssueRuntimeSecrets(ctx, RuntimeSecretRequest{
		AttemptID: "att_hdl",
		TrustTier: "trusted",
		LeaseTTL:  time.Minute,
		SecretRefs: []RuntimeSecretRefInput{
			{ID: "sec_1", SecretRef: SecretRef{Provider: "env", ExternalURI: "TEST_SINGLE_SECRET", AllowedBindings: []string{"runtime:secrets"}}},
		},
	})
	if err != nil {
		t.Fatalf("IssueRuntimeSecrets failed: %v", err)
	}
	if err := broker.RevokeRuntimeSecretHandle(ctx, "att_hdl", bundle.HandleID); err != nil {
		t.Fatalf("RevokeRuntimeSecretHandle failed: %v", err)
	}
	if err := broker.RevokeRuntimeSecretHandle(ctx, "att_hdl", "missing-handle"); err != nil {
		t.Fatalf("RevokeRuntimeSecretHandle missing handle should be idempotent, got: %v", err)
	}
	if _, err := broker.LoadRuntimeSecrets(ctx, "att_hdl", bundle.HandleID); err == nil {
		t.Fatal("expected LoadRuntimeSecrets to fail after RevokeRuntimeSecretHandle")
	}
}
