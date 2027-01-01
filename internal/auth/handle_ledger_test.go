package auth

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

type testLedgerPayload struct {
	Value string `json:"value"`
}

func sealTokenHandle(key []byte, attemptID string, payload sealedHandlePayload) ([]byte, error) {
	return sealHandlePayload(key, attemptID, payload)
}

func openTokenHandle(key []byte, attemptID string, sealed []byte) (sealedHandlePayload, error) {
	return openHandlePayload(key, attemptID, sealed, validateSealedTokenPayload)
}

func runtimeHandleScope(attemptID string) string {
	return runtimeHandleScopePrefix + attemptID
}

func ledgerRetainedKeyCount[T any](l *HandleLedger[T]) int {
	l.keyMu.RLock()
	defer l.keyMu.RUnlock()
	return len(l.retainedHandleKeys)
}

func TestHandleLedgerValidationAndEphemeralBootstrap(t *testing.T) {
	ctx := context.Background()
	resolver, err := NewResolver(ResolverConfig{})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := NewHandleLedger(HandleLedgerConfig[testLedgerPayload]{
		Resolver:    resolver,
		HandleStore: NewMemoryTokenHandleStore(),
	}); !errors.Is(err, ErrInvalidSecretRef) {
		t.Fatalf("injected store without HandleKeyRef err=%v, want ErrInvalidSecretRef", err)
	}
	if _, err := NewHandleLedger(HandleLedgerConfig[testLedgerPayload]{
		Resolver:     resolver,
		HandleKeyRef: SecretRef{Provider: "env"},
	}); !errors.Is(err, ErrInvalidSecretRef) {
		t.Fatalf("partial HandleKeyRef err=%v, want ErrInvalidSecretRef", err)
	}
	if _, err := NewHandleLedger(HandleLedgerConfig[testLedgerPayload]{
		Resolver:              resolver,
		PreviousHandleKeyRefs: []SecretRef{{Provider: "env"}},
	}); !errors.Is(err, ErrInvalidSecretRef) {
		t.Fatalf("partial PreviousHandleKeyRefs err=%v, want ErrInvalidSecretRef", err)
	}
	if _, err := NewHandleLedger(HandleLedgerConfig[testLedgerPayload]{
		HandleKeyRef: SecretRef{Provider: "env", ExternalURI: "KEY"},
	}); !errors.Is(err, ErrInvalidSecretRef) {
		t.Fatalf("HandleKeyRef without Resolver err=%v, want ErrInvalidSecretRef", err)
	}

	ledger, err := NewHandleLedger(HandleLedgerConfig[testLedgerPayload]{
		ScopePrefix: "custom:",
	})
	if err != nil {
		t.Fatalf("NewHandleLedger ephemeral bootstrap: %v", err)
	}
	if err := ledger.ValidateKeys(ctx); err != nil {
		t.Fatalf("ValidateKeys ephemeral: %v", err)
	}
	hdlID, err := ledger.Put(ctx, "att_1", testLedgerPayload{Value: "secret-val"}, time.Minute)
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := ledger.Load(ctx, "att_1", hdlID)
	if err != nil || got.Value != "secret-val" {
		t.Fatalf("Load=(%+v,%v), want secret-val", got, err)
	}
	if err := ledger.RevokeHandle(ctx, "att_1", hdlID, nil); err != nil {
		t.Fatalf("RevokeHandle: %v", err)
	}
	if _, err := ledger.Load(ctx, "att_1", hdlID); !errors.Is(err, ErrSecretNotFound) {
		t.Fatalf("Load after RevokeHandle err=%v, want ErrSecretNotFound", err)
	}
}

func TestHandleLedgerDeterministicSortedRevocationAndPartialFailure(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryTokenHandleStore()
	ledger, err := NewHandleLedger(HandleLedgerConfig[testLedgerPayload]{
		HandleStore: store,
		HandleKeyRef: SecretRef{
			Provider:        "env",
			ExternalURI:     "LEDGER_KEY",
			AllowedBindings: []string{"test"},
		},
		DefaultBinding: "test",
		Resolver: func() *Resolver {
			r, err := NewResolver(ResolverConfig{
				Custom: []Backend{BackendFunc{
					Name: "env",
					Fn: func(_ context.Context, _ string) ([]byte, error) {
						return []byte(strings.Repeat("1a", 32)), nil
					},
				}},
			})
			if err != nil {
				t.Fatal(err)
			}
			return r
		}(),
	})
	if err != nil {
		t.Fatal(err)
	}

	keys, err := ledger.ResolveKeys(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"hdl_c", "hdl_a", "hdl_b"} {
		sealed, err := sealHandlePayload(keys[0], "att_sort", testLedgerPayload{Value: id})
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put(ctx, "att_sort", id, sealed, time.Minute); err != nil {
			t.Fatal(err)
		}
	}

	var visited []string
	errUpstreamRevoke := errors.New("upstream revoke error")
	outcome, err := ledger.RevokeAll(ctx, "att_sort", func(_ context.Context, p testLedgerPayload) error {
		visited = append(visited, p.Value)
		if p.Value == "hdl_b" {
			return errUpstreamRevoke
		}
		return nil
	})
	if outcome != RevocationOutcomeFailed || !errors.Is(err, errUpstreamRevoke) {
		t.Fatalf("RevokeAll=(%q,%v), want (failed,errUpstreamRevoke)", outcome, err)
	}
	if !slices.Equal(visited, []string{"hdl_a", "hdl_b", "hdl_c"}) {
		t.Fatalf("revocation order=%v, want [hdl_a hdl_b hdl_c]", visited)
	}
	remaining, err := store.List(ctx, "att_sort")
	if err != nil || len(remaining) != 1 || remaining["hdl_b"] == nil {
		t.Fatalf("remaining=%v err=%v, want only hdl_b retained", remaining, err)
	}
}

func TestRuntimeSecretBrokerLiveKeyRotationAndTTLPruning(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	curTime := now
	clock := func() time.Time { return curTime }

	makeHexKey := func(b byte) string {
		return hex.EncodeToString(bytes.Repeat([]byte{b}, 32))
	}
	var keyMu sync.Mutex
	activeKey := makeHexKey(1)

	resolver, err := NewResolver(ResolverConfig{
		Custom: []Backend{BackendFunc{
			Name: "vault",
			Fn: func(_ context.Context, uri string) ([]byte, error) {
				switch uri {
				case "secret/data/runtime-ledger-key":
					keyMu.Lock()
					defer keyMu.Unlock()
					return []byte(activeKey), nil
				case "secret/data/app-secret":
					return []byte(`{"name":"APP_TOKEN","value":"runtime-rotated-val","lease_id":"lease-rot-1"}`), nil
				default:
					return nil, ErrSecretNotFound
				}
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	var revokedLeases []string
	broker, err := NewRuntimeSecretBroker(RuntimeSecretBrokerConfig{
		Resolver:    resolver,
		Binding:     "runtime:secrets",
		Clock:       clock,
		HandleStore: NewMemoryTokenHandleStoreWithClock(clock),
		HandleKeyRef: SecretRef{
			Provider:        "vault",
			ExternalURI:     "secret/data/runtime-ledger-key",
			AllowedBindings: []string{"runtime:secrets"},
		},
		RevokeLease: func(_ context.Context, provider, leaseID string) error {
			revokedLeases = append(revokedLeases, provider+":"+leaseID)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewRuntimeSecretBroker: %v", err)
	}

	bundle1, err := broker.IssueRuntimeSecrets(ctx, RuntimeSecretRequest{
		AttemptID: "att_rt_rot",
		TrustTier: "trusted",
		LeaseTTL:  30 * time.Minute,
		Delivery:  RuntimeSecretDeliveryEnv,
		SecretRefs: []RuntimeSecretRefInput{{
			ID: "sec_app",
			SecretRef: SecretRef{
				Provider:        "vault",
				ExternalURI:     "secret/data/app-secret",
				AllowedBindings: []string{"runtime:secrets"},
			},
		}},
	})
	if err != nil {
		t.Fatalf("IssueRuntimeSecrets under key 1: %v", err)
	}

	// Rotate primary key in-place multiple times within retention TTL.
	for i := byte(2); i <= 6; i++ {
		curTime = curTime.Add(time.Minute)
		keyMu.Lock()
		activeKey = makeHexKey(i)
		keyMu.Unlock()
		if err := broker.ValidateHandleKey(ctx); err != nil {
			t.Fatalf("ValidateHandleKey rotation %d: %v", i, err)
		}
	}

	// In-flight runtime secret handle sealed under key 1 must remain decryptable and revocable.
	replayed, err := broker.LoadRuntimeSecrets(ctx, "att_rt_rot", bundle1.HandleID)
	if err != nil || len(replayed.Secrets) != 1 || replayed.Secrets[0].Value != "runtime-rotated-val" {
		t.Fatalf("LoadRuntimeSecrets after live rotation=(%+v,%v), want runtime-rotated-val", replayed, err)
	}
	outcome, err := broker.RevokeRuntimeSecretsWithOutcome(ctx, "att_rt_rot")
	if err != nil || outcome != RevocationOutcomeRevoked {
		t.Fatalf("RevokeRuntimeSecretsWithOutcome after live rotation=(%q,%v), want (revoked,nil)", outcome, err)
	}
	if !slices.Equal(revokedLeases, []string{"vault:lease-rot-1"}) {
		t.Fatalf("revokedLeases=%v, want [vault:lease-rot-1]", revokedLeases)
	}

	// Advancing past handleKeyRetentionTTL prunes expired keys on next resolution.
	curTime = curTime.Add(handleKeyRetentionTTL + time.Minute)
	keyMu.Lock()
	activeKey = makeHexKey(99)
	keyMu.Unlock()
	if err := broker.ValidateHandleKey(ctx); err != nil {
		t.Fatalf("ValidateHandleKey after TTL expiry: %v", err)
	}
	if got := ledgerRetainedKeyCount(broker.ledger); got != 1 {
		t.Fatalf("retainedKeyCount=%d after TTL expiry, want 1", got)
	}
}

func sealLegacyAESGCM(t *testing.T, key []byte, aad string, payload any) []byte {
	t.Helper()
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		t.Fatal(err)
	}
	plain, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	return gcm.Seal(nonce, nonce, plain, []byte(aad))
}

func TestHandleLedgerByteLevelPayloadCompatibility(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	rawKey := bytes.Repeat([]byte{0x42}, 32)
	hexKey := hex.EncodeToString(rawKey)

	resolver, err := NewResolver(ResolverConfig{
		Custom: []Backend{BackendFunc{
			Name: "env",
			Fn: func(_ context.Context, uri string) ([]byte, error) {
				if uri == "COMPAT_KEY" {
					return []byte(hexKey), nil
				}
				return nil, ErrSecretNotFound
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	store := NewMemoryTokenHandleStoreWithClock(clock)
	keyRef := SecretRef{Provider: "env", ExternalURI: "COMPAT_KEY", AllowedBindings: []string{"compat"}}

	// 1. Pre-refactor checkout token handle payload (AAD = attemptID).
	legacyTokenSealed := sealLegacyAESGCM(t, rawKey, "att_compat_tok", map[string]any{
		"token":      "legacy_gh_tok_123",
		"expires_at": now.Add(10 * time.Minute),
	})
	if err := store.Put(ctx, "att_compat_tok", "hdl_legacy_tok", legacyTokenSealed, time.Hour); err != nil {
		t.Fatal(err)
	}

	var revokedTok string
	ghSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete && r.URL.Path == "/installation/token" {
			revokedTok = strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer ghSrv.Close()

	ghBroker, err := NewGitHubAppBroker(GitHubAppBrokerConfig{
		Resolver:         resolver,
		APIBaseURL:       ghSrv.URL,
		Binding:          "compat",
		Version:          "test",
		Timeout:          time.Second,
		MaxResponseBytes: 4096,
		Clock:            clock,
		HandleStore:      store,
		HandleKeyRef:     keyRef,
	})
	if err != nil {
		t.Fatal(err)
	}
	gotTok, err := ghBroker.LoadAttemptToken(ctx, "att_compat_tok", "hdl_legacy_tok")
	if err != nil || gotTok != "legacy_gh_tok_123" {
		t.Fatalf("LoadAttemptToken legacy=(%q,%v), want legacy_gh_tok_123", gotTok, err)
	}
	outcome, err := ghBroker.RevokeAttemptTokenWithOutcome(ctx, "att_compat_tok")
	if err != nil || outcome != RevocationOutcomeRevoked || revokedTok != "legacy_gh_tok_123" {
		t.Fatalf("RevokeAttemptTokenWithOutcome legacy=(%q,%v,revoked=%q)", outcome, err, revokedTok)
	}

	// 2. Pre-refactor runtime secret bundle payload (AAD = "runtime-secrets:" + attemptID).
	legacyRuntimeSealed := sealLegacyAESGCM(t, rawKey, "runtime-secrets:att_compat_rt", map[string]any{
		"expires_at": now.Add(10 * time.Minute),
		"secrets": []map[string]any{{
			"secret_ref": "sec_1",
			"name":       "API_KEY",
			"delivery":   "file",
			"value":      "legacy_runtime_val",
			"provider":   "vault",
			"lease_id":   "lease_legacy_1",
		}},
	})
	if err := store.Put(ctx, "runtime-secrets:att_compat_rt", "hdl_legacy_rt", legacyRuntimeSealed, time.Hour); err != nil {
		t.Fatal(err)
	}

	var revokedLease string
	rtBroker, err := NewRuntimeSecretBroker(RuntimeSecretBrokerConfig{
		Resolver:     resolver,
		Binding:      "compat",
		Clock:        clock,
		HandleStore:  store,
		HandleKeyRef: keyRef,
		RevokeLease: func(_ context.Context, provider, leaseID string) error {
			revokedLease = provider + ":" + leaseID
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	gotBundle, err := rtBroker.LoadRuntimeSecrets(ctx, "att_compat_rt", "hdl_legacy_rt")
	if err != nil || len(gotBundle.Secrets) != 1 || gotBundle.Secrets[0].Value != "legacy_runtime_val" {
		t.Fatalf("LoadRuntimeSecrets legacy=(%+v,%v), want legacy_runtime_val", gotBundle, err)
	}
	outcome, err = rtBroker.RevokeRuntimeSecretsWithOutcome(ctx, "att_compat_rt")
	if err != nil || outcome != RevocationOutcomeRevoked || revokedLease != "vault:lease_legacy_1" {
		t.Fatalf("RevokeRuntimeSecretsWithOutcome legacy=(%q,%v,lease=%q)", outcome, err, revokedLease)
	}
}

func TestOpenHandlePayloadWithKeysPreservesValidationError(t *testing.T) {
	key1 := bytes.Repeat([]byte{0x11}, 32)
	key2 := bytes.Repeat([]byte{0x22}, 32)
	sealed, err := sealHandlePayload(key1, "scope:att_1", testLedgerPayload{Value: "bad"})
	if err != nil {
		t.Fatalf("sealHandlePayload: %v", err)
	}

	errPayloadInvalid := errors.New("payload failed validation")
	validateCalls := 0
	_, err = openHandlePayloadWithKeys([][]byte{key1, key2}, "scope:att_1", sealed, func(testLedgerPayload) error {
		validateCalls++
		return errPayloadInvalid
	})
	if !errors.Is(err, errPayloadInvalid) {
		t.Fatalf("openHandlePayloadWithKeys err=%v, want %v", err, errPayloadInvalid)
	}
	if validateCalls != 1 {
		t.Fatalf("validate calls=%d, want 1", validateCalls)
	}
}
