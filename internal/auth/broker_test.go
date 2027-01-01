package auth

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func generateTestRSAKeyPEM(t *testing.T) (*rsa.PrivateKey, string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(key),
	})
	return key, string(pemBytes)
}

func TestVaultBackendResolveKV2AndKV1(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Vault-Token") != "vault-root-secret" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if !strings.HasPrefix(r.Header.Get("User-Agent"), "chefgroep-exec-server/") {
			t.Errorf("missing ChefGroep User-Agent: %q", r.Header.Get("User-Agent"))
		}
		switch r.URL.Path {
		case "/v1/secret/data/github-app":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"data": map[string]any{"app_id": "42", "installation_id": "99"},
				},
			})
		case "/v1/secret/scalar":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{"value": "scalar-secret"},
			})
		case "/v1/secret/missing":
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	vb, err := NewVaultBackend(VaultBackendConfig{
		Address:          srv.URL,
		Token:            "vault-root-secret",
		Version:          "test",
		Timeout:          time.Second,
		MaxResponseBytes: 4096,
	})
	if err != nil {
		t.Fatalf("NewVaultBackend: %v", err)
	}
	if vb.Provider() != "vault" {
		t.Fatalf("provider=%q", vb.Provider())
	}
	raw, err := vb.Resolve(context.Background(), "secret/data/github-app")
	if err != nil {
		t.Fatalf("Resolve kv2: %v", err)
	}
	if !strings.Contains(string(raw), `"app_id":"42"`) {
		t.Fatalf("unexpected kv2 payload: %s", string(raw))
	}
	scalar, err := vb.Resolve(context.Background(), "/secret/scalar")
	if err != nil || string(scalar) != "scalar-secret" {
		t.Fatalf("Resolve scalar: %q err=%v", string(scalar), err)
	}
	if _, err := vb.Resolve(context.Background(), "secret/missing"); !errors.Is(err, ErrSecretNotFound) {
		t.Fatalf("missing secret err=%v, want ErrSecretNotFound", err)
	}
	if _, err := vb.Resolve(context.Background(), "../escape"); !errors.Is(err, ErrInvalidSecretRef) {
		t.Fatalf("traversal err=%v, want ErrInvalidSecretRef", err)
	}
}

func TestVaultBackendValidation(t *testing.T) {
	if _, err := NewVaultBackend(VaultBackendConfig{}); err == nil {
		t.Fatal("expected error for empty config")
	}
	if _, err := NewVaultBackend(VaultBackendConfig{Address: "https://vault.local", Token: "t", Timeout: time.Second, MaxResponseBytes: 10}); err == nil {
		t.Fatal("expected error for missing version")
	}
}

func TestGitHubAppBrokerIssueAndRevoke(t *testing.T) {
	key, keyPEM := generateTestRSAKeyPEM(t)
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	var mintCalls, revokeCalls atomic.Int32
	var gotRepo string

	githubSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("User-Agent"), "chefgroep-exec-server/") {
			t.Errorf("unexpected User-Agent: %q", r.Header.Get("User-Agent"))
		}
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/app/installations/777/access_tokens":
			mintCalls.Add(1)
			authz := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			parsed, err := jwt.Parse(authz, func(_ *jwt.Token) (any, error) { return &key.PublicKey, nil }, jwt.WithTimeFunc(func() time.Time { return now }))
			if err != nil || !parsed.Valid {
				t.Errorf("invalid app JWT: %v", err)
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			var reqBody struct {
				Repositories []string          `json:"repositories"`
				Permissions  map[string]string `json:"permissions"`
			}
			if err := json.NewDecoder(r.Body).Decode(&reqBody); err != nil {
				t.Errorf("decode mint request: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if len(reqBody.Repositories) != 1 || reqBody.Permissions["contents"] != "read" {
				t.Errorf("unexpected mint scope: %+v", reqBody)
				w.WriteHeader(http.StatusUnprocessableEntity)
				return
			}
			gotRepo = reqBody.Repositories[0]
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":      "test_ephemeral_attempt_token",
				"expires_at": now.Add(time.Hour).Format(time.RFC3339),
			})
		case r.Method == http.MethodDelete && r.URL.Path == "/installation/token":
			if r.Header.Get("Authorization") != "Bearer test_ephemeral_attempt_token" {
				t.Errorf("unexpected revoke auth header: %q", r.Header.Get("Authorization"))
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			revokeCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer githubSrv.Close()

	secretJSON, _ := json.Marshal(map[string]string{
		"app_id":          "12345",
		"installation_id": "777",
		"private_key_pem": keyPEM,
	})
	resolver, err := NewResolver(ResolverConfig{
		Custom: []Backend{BackendFunc{
			Name: "vault",
			Fn: func(_ context.Context, uri string) ([]byte, error) {
				switch uri {
				case "secret/data/gh":
					return secretJSON, nil
				case "secret/data/ledger-key":
					return []byte("0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20"), nil
				default:
					return nil, ErrSecretNotFound
				}
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	handleStore := NewMemoryTokenHandleStore()
	broker, err := NewGitHubAppBroker(GitHubAppBrokerConfig{
		Resolver:         resolver,
		APIBaseURL:       githubSrv.URL,
		Binding:          "attempt_git",
		Version:          "test",
		Timeout:          time.Second,
		MaxResponseBytes: 4096,
		Clock:            func() time.Time { return now },
		HandleStore:      handleStore,
		HandleKeyRef: SecretRef{
			Provider:        "vault",
			ExternalURI:     "secret/data/ledger-key",
			AllowedBindings: []string{"attempt_git"},
		},
	})
	if err != nil {
		t.Fatalf("NewGitHubAppBroker: %v", err)
	}

	// Denied binding must fail closed.
	_, err = broker.IssueAttemptToken(context.Background(), AttemptCredentialRequest{
		AttemptID:   "att_01",
		Repository:  "GroepOnline/private-repo",
		SecretRefID: "sec_01",
		SecretRef:   SecretRef{Provider: "vault", ExternalURI: "secret/data/gh", AllowedBindings: []string{"webhook"}},
		LeaseTTL:    2 * time.Minute,
	})
	if !errors.Is(err, ErrSecretBindingDenied) {
		t.Fatalf("denied binding err=%v, want ErrSecretBindingDenied", err)
	}

	// Authorized binding mints a single-repo, lease-bounded token.
	cred, err := broker.IssueAttemptToken(context.Background(), AttemptCredentialRequest{
		AttemptID:   "att_01",
		Repository:  "GroepOnline/private-repo",
		SecretRefID: "sec_01",
		SecretRef:   SecretRef{Provider: "vault", ExternalURI: "secret/data/gh", AllowedBindings: []string{"attempt_git"}},
		LeaseTTL:    2 * time.Minute,
	})
	if err != nil {
		t.Fatalf("IssueAttemptToken: %v", err)
	}
	if cred.Token != "test_ephemeral_attempt_token" || cred.SecretRef != "sec_01" {
		t.Fatalf("unexpected cred: %+v", cred)
	}
	if strings.Contains(cred.Token, "BEGIN RSA PRIVATE KEY") {
		t.Fatal("broker leaked raw private key")
	}
	if gotRepo != "private-repo" {
		t.Fatalf("repo=%q, want private-repo", gotRepo)
	}
	if !cred.ExpiresAt.Equal(now.Add(2 * time.Minute)) {
		t.Fatalf("expires_at=%v, want lease-bounded %v", cred.ExpiresAt, now.Add(2*time.Minute))
	}
	if mintCalls.Load() != 1 {
		t.Fatalf("mintCalls=%d, want 1", mintCalls.Load())
	}

	if cred.HandleID == "" {
		t.Fatal("expected non-empty HandleID")
	}
	// Sealed bytes in store must not contain plaintext token.
	stored, err := handleStore.List(context.Background(), "att_01")
	if err != nil || len(stored) != 1 {
		t.Fatalf("handleStore.List=%v err=%v", stored, err)
	}
	if bytes.Contains(stored[cred.HandleID], []byte(cred.Token)) {
		t.Fatal("plaintext token leaked into handle store")
	}
	// LoadAttemptToken decrypts the handle in memory.
	loadedTok, err := broker.LoadAttemptToken(context.Background(), "att_01", cred.HandleID)
	if err != nil || loadedTok != cred.Token {
		t.Fatalf("LoadAttemptToken=%q err=%v, want %q", loadedTok, err, cred.Token)
	}

	// Revoke revokes the minted token and reports none_issued on repeat calls.
	outcome, err := broker.RevokeAttemptTokenWithOutcome(context.Background(), "att_01")
	if err != nil || outcome != RevocationOutcomeRevoked {
		t.Fatalf("RevokeAttemptTokenWithOutcome=(%q,%v), want (revoked,nil)", outcome, err)
	}
	outcome, err = broker.RevokeAttemptTokenWithOutcome(context.Background(), "att_01")
	if err != nil || outcome != RevocationOutcomeNoneIssued {
		t.Fatalf("second RevokeAttemptTokenWithOutcome=(%q,%v), want (none_issued,nil)", outcome, err)
	}
	if revokeCalls.Load() != 1 {
		t.Fatalf("revokeCalls=%d, want 1", revokeCalls.Load())
	}
}

func TestGitHubAppBrokerMultiMintMultiReplicaAndFailureRetention(t *testing.T) {
	_, keyPEM := generateTestRSAKeyPEM(t)
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	mintSeq := 0
	revokedTokens := map[string]int{}
	failToken := ""

	githubSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/app/installations/777/access_tokens":
			mu.Lock()
			mintSeq++
			tok := "ephemeral_tok_" + string(rune('a'+mintSeq-1))
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":      tok,
				"expires_at": now.Add(time.Hour).Format(time.RFC3339),
			})
		case r.Method == http.MethodDelete && r.URL.Path == "/installation/token":
			tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			mu.Lock()
			shouldFail := tok == failToken
			if !shouldFail {
				revokedTokens[tok]++
			}
			mu.Unlock()
			if shouldFail {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer githubSrv.Close()

	secretJSON, _ := json.Marshal(map[string]string{
		"app_id":          "12345",
		"installation_id": "777",
		"private_key_pem": keyPEM,
	})
	rawKey := make([]byte, 32)
	for i := range rawKey {
		rawKey[i] = byte(i + 1)
	}
	b64Key := base64.StdEncoding.EncodeToString(rawKey)
	resolver, err := NewResolver(ResolverConfig{
		Custom: []Backend{BackendFunc{
			Name: "vault",
			Fn: func(_ context.Context, uri string) ([]byte, error) {
				switch uri {
				case "secret/data/gh":
					return secretJSON, nil
				case "secret/data/ledger-key":
					return []byte(b64Key), nil
				default:
					return nil, ErrSecretNotFound
				}
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	sharedStore := NewMemoryTokenHandleStore()
	makeBroker := func() *GitHubAppBroker {
		b, err := NewGitHubAppBroker(GitHubAppBrokerConfig{
			Resolver:         resolver,
			APIBaseURL:       githubSrv.URL,
			Binding:          "attempt_git",
			Version:          "test",
			Timeout:          time.Second,
			MaxResponseBytes: 4096,
			Clock:            func() time.Time { return now },
			HandleStore:      sharedStore,
			HandleKeyRef: SecretRef{
				Provider:        "vault",
				ExternalURI:     "secret/data/ledger-key",
				AllowedBindings: []string{"attempt_git"},
			},
		})
		if err != nil {
			t.Fatalf("NewGitHubAppBroker: %v", err)
		}
		return b
	}

	brokerA := makeBroker()
	brokerB := makeBroker()

	req := AttemptCredentialRequest{
		AttemptID:   "att_multi",
		Repository:  "GroepOnline/private-repo",
		SecretRefID: "sec_01",
		SecretRef:   SecretRef{Provider: "vault", ExternalURI: "secret/data/gh", AllowedBindings: []string{"attempt_git"}},
		LeaseTTL:    2 * time.Minute,
	}
	cred1, err := brokerA.IssueAttemptToken(context.Background(), req)
	if err != nil {
		t.Fatalf("mint 1: %v", err)
	}
	cred2, err := brokerA.IssueAttemptToken(context.Background(), req)
	if err != nil {
		t.Fatalf("mint 2: %v", err)
	}
	if cred1.Token == cred2.Token || cred1.HandleID == cred2.HandleID {
		t.Fatalf("expected distinct tokens/handles: %+v vs %+v", cred1, cred2)
	}

	// Inject 500 failure on cred2; brokerB (different replica) must revoke cred1,
	// delete cred1 from sharedStore, retain cred2, and return RevocationOutcomeFailed.
	mu.Lock()
	failToken = cred2.Token
	mu.Unlock()

	outcome, err := brokerB.RevokeAttemptTokenWithOutcome(context.Background(), "att_multi")
	if err == nil || outcome != RevocationOutcomeFailed {
		t.Fatalf("partial failure RevokeAttemptTokenWithOutcome=(%q,%v), want (failed,non-nil)", outcome, err)
	}
	remaining, err := sharedStore.List(context.Background(), "att_multi")
	if err != nil || len(remaining) != 1 || remaining[cred2.HandleID] == nil {
		t.Fatalf("expected only failed handle %s retained, got %v err=%v", cred2.HandleID, remaining, err)
	}

	// Clearing the failure allows retry to revoke cred2 and clear the ledger.
	mu.Lock()
	failToken = ""
	mu.Unlock()
	outcome, err = brokerB.RevokeAttemptTokenWithOutcome(context.Background(), "att_multi")
	if err != nil || outcome != RevocationOutcomeRevoked {
		t.Fatalf("retry RevokeAttemptTokenWithOutcome=(%q,%v), want (revoked,nil)", outcome, err)
	}
	remaining, err = sharedStore.List(context.Background(), "att_multi")
	if err != nil || len(remaining) != 0 {
		t.Fatalf("expected empty ledger after retry, got %v err=%v", remaining, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if revokedTokens[cred1.Token] != 1 || revokedTokens[cred2.Token] != 1 {
		t.Fatalf("revokedTokens=%v, want both tokens revoked once", revokedTokens)
	}
}

func TestHandleSealingAADAndKeyParsing(t *testing.T) {
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(0xA0 + i)
	}
	if _, err := parseAEADKey([]byte("too-short")); err == nil {
		t.Fatal("expected error for short key")
	}
	if parsed, err := parseAEADKey(key); err != nil || !bytes.Equal(parsed, key) {
		t.Fatalf("raw key parse=%v err=%v", parsed, err)
	}
	sealed, err := sealTokenHandle(key, "att_aad_1", sealedHandlePayload{
		Token:     "secret_token_value",
		ExpiresAt: time.Unix(1700000000, 0).UTC(),
	})
	if err != nil {
		t.Fatalf("sealTokenHandle: %v", err)
	}
	if bytes.Contains(sealed, []byte("secret_token_value")) {
		t.Fatal("sealed payload contains plaintext token")
	}
	if _, err := openTokenHandle(key, "att_aad_2", sealed); err == nil {
		t.Fatal("expected AAD mismatch to fail decryption")
	}
	opened, err := openTokenHandle(key, "att_aad_1", sealed)
	if err != nil || opened.Token != "secret_token_value" {
		t.Fatalf("openTokenHandle=%+v err=%v", opened, err)
	}
	// Handle ledger TTL caps at 1h + 5m even if upstream returns 24h.
	now := time.Unix(1700000000, 0).UTC()
	if ttl := handleLedgerTTL(now, now.Add(24*time.Hour)); ttl != time.Hour+5*time.Minute {
		t.Fatalf("handleLedgerTTL(24h)=%v, want 1h5m", ttl)
	}
}

type failingPutHandleStore struct {
	TokenHandleStore
	putFn func(ctx context.Context, attemptID, handleID string, sealed []byte, ttl time.Duration) error
}

func (f failingPutHandleStore) Put(ctx context.Context, attemptID, handleID string, sealed []byte, ttl time.Duration) error {
	return f.putFn(ctx, attemptID, handleID, sealed, ttl)
}

func TestGitHubAppBrokerCompensatingRevokeUsesUncancelledContext(t *testing.T) {
	_, keyPEM := generateTestRSAKeyPEM(t)
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	const mintedToken = "test_ephemeral_token_cancel_case"
	var revokeCalls atomic.Int32

	githubSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/app/installations/777/access_tokens":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":      mintedToken,
				"expires_at": now.Add(time.Hour).Format(time.RFC3339),
			})
		case r.Method == http.MethodDelete && r.URL.Path == "/installation/token":
			if r.Header.Get("Authorization") != "Bearer "+mintedToken {
				t.Errorf("unexpected revoke auth header: %q", r.Header.Get("Authorization"))
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			revokeCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer githubSrv.Close()

	secretJSON, _ := json.Marshal(map[string]string{
		"app_id":          "12345",
		"installation_id": "777",
		"private_key_pem": keyPEM,
	})
	resolver, err := NewResolver(ResolverConfig{
		Custom: []Backend{BackendFunc{
			Name: "vault",
			Fn: func(_ context.Context, uri string) ([]byte, error) {
				switch uri {
				case "secret/data/gh":
					return secretJSON, nil
				case "secret/data/ledger-key":
					return []byte("0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20"), nil
				default:
					return nil, ErrSecretNotFound
				}
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	reqCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := failingPutHandleStore{
		TokenHandleStore: NewMemoryTokenHandleStore(),
		putFn: func(ctx context.Context, _, _ string, _ []byte, _ time.Duration) error {
			cancel()
			return ctx.Err()
		},
	}
	broker, err := NewGitHubAppBroker(GitHubAppBrokerConfig{
		Resolver:         resolver,
		APIBaseURL:       githubSrv.URL,
		Binding:          "attempt_git",
		Version:          "test",
		Timeout:          time.Second,
		MaxResponseBytes: 4096,
		Clock:            func() time.Time { return now },
		HandleStore:      store,
		HandleKeyRef: SecretRef{
			Provider:        "vault",
			ExternalURI:     "secret/data/ledger-key",
			AllowedBindings: []string{"attempt_git"},
		},
	})
	if err != nil {
		t.Fatalf("NewGitHubAppBroker: %v", err)
	}

	_, err = broker.IssueAttemptToken(reqCtx, AttemptCredentialRequest{
		AttemptID:   "att_cancel",
		Repository:  "GroepOnline/private-repo",
		SecretRefID: "sec_01",
		SecretRef:   SecretRef{Provider: "vault", ExternalURI: "secret/data/gh", AllowedBindings: []string{"attempt_git"}},
		LeaseTTL:    2 * time.Minute,
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("IssueAttemptToken err=%v, want context.Canceled", err)
	}
	if revokeCalls.Load() != 1 {
		t.Fatalf("compensating DELETE /installation/token calls=%d, want 1", revokeCalls.Load())
	}
}

func TestMemoryTokenHandleStoreHonorsTTL(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	store := NewMemoryTokenHandleStoreWithClock(func() time.Time { return now })
	ctx := context.Background()

	if err := store.Put(ctx, "att_ttl", "hdl_short", []byte("short"), 10*time.Second); err != nil {
		t.Fatalf("Put short: %v", err)
	}
	if err := store.Put(ctx, "att_ttl", "hdl_long", []byte("long"), 30*time.Second); err != nil {
		t.Fatalf("Put long: %v", err)
	}

	now = now.Add(15 * time.Second)
	if got, ok, err := store.Get(ctx, "att_ttl", "hdl_short"); err != nil || ok || got != nil {
		t.Fatalf("expired Get short=(%q,%v,%v), want (nil,false,nil)", got, ok, err)
	}
	all, err := store.List(ctx, "att_ttl")
	if err != nil || len(all) != 1 || !bytes.Equal(all["hdl_long"], []byte("long")) {
		t.Fatalf("List after 15s=%v err=%v, want only hdl_long", all, err)
	}

	now = now.Add(20 * time.Second)
	all, err = store.List(ctx, "att_ttl")
	if err != nil || len(all) != 0 {
		t.Fatalf("List after 35s=%v err=%v, want empty", all, err)
	}
	if got, ok, err := store.Get(ctx, "att_ttl", "hdl_long"); err != nil || ok || got != nil {
		t.Fatalf("expired Get long=(%q,%v,%v), want (nil,false,nil)", got, ok, err)
	}
}

func newSequencedGitHubMock(t *testing.T, prefix string, now time.Time) (*httptest.Server, *sync.Mutex, map[string]int) {
	t.Helper()
	var mu sync.Mutex
	mintSeq := 0
	revoked := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/app/installations/777/access_tokens":
			mu.Lock()
			mintSeq++
			tok := prefix + string(rune('a'+mintSeq-1))
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":      tok,
				"expires_at": now.Add(time.Hour).Format(time.RFC3339),
			})
		case r.Method == http.MethodDelete && r.URL.Path == "/installation/token":
			tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			mu.Lock()
			revoked[tok]++
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &mu, revoked
}

func TestGitHubAppBrokerKeyRotation(t *testing.T) {
	_, keyPEM := generateTestRSAKeyPEM(t)
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	githubSrv, mu, revokedTokens := newSequencedGitHubMock(t, "ephemeral_rot_tok_", now)

	secretJSON, _ := json.Marshal(map[string]string{
		"app_id":          "12345",
		"installation_id": "777",
		"private_key_pem": keyPEM,
	})
	const keyV1 = "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20"
	const keyV2 = "2122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f40"
	activeKey := keyV1

	resolver, err := NewResolver(ResolverConfig{
		Custom: []Backend{BackendFunc{
			Name: "vault",
			Fn: func(_ context.Context, uri string) ([]byte, error) {
				mu.Lock()
				cur := activeKey
				mu.Unlock()
				switch uri {
				case "secret/data/gh":
					return secretJSON, nil
				case "secret/data/ledger-key":
					return []byte(cur), nil
				case "secret/data/ledger-key-v1":
					return []byte(keyV1), nil
				case "secret/data/ledger-key-v2":
					return []byte(keyV2), nil
				case "secret/data/ledger-keyring":
					return []byte(keyV2 + "," + keyV1), nil
				default:
					return nil, ErrSecretNotFound
				}
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	sharedStore := NewMemoryTokenHandleStore()
	brokerInPlace, err := NewGitHubAppBroker(GitHubAppBrokerConfig{
		Resolver:         resolver,
		APIBaseURL:       githubSrv.URL,
		Binding:          "attempt_git",
		Version:          "test",
		Timeout:          time.Second,
		MaxResponseBytes: 4096,
		Clock:            func() time.Time { return now },
		HandleStore:      sharedStore,
		HandleKeyRef: SecretRef{
			Provider:        "vault",
			ExternalURI:     "secret/data/ledger-key",
			AllowedBindings: []string{"attempt_git"},
		},
	})
	if err != nil {
		t.Fatalf("NewGitHubAppBroker: %v", err)
	}

	// Mint under keyV1, then rotate secret/data/ledger-key in-place to keyV2.
	req := AttemptCredentialRequest{
		AttemptID:   "att_rot_inplace",
		Repository:  "GroepOnline/private-repo",
		SecretRefID: "sec_01",
		SecretRef:   SecretRef{Provider: "vault", ExternalURI: "secret/data/gh", AllowedBindings: []string{"attempt_git"}},
		LeaseTTL:    2 * time.Minute,
	}
	cred1, err := brokerInPlace.IssueAttemptToken(context.Background(), req)
	if err != nil {
		t.Fatalf("mint under keyV1: %v", err)
	}
	mu.Lock()
	activeKey = keyV2
	mu.Unlock()

	// Replay and revocation must still decrypt cred1 using the retained previous key.
	loaded, err := brokerInPlace.LoadAttemptToken(context.Background(), req.AttemptID, cred1.HandleID)
	if err != nil || loaded != cred1.Token {
		t.Fatalf("LoadAttemptToken after rotation=(%q,%v), want %q", loaded, err, cred1.Token)
	}
	cred2, err := brokerInPlace.IssueAttemptToken(context.Background(), req)
	if err != nil {
		t.Fatalf("mint under keyV2: %v", err)
	}
	outcome, err := brokerInPlace.RevokeAttemptTokenWithOutcome(context.Background(), req.AttemptID)
	if err != nil || outcome != RevocationOutcomeRevoked {
		t.Fatalf("RevokeAttemptTokenWithOutcome after in-place rotation=(%q,%v), want (revoked,nil)", outcome, err)
	}

	// Cross-replica rotation: mint under keyV1, then revoke from a fresh broker
	// configured with keyV2 + PreviousHandleKeyRefs=[keyV1].
	mu.Lock()
	activeKey = keyV1
	mu.Unlock()
	reqCross := req
	reqCross.AttemptID = "att_rot_cross"
	cred3, err := brokerInPlace.IssueAttemptToken(context.Background(), reqCross)
	if err != nil {
		t.Fatalf("mint cross-replica: %v", err)
	}
	brokerPrevRef, err := NewGitHubAppBroker(GitHubAppBrokerConfig{
		Resolver:         resolver,
		APIBaseURL:       githubSrv.URL,
		Binding:          "attempt_git",
		Version:          "test",
		Timeout:          time.Second,
		MaxResponseBytes: 4096,
		Clock:            func() time.Time { return now },
		HandleStore:      sharedStore,
		HandleKeyRef: SecretRef{
			Provider:        "vault",
			ExternalURI:     "secret/data/ledger-key-v2",
			AllowedBindings: []string{"attempt_git"},
		},
		PreviousHandleKeyRefs: []SecretRef{{
			Provider:        "vault",
			ExternalURI:     "secret/data/ledger-key-v1",
			AllowedBindings: []string{"attempt_git"},
		}},
	})
	if err != nil {
		t.Fatalf("NewGitHubAppBroker with PreviousHandleKeyRefs: %v", err)
	}
	if err := brokerPrevRef.ValidateHandleKey(context.Background()); err != nil {
		t.Fatalf("ValidateHandleKey with PreviousHandleKeyRefs: %v", err)
	}
	outcome, err = brokerPrevRef.RevokeAttemptTokenWithOutcome(context.Background(), reqCross.AttemptID)
	if err != nil || outcome != RevocationOutcomeRevoked {
		t.Fatalf("RevokeAttemptTokenWithOutcome with PreviousHandleKeyRefs=(%q,%v), want (revoked,nil)", outcome, err)
	}

	// Cross-replica rotation via comma-separated keyring secret value.
	reqKeyring := req
	reqKeyring.AttemptID = "att_rot_keyring"
	cred4, err := brokerInPlace.IssueAttemptToken(context.Background(), reqKeyring)
	if err != nil {
		t.Fatalf("mint keyring: %v", err)
	}
	brokerKeyring, err := NewGitHubAppBroker(GitHubAppBrokerConfig{
		Resolver:         resolver,
		APIBaseURL:       githubSrv.URL,
		Binding:          "attempt_git",
		Version:          "test",
		Timeout:          time.Second,
		MaxResponseBytes: 4096,
		Clock:            func() time.Time { return now },
		HandleStore:      sharedStore,
		HandleKeyRef: SecretRef{
			Provider:        "vault",
			ExternalURI:     "secret/data/ledger-keyring",
			AllowedBindings: []string{"attempt_git"},
		},
	})
	if err != nil {
		t.Fatalf("NewGitHubAppBroker keyring: %v", err)
	}
	outcome, err = brokerKeyring.RevokeAttemptTokenWithOutcome(context.Background(), reqKeyring.AttemptID)
	if err != nil || outcome != RevocationOutcomeRevoked {
		t.Fatalf("RevokeAttemptTokenWithOutcome with keyring=(%q,%v), want (revoked,nil)", outcome, err)
	}

	mu.Lock()
	defer mu.Unlock()
	for _, tok := range []string{cred1.Token, cred2.Token, cred3.Token, cred4.Token} {
		if revokedTokens[tok] != 1 {
			t.Fatalf("token %q revoked %d times, want 1", tok, revokedTokens[tok])
		}
	}
}

func TestGitHubAppBrokerLegacyConfigDefaults(t *testing.T) {
	_, keyPEM := generateTestRSAKeyPEM(t)
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	var revokeCalls atomic.Int32

	githubSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/app/installations/777/access_tokens":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":      "legacy_cfg_token",
				"expires_at": now.Add(time.Hour).Format(time.RFC3339),
			})
		case r.Method == http.MethodDelete && r.URL.Path == "/installation/token":
			revokeCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer githubSrv.Close()

	secretJSON, _ := json.Marshal(map[string]string{
		"app_id":          "12345",
		"installation_id": "777",
		"private_key_pem": keyPEM,
	})
	resolver, err := NewResolver(ResolverConfig{
		Custom: []Backend{BackendFunc{
			Name: "vault",
			Fn: func(_ context.Context, uri string) ([]byte, error) {
				if uri == "secret/data/gh" {
					return secretJSON, nil
				}
				return nil, ErrSecretNotFound
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Partial HandleKeyRef must still fail validation.
	if _, err := NewGitHubAppBroker(GitHubAppBrokerConfig{
		Resolver:         resolver,
		APIBaseURL:       githubSrv.URL,
		Binding:          "attempt_git",
		Version:          "test",
		Timeout:          time.Second,
		MaxResponseBytes: 4096,
		HandleKeyRef:     SecretRef{Provider: "vault"},
	}); !errors.Is(err, ErrInvalidSecretRef) {
		t.Fatalf("partial HandleKeyRef err=%v, want ErrInvalidSecretRef", err)
	}

	// Pre-ledger config omitting HandleStore and HandleKeyRef must still construct cleanly.
	broker, err := NewGitHubAppBroker(GitHubAppBrokerConfig{
		Resolver:         resolver,
		APIBaseURL:       githubSrv.URL,
		Binding:          "attempt_git",
		Version:          "test",
		Timeout:          time.Second,
		MaxResponseBytes: 4096,
		Clock:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewGitHubAppBroker legacy config: %v", err)
	}
	if err := broker.ValidateHandleKey(context.Background()); err != nil {
		t.Fatalf("ValidateHandleKey with ephemeral default: %v", err)
	}
	cred, err := broker.IssueAttemptToken(context.Background(), AttemptCredentialRequest{
		AttemptID:   "att_legacy",
		Repository:  "GroepOnline/private-repo",
		SecretRefID: "sec_01",
		SecretRef:   SecretRef{Provider: "vault", ExternalURI: "secret/data/gh", AllowedBindings: []string{"attempt_git"}},
		LeaseTTL:    2 * time.Minute,
	})
	if err != nil || cred.Token != "legacy_cfg_token" || cred.HandleID == "" {
		t.Fatalf("IssueAttemptToken legacy=(%+v,%v)", cred, err)
	}
	loaded, err := broker.LoadAttemptToken(context.Background(), "att_legacy", cred.HandleID)
	if err != nil || loaded != cred.Token {
		t.Fatalf("LoadAttemptToken legacy=(%q,%v), want %q", loaded, err, cred.Token)
	}
	outcome, err := broker.RevokeAttemptTokenWithOutcome(context.Background(), "att_legacy")
	if err != nil || outcome != RevocationOutcomeRevoked || revokeCalls.Load() != 1 {
		t.Fatalf("RevokeAttemptTokenWithOutcome legacy=(%q,%v) calls=%d", outcome, err, revokeCalls.Load())
	}
}

func TestGitHubAppBrokerLoadAttemptTokenEnforcesPerHandleExpiry(t *testing.T) {
	_, keyPEM := generateTestRSAKeyPEM(t)
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	githubSrv, mu, revoked := newSequencedGitHubMock(t, "ephemeral_exp_tok_", now)

	secretJSON, _ := json.Marshal(map[string]string{
		"app_id":          "12345",
		"installation_id": "777",
		"private_key_pem": keyPEM,
	})
	resolver, err := NewResolver(ResolverConfig{
		Custom: []Backend{BackendFunc{
			Name: "vault",
			Fn: func(_ context.Context, uri string) ([]byte, error) {
				if uri == "secret/data/gh" {
					return secretJSON, nil
				}
				return nil, ErrSecretNotFound
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	curTime := now
	clock := func() time.Time { return curTime }
	broker, err := NewGitHubAppBroker(GitHubAppBrokerConfig{
		Resolver:         resolver,
		APIBaseURL:       githubSrv.URL,
		Binding:          "attempt_git",
		Version:          "test",
		Timeout:          time.Second,
		MaxResponseBytes: 4096,
		Clock:            clock,
	})
	if err != nil {
		t.Fatalf("NewGitHubAppBroker: %v", err)
	}

	// Mint two handles on the same attempt with different lease TTLs (30s vs 5m)
	// while both share a 65m upstream handle ledger TTL.
	shortCred, err := broker.IssueAttemptToken(context.Background(), AttemptCredentialRequest{
		AttemptID:   "att_per_handle_exp",
		Repository:  "GroepOnline/private-repo",
		SecretRefID: "sec_01",
		SecretRef:   SecretRef{Provider: "vault", ExternalURI: "secret/data/gh", AllowedBindings: []string{"attempt_git"}},
		LeaseTTL:    30 * time.Second,
	})
	if err != nil {
		t.Fatalf("IssueAttemptToken short: %v", err)
	}
	longCred, err := broker.IssueAttemptToken(context.Background(), AttemptCredentialRequest{
		AttemptID:   "att_per_handle_exp",
		Repository:  "GroepOnline/private-repo",
		SecretRefID: "sec_01",
		SecretRef:   SecretRef{Provider: "vault", ExternalURI: "secret/data/gh", AllowedBindings: []string{"attempt_git"}},
		LeaseTTL:    5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("IssueAttemptToken long: %v", err)
	}

	// Before 30s, both handles are replayable.
	if tok, err := broker.LoadAttemptToken(context.Background(), "att_per_handle_exp", shortCred.HandleID); err != nil || tok != shortCred.Token {
		t.Fatalf("LoadAttemptToken short before expiry=(%q,%v)", tok, err)
	}
	if tok, err := broker.LoadAttemptToken(context.Background(), "att_per_handle_exp", longCred.HandleID); err != nil || tok != longCred.Token {
		t.Fatalf("LoadAttemptToken long before expiry=(%q,%v)", tok, err)
	}

	// At exact expiry boundary of shortCred (now + 30s), shortCred must be rejected
	// while longCred remains replayable.
	curTime = now.Add(30 * time.Second)
	if tok, err := broker.LoadAttemptToken(context.Background(), "att_per_handle_exp", shortCred.HandleID); !errors.Is(err, ErrSecretNotFound) || tok != "" {
		t.Fatalf("LoadAttemptToken short at expiry=(%q,%v), want ErrSecretNotFound", tok, err)
	}
	if tok, err := broker.LoadAttemptToken(context.Background(), "att_per_handle_exp", longCred.HandleID); err != nil || tok != longCred.Token {
		t.Fatalf("LoadAttemptToken long after short expiry=(%q,%v), want %q", tok, err, longCred.Token)
	}

	// RevokeAttemptTokenWithOutcome still revokes both upstream GitHub tokens.
	outcome, err := broker.RevokeAttemptTokenWithOutcome(context.Background(), "att_per_handle_exp")
	if err != nil || outcome != RevocationOutcomeRevoked {
		t.Fatalf("RevokeAttemptTokenWithOutcome=(%q,%v), want (revoked,nil)", outcome, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if revoked[shortCred.Token] != 1 || revoked[longCred.Token] != 1 {
		t.Fatalf("revoked=%v, want both short and long tokens revoked once", revoked)
	}
}

type closableIdleClient struct {
	closedIdle atomic.Int32
}

func (c *closableIdleClient) Do(*http.Request) (*http.Response, error) {
	return nil, errors.New("unused")
}

func (c *closableIdleClient) CloseIdleConnections() {
	c.closedIdle.Add(1)
}

type closerClient struct {
	closed atomic.Int32
}

func (c *closerClient) Do(*http.Request) (*http.Response, error) {
	return nil, errors.New("unused")
}

func (c *closerClient) Close() error {
	c.closed.Add(1)
	return nil
}

func TestVaultBackendClose(t *testing.T) {
	// Caller-supplied io.Closer and CloseIdleConnections clients must NOT be closed.
	closerCli := &closerClient{}
	vbCloser, err := NewVaultBackend(VaultBackendConfig{
		Address:          "https://vault.example",
		Token:            "vault-tok",
		Timeout:          time.Second,
		MaxResponseBytes: 4096,
		Client:           closerCli,
	})
	if err != nil {
		t.Fatalf("NewVaultBackend closer client: %v", err)
	}
	idleCli := &closableIdleClient{}
	vbIdle, err := NewVaultBackend(VaultBackendConfig{
		Address:          "https://vault.example",
		Token:            "vault-tok",
		Timeout:          time.Second,
		MaxResponseBytes: 4096,
		Client:           idleCli,
	})
	if err != nil {
		t.Fatalf("NewVaultBackend idle client: %v", err)
	}
	if err := vbCloser.(interface{ Close() error }).Close(); err != nil {
		t.Fatalf("vbCloser.Close: %v", err)
	}
	if closerCli.closed.Load() != 0 {
		t.Fatalf("caller-supplied io.Closer Close calls=%d, want 0", closerCli.closed.Load())
	}
	resolver, err := NewResolver(ResolverConfig{Custom: []Backend{vbIdle}})
	if err != nil {
		t.Fatalf("NewResolver: %v", err)
	}
	if err := resolver.Close(); err != nil {
		t.Fatalf("Resolver.Close: %v", err)
	}
	if idleCli.closedIdle.Load() != 0 {
		t.Fatalf("caller-supplied CloseIdleConnections calls=%d, want 0", idleCli.closedIdle.Load())
	}

	// Backend that owns its client closes it cleanly.
	owned := &vaultBackend{client: closerCli, ownsClient: true}
	if err := owned.Close(); err != nil {
		t.Fatalf("owned.Close: %v", err)
	}
	if closerCli.closed.Load() != 1 {
		t.Fatalf("owned client Close calls=%d, want 1", closerCli.closed.Load())
	}
	defaultOwned, err := NewVaultBackend(VaultBackendConfig{
		Address:          "https://vault.example",
		Token:            "vault-tok",
		Version:          "test",
		Timeout:          time.Second,
		MaxResponseBytes: 4096,
	})
	if err != nil {
		t.Fatalf("NewVaultBackend default client: %v", err)
	}
	if err := defaultOwned.(interface{ Close() error }).Close(); err != nil {
		t.Fatalf("defaultOwned.Close: %v", err)
	}
}

func TestParseAEADKeyringSingleKeyWithTrailingSeparator(t *testing.T) {
	hexKey := strings.Repeat("ab", 32)
	rawKey, err := hex.DecodeString(hexKey)
	if err != nil {
		t.Fatal(err)
	}
	b64Key := base64.StdEncoding.EncodeToString(rawKey)

	for _, tc := range []struct {
		name string
		in   string
	}{
		{name: "trailing comma hex", in: hexKey + ","},
		{name: "leading and trailing comma hex", in: "," + hexKey + ","},
		{name: "trailing comma and newline b64", in: b64Key + ",\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keys, err := parseAEADKeyring([]byte(tc.in))
			if err != nil {
				t.Fatalf("parseAEADKeyring(%q) err=%v, want nil", tc.in, err)
			}
			if len(keys) != 1 || !bytes.Equal(keys[0], rawKey) {
				t.Fatalf("parseAEADKeyring(%q) len=%d, want 1 matching key", tc.in, len(keys))
			}
		})
	}
	for _, bad := range []string{"", ",", ",,,\n", "not-a-key,"} {
		if _, err := parseAEADKeyring([]byte(bad)); !errors.Is(err, ErrInvalidSecretRef) {
			t.Fatalf("parseAEADKeyring(%q) err=%v, want ErrInvalidSecretRef", bad, err)
		}
	}
}

func TestNewGitHubAppBrokerRejectsInjectedHandleStoreWithoutKeyRef(t *testing.T) {
	resolver, err := NewResolver(ResolverConfig{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = NewGitHubAppBroker(GitHubAppBrokerConfig{
		Resolver:         resolver,
		APIBaseURL:       "https://api.github.example",
		Binding:          "attempt_git",
		Version:          "test",
		Timeout:          time.Second,
		MaxResponseBytes: 4096,
		HandleStore:      NewMemoryTokenHandleStore(),
	})
	if !errors.Is(err, ErrInvalidSecretRef) {
		t.Fatalf("NewGitHubAppBroker with HandleStore and empty HandleKeyRef err=%v, want ErrInvalidSecretRef", err)
	}
}

func TestGitHubAppBrokerRetainsKeysAcrossManyRotationsWithinTTL(t *testing.T) {
	_, keyPEM := generateTestRSAKeyPEM(t)
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	curTime := now
	githubSrv, mu, revoked := newSequencedGitHubMock(t, "ephemeral_rot_many_", now)

	secretJSON, _ := json.Marshal(map[string]string{
		"app_id":          "12345",
		"installation_id": "777",
		"private_key_pem": keyPEM,
	})
	var keyMu sync.Mutex
	makeHexKey := func(b byte) string {
		raw := bytes.Repeat([]byte{b}, 32)
		return hex.EncodeToString(raw)
	}
	activeKey := makeHexKey(1)
	resolver, err := NewResolver(ResolverConfig{
		Custom: []Backend{BackendFunc{
			Name: "vault",
			Fn: func(_ context.Context, uri string) ([]byte, error) {
				switch uri {
				case "secret/data/gh":
					return secretJSON, nil
				case "secret/data/ledger-key":
					keyMu.Lock()
					defer keyMu.Unlock()
					return []byte(activeKey), nil
				default:
					return nil, ErrSecretNotFound
				}
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	clock := func() time.Time { return curTime }
	broker, err := NewGitHubAppBroker(GitHubAppBrokerConfig{
		Resolver:         resolver,
		APIBaseURL:       githubSrv.URL,
		Binding:          "attempt_git",
		Version:          "test",
		Timeout:          time.Second,
		MaxResponseBytes: 4096,
		Clock:            clock,
		HandleStore:      NewMemoryTokenHandleStoreWithClock(clock),
		HandleKeyRef: SecretRef{
			Provider:        "vault",
			ExternalURI:     "secret/data/ledger-key",
			AllowedBindings: []string{"attempt_git"},
		},
	})
	if err != nil {
		t.Fatalf("NewGitHubAppBroker: %v", err)
	}

	req := AttemptCredentialRequest{
		AttemptID:   "att_rot_many",
		Repository:  "GroepOnline/private-repo",
		SecretRefID: "sec_01",
		SecretRef:   SecretRef{Provider: "vault", ExternalURI: "secret/data/gh", AllowedBindings: []string{"attempt_git"}},
		LeaseTTL:    30 * time.Minute,
	}
	cred1, err := broker.IssueAttemptToken(context.Background(), req)
	if err != nil {
		t.Fatalf("mint under key 1: %v", err)
	}

	// Rotate through 12 distinct keys within the handle TTL window (>8 keys).
	for i := byte(2); i <= 13; i++ {
		curTime = curTime.Add(time.Minute)
		keyMu.Lock()
		activeKey = makeHexKey(i)
		keyMu.Unlock()
		if err := broker.ValidateHandleKey(context.Background()); err != nil {
			t.Fatalf("ValidateHandleKey rotation %d: %v", i, err)
		}
	}

	// Handle sealed under key #1 must still be decryptable and revocable.
	tok, err := broker.LoadAttemptToken(context.Background(), req.AttemptID, cred1.HandleID)
	if err != nil || tok != cred1.Token {
		t.Fatalf("LoadAttemptToken after 12 rotations=(%q,%v), want %q", tok, err, cred1.Token)
	}
	outcome, err := broker.RevokeAttemptTokenWithOutcome(context.Background(), req.AttemptID)
	if err != nil || outcome != RevocationOutcomeRevoked {
		t.Fatalf("RevokeAttemptTokenWithOutcome=(%q,%v), want (revoked,nil)", outcome, err)
	}
	mu.Lock()
	if revoked[cred1.Token] != 1 {
		mu.Unlock()
		t.Fatalf("cred1 revoked=%d, want 1", revoked[cred1.Token])
	}
	mu.Unlock()

	// Advancing past handleKeyRetentionTTL prunes expired keys on the next resolution.
	curTime = curTime.Add(handleKeyRetentionTTL + time.Minute)
	keyMu.Lock()
	activeKey = makeHexKey(99)
	keyMu.Unlock()
	if err := broker.ValidateHandleKey(context.Background()); err != nil {
		t.Fatalf("ValidateHandleKey after TTL expiry: %v", err)
	}
	broker.ledger.keyMu.RLock()
	retainedCount := len(broker.ledger.retainedHandleKeys)
	broker.ledger.keyMu.RUnlock()
	if retainedCount != 1 {
		t.Fatalf("retainedHandleKeys=%d after TTL expiry, want 1", retainedCount)
	}
}

type errorPutHandleStore struct {
	TokenHandleStore
	putErr error
}

func (s *errorPutHandleStore) Put(_ context.Context, _, _ string, _ []byte, _ time.Duration) error {
	return s.putErr
}

func TestGitHubAppBrokerFallbackRevocationWhenPutAndRevokeFail(t *testing.T) {
	_, keyPEM := generateTestRSAKeyPEM(t)
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	var (
		mu         sync.Mutex
		failRevoke = true
		revoked    = map[string]int{}
	)
	githubSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/app/installations/777/access_tokens":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":      "ephemeral_fallback_tok",
				"expires_at": now.Add(time.Hour).Format(time.RFC3339),
			})
		case r.Method == http.MethodDelete && r.URL.Path == "/installation/token":
			tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			mu.Lock()
			shouldFail := failRevoke
			if !shouldFail {
				revoked[tok]++
			}
			mu.Unlock()
			if shouldFail {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer githubSrv.Close()

	secretJSON, _ := json.Marshal(map[string]string{
		"app_id":          "12345",
		"installation_id": "777",
		"private_key_pem": keyPEM,
	})
	resolver, err := NewResolver(ResolverConfig{
		Custom: []Backend{BackendFunc{
			Name: "vault",
			Fn: func(_ context.Context, uri string) ([]byte, error) {
				switch uri {
				case "secret/data/gh":
					return secretJSON, nil
				case "secret/data/ledger-key":
					return []byte(strings.Repeat("cd", 32)), nil
				default:
					return nil, ErrSecretNotFound
				}
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	putErr := errors.New("valkey unavailable")
	broker, err := NewGitHubAppBroker(GitHubAppBrokerConfig{
		Resolver:         resolver,
		APIBaseURL:       githubSrv.URL,
		Binding:          "attempt_git",
		Version:          "test",
		Timeout:          time.Second,
		MaxResponseBytes: 4096,
		Clock:            func() time.Time { return now },
		HandleStore:      &errorPutHandleStore{TokenHandleStore: NewMemoryTokenHandleStore(), putErr: putErr},
		HandleKeyRef: SecretRef{
			Provider:        "vault",
			ExternalURI:     "secret/data/ledger-key",
			AllowedBindings: []string{"attempt_git"},
		},
	})
	if err != nil {
		t.Fatalf("NewGitHubAppBroker: %v", err)
	}

	_, err = broker.IssueAttemptToken(context.Background(), AttemptCredentialRequest{
		AttemptID:   "att_fallback",
		Repository:  "GroepOnline/private-repo",
		SecretRefID: "sec_01",
		SecretRef:   SecretRef{Provider: "vault", ExternalURI: "secret/data/gh", AllowedBindings: []string{"attempt_git"}},
		LeaseTTL:    2 * time.Minute,
	})
	if !errors.Is(err, putErr) || !strings.Contains(err.Error(), "compensating revoke failed") {
		t.Fatalf("IssueAttemptToken err=%v, want joined putErr and compensating revoke error", err)
	}

	// Clearing the 500 allows RevokeAttemptTokenWithOutcome to revoke the queued fallback token.
	mu.Lock()
	failRevoke = false
	mu.Unlock()
	outcome, err := broker.RevokeAttemptTokenWithOutcome(context.Background(), "att_fallback")
	if err != nil || outcome != RevocationOutcomeRevoked {
		t.Fatalf("RevokeAttemptTokenWithOutcome=(%q,%v), want (revoked,nil)", outcome, err)
	}
	outcome, err = broker.RevokeAttemptTokenWithOutcome(context.Background(), "att_fallback")
	if err != nil || outcome != RevocationOutcomeNoneIssued {
		t.Fatalf("second RevokeAttemptTokenWithOutcome=(%q,%v), want (none_issued,nil)", outcome, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if revoked["ephemeral_fallback_tok"] != 1 {
		t.Fatalf("fallback token revoked=%d times, want 1", revoked["ephemeral_fallback_tok"])
	}
}

func TestGitHubAppBrokerRevokeAttemptTokenErrorOnlyCompatibility(t *testing.T) {
	_, keyPEM := generateTestRSAKeyPEM(t)
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	githubSrv, mu, revoked := newSequencedGitHubMock(t, "ephemeral_compat_", now)

	secretJSON, _ := json.Marshal(map[string]string{
		"app_id":          "12345",
		"installation_id": "777",
		"private_key_pem": keyPEM,
	})
	resolver, err := NewResolver(ResolverConfig{
		Custom: []Backend{BackendFunc{
			Name: "vault",
			Fn: func(_ context.Context, uri string) ([]byte, error) {
				if uri == "secret/data/gh" {
					return secretJSON, nil
				}
				return nil, ErrSecretNotFound
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	broker, err := NewGitHubAppBroker(GitHubAppBrokerConfig{
		Resolver:         resolver,
		APIBaseURL:       githubSrv.URL,
		Binding:          "attempt_git",
		Version:          "test",
		Timeout:          time.Second,
		MaxResponseBytes: 4096,
		Clock:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewGitHubAppBroker: %v", err)
	}
	// Compile-time check that RevokeAttemptToken retains its error-only signature.
	type legacyRevoker interface {
		RevokeAttemptToken(context.Context, string) error
	}
	var legacyBroker legacyRevoker = broker

	cred, err := broker.IssueAttemptToken(context.Background(), AttemptCredentialRequest{
		AttemptID:   "att_compat",
		Repository:  "GroepOnline/private-repo",
		SecretRefID: "sec_01",
		SecretRef:   SecretRef{Provider: "vault", ExternalURI: "secret/data/gh", AllowedBindings: []string{"attempt_git"}},
		LeaseTTL:    2 * time.Minute,
	})
	if err != nil {
		t.Fatalf("IssueAttemptToken: %v", err)
	}
	if err := legacyBroker.RevokeAttemptToken(context.Background(), "att_compat"); err != nil {
		t.Fatalf("RevokeAttemptToken error-only call: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if revoked[cred.Token] != 1 {
		t.Fatalf("revoked[%q]=%d, want 1", cred.Token, revoked[cred.Token])
	}
}
