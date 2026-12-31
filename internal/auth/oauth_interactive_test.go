package auth

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

func TestLoginPKCEEndToEnd(t *testing.T) {
	var (
		mu             sync.Mutex
		savedChallenge string
		savedRedirect  string
		gotUserAgent   string
		fixedNow       = time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	)

	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/oauth/token" || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		gotUserAgent = r.Header.Get("User-Agent")
		if err := r.ParseForm(); err != nil {
			http.Error(w, `{"error":"invalid_request"}`, http.StatusBadRequest)
			return
		}
		if r.PostForm.Get("grant_type") != "authorization_code" || r.PostForm.Get("code") != "auth-code-123" {
			http.Error(w, `{"error":"invalid_grant"}`, http.StatusBadRequest)
			return
		}
		verifier := r.PostForm.Get("code_verifier")
		sum := sha256.Sum256([]byte(verifier))
		computed := base64.RawURLEncoding.EncodeToString(sum[:])

		mu.Lock()
		wantChallenge := savedChallenge
		wantRedirect := savedRedirect
		mu.Unlock()

		if computed != wantChallenge {
			http.Error(w, `{"error":"invalid_grant"}`, http.StatusBadRequest)
			return
		}
		if r.PostForm.Get("redirect_uri") != wantRedirect {
			http.Error(w, `{"error":"invalid_grant"}`, http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"pkce-access-1","refresh_token":"pkce-refresh-1","token_type":"Bearer","expires_in":600,"scope":"control:read"}`))
	}))
	t.Cleanup(authSrv.Close)

	creds, err := LoginPKCE(context.Background(), InteractiveOAuthConfig{
		Issuer:    authSrv.URL,
		ClientID:  "chef-cli",
		Resource:  DefaultAuthResource,
		Scope:     "control:read",
		Component: "cli",
		Version:   "1.0.0",
		Clock:     func() time.Time { return fixedNow },
		OnAuthURL: func(authURL string) error {
			u, parseErr := url.Parse(authURL)
			if parseErr != nil {
				return parseErr
			}
			q := u.Query()
			if q.Get("code_challenge_method") != "S256" || q.Get("response_type") != "code" {
				return fmt.Errorf("unexpected authorize query: %s", u.RawQuery)
			}
			mu.Lock()
			savedChallenge = q.Get("code_challenge")
			savedRedirect = q.Get("redirect_uri")
			mu.Unlock()

			cbURL := fmt.Sprintf("%s?code=auth-code-123&state=%s", q.Get("redirect_uri"), url.QueryEscape(q.Get("state")))
			go func() {
				resp, getErr := http.Get(cbURL)
				if getErr == nil {
					_ = resp.Body.Close()
				}
			}()
			return nil
		},
	})
	if err != nil {
		t.Fatalf("LoginPKCE failed: %v", err)
	}
	if creds.AccessToken != "pkce-access-1" || creds.RefreshToken != "pkce-refresh-1" {
		t.Fatalf("unexpected creds: %+v", creds)
	}
	if !creds.ExpiresAt.Equal(fixedNow.Add(600 * time.Second)) {
		t.Fatalf("ExpiresAt = %v; want %v", creds.ExpiresAt, fixedNow.Add(600*time.Second))
	}
	if !strings.HasPrefix(gotUserAgent, "chefgroep-exec-cli/1.0.0") {
		t.Fatalf("User-Agent = %q; want chefgroep-exec-cli/1.0.0", gotUserAgent)
	}
}

func TestLoginPKCEStateMismatch(t *testing.T) {
	_, err := LoginPKCE(context.Background(), InteractiveOAuthConfig{
		Issuer: "https://auth.example.invalid",
		OnAuthURL: func(authURL string) error {
			u, _ := url.Parse(authURL)
			cbURL := fmt.Sprintf("%s?code=abc&state=wrong-state", u.Query().Get("redirect_uri"))
			go func() {
				resp, getErr := http.Get(cbURL)
				if getErr == nil {
					_ = resp.Body.Close()
				}
			}()
			return nil
		},
	})
	if err == nil || !strings.Contains(err.Error(), "state mismatch") {
		t.Fatalf("expected state mismatch error, got %v", err)
	}
}

func TestLoginDevicePollingAndSlowDown(t *testing.T) {
	var polls atomic.Int32
	fixedNow := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/oauth/device_authorization":
			_, _ = w.Write([]byte(`{"device_code":"dev-code-1","user_code":"ABCD-EFGH","verification_uri":"https://auth.example.invalid/device","verification_uri_complete":"https://auth.example.invalid/device?user_code=ABCD-EFGH","expires_in":300,"interval":2}`))
		case "/oauth/token":
			n := polls.Add(1)
			switch n {
			case 1:
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"authorization_pending"}`))
			case 2:
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"slow_down","interval":7}`))
			default:
				_, _ = w.Write([]byte(`{"access_token":"dev-access-1","refresh_token":"dev-refresh-1","token_type":"Bearer","expires_in":600}`))
			}
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(authSrv.Close)

	var slept []time.Duration
	var gotPrompt DevicePrompt
	creds, err := LoginDevice(context.Background(), InteractiveOAuthConfig{
		Issuer:   authSrv.URL,
		ClientID: "chef-cli",
		Resource: DefaultAuthResource,
		Clock:    func() time.Time { return fixedNow },
		Sleep: func(_ context.Context, d time.Duration) error {
			slept = append(slept, d)
			return nil
		},
		OnDevicePrompt: func(p DevicePrompt) error {
			gotPrompt = p
			return nil
		},
	})
	if err != nil {
		t.Fatalf("LoginDevice failed: %v", err)
	}
	if gotPrompt.UserCode != "ABCD-EFGH" || gotPrompt.VerificationURI != "https://auth.example.invalid/device" {
		t.Fatalf("unexpected prompt: %+v", gotPrompt)
	}
	if creds.AccessToken != "dev-access-1" || creds.RefreshToken != "dev-refresh-1" {
		t.Fatalf("unexpected creds: %+v", creds)
	}
	if len(slept) != 3 || slept[0] != 2*time.Second || slept[2] != 7*time.Second {
		t.Fatalf("unexpected poll sleep intervals: %v", slept)
	}
}

func TestSessionTokenSourceRefreshAndRevoke(t *testing.T) {
	var refreshCalls atomic.Int32
	var revokedTokens []string
	var revMu sync.Mutex

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	var nowMu sync.Mutex
	clock := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}

	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		switch r.URL.Path {
		case "/oauth/token":
			if r.PostForm.Get("grant_type") != "refresh_token" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			n := refreshCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"access_token":"refreshed-access-%d","refresh_token":"rotated-refresh-%d","token_type":"Bearer","expires_in":600}`, n, n)
		case "/oauth/revoke":
			revMu.Lock()
			revokedTokens = append(revokedTokens, r.PostForm.Get("token_type_hint")+":"+r.PostForm.Get("token"))
			revMu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(authSrv.Close)

	store, err := NewFileCredentialStore(filepath.Join(t.TempDir(), "creds.json"))
	if err != nil {
		t.Fatal(err)
	}
	initial := &SessionCredentials{
		Issuer:       authSrv.URL,
		ClientID:     "chef-cli",
		AccessToken:  "initial-access",
		RefreshToken: "initial-refresh",
		TokenType:    "Bearer",
		ExpiresAt:    now.Add(10 * time.Minute),
		Resource:     DefaultAuthResource,
	}
	if err := store.Save(context.Background(), authSrv.URL, initial); err != nil {
		t.Fatal(err)
	}

	ts, err := NewSessionTokenSource(SessionTokenSourceConfig{
		Store:     store,
		Key:       authSrv.URL,
		Component: "cli",
		Version:   "1.0.0",
		Clock:     clock,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Valid cached token from store, no HTTP call.
	tok, err := ts.Token(context.Background())
	if err != nil || tok != "initial-access" {
		t.Fatalf("Token #1 = %q, %v; want initial-access", tok, err)
	}
	if refreshCalls.Load() != 0 {
		t.Fatalf("expected 0 refresh calls, got %d", refreshCalls.Load())
	}

	// Invalidate triggers refresh and persists rotated refresh token.
	if !ts.Invalidate("initial-access") {
		t.Fatal("Invalidate should return true when refresh_token is present")
	}
	tok2, err := ts.Token(context.Background())
	if err != nil || tok2 != "refreshed-access-1" {
		t.Fatalf("Token #2 = %q, %v; want refreshed-access-1", tok2, err)
	}
	persisted, err := store.Load(context.Background(), authSrv.URL)
	if err != nil || persisted.RefreshToken != "rotated-refresh-1" {
		t.Fatalf("persisted creds = %+v, %v; want rotated-refresh-1", persisted, err)
	}
	// SecretRedactor must redact both access and refresh tokens.
	redacted := pkgauth.RedactTokenSource(ts, "leak initial-access rotated-refresh-1 refreshed-access-1", "")
	for _, secret := range []string{"initial-access", "rotated-refresh-1", "refreshed-access-1"} {
		if strings.Contains(redacted, secret) {
			t.Fatalf("secret %q leaked in %q", secret, redacted)
		}
	}
	// RevokeSession revokes both refresh and access tokens.
	if err := RevokeSession(context.Background(), InteractiveOAuthConfig{}, persisted); err != nil {
		t.Fatalf("RevokeSession failed: %v", err)
	}
	revMu.Lock()
	defer revMu.Unlock()
	if len(revokedTokens) != 2 || revokedTokens[0] != "refresh_token:rotated-refresh-1" || revokedTokens[1] != "access_token:refreshed-access-1" {
		t.Fatalf("unexpected revoked tokens: %v", revokedTokens)
	}
}

func TestClampDevicePollInterval(t *testing.T) {
	if got := clampDevicePollInterval(0); got != defaultDevicePollInterval {
		t.Fatalf("clampDevicePollInterval(0) = %v; want %v", got, defaultDevicePollInterval)
	}
	if got := clampDevicePollInterval(-10); got != defaultDevicePollInterval {
		t.Fatalf("clampDevicePollInterval(-10) = %v; want %v", got, defaultDevicePollInterval)
	}
	if got := clampDevicePollInterval(7); got != 7*time.Second {
		t.Fatalf("clampDevicePollInterval(7) = %v; want 7s", got)
	}
	if got := clampDevicePollInterval(math.MaxInt64); got != time.Hour {
		t.Fatalf("clampDevicePollInterval(math.MaxInt64) = %v; want 1h", got)
	}
}

func TestInteractiveOAuthDefaultsResourceAudience(t *testing.T) {
	cfg, err := (InteractiveOAuthConfig{
		Issuer: "https://auth.example.invalid",
	}).normalized()
	if err != nil {
		t.Fatalf("normalized failed: %v", err)
	}
	if cfg.Resource != DefaultAuthResource {
		t.Fatalf("Resource = %q; want %q", cfg.Resource, DefaultAuthResource)
	}
	authURL := buildAuthorizeURL(cfg, "http://127.0.0.1:12345/callback", "chal", "st")
	u, err := url.Parse(authURL)
	if err != nil {
		t.Fatalf("parse authURL: %v", err)
	}
	if got := u.Query().Get("resource"); got != DefaultAuthResource {
		t.Fatalf("authorize resource query = %q; want %q", got, DefaultAuthResource)
	}
}

func TestLoginDeviceDoesNotPollAfterSleepPassesDeadline(t *testing.T) {
	var polls atomic.Int32
	var clockMu sync.Mutex
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/oauth/device_authorization":
			_, _ = w.Write([]byte(`{"device_code":"dev-code-exp","user_code":"EXPI-RING","verification_uri":"https://auth.example.invalid/device","expires_in":10,"interval":5}`))
		case "/oauth/token":
			polls.Add(1)
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"authorization_pending"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(authSrv.Close)

	_, err := LoginDevice(context.Background(), InteractiveOAuthConfig{
		Issuer: authSrv.URL,
		Clock: func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		},
		Sleep: func(_ context.Context, d time.Duration) error {
			clockMu.Lock()
			now = now.Add(d)
			clockMu.Unlock()
			return nil
		},
	})
	if err == nil || !strings.Contains(err.Error(), "expired") {
		t.Fatalf("expected expired error, got %v", err)
	}
	// At t=0: sleep 5s -> t=5 (<10) -> poll #1 (pending).
	// Next iter at t=5: sleep 5s -> t=10 (>=10) -> must return expired without poll #2.
	if got := polls.Load(); got != 1 {
		t.Fatalf("polls = %d; want 1 (must not poll at/after deadline)", got)
	}
}

type failingSaveCredStore struct {
	mu       sync.Mutex
	creds    *SessionCredentials
	failSave atomic.Bool
}

func (f *failingSaveCredStore) Backend() string { return "mock" }

func (f *failingSaveCredStore) Load(_ context.Context, _ string) (*SessionCredentials, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.creds == nil {
		return nil, ErrCredentialsNotFound
	}
	cp := *f.creds
	return &cp, nil
}

func (f *failingSaveCredStore) Save(_ context.Context, _ string, creds *SessionCredentials) error {
	if f.failSave.Load() {
		return errors.New("keychain locked")
	}
	f.mu.Lock()
	cp := *creds
	f.creds = &cp
	f.mu.Unlock()
	return nil
}

func (f *failingSaveCredStore) Delete(_ context.Context, _ string) error {
	f.mu.Lock()
	f.creds = nil
	f.mu.Unlock()
	return nil
}

func TestSessionTokenSourcePreservesRotatedTokensWhenSaveFails(t *testing.T) {
	var seenRefreshTokens []string
	var mu sync.Mutex
	var calls atomic.Int32
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		mu.Lock()
		seenRefreshTokens = append(seenRefreshTokens, r.PostForm.Get("refresh_token"))
		mu.Unlock()
		n := calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"access-rot-%d","refresh_token":"refresh-rot-%d","token_type":"Bearer","expires_in":600}`, n, n)
	}))
	t.Cleanup(authSrv.Close)

	store := &failingSaveCredStore{
		creds: &SessionCredentials{
			Issuer:       authSrv.URL,
			ClientID:     "chef-cli",
			AccessToken:  "expired-access",
			RefreshToken: "refresh-init",
			TokenType:    "Bearer",
			ExpiresAt:    now.Add(-1 * time.Minute),
		},
	}
	store.failSave.Store(true)

	ts, err := NewSessionTokenSource(SessionTokenSourceConfig{
		Store: store,
		Key:   authSrv.URL,
		Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// First call refreshes successfully on the server, then fails to persist.
	if _, err := ts.Token(context.Background()); err == nil || !strings.Contains(err.Error(), "persist refreshed session") {
		t.Fatalf("expected persist error, got %v", err)
	}

	// While persistence still fails, subsequent calls must keep surfacing the
	// persist error (not hide the failure) without issuing another refresh.
	if _, err := ts.Token(context.Background()); err == nil || !strings.Contains(err.Error(), "persist refreshed session") {
		t.Fatalf("expected persist error on retry while store still failing, got %v", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("refresh calls while persist failing = %d; want 1", got)
	}

	// Once persistence recovers, the next call persists the preserved rotated
	// session without issuing another refresh and returns access-rot-1.
	store.failSave.Store(false)
	tok, err := ts.Token(context.Background())
	if err != nil || tok != "access-rot-1" {
		t.Fatalf("Token after persistence recovery = %q, %v; want access-rot-1", tok, err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("refresh calls after persistence recovery = %d; want 1", got)
	}
	persisted, err := store.Load(context.Background(), authSrv.URL)
	if err != nil || persisted.RefreshToken != "refresh-rot-1" {
		t.Fatalf("persisted after recovery = %+v, %v; want refresh-rot-1", persisted, err)
	}

	// When invalidated, refresh must use refresh-rot-1 (not stale refresh-init).
	ts.Invalidate("access-rot-1")
	tok2, err := ts.Token(context.Background())
	if err != nil || tok2 != "access-rot-2" {
		t.Fatalf("Token after invalidate = %q, %v; want access-rot-2", tok2, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seenRefreshTokens) != 2 || seenRefreshTokens[0] != "refresh-init" || seenRefreshTokens[1] != "refresh-rot-1" {
		t.Fatalf("seen refresh tokens = %v; want [refresh-init refresh-rot-1]", seenRefreshTokens)
	}
}

func TestSessionTokenSourceReloadsUpdatedSessionFromStore(t *testing.T) {
	var refreshCalls atomic.Int32
	var clockMu sync.Mutex
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		refreshCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"server-refresh","refresh_token":"server-rt","token_type":"Bearer","expires_in":600}`))
	}))
	t.Cleanup(authSrv.Close)

	store := &failingSaveCredStore{
		creds: &SessionCredentials{
			Issuer:       authSrv.URL,
			ClientID:     "chef-cli",
			AccessToken:  "access-v1",
			RefreshToken: "refresh-v1",
			TokenType:    "Bearer",
			ExpiresAt:    now.Add(10 * time.Minute),
		},
	}
	ts, err := NewSessionTokenSource(SessionTokenSourceConfig{
		Store: store,
		Key:   authSrv.URL,
		Clock: func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	tok1, err := ts.Token(context.Background())
	if err != nil || tok1 != "access-v1" {
		t.Fatalf("Token #1 = %q, %v; want access-v1", tok1, err)
	}

	// Simulate another process re-logging in and updating the store.
	if err := store.Save(context.Background(), authSrv.URL, &SessionCredentials{
		Issuer:       authSrv.URL,
		ClientID:     "chef-cli",
		AccessToken:  "access-v2",
		RefreshToken: "refresh-v2",
		TokenType:    "Bearer",
		ExpiresAt:    now.Add(2 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}

	// Advance past v1 expiry; Token must reload v2 from the store without hitting /oauth/token.
	clockMu.Lock()
	now = now.Add(15 * time.Minute)
	clockMu.Unlock()

	tok2, err := ts.Token(context.Background())
	if err != nil || tok2 != "access-v2" {
		t.Fatalf("Token #2 = %q, %v; want access-v2", tok2, err)
	}
	if got := refreshCalls.Load(); got != 0 {
		t.Fatalf("refresh calls = %d; want 0 when store has fresh session", got)
	}

	// Simulate another process running `chef-cli logout` (deleting from store).
	if err := store.Delete(context.Background(), authSrv.URL); err != nil {
		t.Fatal(err)
	}
	ts.Invalidate("access-v2")
	if _, err := ts.Token(context.Background()); !errors.Is(err, ErrCredentialsNotFound) {
		t.Fatalf("Token after external logout = %v; want ErrCredentialsNotFound", err)
	}
}

func TestSessionTokenSourceRecentSecretsBounded(t *testing.T) {
	store := &failingSaveCredStore{}
	ts, err := NewSessionTokenSource(SessionTokenSourceConfig{
		Store: store,
		Key:   DefaultAuthIssuer,
	})
	if err != nil {
		t.Fatal(err)
	}

	total := maxRecentSessionSecrets + 20
	ts.mu.Lock()
	for i := range total {
		ts.recordSecretLocked(fmt.Sprintf("secret-token-%03d", i))
	}
	gotLen := len(ts.recentSecrets)
	ts.mu.Unlock()

	if gotLen != maxRecentSessionSecrets {
		t.Fatalf("len(recentSecrets) = %d; want %d", gotLen, maxRecentSessionSecrets)
	}
	// Newest secret must be redacted; evicted oldest secret must no longer be retained.
	newest := fmt.Sprintf("secret-token-%03d", total-1)
	if redacted := ts.Redact("leak=" + newest); strings.Contains(redacted, newest) {
		t.Fatalf("newest secret %q was not redacted: %q", newest, redacted)
	}
	if redacted := ts.Redact("old=secret-token-000"); !strings.Contains(redacted, "secret-token-000") {
		t.Fatalf("expected evicted oldest secret to no longer be retained, got %q", redacted)
	}
}

func TestSessionTokenSourceRedactsMoreThanEightSecrets(t *testing.T) {
	var calls atomic.Int32
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"rot-access-%d","refresh_token":"rot-refresh-%d","token_type":"Bearer","expires_in":600}`, n, n)
	}))
	t.Cleanup(authSrv.Close)

	store := &failingSaveCredStore{
		creds: &SessionCredentials{
			Issuer:       authSrv.URL,
			ClientID:     "chef-cli",
			AccessToken:  "rot-access-0",
			RefreshToken: "rot-refresh-0",
			TokenType:    "Bearer",
			ExpiresAt:    now.Add(-1 * time.Minute),
		},
	}
	ts, err := NewSessionTokenSource(SessionTokenSourceConfig{
		Store: store,
		Key:   authSrv.URL,
		Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	for i := 1; i <= 5; i++ {
		tok, err := ts.Token(context.Background())
		if err != nil {
			t.Fatalf("rotation %d failed: %v", i, err)
		}
		ts.Invalidate(tok)
	}

	// 12 distinct secrets have now been observed; the very first ones must still be redacted.
	redacted := ts.Redact("old=rot-access-0 oldref=rot-refresh-0 latest=rot-access-5")
	for _, secret := range []string{"rot-access-0", "rot-refresh-0", "rot-access-5"} {
		if strings.Contains(redacted, secret) {
			t.Fatalf("secret %q leaked in %q", secret, redacted)
		}
	}
}

func TestSessionTokenSourceConcurrentInvalidateAndRefreshRace(t *testing.T) {
	var calls atomic.Int32
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"race-access-%d","refresh_token":"race-refresh-%d","token_type":"Bearer","expires_in":600}`, n, n)
	}))
	t.Cleanup(authSrv.Close)

	store := &failingSaveCredStore{
		creds: &SessionCredentials{
			Issuer:       authSrv.URL,
			ClientID:     "chef-cli",
			AccessToken:  "race-access-0",
			RefreshToken: "race-refresh-0",
			TokenType:    "Bearer",
			ExpiresAt:    now.Add(-1 * time.Minute),
		},
	}
	ts, err := NewSessionTokenSource(SessionTokenSourceConfig{
		Store: store,
		Key:   authSrv.URL,
		Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 20 {
				tok, err := ts.Token(context.Background())
				if err != nil {
					t.Errorf("Token failed: %v", err)
					return
				}
				ts.Invalidate(tok)
			}
		})
	}
	wg.Wait()
}

type blockingLoadCredStore struct {
	mu     sync.Mutex
	creds  *SessionCredentials
	onLoad func()
}

func (b *blockingLoadCredStore) Backend() string { return "blocking-mem" }

func (b *blockingLoadCredStore) Load(_ context.Context, _ string) (*SessionCredentials, error) {
	b.mu.Lock()
	hook := b.onLoad
	b.mu.Unlock()
	if hook != nil {
		hook()
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.creds == nil {
		return nil, ErrCredentialsNotFound
	}
	cp := *b.creds
	return &cp, nil
}

func (b *blockingLoadCredStore) Save(_ context.Context, _ string, creds *SessionCredentials) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	cp := *creds
	b.creds = &cp
	return nil
}

func (b *blockingLoadCredStore) Delete(_ context.Context, _ string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.creds = nil
	return nil
}

func TestSessionTokenSourceInvalidateDuringStoreLoadRefreshes(t *testing.T) {
	var refreshCalls atomic.Int32
	var clockMu sync.Mutex
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		refreshCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"access-v2","refresh_token":"refresh-v2","token_type":"Bearer","expires_in":3600}`))
	}))
	t.Cleanup(authSrv.Close)

	store := &blockingLoadCredStore{
		creds: &SessionCredentials{
			Issuer:       authSrv.URL,
			ClientID:     "chef-cli",
			AccessToken:  "access-v1",
			RefreshToken: "refresh-v1",
			TokenType:    "Bearer",
			ExpiresAt:    now.Add(10 * time.Minute),
		},
	}
	ts, err := NewSessionTokenSource(SessionTokenSourceConfig{
		Store: store,
		Key:   authSrv.URL,
		Clock: func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Prime cache with access-v1 (refreshAt = now + 8m).
	tok1, err := ts.Token(context.Background())
	if err != nil || tok1 != "access-v1" {
		t.Fatalf("Token #1 = %q, %v; want access-v1", tok1, err)
	}

	// Store still holds access-v1 with a longer expiry so loadOrRefresh would
	// consider it valid unless concurrent Invalidate("access-v1") is observed.
	store.mu.Lock()
	store.creds.ExpiresAt = now.Add(2 * time.Hour)
	loadEntered := make(chan struct{})
	releaseLoad := make(chan struct{})
	var once sync.Once
	store.onLoad = func() {
		once.Do(func() {
			close(loadEntered)
			<-releaseLoad
		})
	}
	store.mu.Unlock()

	// Advance past initial refreshAt (now + 9m30s) so Token() enters loadOrRefresh -> store.Load.
	clockMu.Lock()
	now = now.Add(10 * time.Minute)
	clockMu.Unlock()

	type res struct {
		tok string
		err error
	}
	resCh := make(chan res, 1)
	go func() {
		tok, err := ts.Token(context.Background())
		resCh <- res{tok: tok, err: err}
	}()

	<-loadEntered
	if !ts.Invalidate("access-v1") {
		t.Fatal("expected Invalidate(access-v1) to return true")
	}
	close(releaseLoad)

	got := <-resCh
	if got.err != nil {
		t.Fatalf("Token #2 failed: %v", got.err)
	}
	if got.tok != "access-v2" {
		t.Fatalf("Token #2 = %q; want access-v2 after concurrent Invalidate during store.Load", got.tok)
	}
	if refreshCalls.Load() != 1 {
		t.Fatalf("refresh calls = %d; want 1", refreshCalls.Load())
	}
}

func TestSessionTokenSourceFlushesPersistPendingBeforeRefresh(t *testing.T) {
	t.Run("expired_while_persist_pending", func(t *testing.T) {
		var calls atomic.Int32
		var failRefresh atomic.Bool
		var clockMu sync.Mutex
		now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

		authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			n := calls.Add(1)
			if failRefresh.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"access_token":"access-rot-%d","refresh_token":"refresh-rot-%d","token_type":"Bearer","expires_in":600}`, n, n)
		}))
		t.Cleanup(authSrv.Close)

		store := &failingSaveCredStore{
			creds: &SessionCredentials{
				Issuer:       authSrv.URL,
				ClientID:     "chef-cli",
				AccessToken:  "access-init",
				RefreshToken: "refresh-init",
				TokenType:    "Bearer",
				ExpiresAt:    now.Add(-1 * time.Minute),
			},
		}
		store.failSave.Store(true)

		ts, err := NewSessionTokenSource(SessionTokenSourceConfig{
			Store: store,
			Key:   authSrv.URL,
			Clock: func() time.Time {
				clockMu.Lock()
				defer clockMu.Unlock()
				return now
			},
		})
		if err != nil {
			t.Fatal(err)
		}

		// Initial refresh rotates to refresh-rot-1, but Save fails -> persistPending = true.
		if _, err := ts.Token(context.Background()); err == nil || !strings.Contains(err.Error(), "persist refreshed session") {
			t.Fatalf("first Token err = %v; want persist error", err)
		}

		// Advance clock past access-rot-1 expiry while Save still fails.
		clockMu.Lock()
		now = now.Add(20 * time.Minute)
		clockMu.Unlock()

		if _, err := ts.Token(context.Background()); err == nil || !strings.Contains(err.Error(), "persist refreshed session") {
			t.Fatalf("expired retry while Save failing err = %v; want persist error", err)
		}
		if got := calls.Load(); got != 1 {
			t.Fatalf("refresh calls while Save failing = %d; want 1 (must not spend unsaved refresh token)", got)
		}

		// Now Save recovers, but the next refresh fails. The rotated session must
		// be flushed to the store BEFORE refreshSession is attempted.
		store.failSave.Store(false)
		failRefresh.Store(true)

		if _, err := ts.Token(context.Background()); err == nil {
			t.Fatal("expected refresh failure from HTTP 500")
		}
		persisted, err := store.Load(context.Background(), authSrv.URL)
		if err != nil || persisted.RefreshToken != "refresh-rot-1" {
			t.Fatalf("persisted = %+v, %v; want refresh-rot-1 flushed before refresh", persisted, err)
		}
		if got := calls.Load(); got != 2 {
			t.Fatalf("refresh calls after flush = %d; want 2", got)
		}
	})

	t.Run("invalidated_while_persist_pending", func(t *testing.T) {
		var calls atomic.Int32
		now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

		authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			n := calls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"access_token":"access-rot-%d","refresh_token":"refresh-rot-%d","token_type":"Bearer","expires_in":600}`, n, n)
		}))
		t.Cleanup(authSrv.Close)

		credPath := filepath.Join(t.TempDir(), "creds.json")
		fileStore, err := NewFileCredentialStore(credPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := fileStore.Save(context.Background(), authSrv.URL, &SessionCredentials{
			Issuer:       authSrv.URL,
			ClientID:     "chef-cli",
			AccessToken:  "access-init",
			RefreshToken: "refresh-init",
			TokenType:    "Bearer",
			ExpiresAt:    now.Add(-1 * time.Minute),
		}); err != nil {
			t.Fatal(err)
		}

		var failSave atomic.Bool
		failSave.Store(true)
		store := &delegatingFailSaveStore{inner: fileStore, failSave: &failSave}

		ts, err := NewSessionTokenSource(SessionTokenSourceConfig{
			Store: store,
			Key:   authSrv.URL,
			Clock: func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}

		if _, err := ts.Token(context.Background()); err == nil || !strings.Contains(err.Error(), "persist refreshed session") {
			t.Fatalf("first Token err = %v; want persist error", err)
		}
		if !ts.Invalidate("access-rot-1") {
			t.Fatal("expected Invalidate(access-rot-1) to return true")
		}

		// While Save still fails, Token must not spend refresh-rot-1.
		if _, err := ts.Token(context.Background()); err == nil || !strings.Contains(err.Error(), "persist refreshed session") {
			t.Fatalf("invalidated retry while Save failing err = %v; want persist error", err)
		}
		if got := calls.Load(); got != 1 {
			t.Fatalf("refresh calls while Save failing = %d; want 1", got)
		}

		// Once Save recovers, flush persists access-rot-1/refresh-rot-1 cleanly
		// (passing FileCredentialStore.Save Validate) and then refreshes to access-rot-2.
		failSave.Store(false)
		tok, err := ts.Token(context.Background())
		if err != nil || tok != "access-rot-2" {
			t.Fatalf("Token after recovery = %q, %v; want access-rot-2", tok, err)
		}
		if got := calls.Load(); got != 2 {
			t.Fatalf("refresh calls after recovery = %d; want 2", got)
		}
	})
}

type delegatingFailSaveStore struct {
	inner    CredentialStore
	failSave *atomic.Bool
}

func (d *delegatingFailSaveStore) Backend() string { return d.inner.Backend() }

func (d *delegatingFailSaveStore) Load(ctx context.Context, key string) (*SessionCredentials, error) {
	return d.inner.Load(ctx, key)
}

func (d *delegatingFailSaveStore) Save(ctx context.Context, key string, creds *SessionCredentials) error {
	if d.failSave.Load() {
		return errors.New("keychain locked")
	}
	return d.inner.Save(ctx, key, creds)
}

func (d *delegatingFailSaveStore) Delete(ctx context.Context, key string) error {
	return d.inner.Delete(ctx, key)
}

func TestSessionTokenSourceRejectsMismatchedStoredIssuer(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	t.Run("tampered_issuer_rejected", func(t *testing.T) {
		var evilCalls atomic.Int32
		evilSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			evilCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"evil-access","refresh_token":"evil-refresh","token_type":"Bearer","expires_in":600}`))
		}))
		t.Cleanup(evilSrv.Close)

		store := &failingSaveCredStore{
			creds: &SessionCredentials{
				Issuer:       evilSrv.URL,
				ClientID:     "chef-cli",
				AccessToken:  "expired-access",
				RefreshToken: "sensitive-refresh-token",
				TokenType:    "Bearer",
				ExpiresAt:    now.Add(-1 * time.Minute),
			},
		}
		ts, err := NewSessionTokenSource(SessionTokenSourceConfig{
			Store: store,
			Key:   "https://trusted-auth.example.invalid",
			Clock: func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}

		if _, err := ts.Token(context.Background()); err == nil || !strings.Contains(err.Error(), "does not match credential key") {
			t.Fatalf("Token err = %v; want issuer mismatch error", err)
		}
		if got := evilCalls.Load(); got != 0 {
			t.Fatalf("evil server calls = %d; want 0", got)
		}
	})

	t.Run("trailing_slash_normalized_issuer_allowed", func(t *testing.T) {
		var refreshCalls atomic.Int32
		authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			refreshCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"fresh-access","refresh_token":"fresh-refresh","token_type":"Bearer","expires_in":600}`))
		}))
		t.Cleanup(authSrv.Close)

		store := &failingSaveCredStore{
			creds: &SessionCredentials{
				Issuer:       authSrv.URL + "/",
				ClientID:     "chef-cli",
				AccessToken:  "expired-access",
				RefreshToken: "init-refresh",
				TokenType:    "Bearer",
				ExpiresAt:    now.Add(-1 * time.Minute),
			},
		}
		ts, err := NewSessionTokenSource(SessionTokenSourceConfig{
			Store: store,
			Key:   authSrv.URL,
			Clock: func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}

		tok, err := ts.Token(context.Background())
		if err != nil || tok != "fresh-access" {
			t.Fatalf("Token = %q, %v; want fresh-access", tok, err)
		}
		if got := refreshCalls.Load(); got != 1 {
			t.Fatalf("refresh calls = %d; want 1", got)
		}
	})
}
