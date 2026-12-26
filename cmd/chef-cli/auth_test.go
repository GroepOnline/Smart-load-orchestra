package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

func isolateAuthEnv(t *testing.T) string {
	t.Helper()
	isolateEnv(t)
	cfgDir := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", cfgDir)
	t.Setenv("HOME", cfgDir)
	t.Setenv(auth.EnvAuthTokenURL, "")
	t.Setenv(auth.EnvAuthIssuer, "")
	t.Setenv(auth.EnvAuthClientID, "")
	t.Setenv(auth.EnvAuthClientSecret, "")
	t.Setenv(auth.EnvAuthClientSecretFile, "")
	t.Setenv(auth.EnvAuthPrivateKeyFile, "")
	t.Setenv(auth.EnvAuthPrivateKeyID, "")
	t.Setenv(auth.EnvAuthMethod, "")
	t.Setenv(auth.EnvAuthResource, "")
	t.Setenv(auth.EnvAuthScope, "")
	resetCLITokenCache()
	t.Cleanup(resetCLITokenCache)
	return cfgDir
}

func stubInteractiveHooks(t *testing.T, opener func(string) error, headless bool) {
	t.Helper()
	oldOpener := browserOpener
	oldHeadless := headlessCheck
	oldSleep := deviceSleepFunc
	browserOpener = opener
	headlessCheck = func() bool { return headless }
	deviceSleepFunc = func(_ context.Context, _ time.Duration) error { return nil }
	t.Cleanup(func() {
		browserOpener = oldOpener
		headlessCheck = oldHeadless
		deviceSleepFunc = oldSleep
	})
}

func TestCLILoginPKCEWhoamiStatusLogout(t *testing.T) {
	isolateAuthEnv(t)

	const (
		accessTok  = "cli-pkce-access-secret-999"
		refreshTok = "cli-pkce-refresh-secret-888"
	)

	var (
		mu            sync.Mutex
		seenChallenge string
		revokedTokens []string
		oauthSrv      *httptest.Server
	)
	oauthSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/.well-known/oauth-authorization-server":
			_ = json.NewEncoder(w).Encode(auth.AuthorizationServerMetadata{
				Issuer:                        oauthSrv.URL,
				AuthorizationEndpoint:         oauthSrv.URL + "/authorize",
				TokenEndpoint:                 oauthSrv.URL + "/oauth/token",
				RevocationEndpoint:            oauthSrv.URL + "/oauth/revoke",
				DeviceAuthorizationEndpoint:   oauthSrv.URL + "/oauth/device_authorization",
				CodeChallengeMethodsSupported: []string{"S256"},
			})
		case "/oauth/token":
			_ = r.ParseForm()
			verifier := r.Form.Get("code_verifier")
			sum := sha256.Sum256([]byte(verifier))
			mu.Lock()
			want := seenChallenge
			mu.Unlock()
			if got := base64.RawURLEncoding.EncodeToString(sum[:]); got != want {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"invalid_grant"}`))
				return
			}
			_, _ = fmt.Fprintf(w, `{"access_token":%q,"refresh_token":%q,"token_type":"Bearer","expires_in":600,"scope":"control:read"}`, accessTok, refreshTok)
		case "/oauth/revoke":
			_ = r.ParseForm()
			mu.Lock()
			revokedTokens = append(revokedTokens, r.Form.Get("token_type_hint")+":"+r.Form.Get("token"))
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(oauthSrv.Close)

	stubInteractiveHooks(t, func(authURL string) error {
		parsed, err := url.Parse(authURL)
		if err != nil {
			return err
		}
		q := parsed.Query()
		mu.Lock()
		seenChallenge = q.Get("code_challenge")
		mu.Unlock()
		cbURL, err := url.Parse(q.Get("redirect_uri"))
		if err != nil {
			return err
		}
		cbURL.RawQuery = url.Values{"code": {"cli-auth-code"}, "state": {q.Get("state")}, "iss": {oauthSrv.URL}}.Encode()
		go func() {
			res, reqErr := http.Get(cbURL.String())
			if reqErr == nil {
				_ = res.Body.Close()
			}
		}()
		return nil
	}, false)

	t.Setenv(auth.EnvAuthIssuer, oauthSrv.URL)

	// 1. Login via PKCE.
	stdout, stderr, err := runCLI(t, []string{"login", "--scope", "control:read", "--json"}, "")
	if err != nil {
		t.Fatalf("login failed: %v (stderr=%s)", err, stderr)
	}
	if strings.Contains(stdout+stderr, accessTok) || strings.Contains(stdout+stderr, refreshTok) {
		t.Fatalf("login output leaked token! stdout=%s stderr=%s", stdout, stderr)
	}
	var summary loginSummary
	if err := json.Unmarshal([]byte(stdout), &summary); err != nil {
		t.Fatalf("unmarshal login json: %v\n%s", err, stdout)
	}
	if summary.Flow != "pkce" || !summary.HasRefreshToken || summary.Issuer != oauthSrv.URL {
		t.Fatalf("unexpected login summary: %+v", summary)
	}
	if runtime.GOOS != "windows" {
		info, statErr := os.Stat(summary.SessionFile)
		if statErr != nil {
			t.Fatalf("stat session file: %v", statErr)
		}
		if got := info.Mode().Perm(); got != 0o600 {
			t.Fatalf("session file perm = %04o; want 0600", got)
		}
	}

	// 2. Whoami uses the cached session without env tokens.
	ctrlSrv := whoamiServer(t, http.StatusOK, `{"subject":"operator@chefgroep.online"}`, func(r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer "+accessTok {
			t.Errorf("Authorization = %q; want Bearer cached token", got)
		}
	})
	t.Cleanup(ctrlSrv.Close)

	out, _, err := runCLI(t, []string{"whoami", "--endpoint", ctrlSrv.URL}, "")
	if err != nil {
		t.Fatalf("whoami with cached session failed: %v", err)
	}
	if !strings.Contains(out, "operator@chefgroep.online") {
		t.Fatalf("whoami output = %s", out)
	}

	// 3. auth status (text & JSON) never leaks tokens.
	statusText, _, err := runCLI(t, []string{"auth", "status"}, "")
	if err != nil {
		t.Fatalf("auth status failed: %v", err)
	}
	if !strings.Contains(statusText, "source: cached_session") || strings.Contains(statusText, accessTok) || strings.Contains(statusText, refreshTok) {
		t.Fatalf("unexpected auth status text:\n%s", statusText)
	}
	statusJSON, _, err := runCLI(t, []string{"auth", "status", "--json"}, "")
	if err != nil {
		t.Fatalf("auth status --json failed: %v", err)
	}
	var report authStatusReport
	if err := json.Unmarshal([]byte(statusJSON), &report); err != nil {
		t.Fatalf("unmarshal auth status: %v", err)
	}
	if report.Source != "cached_session" || !report.Authenticated || !report.HasRefreshToken {
		t.Fatalf("unexpected auth status report: %+v", report)
	}

	// 4. Logout revokes tokens and deletes the local session file.
	logoutOut, logoutErr, err := runCLI(t, []string{"logout", "--json"}, "")
	if err != nil {
		t.Fatalf("logout failed: %v (stderr=%s)", err, logoutErr)
	}
	var lsum logoutSummary
	if err := json.Unmarshal([]byte(logoutOut), &lsum); err != nil {
		t.Fatalf("unmarshal logout: %v", err)
	}
	if lsum.Status != "logged_out" || !lsum.Revoked {
		t.Fatalf("unexpected logout summary: %+v", lsum)
	}
	if _, statErr := os.Stat(summary.SessionFile); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected session file removed after logout, stat err = %v", statErr)
	}
	mu.Lock()
	gotRevoked := append([]string(nil), revokedTokens...)
	mu.Unlock()
	wantRevoked := map[string]bool{
		"refresh_token:" + refreshTok: true,
		"access_token:" + accessTok:   true,
	}
	for _, revoked := range gotRevoked {
		delete(wantRevoked, revoked)
	}
	if len(gotRevoked) != 2 || len(wantRevoked) != 0 {
		t.Fatalf("expected both refresh and access tokens revoked, got %v (missing %v)", gotRevoked, wantRevoked)
	}

	// 5. Second logout reports not_logged_in cleanly.
	againOut, _, err := runCLI(t, []string{"logout"}, "")
	if err != nil || !strings.Contains(againOut, "No cached session") {
		t.Fatalf("second logout = %q, %v", againOut, err)
	}
}

func TestCLILoginDeviceAndHeadlessFallback(t *testing.T) {
	for _, tc := range []struct {
		name      string
		args      []string
		headless  bool
		openErr   error
		wantInErr string
	}{
		{
			name: "explicit --device",
			args: []string{"login", "--device"},
		},
		{
			name:      "headless fallback",
			args:      []string{"login"},
			headless:  true,
			wantInErr: "falling back to device authorization flow",
		},
		{
			name:      "browser failure fallback",
			args:      []string{"login"},
			headless:  false,
			openErr:   errors.New("no display"),
			wantInErr: "falling back to device authorization flow",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolateAuthEnv(t)
			var polls atomic.Int32
			var oauthSrv *httptest.Server
			oauthSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/.well-known/oauth-authorization-server":
					_ = json.NewEncoder(w).Encode(auth.AuthorizationServerMetadata{
						Issuer:                      oauthSrv.URL,
						AuthorizationEndpoint:       oauthSrv.URL + "/authorize",
						TokenEndpoint:               oauthSrv.URL + "/oauth/token",
						DeviceAuthorizationEndpoint: oauthSrv.URL + "/oauth/device_authorization",
					})
				case "/oauth/device_authorization":
					_, _ = w.Write([]byte(`{"device_code":"dev-code-1","user_code":"WXYZ-9999","verification_uri":"https://auth.example.invalid/device","expires_in":300,"interval":1}`))
				case "/oauth/token":
					switch polls.Add(1) {
					case 1:
						w.WriteHeader(http.StatusBadRequest)
						_, _ = w.Write([]byte(`{"error":"authorization_pending"}`))
					case 2:
						w.WriteHeader(http.StatusBadRequest)
						_, _ = w.Write([]byte(`{"error":"slow_down"}`))
					default:
						_, _ = w.Write([]byte(`{"access_token":"cli-device-tok","token_type":"Bearer","expires_in":300}`))
					}
				}
			}))
			t.Cleanup(oauthSrv.Close)

			stubInteractiveHooks(t, func(string) error { return tc.openErr }, tc.headless)
			t.Setenv(auth.EnvAuthIssuer, oauthSrv.URL)

			stdout, stderr, err := runCLI(t, tc.args, "")
			if err != nil {
				t.Fatalf("login failed: %v (stderr=%s)", err, stderr)
			}
			if !strings.Contains(stderr, "WXYZ-9999") || !strings.Contains(stdout, "Logged in (device)") {
				t.Fatalf("unexpected output: stdout=%q stderr=%q", stdout, stderr)
			}
			if tc.wantInErr != "" && !strings.Contains(stderr, tc.wantInErr) {
				t.Fatalf("stderr missing %q: %s", tc.wantInErr, stderr)
			}
			if strings.Contains(stdout+stderr, "cli-device-tok") || strings.Contains(stdout+stderr, "dev-code-1") {
				t.Fatalf("output leaked token or device_code")
			}
		})
	}
}

func TestCLICachedSessionRefresh401AndPrecedence(t *testing.T) {
	isolateAuthEnv(t)

	var refreshCount atomic.Int32
	oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		n := refreshCount.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"refreshed-cli-tok-%d","refresh_token":"rotated-cli-ref-%d","token_type":"Bearer","expires_in":300}`, n, n)
	}))
	t.Cleanup(oauthSrv.Close)

	t.Setenv(auth.EnvAuthIssuer, oauthSrv.URL)
	store, err := auth.DefaultSessionStore()
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Save(auth.SessionRecord{
		Issuer:        oauthSrv.URL,
		Resource:      auth.DefaultAuthResource,
		ClientID:      auth.DefaultAuthClientID,
		TokenEndpoint: oauthSrv.URL + "/oauth/token",
		AccessToken:   "expired-cli-tok",
		RefreshToken:  "initial-cli-ref",
		ObtainedAt:    time.Now().Add(-10 * time.Minute),
		ExpiresAt:     time.Now().Add(-1 * time.Minute),
		Flow:          "pkce",
	}); err != nil {
		t.Fatal(err)
	}

	// Control plane rejects refreshed-cli-tok-1 with 401 and accepts refreshed-cli-tok-2.
	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer refreshed-cli-tok-2" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"subject":"refreshed-human"}`))
	}))
	t.Cleanup(ctrlSrv.Close)

	out, stderr, err := runCLI(t, []string{"whoami", "--endpoint", ctrlSrv.URL}, "")
	if err != nil {
		t.Fatalf("whoami failed: %v (stderr=%s)", err, stderr)
	}
	if !strings.Contains(out, "refreshed-human") {
		t.Fatalf("whoami output = %s", out)
	}
	if got := refreshCount.Load(); got != 2 {
		t.Fatalf("refreshCount = %d; want 2 (initial expiry refresh + 401 retry)", got)
	}

	// Precedence: CHEF_AUTH_TOKEN overrides cached session.
	t.Setenv(envAuthToken, "static-override-tok")
	staticSrv := whoamiServer(t, http.StatusOK, `{"subject":"static-user"}`, func(r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer static-override-tok" {
			t.Errorf("Authorization = %q; want static override", got)
		}
	})
	t.Cleanup(staticSrv.Close)
	if _, _, err := runCLI(t, []string{"whoami", "--endpoint", staticSrv.URL}, ""); err != nil {
		t.Fatalf("whoami with static override failed: %v", err)
	}

	// Precedence: CHEF_AUTH_TOKEN_URL overrides both CHEF_AUTH_TOKEN and cached session.
	m2mSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"m2m-override-tok","token_type":"Bearer","expires_in":300}`))
	}))
	t.Cleanup(m2mSrv.Close)
	t.Setenv(auth.EnvAuthTokenURL, m2mSrv.URL+"/oauth/token")
	t.Setenv(auth.EnvAuthClientID, "svc-m2m")
	t.Setenv(auth.EnvAuthClientSecret, "m2m-secret")

	m2mCtrlSrv := whoamiServer(t, http.StatusOK, `{"subject":"svc-m2m"}`, func(r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer m2m-override-tok" {
			t.Errorf("Authorization = %q; want m2m override", got)
		}
	})
	t.Cleanup(m2mCtrlSrv.Close)
	if _, _, err := runCLI(t, []string{"whoami", "--endpoint", m2mCtrlSrv.URL}, ""); err != nil {
		t.Fatalf("whoami with m2m override failed: %v", err)
	}

	// Verify session file still exists under XDG_CONFIG_HOME.
	if _, err := os.Stat(filepath.Join(os.Getenv("XDG_CONFIG_HOME"), "chef-cli", "session.json")); err != nil {
		t.Fatalf("expected session file intact: %v", err)
	}
}

func TestCLIAuthHelpAndSubcommandErrors(t *testing.T) {
	isolateAuthEnv(t)
	for _, args := range [][]string{
		{"login", "-h"},
		{"logout", "-h"},
		{"auth", "-h"},
		{"auth", "status", "-h"},
	} {
		if _, _, err := runCLI(t, args, ""); err != nil {
			t.Errorf("run(%v) = %v; want nil", args, err)
		}
	}
	for _, args := range [][]string{
		{"auth"},
		{"auth", "unknown"},
		{"login", "extra"},
		{"logout", "extra"},
		{"auth", "status", "extra"},
	} {
		if _, _, err := runCLI(t, args, ""); err == nil {
			t.Errorf("run(%v) succeeded; want error", args)
		}
	}
}

func TestCollectAuthStatusValidatesM2MEnv(t *testing.T) {
	isolateAuthEnv(t)
	key := resolveInteractiveSessionKey("", "", "")

	// CHEF_AUTH_TOKEN_URL set without credentials must report authenticated=false.
	t.Setenv(auth.EnvAuthTokenURL, "https://auth.example.invalid/oauth/token")
	rep := collectAuthStatus(key)
	if rep.Source != "oauth_m2m_env" || rep.Authenticated {
		t.Fatalf("incomplete M2M env report = %+v; want source=oauth_m2m_env authenticated=false", rep)
	}

	// With valid client credentials, collectAuthStatus reports authenticated=true.
	t.Setenv(auth.EnvAuthClientID, "svc-cli")
	t.Setenv(auth.EnvAuthClientSecret, "top-secret")
	rep = collectAuthStatus(key)
	if rep.Source != "oauth_m2m_env" || !rep.Authenticated {
		t.Fatalf("valid M2M env report = %+v; want source=oauth_m2m_env authenticated=true", rep)
	}
}

func TestExecuteLoginFlowPreservesBrowserOpenErrorChain(t *testing.T) {
	isolateAuthEnv(t)
	errSentinel := errors.New("xdg-open missing")
	prevOpener := browserOpener
	prevHeadless := headlessCheck
	browserOpener = func(string) error { return errSentinel }
	headlessCheck = func() bool { return false }
	t.Cleanup(func() {
		browserOpener = prevOpener
		headlessCheck = prevHeadless
	})

	hc, err := newOAuthHTTPClient()
	if err != nil {
		t.Fatal(err)
	}
	meta := auth.AuthorizationServerMetadata{
		Issuer:                        "https://auth.example.invalid",
		AuthorizationEndpoint:         "https://auth.example.invalid/authorize",
		TokenEndpoint:                 "https://auth.example.invalid/oauth/token",
		CodeChallengeMethodsSupported: []string{"S256"},
	}
	_, err = executeLoginFlow(context.Background(), loginOptions{
		issuer:   meta.Issuer,
		resource: auth.DefaultAuthResource,
		clientID: "chef-cli",
	}, meta, hc, io.Discard)
	if !errors.Is(err, errBrowserLaunchFailed) || !errors.Is(err, errSentinel) {
		t.Fatalf("executeLoginFlow err = %v; want wrapped errBrowserLaunchFailed and errSentinel", err)
	}
}

func TestCachedSessionTokenSourceSurfacesErrors(t *testing.T) {
	isolateAuthEnv(t)

	// 1. Corrupt session.json must surface an error rather than sending anonymous requests.
	store, err := auth.DefaultSessionStore()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(store.Path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(store.Path, []byte("{corrupt-session"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cachedSessionTokenSource(); !errors.Is(err, auth.ErrCorruptSessionFile) {
		t.Fatalf("cachedSessionTokenSource on corrupt file = %v; want ErrCorruptSessionFile", err)
	}

	// 2. Unopenable config directory must surface DefaultSessionStore error.
	if runtime.GOOS != "windows" {
		t.Setenv("XDG_CONFIG_HOME", "")
		t.Setenv("HOME", "")
		if _, _, err := cachedSessionTokenSource(); err == nil {
			t.Fatal("cachedSessionTokenSource with unset HOME/XDG_CONFIG_HOME succeeded; want error")
		}
	}
}

func TestCLILogoutPreservesConcurrentLoginAndClearsCorruptSession(t *testing.T) {
	isolateAuthEnv(t)

	store, err := auth.DefaultSessionStore()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)

	var oauthSrv *httptest.Server
	var concurrentKey auth.SessionKey
	oauthSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/oauth/revoke" {
			// Simulate a concurrent `chef-cli login` saving a newer session while logout is revoking.
			_ = store.Save(auth.SessionRecord{
				Issuer:             concurrentKey.Issuer,
				Resource:           concurrentKey.Resource,
				ClientID:           concurrentKey.ClientID,
				TokenEndpoint:      oauthSrv.URL + "/oauth/token",
				RevocationEndpoint: oauthSrv.URL + "/oauth/revoke",
				AccessToken:        "newer-login-access",
				RefreshToken:       "newer-login-refresh",
				ObtainedAt:         now.Add(5 * time.Second),
				ExpiresAt:          now.Add(10 * time.Minute),
				Flow:               "pkce",
			})
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(oauthSrv.Close)

	t.Setenv(auth.EnvAuthIssuer, oauthSrv.URL)
	concurrentKey = resolveInteractiveSessionKey("", "", "")
	if err := store.Save(auth.SessionRecord{
		Issuer:             concurrentKey.Issuer,
		Resource:           concurrentKey.Resource,
		ClientID:           concurrentKey.ClientID,
		TokenEndpoint:      oauthSrv.URL + "/oauth/token",
		RevocationEndpoint: oauthSrv.URL + "/oauth/revoke",
		AccessToken:        "older-access",
		RefreshToken:       "older-refresh",
		ObtainedAt:         now,
		ExpiresAt:          now.Add(5 * time.Minute),
		Flow:               "pkce",
	}); err != nil {
		t.Fatal(err)
	}

	if _, stderr, err := runCLI(t, []string{"logout", "--json"}, ""); err != nil {
		t.Fatalf("logout failed: %v (stderr=%s)", err, stderr)
	}
	got, err := store.Load(concurrentKey)
	if err != nil || got.AccessToken != "newer-login-access" {
		t.Fatalf("concurrent login session lost after logout: %+v, %v", got, err)
	}

	// Corrupt session.json can be cleared by `chef-cli logout`.
	if err := os.WriteFile(store.Path, []byte("{corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, stderr, err := runCLI(t, []string{"logout", "--json"}, ""); err != nil {
		t.Fatalf("logout on corrupt session failed: %v (stderr=%s)", err, stderr)
	}
	if _, statErr := os.Stat(store.Path); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected corrupt session file deleted by logout, stat err = %v", statErr)
	}
}
