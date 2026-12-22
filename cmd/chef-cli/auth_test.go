package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

func withFastDeviceFlow(t *testing.T, clock func() time.Time) {
	t.Helper()
	origFactory := newDeviceFlowClient
	origClock := authClock
	authClock = clock
	newDeviceFlowClient = func() (*auth.DeviceFlowClient, error) {
		return auth.NewDeviceFlowClient(auth.DeviceFlowConfig{
			Component: "cli",
			Version:   cliVersion(),
			Clock:     clock,
			Sleep:     func(_ context.Context, _ time.Duration) error { return nil },
		})
	}
	t.Cleanup(func() {
		newDeviceFlowClient = origFactory
		authClock = origClock
	})
}

func TestCLILoginWhoamiLogoutEndToEnd(t *testing.T) {
	const (
		secretDeviceCode  = "dev-code-never-print"
		secretAccessToken = "device-jwt-never-print"
	)

	var (
		issuerURL     string
		pollCount     atomic.Int32
		revokedTokens atomic.Int32
		gotResource   string
		gotScope      string
	)
	oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/.well-known/oauth-authorization-server":
			_, _ = fmt.Fprintf(w, `{
				"issuer": %q,
				"device_authorization_endpoint": "%s/oauth/device_authorization",
				"token_endpoint": "%s/oauth/token",
				"revocation_endpoint": "%s/oauth/revoke"
			}`, issuerURL, issuerURL, issuerURL, issuerURL)
		case "/oauth/device_authorization":
			_ = r.ParseForm()
			gotResource = r.FormValue("resource")
			gotScope = r.FormValue("scope")
			_, _ = fmt.Fprintf(w, `{
				"device_code": %q,
				"user_code": "WXYZ-9876",
				"verification_uri": "%s/device",
				"verification_uri_complete": "%s/device?user_code=WXYZ-9876",
				"expires_in": 600,
				"interval": 5
			}`, secretDeviceCode, issuerURL, issuerURL)
		case "/oauth/token":
			if pollCount.Add(1) == 1 {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"authorization_pending"}`))
				return
			}
			_, _ = fmt.Fprintf(w, `{"access_token":%q,"token_type":"Bearer","expires_in":300,"scope":"control:read"}`, secretAccessToken)
		case "/oauth/revoke":
			_ = r.ParseForm()
			if r.FormValue("token") == secretAccessToken {
				revokedTokens.Add(1)
			}
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	issuerURL = oauthSrv.URL
	t.Cleanup(oauthSrv.Close)

	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+secretAccessToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"subject":"operator@chefgroep.online"}`))
	}))
	t.Cleanup(ctrlSrv.Close)

	isolateEnv(t)
	t.Setenv(auth.EnvAuthTokenURL, "")
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	withFastDeviceFlow(t, func() time.Time { return now })

	// 1. Login via device flow.
	stdout, stderr, err := runCLI(t, []string{"login", "--issuer", oauthSrv.URL, "--scope", "control:read"}, "")
	if err != nil {
		t.Fatalf("login failed: %v (stderr=%s)", err, stderr)
	}
	if !strings.Contains(stdout, "WXYZ-9876") || !strings.Contains(stdout, oauthSrv.URL+"/device") {
		t.Fatalf("login output missing user code or URL:\n%s", stdout)
	}
	if strings.Contains(stdout, secretDeviceCode) || strings.Contains(stderr, secretDeviceCode) {
		t.Fatalf("login leaked device_code")
	}
	if strings.Contains(stdout, secretAccessToken) || strings.Contains(stderr, secretAccessToken) {
		t.Fatalf("login leaked access_token")
	}
	if gotResource != auth.DefaultAuthResource || gotScope != "control:read" {
		t.Fatalf("authorize params: resource=%q scope=%q", gotResource, gotScope)
	}

	// Verify 0600 permissions on cached session file.
	sessionPath, err := auth.DefaultSessionPath()
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(sessionPath)
		if err != nil {
			t.Fatalf("stat session file: %v", err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("session file mode = %04o; want 0600", info.Mode().Perm())
		}
	}

	// 2. whoami uses the cached device-flow JWT automatically.
	stdout, stderr, err = runCLI(t, []string{"whoami", "--endpoint", ctrlSrv.URL}, "")
	if err != nil {
		t.Fatalf("whoami failed: %v (stderr=%s)", err, stderr)
	}
	if !strings.Contains(stdout, "operator@chefgroep.online") {
		t.Fatalf("whoami stdout = %s", stdout)
	}

	// 3. After 5 minutes, expired cached session fails closed with clear login prompt.
	now = now.Add(5 * time.Minute)
	_, _, err = runCLI(t, []string{"whoami", "--endpoint", ctrlSrv.URL}, "")
	if err == nil || !strings.Contains(err.Error(), "chef-cli login") {
		t.Fatalf("expired whoami err = %v; want prompt to run chef-cli login", err)
	}

	// 4. Logout revokes token and deletes local session file.
	stdout, stderr, err = runCLI(t, []string{"logout"}, "")
	if err != nil {
		t.Fatalf("logout failed: %v (stderr=%s)", err, stderr)
	}
	if strings.Contains(stdout, secretAccessToken) || strings.Contains(stderr, secretAccessToken) {
		t.Fatalf("logout leaked access_token")
	}
	if revokedTokens.Load() != 1 {
		t.Fatalf("revokedTokens = %d; want 1", revokedTokens.Load())
	}
	if _, err := os.Stat(sessionPath); !os.IsNotExist(err) {
		t.Fatalf("session file still exists after logout: %v", err)
	}

	// 5. Repeat logout is idempotent.
	if _, _, err := runCLI(t, []string{"logout"}, ""); err != nil {
		t.Fatalf("second logout failed: %v", err)
	}
}

func TestCLITokenSourcePrecedence(t *testing.T) {
	var seenAuth string
	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(ctrlSrv.Close)

	oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"m2m-token","token_type":"Bearer","expires_in":300}`))
	}))
	t.Cleanup(oauthSrv.Close)

	isolateEnv(t)
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	withFastDeviceFlow(t, func() time.Time { return now })

	sessionPath, err := auth.DefaultSessionPath()
	if err != nil {
		t.Fatal(err)
	}
	if err := auth.SaveSession(sessionPath, auth.Session{
		AccessToken: "cached-device-token",
		TokenType:   "Bearer",
		ExpiresAt:   now.Add(5 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}

	// Priority 1: CHEF_AUTH_TOKEN_URL beats CHEF_AUTH_TOKEN and cached session.
	t.Setenv(auth.EnvAuthTokenURL, oauthSrv.URL+"/oauth/token")
	t.Setenv(auth.EnvAuthClientID, "svc-cli")
	t.Setenv(auth.EnvAuthClientSecret, "svc-secret")
	t.Setenv(envAuthToken, "static-env-token")
	if _, _, err := runCLI(t, []string{"whoami", "--endpoint", ctrlSrv.URL}, ""); err != nil {
		t.Fatalf("whoami (M2M) failed: %v", err)
	}
	if seenAuth != "Bearer m2m-token" {
		t.Fatalf("M2M precedence: Authorization = %q; want Bearer m2m-token", seenAuth)
	}

	// Priority 2: CHEF_AUTH_TOKEN beats cached session.
	t.Setenv(auth.EnvAuthTokenURL, "")
	if _, _, err := runCLI(t, []string{"whoami", "--endpoint", ctrlSrv.URL}, ""); err != nil {
		t.Fatalf("whoami (static) failed: %v", err)
	}
	if seenAuth != "Bearer static-env-token" {
		t.Fatalf("static precedence: Authorization = %q; want Bearer static-env-token", seenAuth)
	}

	// Priority 3: Cached session used when env vars are unset.
	t.Setenv(envAuthToken, "")
	if _, _, err := runCLI(t, []string{"whoami", "--endpoint", ctrlSrv.URL}, ""); err != nil {
		t.Fatalf("whoami (cached) failed: %v", err)
	}
	if seenAuth != "Bearer cached-device-token" {
		t.Fatalf("cached precedence: Authorization = %q; want Bearer cached-device-token", seenAuth)
	}
}

func TestCLICachedTokenRedactedInResponseBody(t *testing.T) {
	const cachedTok = "cached-secret-token-999"
	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = fmt.Fprintf(w, `{"error":"echoed %s"}`, cachedTok)
	}))
	t.Cleanup(ctrlSrv.Close)

	isolateEnv(t)
	t.Setenv(auth.EnvAuthTokenURL, "")
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	withFastDeviceFlow(t, func() time.Time { return now })

	sessionPath, err := auth.DefaultSessionPath()
	if err != nil {
		t.Fatal(err)
	}
	if err := auth.SaveSession(sessionPath, auth.Session{
		AccessToken: cachedTok,
		TokenType:   "Bearer",
		ExpiresAt:   now.Add(5 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}

	_, _, err = runCLI(t, []string{"whoami", "--endpoint", ctrlSrv.URL}, "")
	if err == nil {
		t.Fatal("expected HTTP 400 error")
	}
	if strings.Contains(err.Error(), cachedTok) {
		t.Fatalf("error leaked cached token: %v", err)
	}
	if !strings.Contains(err.Error(), "[REDACTED]") {
		t.Fatalf("expected [REDACTED] in error: %v", err)
	}
}

func TestCLILoginLogoutHelpAndArgs(t *testing.T) {
	isolateEnv(t)
	for _, cmd := range []string{"login", "logout"} {
		if _, _, err := runCLI(t, []string{cmd, "-h"}, ""); err != nil {
			t.Errorf("run(%s -h) = %v; want nil", cmd, err)
		}
		if _, _, err := runCLI(t, []string{cmd, "extra-arg"}, ""); err == nil {
			t.Errorf("run(%s extra-arg) succeeded; want error", cmd)
		}
	}
}
