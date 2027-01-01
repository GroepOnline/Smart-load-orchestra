package authcmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

func isolateAuthEnv(t *testing.T) {
	t.Helper()
	t.Setenv(envControlEndpoint, "")
	t.Setenv(envAuthToken, "")
	t.Setenv(pkgauth.EnvAuthTokenURL, "")
	t.Setenv(pkgauth.EnvAuthClientID, "")
	t.Setenv(pkgauth.EnvAuthClientSecret, "")
	t.Setenv(pkgauth.EnvAuthClientSecretFile, "")
	t.Setenv(pkgauth.EnvAuthPrivateKeyFile, "")
	t.Setenv(pkgauth.EnvAuthPrivateKeyID, "")
	t.Setenv(pkgauth.EnvAuthMethod, "")
	t.Setenv(pkgauth.EnvAuthResource, "")
	t.Setenv(pkgauth.EnvAuthScope, "")
	t.Setenv(auth.EnvAuthCredentialHelper, "")
	t.Setenv(auth.EnvAuthIssuer, "")
	t.Setenv(auth.EnvAuthCredentialStore, "")
	t.Setenv(auth.EnvAuthCredentialFile, "")
	t.Setenv("CHEF_CONFIG_FILE", filepath.Join(t.TempDir(), "contexts.json"))
	t.Setenv("CHEF_CONTEXT", "")
	resetCLITokenCache()
	t.Cleanup(resetCLITokenCache)
}

func TestCLILoginPKCEWhoamiAndLogout(t *testing.T) {
	isolateAuthEnv(t)

	var revoked []string
	var revMu sync.Mutex
	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		switch r.URL.Path {
		case "/oauth/token":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"cli-pkce-access","refresh_token":"cli-pkce-refresh","token_type":"Bearer","expires_in":600,"scope":"control:read"}`))
		case "/oauth/revoke":
			revMu.Lock()
			revoked = append(revoked, r.PostForm.Get("token"))
			revMu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(authSrv.Close)

	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer cli-pkce-access" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"subject":"operator-1"}`))
	}))
	t.Cleanup(ctrlSrv.Close)

	credFile := filepath.Join(t.TempDir(), "creds.json")
	origOpen := openBrowserFunc
	t.Cleanup(func() { openBrowserFunc = origOpen })
	openBrowserFunc = func(authURL string) error {
		u, err := url.Parse(authURL)
		if err != nil {
			return err
		}
		cbURL := fmt.Sprintf("%s?code=test-code&state=%s", u.Query().Get("redirect_uri"), url.QueryEscape(u.Query().Get("state")))
		go func() {
			resp, getErr := http.Get(cbURL)
			if getErr == nil {
				_ = resp.Body.Close()
			}
		}()
		return nil
	}

	// 1. Login via PKCE into opt-in file store.
	stdout, stderr, err := runCLI(t, []string{
		"login",
		"--issuer", authSrv.URL,
		"--credential-store", "file",
		"--credential-file", credFile,
		"--json",
	}, "")
	if err != nil {
		t.Fatalf("login failed: %v (stderr=%s)", err, stderr)
	}
	// Never leak tokens to stdout or stderr.
	for _, secret := range []string{"cli-pkce-access", "cli-pkce-refresh"} {
		if strings.Contains(stdout, secret) || strings.Contains(stderr, secret) {
			t.Fatalf("login leaked %q into output", secret)
		}
	}
	var summary map[string]any
	if err := json.Unmarshal([]byte(stdout), &summary); err != nil {
		t.Fatalf("login --json invalid: %v (%s)", err, stdout)
	}
	if summary["backend"] != "file" {
		t.Fatalf("summary backend = %v; want file", summary["backend"])
	}
	if summary["credential_file"] != credFile {
		t.Fatalf("summary credential_file = %v; want %q", summary["credential_file"], credFile)
	}

	// 2. Subsequent whoami transparently uses the stored session.
	t.Setenv(auth.EnvAuthIssuer, authSrv.URL)
	t.Setenv(auth.EnvAuthCredentialStore, "file")
	t.Setenv(auth.EnvAuthCredentialFile, credFile)

	out, errOut, err := runCLI(t, []string{"whoami", "--endpoint", ctrlSrv.URL}, "")
	if err != nil {
		t.Fatalf("whoami with stored session failed: %v (stderr=%s)", err, errOut)
	}
	if !strings.Contains(out, `"operator-1"`) {
		t.Fatalf("whoami stdout = %s", out)
	}

	// 3. Logout revokes tokens and deletes stored session.
	out, errOut, err = runCLI(t, []string{"logout"}, "")
	if err != nil {
		t.Fatalf("logout failed: %v (stderr=%s)", err, errOut)
	}
	if !strings.Contains(out, "Logged out") {
		t.Fatalf("logout stdout = %s", out)
	}
	revMu.Lock()
	revCount := len(revoked)
	revMu.Unlock()
	if revCount != 2 {
		t.Fatalf("expected 2 revoked tokens, got %d (%v)", revCount, revoked)
	}

	// 4. Second logout reports no active session cleanly.
	out, _, err = runCLI(t, []string{"logout"}, "")
	if err != nil || !strings.Contains(out, "No active session") {
		t.Fatalf("second logout = %q, %v", out, err)
	}
}

func TestCLILoginDeviceFlow(t *testing.T) {
	isolateAuthEnv(t)

	var polls atomic.Int32
	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/oauth/device_authorization":
			_, _ = w.Write([]byte(`{"device_code":"dev-1","user_code":"WXYZ-1234","verification_uri":"https://auth.example.invalid/device","expires_in":120,"interval":1}`))
		case "/oauth/token":
			if polls.Add(1) == 1 {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"authorization_pending"}`))
				return
			}
			_, _ = w.Write([]byte(`{"access_token":"dev-tok","refresh_token":"dev-ref","token_type":"Bearer","expires_in":300}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(authSrv.Close)

	credFile := filepath.Join(t.TempDir(), "creds.json")
	stdout, stderr, err := runCLI(t, []string{
		"login",
		"--device",
		"--issuer", authSrv.URL,
		"--credential-store", "file",
		"--credential-file", credFile,
	}, "")
	if err != nil {
		t.Fatalf("login --device failed: %v (stderr=%s)", err, stderr)
	}
	if !strings.Contains(stderr, "WXYZ-1234") {
		t.Fatalf("stderr missing device user_code: %s", stderr)
	}
	if !strings.Contains(stdout, "Logged in to "+authSrv.URL) || !strings.Contains(stdout, credFile) {
		t.Fatalf("stdout = %s (expected issuer and credential file path %q)", stdout, credFile)
	}
	for _, secret := range []string{"dev-tok", "dev-ref"} {
		if strings.Contains(stdout, secret) || strings.Contains(stderr, secret) {
			t.Fatalf("login --device leaked %q into output", secret)
		}
	}
}

func TestCLITokenSourceResolutionPrecedence(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell script helper test requires unix")
	}
	isolateAuthEnv(t)

	// 1. M2M OAuth server
	m2mSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"tok-m2m","token_type":"Bearer","expires_in":300}`))
	}))
	t.Cleanup(m2mSrv.Close)

	// 2. Credential helper executable
	helperPath := filepath.Join(t.TempDir(), "helper")
	exp := time.Now().UTC().Add(10 * time.Minute).Format(time.RFC3339)
	script := fmt.Sprintf("#!/bin/sh\nprintf '{\"access_token\":\"tok-helper\",\"expires_at\":\"%s\"}\\n'\n", exp)
	if err := os.WriteFile(helperPath, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}

	// 3. Stored session in file store
	credFile := filepath.Join(t.TempDir(), "creds.json")
	store, err := auth.NewFileCredentialStore(credFile)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Save(context.Background(), auth.DefaultAuthIssuer, &auth.SessionCredentials{
		Issuer:       auth.DefaultAuthIssuer,
		ClientID:     "chef-cli",
		AccessToken:  "tok-session",
		RefreshToken: "ref-session",
		ExpiresAt:    time.Now().UTC().Add(10 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}

	t.Setenv(auth.EnvAuthCredentialStore, "file")
	t.Setenv(auth.EnvAuthCredentialFile, credFile)

	// Priority 4: stored session only
	ts, err := cliTokenSource(context.Background())
	if err != nil {
		t.Fatalf("priority 4 err: %v", err)
	}
	tok, err := ts.Token(context.Background())
	if err != nil || tok != "tok-session" {
		t.Fatalf("priority 4 tok = %q, %v; want tok-session", tok, err)
	}

	// Priority 3: CHEF_AUTH_TOKEN beats stored session
	t.Setenv(envAuthToken, "tok-static")
	ts, err = cliTokenSource(context.Background())
	if err != nil {
		t.Fatalf("priority 3 err: %v", err)
	}
	tok, err = ts.Token(context.Background())
	if err != nil || tok != "tok-static" {
		t.Fatalf("priority 3 tok = %q, %v; want tok-static", tok, err)
	}

	// Priority 2: CHEF_AUTH_CREDENTIAL_HELPER beats CHEF_AUTH_TOKEN and session
	t.Setenv(auth.EnvAuthCredentialHelper, helperPath)
	ts, err = cliTokenSource(context.Background())
	if err != nil {
		t.Fatalf("priority 2 err: %v", err)
	}
	tok, err = ts.Token(context.Background())
	if err != nil || tok != "tok-helper" {
		t.Fatalf("priority 2 tok = %q, %v; want tok-helper", tok, err)
	}
	// Verify redaction works with ExecTokenSource
	if got := redactCredential("error with tok-helper inside"); strings.Contains(got, "tok-helper") {
		t.Fatalf("helper token leaked after redactCredential: %q", got)
	}

	// Priority 1: CHEF_AUTH_TOKEN_URL beats everything
	t.Setenv(pkgauth.EnvAuthTokenURL, m2mSrv.URL+"/oauth/token")
	t.Setenv(pkgauth.EnvAuthClientID, "svc-cli")
	t.Setenv(pkgauth.EnvAuthClientSecret, "svc-secret")
	ts, err = cliTokenSource(context.Background())
	if err != nil {
		t.Fatalf("priority 1 err: %v", err)
	}
	tok, err = ts.Token(context.Background())
	if err != nil || tok != "tok-m2m" {
		t.Fatalf("priority 1 tok = %q, %v; want tok-m2m", tok, err)
	}
}

func TestLoginAndLogoutHelpAndArgValidation(t *testing.T) {
	isolateAuthEnv(t)
	for _, cmd := range []string{"login", "logout"} {
		if _, _, err := runCLI(t, []string{cmd, "-h"}, ""); err != nil {
			t.Errorf("run(%s -h) = %v; want nil", cmd, err)
		}
		if _, _, err := runCLI(t, []string{cmd, "extra-arg"}, ""); err == nil {
			t.Errorf("run(%s extra-arg) succeeded; want error", cmd)
		}
	}

	// Verify headless guidance when keychain is unavailable
	origOpener := credentialStoreOpener
	t.Cleanup(func() { credentialStoreOpener = origOpener })
	credentialStoreOpener = func(auth.CredentialStoreOptions) (auth.CredentialStore, error) {
		return nil, auth.ErrKeychainUnavailable
	}
	var out, errb bytes.Buffer
	err := run([]string{"login"}, strings.NewReader(""), &out, &errb)
	if err == nil || !strings.Contains(err.Error(), "--allow-file-store") {
		t.Fatalf("expected headless fallback hint, got: %v", err)
	}
}

type blockingCredStore struct{}

func (blockingCredStore) Backend() string { return "blocking-mock" }

func (blockingCredStore) Load(ctx context.Context, _ string) (*auth.SessionCredentials, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (blockingCredStore) Save(context.Context, string, *auth.SessionCredentials) error { return nil }
func (blockingCredStore) Delete(context.Context, string) error                         { return nil }

func TestCLISessionTokenSourceHonorsContextCancellation(t *testing.T) {
	isolateAuthEnv(t)
	origOpener := credentialStoreOpener
	t.Cleanup(func() { credentialStoreOpener = origOpener })
	credentialStoreOpener = func(auth.CredentialStoreOptions) (auth.CredentialStore, error) {
		return blockingCredStore{}, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := cliTokenSource(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cliTokenSource(canceled) err = %v; want context.Canceled", err)
	}
}

type unavailableLoadCredStore struct{}

func (unavailableLoadCredStore) Backend() string { return "unavailable-mock" }

func (unavailableLoadCredStore) Load(context.Context, string) (*auth.SessionCredentials, error) {
	return nil, auth.ErrKeychainUnavailable
}

func (unavailableLoadCredStore) Save(context.Context, string, *auth.SessionCredentials) error {
	return auth.ErrKeychainUnavailable
}

func (unavailableLoadCredStore) Delete(context.Context, string) error {
	return auth.ErrKeychainUnavailable
}

func TestCLISessionTokenSourceAutoModeFallbackOnUnavailableKeychain(t *testing.T) {
	for _, tc := range []struct {
		name      string
		storeMode string
		openErr   error
		loadStore auth.CredentialStore
		wantErr   bool
	}{
		{
			name:      "unset_open_unavailable_falls_back",
			storeMode: "",
			openErr:   auth.ErrKeychainUnavailable,
		},
		{
			name:      "auto_open_unavailable_falls_back",
			storeMode: "auto",
			openErr:   auth.ErrKeychainUnavailable,
		},
		{
			name:      "auto_upper_load_unavailable_falls_back",
			storeMode: "AUTO",
			loadStore: unavailableLoadCredStore{},
		},
		{
			name:      "keychain_open_unavailable_errors",
			storeMode: "keychain",
			openErr:   auth.ErrKeychainUnavailable,
			wantErr:   true,
		},
		{
			name:      "keychain_load_unavailable_errors",
			storeMode: "keychain",
			loadStore: unavailableLoadCredStore{},
			wantErr:   true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolateAuthEnv(t)
			missingFile := filepath.Join(t.TempDir(), "missing-creds.json")
			t.Setenv(auth.EnvAuthCredentialStore, tc.storeMode)
			t.Setenv(auth.EnvAuthCredentialFile, missingFile)

			origOpener := credentialStoreOpener
			t.Cleanup(func() { credentialStoreOpener = origOpener })
			credentialStoreOpener = func(auth.CredentialStoreOptions) (auth.CredentialStore, error) {
				if tc.openErr != nil {
					return nil, tc.openErr
				}
				return tc.loadStore, nil
			}

			ts, err := cliTokenSource(context.Background())
			if tc.wantErr {
				if !errors.Is(err, auth.ErrKeychainUnavailable) {
					t.Fatalf("cliTokenSource err = %v; want ErrKeychainUnavailable", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("cliTokenSource unexpected err = %v", err)
			}
			tok, err := ts.Token(context.Background())
			if err != nil || tok != "" {
				t.Fatalf("Token() = %q, %v; want empty static token", tok, err)
			}
			if _, statErr := os.Stat(missingFile); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("expected no credential file to be created, stat err = %v", statErr)
			}
		})
	}
}

func TestCLIHeadlessAutoDetectExistingFileSession(t *testing.T) {
	isolateAuthEnv(t)

	var revoked []string
	var revMu sync.Mutex
	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		switch r.URL.Path {
		case "/oauth/token":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"headless-access","refresh_token":"headless-refresh","token_type":"Bearer","expires_in":600,"scope":"control:read"}`))
		case "/oauth/revoke":
			revMu.Lock()
			revoked = append(revoked, r.PostForm.Get("token"))
			revMu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(authSrv.Close)

	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer headless-access" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"subject":"headless-operator"}`))
	}))
	t.Cleanup(ctrlSrv.Close)

	origOpen := openBrowserFunc
	t.Cleanup(func() { openBrowserFunc = origOpen })
	openBrowserFunc = func(authURL string) error {
		u, err := url.Parse(authURL)
		if err != nil {
			return err
		}
		cbURL := fmt.Sprintf("%s?code=headless-code&state=%s", u.Query().Get("redirect_uri"), url.QueryEscape(u.Query().Get("state")))
		go func() {
			resp, getErr := http.Get(cbURL)
			if getErr == nil {
				_ = resp.Body.Close()
			}
		}()
		return nil
	}

	// Simulate a headless Linux host without D-Bus Secret Service so the real
	// production auth.OpenCredentialStore path is exercised end-to-end.
	t.Setenv("DBUS_SESSION_BUS_ADDRESS", "")
	if _, probeErr := auth.OpenCredentialStore(auth.CredentialStoreOptions{
		Mode: auth.CredentialStoreModeKeychain,
	}); !errors.Is(probeErr, auth.ErrKeychainUnavailable) {
		t.Skipf("OS keychain is available on %s (%v); headless auto-detect test requires unavailable OS keychain", runtime.GOOS, probeErr)
	}

	credFile := filepath.Join(t.TempDir(), "creds.json")

	// 1. Login without --allow-file-store still fails on headless hosts.
	if _, _, err := runCLI(t, []string{"login", "--issuer", authSrv.URL, "--credential-file", credFile}, ""); !errors.Is(err, auth.ErrKeychainUnavailable) {
		t.Fatalf("login without --allow-file-store err = %v; want ErrKeychainUnavailable", err)
	}
	if _, statErr := os.Stat(credFile); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("failed login must not create credential file, stat err = %v", statErr)
	}

	// 2. Opt-in login with --allow-file-store saves to credFile and prints backend + path.
	stdout, stderr, err := runCLI(t, []string{
		"login",
		"--allow-file-store",
		"--issuer", authSrv.URL,
		"--credential-file", credFile,
	}, "")
	if err != nil {
		t.Fatalf("login --allow-file-store failed: %v (stderr=%s)", err, stderr)
	}
	if !strings.Contains(stdout, "stored in file at "+credFile) {
		t.Fatalf("login stdout = %q; want backend and credential file path", stdout)
	}
	for _, secret := range []string{"headless-access", "headless-refresh"} {
		if strings.Contains(stdout, secret) || strings.Contains(stderr, secret) {
			t.Fatalf("login leaked %q", secret)
		}
	}

	// 3. Subsequent commands in default auto mode (CHEF_AUTH_CREDENTIAL_STORE unset) auto-detect credFile.
	t.Setenv(auth.EnvAuthIssuer, authSrv.URL)
	t.Setenv(auth.EnvAuthCredentialFile, credFile)

	out, errOut, err := runCLI(t, []string{"whoami", "--endpoint", ctrlSrv.URL}, "")
	if err != nil {
		t.Fatalf("whoami in auto mode failed: %v (stderr=%s)", err, errOut)
	}
	if !strings.Contains(out, `"headless-operator"`) {
		t.Fatalf("whoami stdout = %s", out)
	}

	out, errOut, err = runCLI(t, []string{"auth", "status", "--json"}, "")
	if err != nil {
		t.Fatalf("auth status in auto mode failed: %v (stderr=%s)", err, errOut)
	}
	var rep authStatusReport
	if err := json.Unmarshal([]byte(out), &rep); err != nil {
		t.Fatalf("decode auth status json: %v (%s)", err, out)
	}
	if rep.Source != "cached_session" || !rep.Authenticated || rep.Backend != "file" || rep.Error != "" {
		t.Fatalf("unexpected auto-detected auth status report: %+v", rep)
	}

	// 4. Explicit keychain mode must NOT read credFile on disk.
	t.Setenv(auth.EnvAuthCredentialStore, auth.CredentialStoreModeKeychain)
	resetCLITokenCache()
	if _, err := cliTokenSource(context.Background()); !errors.Is(err, auth.ErrKeychainUnavailable) {
		t.Fatalf("explicit keychain mode err = %v; want ErrKeychainUnavailable", err)
	}

	// 5. Logout in default auto mode revokes and removes the existing file session.
	t.Setenv(auth.EnvAuthCredentialStore, "")
	resetCLITokenCache()
	out, errOut, err = runCLI(t, []string{"logout"}, "")
	if err != nil {
		t.Fatalf("logout in auto mode failed: %v (stderr=%s)", err, errOut)
	}
	if !strings.Contains(out, "Logged out") || !strings.Contains(out, "cleared file") {
		t.Fatalf("logout stdout = %q", out)
	}
	revMu.Lock()
	revCount := len(revoked)
	revMu.Unlock()
	if revCount != 2 {
		t.Fatalf("expected 2 revoked tokens, got %d (%v)", revCount, revoked)
	}
	if _, statErr := os.Stat(credFile); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected credFile to be deleted after logout, stat err = %v", statErr)
	}

	// 6. After logout, auto mode returns empty static token without recreating credFile.
	ts, err := cliTokenSource(context.Background())
	if err != nil {
		t.Fatalf("cliTokenSource after logout err = %v", err)
	}
	tok, err := ts.Token(context.Background())
	if err != nil || tok != "" {
		t.Fatalf("Token() after logout = %q, %v; want empty", tok, err)
	}
	if _, statErr := os.Stat(credFile); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("cliTokenSource must not recreate credFile, stat err = %v", statErr)
	}
}

func TestOpenExistingFileCredentialStoreRejectsSymlinkedParentDir(t *testing.T) {
	isolateAuthEnv(t)
	baseDir := t.TempDir()
	realDir := filepath.Join(baseDir, "real-dir")
	if err := os.Mkdir(realDir, 0o700); err != nil {
		t.Fatal(err)
	}
	realCredFile := filepath.Join(realDir, "creds.json")
	store, err := auth.NewFileCredentialStore(realCredFile)
	if err != nil {
		t.Fatal(err)
	}
	issuer := "https://auth.example.test"
	if err := store.Save(context.Background(), issuer, &auth.SessionCredentials{
		Issuer:      issuer,
		ClientID:    "chef-cli",
		AccessToken: "parent-symlink-access",
		ExpiresAt:   time.Now().UTC().Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}

	linkDir := filepath.Join(baseDir, "link-dir")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Skip("symlinks not supported:", err)
	}
	symlinkedCredFile := filepath.Join(linkDir, "creds.json")

	// Direct guard must reject the symlinked parent directory.
	if gotStore, found, err := openExistingFileCredentialStore(symlinkedCredFile); err == nil || !found || gotStore != nil || !strings.Contains(err.Error(), "non-symlink") {
		t.Fatalf("openExistingFileCredentialStore(symlinked parent) = (%v, %t, %v); want (nil, true, non-symlink err)", gotStore, found, err)
	}

	// Headless logout in auto mode must reject the symlinked parent and must NOT delete realCredFile.
	origOpener := credentialStoreOpener
	t.Cleanup(func() { credentialStoreOpener = origOpener })
	credentialStoreOpener = func(auth.CredentialStoreOptions) (auth.CredentialStore, error) {
		return nil, auth.ErrKeychainUnavailable
	}
	t.Setenv(auth.EnvAuthIssuer, issuer)
	t.Setenv(auth.EnvAuthCredentialFile, symlinkedCredFile)

	if _, _, err := runCLI(t, []string{"logout", "--local-only"}, ""); err == nil || !strings.Contains(err.Error(), "non-symlink") {
		t.Fatalf("logout with symlinked parent err = %v; want non-symlink error", err)
	}
	if _, statErr := os.Stat(realCredFile); statErr != nil {
		t.Fatalf("real credential file was removed through symlinked parent: %v", statErr)
	}
}

func TestLogoutLoadTimeKeychainUnavailableIncludesHeadlessHint(t *testing.T) {
	isolateAuthEnv(t)
	missingFile := filepath.Join(t.TempDir(), "missing-creds.json")
	t.Setenv(auth.EnvAuthCredentialFile, missingFile)

	origOpener := credentialStoreOpener
	t.Cleanup(func() { credentialStoreOpener = origOpener })
	credentialStoreOpener = func(auth.CredentialStoreOptions) (auth.CredentialStore, error) {
		return unavailableLoadCredStore{}, nil
	}

	_, _, err := runCLI(t, []string{"logout"}, "")
	if !errors.Is(err, auth.ErrKeychainUnavailable) {
		t.Fatalf("logout err = %v; want ErrKeychainUnavailable", err)
	}
	if !strings.Contains(err.Error(), "--allow-file-store") || !strings.Contains(err.Error(), auth.EnvAuthCredentialStore+"="+auth.CredentialStoreModeFile) {
		t.Fatalf("logout load-time unavailable err = %q; want headless --allow-file-store hint", err.Error())
	}
}

func TestLoadTimeKeychainUnavailableFallsBackWithAllowFileStore(t *testing.T) {
	isolateAuthEnv(t)
	credFile := filepath.Join(t.TempDir(), "creds.json")
	issuer := "https://auth.example.test"
	fileStore, err := auth.NewFileCredentialStore(credFile)
	if err != nil {
		t.Fatal(err)
	}
	if err := fileStore.Save(context.Background(), issuer, &auth.SessionCredentials{
		Issuer:      issuer,
		ClientID:    "chef-cli",
		AccessToken: "fallback-access",
		ExpiresAt:   time.Now().UTC().Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}

	origOpener := credentialStoreOpener
	t.Cleanup(func() { credentialStoreOpener = origOpener })
	credentialStoreOpener = func(auth.CredentialStoreOptions) (auth.CredentialStore, error) {
		return unavailableLoadCredStore{}, nil
	}
	t.Setenv(auth.EnvAuthIssuer, issuer)
	t.Setenv(auth.EnvAuthCredentialFile, credFile)

	out, errOut, err := runCLI(t, []string{"auth", "status", "--allow-file-store", "--json"}, "")
	if err != nil {
		t.Fatalf("auth status --allow-file-store failed: %v (stderr=%s)", err, errOut)
	}
	var rep authStatusReport
	if err := json.Unmarshal([]byte(out), &rep); err != nil {
		t.Fatalf("decode auth status json: %v (%s)", err, out)
	}
	if rep.Source != "cached_session" || !rep.Authenticated || rep.Backend != "file" || rep.Error != "" {
		t.Fatalf("unexpected auth status report: %+v", rep)
	}

	out, errOut, err = runCLI(t, []string{"logout", "--allow-file-store", "--local-only"}, "")
	if err != nil {
		t.Fatalf("logout --allow-file-store failed: %v (stderr=%s)", err, errOut)
	}
	if !strings.Contains(out, "Logged out") || !strings.Contains(out, "cleared file") {
		t.Fatalf("logout stdout = %q", out)
	}
	if _, statErr := os.Stat(credFile); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected credFile to be deleted after logout --allow-file-store, stat err = %v", statErr)
	}
}

func TestOpenExistingFileCredentialStoreIgnoresMissingDefaultConfigDir(t *testing.T) {
	isolateAuthEnv(t)
	if runtime.GOOS != "linux" {
		t.Skip("default config dir env unset check is linux-specific")
	}
	t.Setenv("XDG_CONFIG_HOME", "")
	t.Setenv("HOME", "")
	store, found, err := openExistingFileCredentialStore("")
	if err != nil || found || store != nil {
		t.Fatalf("openExistingFileCredentialStore(\"\") with unset HOME/XDG_CONFIG_HOME = (%v, %t, %v); want (nil, false, nil)", store, found, err)
	}
	if _, _, err := openExistingFileCredentialStore("bad\x00path"); err == nil {
		t.Fatal("openExistingFileCredentialStore with explicit invalid path should still error")
	}
}
