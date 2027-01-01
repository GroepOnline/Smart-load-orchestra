package authcmd

import (
	"bytes"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

func writeCLITestDPoPPEM(t *testing.T) (string, string) {
	t.Helper()
	key, err := auth.GenerateDPoPKey()
	if err != nil {
		t.Fatal(err)
	}
	jkt, err := pkgauth.JWKThumbprint(key.Public())
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), "dpop.pem")
	if err := os.WriteFile(p, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return p, jkt
}

func TestCLILoginDefaultDPoPStatusAndLogout(t *testing.T) {
	isolateAuthEnv(t)

	var (
		gotAuthorizeJKT string
		tokenCalls      atomic.Int32
	)
	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/oauth/token":
			if r.Header.Get("DPoP") == "" {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"invalid_dpop_proof"}`))
				return
			}
			if tokenCalls.Add(1) == 1 {
				w.Header().Set("DPoP-Nonce", "cli-login-nonce-1")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"use_dpop_nonce"}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"cli-dpop-access","refresh_token":"cli-dpop-refresh","token_type":"DPoP","expires_in":600,"scope":"control:read"}`))
		case "/oauth/revoke":
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(authSrv.Close)

	origOpen := openBrowserFunc
	t.Cleanup(func() { openBrowserFunc = origOpen })
	openBrowserFunc = func(authURL string) error {
		u, err := url.Parse(authURL)
		if err != nil {
			return err
		}
		gotAuthorizeJKT = u.Query().Get("dpop_jkt")
		cbURL := fmt.Sprintf("%s?code=cli-dpop-code&state=%s", u.Query().Get("redirect_uri"), url.QueryEscape(u.Query().Get("state")))
		go func() {
			resp, getErr := http.Get(cbURL)
			if getErr == nil {
				_ = resp.Body.Close()
			}
		}()
		return nil
	}

	credFile := filepath.Join(t.TempDir(), "creds.json")
	var out, errBuf bytes.Buffer
	err := run([]string{
		"login",
		"--issuer", authSrv.URL,
		"--credential-store", auth.CredentialStoreModeFile,
		"--credential-file", credFile,
		"--json",
	}, strings.NewReader(""), &out, &errBuf)
	if err != nil {
		t.Fatalf("login failed: %v (stderr=%s)", err, errBuf.String())
	}
	if gotAuthorizeJKT == "" {
		t.Fatal("expected dpop_jkt query parameter on /authorize")
	}
	if tokenCalls.Load() != 2 {
		t.Fatalf("tokenCalls = %d; want 2", tokenCalls.Load())
	}

	// Verify login JSON output includes DPoP metadata and never leaks tokens or private keys.
	var loginMeta struct {
		TokenType      string `json:"token_type"`
		DPoPEnabled    bool   `json:"dpop_enabled"`
		DPoPThumbprint string `json:"dpop_thumbprint"`
		DPoPKeySource  string `json:"dpop_key_source"`
	}
	if err := json.Unmarshal(out.Bytes(), &loginMeta); err != nil {
		t.Fatalf("decode login json: %v\n%s", err, out.String())
	}
	if loginMeta.TokenType != "DPoP" || !loginMeta.DPoPEnabled || loginMeta.DPoPThumbprint != gotAuthorizeJKT || loginMeta.DPoPKeySource != auth.DPoPKeySourceSession {
		t.Fatalf("unexpected loginMeta: %+v", loginMeta)
	}

	store, err := auth.NewFileCredentialStore(credFile)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := store.Load(t.Context(), authSrv.URL)
	if err != nil {
		t.Fatal(err)
	}
	if stored.DPoPPrivateKey == "" {
		t.Fatal("expected stored session to include DPoPPrivateKey")
	}
	if strings.Contains(out.String(), stored.DPoPPrivateKey) || strings.Contains(out.String(), "cli-dpop-access") || strings.Contains(out.String(), "cli-dpop-refresh") {
		t.Fatal("login output leaked private key or tokens")
	}

	// Verify auth status text & JSON report DPoP binding without leaking private key.
	assertCLIAuthStatusDPoP(t, authSrv.URL, credFile, gotAuthorizeJKT, stored.DPoPPrivateKey)

	// Verify outbound CLI API call (whoami) sends Authorization: DPoP + DPoP header.
	assertCLIWhoamiDPoP(t, authSrv.URL, credFile, "cli-dpop-access")

	// Verify logout deletes both tokens and DPoP private key from store.
	out.Reset()
	errBuf.Reset()
	if err := run([]string{
		"logout",
		"--issuer", authSrv.URL,
		"--credential-store", auth.CredentialStoreModeFile,
		"--credential-file", credFile,
	}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("logout failed: %v", err)
	}
	if _, err := store.Load(t.Context(), authSrv.URL); err == nil {
		t.Fatal("expected credentials and DPoP key to be deleted after logout")
	}
}

func assertCLIAuthStatusDPoP(t *testing.T, issuer, credFile, wantJKT, secretKey string) {
	t.Helper()
	var out, errBuf bytes.Buffer
	err := run([]string{
		"auth", "status",
		"--issuer", issuer,
		"--credential-store", auth.CredentialStoreModeFile,
		"--credential-file", credFile,
		"--json",
	}, strings.NewReader(""), &out, &errBuf)
	if err != nil {
		t.Fatalf("auth status --json: %v", err)
	}
	if strings.Contains(out.String(), secretKey) {
		t.Fatal("auth status --json leaked DPoP private key")
	}
	var rep authStatusReport
	if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
		t.Fatal(err)
	}
	if rep.TokenType != "DPoP" || !rep.DPoPEnabled || rep.DPoPThumbprint != wantJKT || rep.DPoPKeySource != auth.DPoPKeySourceSession {
		t.Fatalf("unexpected auth status report: %+v", rep)
	}

	out.Reset()
	errBuf.Reset()
	err = run([]string{
		"auth", "status",
		"--issuer", issuer,
		"--credential-store", auth.CredentialStoreModeFile,
		"--credential-file", credFile,
	}, strings.NewReader(""), &out, &errBuf)
	if err != nil {
		t.Fatalf("auth status text: %v", err)
	}
	statusText := out.String()
	for _, want := range []string{"token_type: DPoP", "dpop_enabled: true", "dpop_thumbprint: " + wantJKT, "dpop_key_source: session"} {
		if !strings.Contains(statusText, want) {
			t.Fatalf("auth status text missing %q:\n%s", want, statusText)
		}
	}
}

func assertCLIWhoamiDPoP(t *testing.T, issuer, credFile, wantAccessToken string) {
	t.Helper()
	var gotAuthHdr, gotDPoPHdr string
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuthHdr = r.Header.Get("Authorization")
		gotDPoPHdr = r.Header.Get("DPoP")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"subject":"operator"}`))
	}))
	t.Cleanup(apiSrv.Close)

	t.Setenv(auth.EnvAuthIssuer, issuer)
	t.Setenv(auth.EnvAuthCredentialStore, auth.CredentialStoreModeFile)
	t.Setenv(auth.EnvAuthCredentialFile, credFile)
	var out, errBuf bytes.Buffer
	if err := run([]string{"whoami", "--endpoint", apiSrv.URL}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("whoami failed: %v", err)
	}
	if gotAuthHdr != "DPoP "+wantAccessToken || gotDPoPHdr == "" {
		t.Fatalf("whoami headers: Authorization=%q DPoP=%q; want DPoP scheme and proof", gotAuthHdr, gotDPoPHdr)
	}
}

func TestCLILoginNoDPoPAndKeyFileAndM2MStatus(t *testing.T) {
	t.Run("--no-dpop omits DPoP header and dpop_jkt", func(t *testing.T) {
		isolateAuthEnv(t)
		var sawDPoPHeader bool
		var sawDPoPJKT bool
		authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("DPoP") != "" {
				sawDPoPHeader = true
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"bearer-only-tok","token_type":"Bearer","expires_in":300}`))
		}))
		t.Cleanup(authSrv.Close)

		origOpen := openBrowserFunc
		t.Cleanup(func() { openBrowserFunc = origOpen })
		openBrowserFunc = func(authURL string) error {
			u, _ := url.Parse(authURL)
			sawDPoPJKT = u.Query().Get("dpop_jkt") != ""
			cbURL := fmt.Sprintf("%s?code=no-dpop&state=%s", u.Query().Get("redirect_uri"), url.QueryEscape(u.Query().Get("state")))
			go func() {
				resp, getErr := http.Get(cbURL)
				if getErr == nil {
					_ = resp.Body.Close()
				}
			}()
			return nil
		}

		credFile := filepath.Join(t.TempDir(), "creds-bearer.json")
		var out, errBuf bytes.Buffer
		err := run([]string{
			"login",
			"--issuer", authSrv.URL,
			"--credential-store", auth.CredentialStoreModeFile,
			"--credential-file", credFile,
			"--no-dpop",
			"--json",
		}, strings.NewReader(""), &out, &errBuf)
		if err != nil {
			t.Fatalf("login --no-dpop: %v", err)
		}
		if sawDPoPHeader || sawDPoPJKT {
			t.Fatalf("sawDPoPHeader=%t sawDPoPJKT=%t; want both false", sawDPoPHeader, sawDPoPJKT)
		}
	})

	t.Run("--dpop-key-file stores file source and session cache invalidates on env change", func(t *testing.T) {
		isolateAuthEnv(t)
		pemA, jktA := writeCLITestDPoPPEM(t)
		pemB, _ := writeCLITestDPoPPEM(t)

		authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"file-bound-tok","token_type":"DPoP","expires_in":600}`))
		}))
		t.Cleanup(authSrv.Close)

		origOpen := openBrowserFunc
		t.Cleanup(func() { openBrowserFunc = origOpen })
		openBrowserFunc = func(authURL string) error {
			u, _ := url.Parse(authURL)
			cbURL := fmt.Sprintf("%s?code=file-key&state=%s", u.Query().Get("redirect_uri"), url.QueryEscape(u.Query().Get("state")))
			go func() {
				resp, getErr := http.Get(cbURL)
				if getErr == nil {
					_ = resp.Body.Close()
				}
			}()
			return nil
		}

		credFile := filepath.Join(t.TempDir(), "creds-file.json")
		var out, errBuf bytes.Buffer
		err := run([]string{
			"login",
			"--issuer", authSrv.URL,
			"--credential-store", auth.CredentialStoreModeFile,
			"--credential-file", credFile,
			"--dpop-key-file", pemA,
		}, strings.NewReader(""), &out, &errBuf)
		if err != nil {
			t.Fatalf("login --dpop-key-file: %v", err)
		}
		store, _ := auth.NewFileCredentialStore(credFile)
		stored, err := store.Load(t.Context(), authSrv.URL)
		if err != nil {
			t.Fatal(err)
		}
		if stored.DPoPPrivateKey != "" || stored.DPoPKeySource != auth.DPoPKeySourceFile || stored.DPoPThumbprint != jktA {
			t.Fatalf("unexpected file-bound stored session: %+v", stored)
		}

		// Verify cliSessionTokenSource caches per CHEF_AUTH_DPOP_KEY_FILE.
		t.Setenv(auth.EnvAuthIssuer, authSrv.URL)
		t.Setenv(auth.EnvAuthCredentialStore, auth.CredentialStoreModeFile)
		t.Setenv(auth.EnvAuthCredentialFile, credFile)
		t.Setenv(pkgauth.EnvAuthDPoPKeyFile, pemA)
		tsA, err := cliSessionTokenSource(t.Context())
		if err != nil {
			t.Fatalf("cliSessionTokenSource(pemA): %v", err)
		}
		t.Setenv(pkgauth.EnvAuthDPoPKeyFile, pemB)
		tsB, err := cliSessionTokenSource(t.Context())
		if err != nil {
			t.Fatalf("cliSessionTokenSource(pemB): %v", err)
		}
		if tsA == tsB {
			t.Fatal("expected cliSessionTokenSource cache to invalidate when CHEF_AUTH_DPOP_KEY_FILE changes")
		}
	})

	t.Run("M2M auth status reports DPoP binding when CHEF_AUTH_DPOP_KEY_FILE is set", func(t *testing.T) {
		isolateAuthEnv(t)
		pemPath, wantJKT := writeCLITestDPoPPEM(t)
		t.Setenv(pkgauth.EnvAuthTokenURL, "https://auth.example.test/oauth/token")
		t.Setenv(pkgauth.EnvAuthClientID, "svc-cli")
		t.Setenv(pkgauth.EnvAuthMethod, pkgauth.TokenAuthMethodClientCredentials)
		t.Setenv(pkgauth.EnvAuthClientSecret, "m2m-secret")
		t.Setenv(pkgauth.EnvAuthDPoPKeyFile, pemPath)

		var out, errBuf bytes.Buffer
		if err := run([]string{"auth", "status", "--json"}, strings.NewReader(""), &out, &errBuf); err != nil {
			t.Fatalf("m2m auth status: %v", err)
		}
		var rep authStatusReport
		if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
			t.Fatal(err)
		}
		if rep.Source != "oauth_m2m_env" || !rep.Authenticated || rep.TokenType != "DPoP" || !rep.DPoPEnabled || rep.DPoPThumbprint != wantJKT || rep.DPoPKeySource != auth.DPoPKeySourceFile {
			t.Fatalf("unexpected M2M auth status report: %+v", rep)
		}
	})
}
