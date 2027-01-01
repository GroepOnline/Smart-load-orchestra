package cliapp

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/cli/cluster"
	"github.com/GroepOnline/Smart-load-orchestra/internal/cliapp/authcmd"
	"github.com/GroepOnline/Smart-load-orchestra/internal/mcpadapter"
)

func isolateAuthEnv(t *testing.T) {
	t.Helper()
	isolateEnv(t)
	authcmd.ResetTokenCache()
	for _, key := range []string{
		auth.EnvAuthIssuer, auth.EnvAuthCredentialStore, auth.EnvAuthCredentialFile, auth.EnvAuthCredentialHelper,
		"CHEF_AUTH_TOKEN_URL", "CHEF_AUTH_CLIENT_ID", "CHEF_AUTH_CLIENT_SECRET", "CHEF_AUTH_DPOP_KEY_FILE",
	} {
		t.Setenv(key, "")
	}
}

type discoveryTestEnv struct {
	ctrlURL      string
	telURL       string
	seenResource *string
}

func setupDiscoveryTestServers(t *testing.T, accessTok, refreshTok string) discoveryTestEnv {
	t.Helper()
	var seenResource string
	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if r.URL.Path == "/oauth/token" {
			seenResource = r.PostForm.Get("resource")
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"access_token":%q,"refresh_token":%q,"token_type":"Bearer","expires_in":600,"scope":"control:read"}`, accessTok, refreshTok)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(authSrv.Close)

	telSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+accessTok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.Path == "/v1/telemetry/overview" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"queued_jobs":3,"systems_online":2}`))
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(telSrv.Close)

	var ctrlURL string
	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case mcpadapter.ProtectedResourceMetadataPath:
			_, _ = fmt.Fprintf(w, `{"resource":%q,"authorization_servers":[%q],"bearer_methods_supported":["header"],"scopes_supported":["control:read"]}`, ctrlURL, authSrv.URL)
		case "/v1/control/whoami":
			if r.Header.Get("Authorization") != "Bearer "+accessTok {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"subject":"operator@staging","scopes":["control:read"]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	ctrlURL = ctrlSrv.URL
	t.Cleanup(ctrlSrv.Close)

	t.Cleanup(authcmd.SetOpenBrowserForTest(func(authURL string) error {
		u, err := url.Parse(authURL)
		if err != nil {
			return err
		}
		cbURL := fmt.Sprintf("%s?code=disc-code&state=%s", u.Query().Get("redirect_uri"), url.QueryEscape(u.Query().Get("state")))
		go func() {
			resp, getErr := http.Get(cbURL)
			if getErr == nil {
				_ = resp.Body.Close()
			}
		}()
		return nil
	}))
	return discoveryTestEnv{ctrlURL: ctrlSrv.URL, telURL: telSrv.URL, seenResource: &seenResource}
}

func assertContextsFileSafe(t *testing.T, cfgPath string, secrets []string) {
	t.Helper()
	rawCfg, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("read contexts.json: %v", err)
	}
	for _, secret := range secrets {
		if strings.Contains(string(rawCfg), secret) {
			t.Fatalf("contexts.json leaked secret %q", secret)
		}
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(cfgPath)
		if err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("contexts.json perm = %v (%v); want 0600", info.Mode().Perm(), err)
		}
	}
}

func assertPostLoginCommands(t *testing.T, accessTok, refreshTok string) {
	t.Helper()
	checks := []struct {
		args []string
		want string
	}{
		{[]string{"whoami"}, "operator@staging"},
		{[]string{"overview", "--json"}, `"queued_jobs":3`},
		{[]string{"auth", "status", "--json"}, `"authenticated": true`},
		{[]string{"mcp", "--doctor"}, `"ok": true`},
	}
	for _, tc := range checks {
		out, stderr, err := runCLI(t, tc.args, "")
		if err != nil || !strings.Contains(out, tc.want) {
			t.Fatalf("%v failed: %v (out=%s, err=%s)", tc.args, err, out, stderr)
		}
	}
	docOut, docErr, err := runCLI(t, []string{"doctor", "--json"}, "")
	if err != nil {
		t.Fatalf("doctor --json failed: %v (out=%s, err=%s)", err, docOut, docErr)
	}
	for _, secret := range []string{accessTok, refreshTok} {
		if strings.Contains(docOut, secret) || strings.Contains(docErr, secret) {
			t.Fatalf("doctor leaked secret %q", secret)
		}
	}
	var docReport cluster.CLIDoctorReport
	if err := json.Unmarshal([]byte(docOut), &docReport); err != nil || !docReport.OK || docReport.Context != "staging" {
		t.Fatalf("unexpected doctor report: %s (%v)", docOut, err)
	}
}

func TestCLILoginEndpointDiscoveryAndEndToEndWorkflow(t *testing.T) {
	isolateAuthEnv(t)
	cfgPath := filepath.Join(t.TempDir(), "contexts.json")
	credFile := filepath.Join(t.TempDir(), "creds.json")
	t.Setenv(cluster.EnvConfigFile, cfgPath)
	t.Setenv(cluster.EnvContext, "")
	t.Setenv(envTelemetryEndpoint, "")

	const (
		accessTok  = "discovered-pkce-access-token-secret"
		refreshTok = "discovered-pkce-refresh-token-secret"
	)
	env := setupDiscoveryTestServers(t, accessTok, refreshTok)

	// 1. Login with --endpoint, --telemetry-endpoint, --context.
	stdout, stderr, err := runCLI(t, []string{
		"login",
		"--endpoint", env.ctrlURL,
		"--telemetry-endpoint", env.telURL,
		"--context", "staging",
		"--no-dpop",
		"--credential-store", "file",
		"--credential-file", credFile,
		"--json",
	}, "")
	if err != nil {
		t.Fatalf("login --endpoint failed: %v (stderr=%s)", err, stderr)
	}
	if *env.seenResource != env.ctrlURL {
		t.Fatalf("discovered resource sent to /oauth/token = %q; want %q", *env.seenResource, env.ctrlURL)
	}
	if !strings.Contains(stdout, `"context": "staging"`) {
		t.Fatalf("login output missing context: %s", stdout)
	}

	assertContextsFileSafe(t, cfgPath, []string{accessTok, refreshTok, "PRIVATE KEY"})

	// Point subsequent commands at the file credential store (no endpoint/issuer env vars!).
	t.Setenv(auth.EnvAuthCredentialStore, "file")
	t.Setenv(auth.EnvAuthCredentialFile, credFile)

	// 2. whoami, overview, auth status, mcp --doctor, and top-level doctor all succeed with zero endpoint/issuer flags or env vars.
	assertPostLoginCommands(t, accessTok, refreshTok)
}

func TestCLIContextSwitchingAndEnvOverridePrecedence(t *testing.T) {
	isolateAuthEnv(t)
	cfgPath := filepath.Join(t.TempDir(), "contexts.json")
	t.Setenv(cluster.EnvConfigFile, cfgPath)
	t.Setenv(cluster.EnvContext, "")
	t.Setenv(envAuthToken, "static-tok")

	srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"subject":"cluster-a"}`))
	}))
	t.Cleanup(srvA.Close)

	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"subject":"cluster-b"}`))
	}))
	t.Cleanup(srvB.Close)

	if _, _, err := runCLI(t, []string{"context", "set", "alpha", "--endpoint", srvA.URL, "--use"}, ""); err != nil {
		t.Fatalf("context set alpha: %v", err)
	}
	if _, _, err := runCLI(t, []string{"context", "set", "beta", "--endpoint", srvB.URL}, ""); err != nil {
		t.Fatalf("context set beta: %v", err)
	}

	// Active context is alpha.
	if out, _, err := runCLI(t, []string{"whoami"}, ""); err != nil || !strings.Contains(out, "cluster-a") {
		t.Fatalf("whoami(alpha) = %q, %v", out, err)
	}

	// Per-command --context beta overrides without mutating current_context.
	if out, _, err := runCLI(t, []string{"--context", "beta", "whoami"}, ""); err != nil || !strings.Contains(out, "cluster-b") {
		t.Fatalf("whoami(--context beta) = %q, %v", out, err)
	}
	if out, _, err := runCLI(t, []string{"context", "current"}, ""); err != nil || strings.TrimSpace(out) != "alpha" {
		t.Fatalf("current after --context override = %q, %v; want alpha", out, err)
	}

	// Environment variable overrides stored context.
	t.Setenv(envControlEndpoint, srvB.URL)
	if out, _, err := runCLI(t, []string{"whoami"}, ""); err != nil || !strings.Contains(out, "cluster-b") {
		t.Fatalf("whoami(env override) = %q, %v", out, err)
	}

	// Explicit --endpoint flag overrides env and context.
	if out, _, err := runCLI(t, []string{"whoami", "--endpoint", srvA.URL}, ""); err != nil || !strings.Contains(out, "cluster-a") {
		t.Fatalf("whoami(flag override) = %q, %v", out, err)
	}
}
