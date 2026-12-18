package main

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

func TestCLIWhoamiWithOAuthTokenSourceAnd401Retry(t *testing.T) {
	var tokenCalls atomic.Int32
	oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := tokenCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"cli-oauth-tok-%d","token_type":"Bearer","expires_in":300}`, n)
	}))
	t.Cleanup(oauthSrv.Close)

	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer cli-oauth-tok-2" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"subject":"svc-cli"}`))
	}))
	t.Cleanup(ctrlSrv.Close)

	t.Setenv(envAuthToken, "")
	t.Setenv(auth.EnvAuthTokenURL, oauthSrv.URL+"/oauth/token")
	t.Setenv(auth.EnvAuthClientID, "svc-cli")
	t.Setenv(auth.EnvAuthClientSecret, "cli-secret")
	t.Setenv(auth.EnvAuthResource, "https://orchestra.example.invalid")
	t.Setenv(auth.EnvAuthScope, "control:read")

	var stdout, stderr bytes.Buffer
	if err := run([]string{"whoami", "--endpoint", ctrlSrv.URL}, strings.NewReader(""), &stdout, &stderr); err != nil {
		t.Fatalf("whoami failed: %v (stderr=%s)", err, stderr.String())
	}
	if !strings.Contains(stdout.String(), `"svc-cli"`) {
		t.Fatalf("stdout = %s", stdout.String())
	}
	if got := tokenCalls.Load(); got != 2 {
		t.Fatalf("tokenCalls = %d; want 2", got)
	}
}

func TestRedactCredentialWithPreservesUnrelatedRedactedText(t *testing.T) {
	const input = `{"note":"user wrote [redacted] literally"}`

	if got := redactCredentialWith(nil, input, ""); got != input {
		t.Fatalf("no creds: got %q; want unchanged %q", got, input)
	}
	if got := redactCredentialWith(auth.NewStaticTokenSource(""), input, ""); got != input {
		t.Fatalf("empty static source: got %q; want unchanged %q", got, input)
	}
	if got := redactCredentialWith(auth.NewStaticTokenSource("other-secret"), input, "other-secret"); got != input {
		t.Fatalf("unmatched secret: got %q; want unchanged %q", got, input)
	}

	const withSecret = `{"note":"keep [redacted] and hide my-secret-val"}`
	wantWithSecret := `{"note":"keep [redacted] and hide [REDACTED]"}`
	if got := redactCredentialWith(auth.NewStaticTokenSource("my-secret-val"), withSecret, "my-secret-val"); got != wantWithSecret {
		t.Fatalf("matched static secret: got %q; want %q", got, wantWithSecret)
	}

	oauthTS, err := auth.NewOAuthTokenSource(auth.OAuthTokenSourceConfig{
		TokenURL:     "https://auth.example.invalid/oauth/token",
		ClientID:     "svc-cli",
		ClientSecret: "oauth-secret-val",
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := redactCredentialWith(oauthTS, input, ""); got != input {
		t.Fatalf("unmatched oauth secret: got %q; want unchanged %q", got, input)
	}
	if got := redactCredentialWith(oauthTS, "leak oauth-secret-val here", ""); got != "leak [REDACTED] here" {
		t.Fatalf("matched oauth secret: got %q; want %q", got, "leak [REDACTED] here")
	}
}
