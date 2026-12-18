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
