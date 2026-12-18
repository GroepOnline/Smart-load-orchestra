package evidencepublish

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

func TestAPIClientWithTokenSourceRecoversFrom401AndRedacts(t *testing.T) {
	var tokenCalls atomic.Int32
	oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := tokenCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"ev-tok-%d","token_type":"Bearer","expires_in":300}`, n)
	}))
	t.Cleanup(oauthSrv.Close)

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer ev-tok-2" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"code":"token_expired"}`))
			return
		}
		if r.URL.Path == "/v1/telemetry/events" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"items":[]}`))
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`leaked ev-tok-2`))
	}))
	t.Cleanup(apiSrv.Close)

	ts, err := auth.NewOAuthTokenSource(auth.OAuthTokenSourceConfig{
		TokenURL:     oauthSrv.URL + "/oauth/token",
		ClientID:     "svc-bridge",
		ClientSecret: "bridge-secret",
		Component:    "evidence-publisher",
		Version:      "1.0.0",
	})
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewAPIClientWithTokenSource(apiSrv.URL, ts, "1.0.0", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.ListEvents(t.Context(), ""); err != nil {
		t.Fatalf("ListEvents failed after 401 refresh: %v", err)
	}
	if got := tokenCalls.Load(); got != 2 {
		t.Fatalf("tokenCalls = %d; want 2", got)
	}

	// Verify response snippet redacts minted bearer token on error.
	_, err = client.GetJob(t.Context(), "job_123")
	if err == nil {
		t.Fatal("expected 500 error")
	}
	if strings.Contains(err.Error(), "ev-tok-2") {
		t.Fatalf("error leaked minted bearer token: %v", err)
	}
}
