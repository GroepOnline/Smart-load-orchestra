package sdk

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

func TestOAuthRoundTripperDelegatedExchangeFailClosedAndBackgroundIsolation(t *testing.T) {
	var (
		mu          sync.Mutex
		grants      []string
		authHeaders []string
		failExch    bool
	)

	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		grant := r.FormValue("grant_type")
		mu.Lock()
		grants = append(grants, grant)
		shouldFail := failExch
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		if grant == auth.TokenExchangeGrantType {
			if shouldFail {
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": "invalid_target"})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token": "delegated-sdk-tok-1",
				"token_type":   "Bearer",
				"expires_in":   180,
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "cc-sdk-tok-1",
			"token_type":   "Bearer",
			"expires_in":   180,
		})
	}))
	defer tokenSrv.Close()

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		authHeaders = append(authHeaders, r.Header.Get("Authorization"))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer apiSrv.Close()

	cfg := Config{
		ServerURL: apiSrv.URL,
		OAuth: &DPoPAuthConfig{
			TokenURL:     tokenSrv.URL + "/oauth/token",
			ClientID:     "svc-status",
			ClientSecret: "secret-status-client-123",
			Resource:     apiSrv.URL,
			Scope:        "control:write",
			HTTPClient:   tokenSrv.Client(),
		},
	}
	rt, err := cfg.newOAuthRoundTripper(apiSrv.Client().Transport)
	if err != nil {
		t.Fatalf("newOAuthRoundTripper: %v", err)
	}
	client := &http.Client{Transport: rt}

	// 1. Caller attaches subject token to context -> RFC 8693 token exchange.
	userCtx := auth.WithSubjectToken(context.Background(), "operator-jwt-1", time.Now().Add(2*time.Minute))
	req, err := http.NewRequestWithContext(userCtx, http.MethodGet, apiSrv.URL+"/v1/control/jobs", nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("delegated request failed: %v", err)
	}
	_ = resp.Body.Close()

	// 2. Exchange failure fails closed (never falls back to client_credentials).
	mu.Lock()
	failExch = true
	mu.Unlock()
	failCtx := auth.WithSubjectToken(context.Background(), "operator-jwt-2", time.Now().Add(2*time.Minute))
	failReq, err := http.NewRequestWithContext(failCtx, http.MethodGet, apiSrv.URL+"/v1/control/jobs", nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}
	if _, err := client.Do(failReq); err == nil {
		t.Fatal("expected delegated request to fail closed on exchange error")
	}
	mu.Lock()
	for _, g := range grants {
		if g == "client_credentials" {
			t.Fatalf("unexpected fallback to client_credentials during delegated request: %v", grants)
		}
	}
	mu.Unlock()

	// 3. Background request without subject token stays on client_credentials.
	bgReq, err := http.NewRequestWithContext(context.Background(), http.MethodGet, apiSrv.URL+"/v1/control/jobs", nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}
	bgResp, err := client.Do(bgReq)
	if err != nil {
		t.Fatalf("background request failed: %v", err)
	}
	_ = bgResp.Body.Close()

	mu.Lock()
	defer mu.Unlock()
	if len(authHeaders) != 2 || authHeaders[0] != "Bearer delegated-sdk-tok-1" || authHeaders[1] != "Bearer cc-sdk-tok-1" {
		t.Fatalf("unexpected outbound Authorization headers: %v", authHeaders)
	}
}
