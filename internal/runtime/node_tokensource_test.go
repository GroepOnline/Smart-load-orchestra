package runtime

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

func TestNodeClientOAuthTokenSourceRecoversFrom401(t *testing.T) {
	var tokenCalls atomic.Int32
	oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := tokenCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"node-tok-%d","token_type":"Bearer","expires_in":300}`, n)
	}))
	t.Cleanup(oauthSrv.Close)

	var hbCalls atomic.Int32
	nodeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hbCalls.Add(1)
		if r.Header.Get("Authorization") != "Bearer node-tok-2" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"title":"token expired"}`))
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(nodeSrv.Close)

	ts, err := auth.NewOAuthTokenSource(auth.OAuthTokenSourceConfig{
		TokenURL:     oauthSrv.URL + "/oauth/token",
		ClientID:     "svc-runner",
		ClientSecret: "runner-secret",
		Component:    "runner",
		Version:      "1.0.0",
	})
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewNodeClient(NodeClientConfig{
		Endpoints:        []string{nodeSrv.URL},
		SystemID:         "sys_01",
		TokenSource:      ts,
		Version:          "1.0.0",
		MaxResponseBytes: testNodeResponseBytes,
		RequestTimeout:   2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Heartbeat(context.Background(), validHeartbeat()); err != nil {
		t.Fatalf("Heartbeat failed after 401 refresh: %v", err)
	}
	if got := tokenCalls.Load(); got != 2 {
		t.Fatalf("tokenCalls = %d; want 2", got)
	}
	if got := hbCalls.Load(); got != 2 {
		t.Fatalf("hbCalls = %d; want 2 (initial 401 + single retry)", got)
	}
}
