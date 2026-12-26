package runtime

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jwt"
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

func TestNodeClientAndEnrollmentClientSendDPoPProofAndRetryNonce(t *testing.T) {
	dpopKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate dpop key: %v", err)
	}

	var tokenCalls atomic.Int32
	oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("DPoP") == "" {
			http.Error(w, "missing token endpoint DPoP header", http.StatusBadRequest)
			return
		}
		tokenCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"node-dpop-tok-1","token_type":"DPoP","expires_in":300}`))
	}))
	t.Cleanup(oauthSrv.Close)

	var hbCalls, enrollCalls atomic.Int32
	nodeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "DPoP node-dpop-tok-1" {
			http.Error(w, "unexpected auth header: "+got, http.StatusBadRequest)
			return
		}
		proof := r.Header.Get("DPoP")
		if proof == "" {
			http.Error(w, "missing DPoP proof", http.StatusBadRequest)
			return
		}
		parsed, parseErr := jwt.ParseString(proof, jwt.WithKey(jwa.ES256(), &dpopKey.PublicKey), jwt.WithValidate(false))
		if parseErr != nil {
			http.Error(w, "invalid DPoP proof", http.StatusBadRequest)
			return
		}
		htm, _ := jwt.Get[string](parsed, "htm")
		ath, _ := jwt.Get[string](parsed, "ath")
		nonce, _ := jwt.Get[string](parsed, "nonce")
		if htm != r.Method || ath != auth.AccessTokenHash("node-dpop-tok-1") {
			http.Error(w, "DPoP htm/ath mismatch", http.StatusBadRequest)
			return
		}

		switch r.URL.Path {
		case "/v1/node/sys_01/heartbeat":
			n := hbCalls.Add(1)
			if n == 1 {
				w.Header().Set("WWW-Authenticate", `DPoP error="use_dpop_nonce"`)
				w.Header().Set("DPoP-Nonce", "rs-node-nonce-1")
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			if nonce != "rs-node-nonce-1" {
				http.Error(w, "missing resource DPoP nonce on retry", http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusAccepted)
		case "/v1/node/enroll":
			enrollCalls.Add(1)
			if nonce != "rs-node-nonce-1" {
				http.Error(w, "missing cached resource DPoP nonce on enroll", http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"reg_01","schema_version":"v1","revision":1,"created_at":"2026-01-01T00:00:00Z","updated_at":"2026-01-01T00:00:00Z","status":"pending","resources":{"cpu_millis":2000,"memory_bytes":1073741824,"disk_bytes":0},"capabilities":["linux"]}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(nodeSrv.Close)

	ts, err := auth.NewOAuthTokenSource(auth.OAuthTokenSourceConfig{
		TokenURL:     oauthSrv.URL + "/oauth/token",
		ClientID:     "svc-runner",
		ClientSecret: "runner-secret",
		DPoPKey:      dpopKey,
		Component:    "runner",
		Version:      "1.0.0",
	})
	if err != nil {
		t.Fatal(err)
	}

	nodeClient, err := NewNodeClient(NodeClientConfig{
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
	if err := nodeClient.Heartbeat(context.Background(), validHeartbeat()); err != nil {
		t.Fatalf("NodeClient.Heartbeat with DPoP failed: %v", err)
	}

	enrollClient, err := NewEnrollmentClient(EnrollmentClientConfig{
		Endpoints:        []string{nodeSrv.URL},
		TokenSource:      ts,
		Version:          "1.0.0",
		MaxResponseBytes: testNodeResponseBytes,
		RequestTimeout:   2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	reg, err := enrollClient.Enroll(context.Background(), EnrollmentRequest{
		Capabilities: []string{"linux"},
		Resources:    Capacity{CPUMillis: 2000, MemoryBytes: 1073741824},
	}, "idem-dpop-1")
	if err != nil {
		t.Fatalf("EnrollmentClient.Enroll with DPoP failed: %v", err)
	}
	if reg.ID != "reg_01" {
		t.Fatalf("reg.ID = %q; want reg_01", reg.ID)
	}
	if got := tokenCalls.Load(); got != 1 {
		t.Fatalf("tokenCalls = %d; want 1 (resource DPoP-Nonce retry should reuse token)", got)
	}
	if got := hbCalls.Load(); got != 2 {
		t.Fatalf("hbCalls = %d; want 2 (initial 401 use_dpop_nonce + single retry)", got)
	}
	if got := enrollCalls.Load(); got != 1 {
		t.Fatalf("enrollCalls = %d; want 1", got)
	}
}
