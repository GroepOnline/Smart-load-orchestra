package auth

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type stubDPoPNonceTokenSource struct {
	token  string
	signer *ecdsa.PrivateKey
	mu     sync.Mutex
	nonces map[string]string
}

var _ DPoPResourceNonceStore = (*stubDPoPNonceTokenSource)(nil)

func (s *stubDPoPNonceTokenSource) Token(context.Context) (string, error) { return s.token, nil }
func (s *stubDPoPNonceTokenSource) Invalidate(string) bool                { return false }
func (s *stubDPoPNonceTokenSource) TokenType() string                     { return "DPoP" }
func (s *stubDPoPNonceTokenSource) DPoPProof(method, rawURL, accessToken, nonce string) (string, error) {
	return SignDPoPProof(s.signer, method, rawURL, accessToken, nonce, time.Now().UTC(), rand.Reader)
}

func (s *stubDPoPNonceTokenSource) ResourceDPoPNonce(rawURL string) string {
	origin := dpopResourceOrigin(rawURL)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.nonces[origin]
}

func (s *stubDPoPNonceTokenSource) RecordResourceDPoPNonce(rawURL, nonce string) {
	nonce = strings.TrimSpace(nonce)
	if nonce == "" {
		return
	}
	origin := dpopResourceOrigin(rawURL)
	s.mu.Lock()
	if s.nonces == nil {
		s.nonces = make(map[string]string)
	}
	s.nonces[origin] = nonce
	s.mu.Unlock()
}

func TestDoWithAuthRetryUsesExportedDPoPResourceNonceStore(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ts := &stubDPoPNonceTokenSource{token: "dpop-access-tok", signer: key}

	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if !strings.HasPrefix(r.Header.Get("Authorization"), "DPoP ") {
			t.Errorf("call %d: Authorization = %q; want DPoP scheme", calls, r.Header.Get("Authorization"))
		}
		proof := r.Header.Get("DPoP")
		if proof == "" {
			t.Errorf("call %d: missing DPoP header", calls)
		}
		if calls == 1 {
			w.Header().Set("DPoP-Nonce", "rs-nonce-1")
			w.Header().Set("WWW-Authenticate", `DPoP error="use_dpop_nonce"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("DPoP-Nonce", "rs-nonce-2")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	res, _, err := DoWithAuthRetry(context.Background(), ts, func(token string) (*http.Request, error) {
		req, reqErr := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/v1/control/pools", nil)
		if reqErr != nil {
			return nil, reqErr
		}
		req.Header.Set("Authorization", "Bearer "+token)
		return req, nil
	}, srv.Client().Do)
	if err != nil {
		t.Fatalf("DoWithAuthRetry: %v", err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusOK || calls != 2 {
		t.Fatalf("status=%d calls=%d; want 200 and 2", res.StatusCode, calls)
	}
	if got := ts.ResourceDPoPNonce(srv.URL + "/v1/control/jobs"); got != "rs-nonce-2" {
		t.Fatalf("cached resource nonce = %q; want rs-nonce-2", got)
	}
}
