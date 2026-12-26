package webhook

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func generateTestECKeyPEM(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey P-256: %v", err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("MarshalPKCS8PrivateKey: %v", err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
}

func generateTestEd25519KeyPEM(t *testing.T) string {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey Ed25519: %v", err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatalf("MarshalPKCS8PrivateKey: %v", err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
}

func TestSubscriptionDispatcherOAuth21AndCustomHeadersAnd401Refresh(t *testing.T) {
	t.Parallel()

	var tokenCalls atomic.Int32
	tokenSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := tokenCalls.Add(1)
		tok := "oauth-tok-1"
		if n > 1 {
			tok = "oauth-tok-2"
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": tok,
			"token_type":   "Bearer",
			"expires_in":   300,
		})
	}))
	defer tokenSrv.Close()

	var (
		mu          sync.Mutex
		authHeaders []string
		timestamps  []string
		gotTenant   string
		gotAPIKey   string
		gotSig      string
	)
	hookSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		authHeaders = append(authHeaders, r.Header.Get("Authorization"))
		timestamps = append(timestamps, r.Header.Get("webhook-timestamp"))
		gotTenant = r.Header.Get("X-Tenant")
		gotAPIKey = r.Header.Get("X-API-Key")
		gotSig = r.Header.Get("webhook-signature")
		mu.Unlock()
		if len(body) == 0 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if r.Header.Get("Authorization") == "Bearer oauth-tok-1" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte("expired token oauth-tok-1"))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer hookSrv.Close()

	var currentSec int64 = 1700000000
	now := func() time.Time {
		sec := atomic.AddInt64(&currentSec, 1)
		return time.Unix(sec, 0).UTC()
	}

	secrets := map[string]string{
		"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV": testSecret,
		"sec_01ARZ3NDEKTSV4RRFFQ69G5FAW": "client-secret-value",
		"sec_01ARZ3NDEKTSV4RRFFQ69G5FAX": "secret-api-key-value",
	}
	resolve := func(_ context.Context, refs []string) ([]string, error) {
		out := make([]string, len(refs))
		for i, ref := range refs {
			out[i] = secrets[ref]
		}
		return out, nil
	}

	slots := &fakeSlotProvider{}
	disp, err := NewSubscriptionDispatcherWithClient(
		hookSrv.Client(),
		resolve,
		slots,
		testDLQWritePin,
		now,
		WithTokenClient(tokenSrv.Client()),
	)
	if err != nil {
		t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
	}

	del := Delivery{
		ID:         "evt_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Revision:   1,
		Endpoint:   hookSrv.URL + "/events",
		EventType:  "job.completed",
		Payload:    []byte(`{"ok":true}`),
		SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
		Auth: &domain.WebhookAuth{
			Mode:            domain.WebhookAuthModeClientCredentials,
			TokenURL:        tokenSrv.URL + "/oauth/token",
			ClientID:        "orch-relay",
			ClientSecretRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW",
		},
		Headers:       map[string]string{"X-Tenant": "groeponline"},
		SecretHeaders: map[string]string{"X-API-Key": "sec_01ARZ3NDEKTSV4RRFFQ69G5FAX"},
	}

	res, dlqErr := disp.DeliverWithRetries(context.Background(), "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV", del, 1)
	if dlqErr != nil || !res.OK {
		t.Fatalf("DeliverWithRetries = (%+v, %v), want OK", res, dlqErr)
	}
	if tokenCalls.Load() != 2 {
		t.Fatalf("tokenCalls = %d, want 2 (initial + 401 refresh)", tokenCalls.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(authHeaders) != 2 || authHeaders[0] != "Bearer oauth-tok-1" || authHeaders[1] != "Bearer oauth-tok-2" {
		t.Fatalf("authHeaders = %v, want [Bearer oauth-tok-1 Bearer oauth-tok-2]", authHeaders)
	}
	if timestamps[0] == timestamps[1] {
		t.Fatalf("expected fresh HMAC webhook-timestamp on 401 retry, both were %q", timestamps[0])
	}
	if gotTenant != "groeponline" || gotAPIKey != "secret-api-key-value" || gotSig == "" {
		t.Fatalf("headers mismatch: tenant=%q apiKey=%q sig=%q", gotTenant, gotAPIKey, gotSig)
	}
}

func TestSubscriptionDispatcherPrivateKeyJWTModes(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		keyPEM string
	}{
		{"ES256", generateTestECKeyPEM(t)},
		{"EdDSA", generateTestEd25519KeyPEM(t)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tokenSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if err := r.ParseForm(); err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if r.FormValue("client_assertion") == "" {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"access_token": "pkj-token-" + tc.name,
					"token_type":   "Bearer",
					"expires_in":   300,
				})
			}))
			defer tokenSrv.Close()

			var gotAuth string
			hookSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotAuth = r.Header.Get("Authorization")
				w.WriteHeader(http.StatusOK)
			}))
			defer hookSrv.Close()

			secrets := map[string]string{
				"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV": testSecret,
				"sec_01ARZ3NDEKTSV4RRFFQ69G5FAW": tc.keyPEM,
			}
			resolve := func(_ context.Context, refs []string) ([]string, error) {
				out := make([]string, len(refs))
				for i, ref := range refs {
					out[i] = secrets[ref]
				}
				return out, nil
			}
			disp, err := NewSubscriptionDispatcherWithClient(
				hookSrv.Client(),
				resolve,
				&fakeSlotProvider{},
				testDLQWritePin,
				time.Now,
				WithTokenClient(tokenSrv.Client()),
			)
			if err != nil {
				t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
			}
			res, dlqErr := disp.DeliverWithRetries(context.Background(), "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV", Delivery{
				ID:         "evt_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				Revision:   1,
				Endpoint:   hookSrv.URL + "/events",
				EventType:  "job.completed",
				Payload:    []byte(`{"ok":true}`),
				SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
				Auth: &domain.WebhookAuth{
					Mode:          domain.WebhookAuthModePrivateKeyJWT,
					TokenURL:      tokenSrv.URL + "/oauth/token",
					ClientID:      "orch-relay",
					PrivateKeyRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW",
					KeyID:         "kid-1",
				},
			}, 1)
			if dlqErr != nil || !res.OK {
				t.Fatalf("DeliverWithRetries = (%+v, %v), want OK", res, dlqErr)
			}
			if gotAuth != "Bearer pkj-token-"+tc.name {
				t.Fatalf("Authorization = %q, want Bearer pkj-token-%s", gotAuth, tc.name)
			}
		})
	}
}

func TestSubscriptionDispatcherStaticBearerNo401RetryAndDLQRedactionReplay(t *testing.T) {
	t.Parallel()

	var static401Hits atomic.Int32
	var fail500 atomic.Bool
	fail500.Store(true)
	var replayHeaders http.Header

	hookSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/static401" {
			static401Hits.Add(1)
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte("rejected static-bearer-secret"))
			return
		}
		if fail500.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("echo static-bearer-secret and header-secret-v1"))
			return
		}
		replayHeaders = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer hookSrv.Close()

	var mu sync.Mutex
	secrets := map[string]string{
		"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV": testSecret,
		"sec_01ARZ3NDEKTSV4RRFFQ69G5FAW": "static-bearer-secret",
		"sec_01ARZ3NDEKTSV4RRFFQ69G5FAX": "header-secret-v1",
	}
	resolve := func(_ context.Context, refs []string) ([]string, error) {
		mu.Lock()
		defer mu.Unlock()
		out := make([]string, len(refs))
		for i, ref := range refs {
			out[i] = secrets[ref]
		}
		return out, nil
	}

	slots := &fakeSlotProvider{}
	disp, err := NewSubscriptionDispatcherWithClient(hookSrv.Client(), resolve, slots, testDLQWritePin, time.Now)
	if err != nil {
		t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
	}

	subID := "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	// 1. Static bearer must NOT retry on 401 and must redact token from error.
	res401, _ := disp.DeliverWithRetries(context.Background(), subID, Delivery{
		ID:         "evt_01ARZ3NDEKTSV4RRFFQ69G5FA0",
		Endpoint:   hookSrv.URL + "/static401",
		EventType:  "job.failed",
		Payload:    []byte(`{}`),
		SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
		Auth: &domain.WebhookAuth{
			Mode:     domain.WebhookAuthModeStaticBearer,
			TokenRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW",
		},
	}, 1)
	if res401.OK || res401.StatusCode != http.StatusUnauthorized || static401Hits.Load() != 1 {
		t.Fatalf("static bearer 401 = %+v (hits=%d), want 1 hit and no retry", res401, static401Hits.Load())
	}
	if strings.Contains(res401.Err.Error(), "static-bearer-secret") {
		t.Fatalf("401 error leaked static bearer token: %v", res401.Err)
	}

	// 2. Transient 503 dead-letters with ONLY SecretRef IDs and redacted LastError.
	res503, dlqErr := disp.DeliverWithRetries(context.Background(), subID, Delivery{
		ID:         "evt_01ARZ3NDEKTSV4RRFFQ69G5FA1",
		Revision:   2,
		Endpoint:   hookSrv.URL + "/dlq",
		EventType:  "job.failed",
		Payload:    []byte(`{}`),
		SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
		Auth: &domain.WebhookAuth{
			Mode:     domain.WebhookAuthModeStaticBearer,
			TokenRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW",
		},
		Headers:       map[string]string{"X-Env": "prod"},
		SecretHeaders: map[string]string{"X-API-Key": "sec_01ARZ3NDEKTSV4RRFFQ69G5FAX"},
	}, 1)
	if dlqErr != nil || !res503.DeadLettered {
		t.Fatalf("expected dead-lettered 503, got (%+v, %v)", res503, dlqErr)
	}
	entries, err := disp.ListSubscription(context.Background(), subID)
	if err != nil || len(entries) != 1 {
		t.Fatalf("ListSubscription = (%d, %v), want 1", len(entries), err)
	}
	rawDL, _ := json.Marshal(entries[0])
	for _, secret := range []string{"static-bearer-secret", "header-secret-v1", testSecret} {
		if strings.Contains(string(rawDL), secret) {
			t.Fatalf("DeadLetter leaked secret %q: %s", secret, string(rawDL))
		}
	}

	// 3. Rotate secrets and replay from DLQ: ReplaySubscription picks up rotated values.
	mu.Lock()
	secrets["sec_01ARZ3NDEKTSV4RRFFQ69G5FAW"] = "rotated-bearer-v2"
	secrets["sec_01ARZ3NDEKTSV4RRFFQ69G5FAX"] = "rotated-header-v2"
	mu.Unlock()
	fail500.Store(false)

	replayRes := disp.ReplaySubscription(context.Background(), subID, "evt_01ARZ3NDEKTSV4RRFFQ69G5FA1")
	if !replayRes.OK {
		t.Fatalf("ReplaySubscription = %+v, want OK", replayRes)
	}
	if replayHeaders.Get("Authorization") != "Bearer rotated-bearer-v2" ||
		replayHeaders.Get("X-API-Key") != "rotated-header-v2" ||
		replayHeaders.Get("X-Env") != "prod" {
		t.Fatalf("replay headers = %+v", replayHeaders)
	}
}

func TestSubscriptionDispatcherSSRFAndBindingDenialFailClosed(t *testing.T) {
	t.Parallel()

	privateResolver := func(_ context.Context, _ string) ([]net.IP, error) {
		return []net.IP{net.ParseIP("169.254.169.254")}, nil
	}
	ssrfClient := &http.Client{
		Transport: newSSRFTransport(ssrfConfig{
			Timeout:  time.Second,
			Resolver: privateResolver,
		}),
	}
	resolve := func(_ context.Context, refs []string) ([]string, error) {
		if len(refs) == 1 && refs[0] == "sec_01ARZ3NDEKTSV4RRFFQ69G5FAZ" {
			return nil, auth.ErrSecretBindingDenied
		}
		return []string{testSecret}, nil
	}
	disp, err := NewSubscriptionDispatcherWithClient(
		ssrfClient,
		resolve,
		&fakeSlotProvider{},
		testDLQWritePin,
		time.Now,
		WithTokenClient(ssrfClient),
	)
	if err != nil {
		t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
	}

	// 1. SSRF on OAuth token_url fails closed permanently (not retryable, not dead-lettered).
	resSSRF, dlqErr := disp.DeliverWithRetries(context.Background(), "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV", Delivery{
		ID:         "evt_01ARZ3NDEKTSV4RRFFQ69G5FA2",
		Endpoint:   "https://public.example.com/hook",
		EventType:  "job.completed",
		Payload:    []byte(`{}`),
		SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
		Auth: &domain.WebhookAuth{
			Mode:            domain.WebhookAuthModeClientCredentials,
			TokenURL:        "https://metadata.internal/oauth/token",
			ClientID:        "orch",
			ClientSecretRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW",
		},
	}, 2)
	if dlqErr != nil || resSSRF.OK || resSSRF.Retryable || resSSRF.DeadLettered || !errors.Is(resSSRF.Err, ErrBlockedAddress) {
		t.Fatalf("SSRF token_url result = (%+v, %v), want permanent ErrBlockedAddress", resSSRF, dlqErr)
	}

	// 2. Secret binding denial on secret_headers fails closed permanently.
	resDenied, dlqErr := disp.DeliverWithRetries(context.Background(), "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV", Delivery{
		ID:            "evt_01ARZ3NDEKTSV4RRFFQ69G5FA3",
		Endpoint:      "https://public.example.com/hook",
		EventType:     "job.completed",
		Payload:       []byte(`{}`),
		SecretRefs:    []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
		SecretHeaders: map[string]string{"X-API-Key": "sec_01ARZ3NDEKTSV4RRFFQ69G5FAZ"},
	}, 2)
	if dlqErr != nil || resDenied.OK || resDenied.Retryable || resDenied.DeadLettered || !errors.Is(resDenied.Err, auth.ErrSecretBindingDenied) {
		t.Fatalf("binding denial result = (%+v, %v), want permanent ErrSecretBindingDenied", resDenied, dlqErr)
	}
}
