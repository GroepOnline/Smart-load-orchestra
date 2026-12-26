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
	"unicode/utf8"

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

func TestReadRedactedResponseSnippetSecretStraddlingBoundary(t *testing.T) {
	t.Parallel()

	// 1. Direct snippet test: secret straddles deadLetterSnippetBytes (4096).
	boundarySecret := "boundary-secret-value-0123456789abcdef"
	prefix := strings.Repeat("a", int(deadLetterSnippetBytes)-10)
	body := prefix + boundarySecret + "trailing"
	prep := &preparedDeliveryAuth{secretValues: []string{boundarySecret}}

	snippet := readRedactedResponseSnippet(strings.NewReader(body), prep)
	if strings.Contains(snippet, boundarySecret[:10]) || strings.Contains(snippet, boundarySecret) {
		t.Fatalf("snippet leaked boundary-straddling secret prefix: %q", snippet[len(snippet)-32:])
	}
	if int64(len(snippet)) > deadLetterSnippetBytes {
		t.Fatalf("snippet length = %d, want <= %d", len(snippet), deadLetterSnippetBytes)
	}

	// 2. End-to-end delivery test: long secret starts before byte 200 and
	// straddles deadLetterSnippetBytes (4096) in a 503 response body.
	longSecret := "LONG_SECRET_MARKER_" + strings.Repeat("Z", int(deadLetterSnippetBytes)+128) + "_END"
	hookSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("echo: " + longSecret))
	}))
	defer hookSrv.Close()

	secrets := map[string]string{
		"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV": testSecret,
		"sec_01ARZ3NDEKTSV4RRFFQ69G5FAW": longSecret,
	}
	resolve := func(_ context.Context, refs []string) ([]string, error) {
		out := make([]string, len(refs))
		for i, ref := range refs {
			out[i] = secrets[ref]
		}
		return out, nil
	}
	disp, err := NewSubscriptionDispatcherWithClient(hookSrv.Client(), resolve, &fakeSlotProvider{}, testDLQWritePin, time.Now)
	if err != nil {
		t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
	}

	subID := "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	res, dlqErr := disp.DeliverWithRetries(context.Background(), subID, Delivery{
		ID:         "evt_01ARZ3NDEKTSV4RRFFQ69G5FB1",
		Endpoint:   hookSrv.URL + "/hook",
		EventType:  "job.failed",
		Payload:    []byte(`{}`),
		SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
		Auth: &domain.WebhookAuth{
			Mode:     domain.WebhookAuthModeStaticBearer,
			TokenRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW",
		},
	}, 1)
	if dlqErr != nil || !res.DeadLettered {
		t.Fatalf("DeliverWithRetries = (%+v, %v), want dead-lettered 503", res, dlqErr)
	}
	if strings.Contains(res.Err.Error(), "LONG_SECRET_MARKER_") {
		t.Fatalf("Result.Err leaked boundary-straddling secret: %v", res.Err)
	}
	entries, err := disp.ListSubscription(context.Background(), subID)
	if err != nil || len(entries) != 1 {
		t.Fatalf("ListSubscription = (%d, %v), want 1", len(entries), err)
	}
	if strings.Contains(entries[0].LastError, "LONG_SECRET_MARKER_") {
		t.Fatalf("DeadLetter.LastError leaked boundary-straddling secret: %q", entries[0].LastError)
	}
}

type testSecretLeakError struct {
	detail string
}

func (e *testSecretLeakError) Error() string { return e.detail }

func TestRedactedErrorUnwrapDoesNotLeakSecrets(t *testing.T) {
	t.Parallel()

	const rawSecret = "super-sensitive-bearer-secret-xyz"
	prep := &preparedDeliveryAuth{secretValues: []string{rawSecret}}

	t.Run("arbitrary_error_unwraps_to_nil", func(t *testing.T) {
		t.Parallel()
		orig := &testSecretLeakError{detail: "upstream rejected " + rawSecret}
		redacted := prep.redactError(orig)
		if strings.Contains(redacted.Error(), rawSecret) {
			t.Fatalf("redacted Error() leaked secret: %q", redacted.Error())
		}
		if unwrapped := errors.Unwrap(redacted); unwrapped != nil {
			t.Fatalf("errors.Unwrap(redacted) = %v, want nil", unwrapped)
		}
		var leaked *testSecretLeakError
		if errors.As(redacted, &leaked) {
			t.Fatalf("errors.As recovered original unredacted error: %+v", leaked)
		}
	})

	t.Run("sentinel_preserved_without_leaking_cause", func(t *testing.T) {
		t.Parallel()
		orig := &testSecretLeakError{detail: "blocked " + rawSecret}
		wrapped := errors.Join(ErrBlockedAddress, orig)
		redacted := prep.redactError(wrapped)
		if strings.Contains(redacted.Error(), rawSecret) {
			t.Fatalf("redacted Error() leaked secret: %q", redacted.Error())
		}
		if !errors.Is(redacted, ErrBlockedAddress) {
			t.Fatalf("expected redacted error to preserve ErrBlockedAddress sentinel")
		}
		if unwrapped := errors.Unwrap(redacted); unwrapped != nil && strings.Contains(unwrapped.Error(), rawSecret) {
			t.Fatalf("errors.Unwrap(redacted) leaked secret: %v", unwrapped)
		}
		var leaked *testSecretLeakError
		if errors.As(redacted, &leaked) {
			t.Fatalf("errors.As recovered original unredacted error: %+v", leaked)
		}
	})
}

func TestSubscriptionDispatcherOAuthCredentialRotationInvalidatesCache(t *testing.T) {
	t.Parallel()

	t.Run("client_credentials_rotation", func(t *testing.T) {
		t.Parallel()
		var (
			mu          sync.Mutex
			seenSecrets []string
		)
		tokenSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, pass, _ := r.BasicAuth()
			mu.Lock()
			seenSecrets = append(seenSecrets, pass)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token": "tok-for-" + pass,
				"token_type":   "Bearer",
				"expires_in":   300,
			})
		}))
		defer tokenSrv.Close()

		var gotAuths []string
		hookSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			gotAuths = append(gotAuths, r.Header.Get("Authorization"))
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		}))
		defer hookSrv.Close()

		var secretMu sync.Mutex
		secrets := map[string]string{
			"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV": testSecret,
			"sec_01ARZ3NDEKTSV4RRFFQ69G5FAW": "client-secret-v1",
		}
		resolve := func(_ context.Context, refs []string) ([]string, error) {
			secretMu.Lock()
			defer secretMu.Unlock()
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

		subID := "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		del := Delivery{
			ID:         "evt_01ARZ3NDEKTSV4RRFFQ69G5FC1",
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
		}

		// Delivery 1: mints token with client-secret-v1.
		if res, dlqErr := disp.DeliverWithRetries(context.Background(), subID, del, 1); dlqErr != nil || !res.OK {
			t.Fatalf("delivery 1 = (%+v, %v), want OK", res, dlqErr)
		}
		// Delivery 2: same secret, reuses cached token source (no extra token call).
		if res, dlqErr := disp.DeliverWithRetries(context.Background(), subID, del, 1); dlqErr != nil || !res.OK {
			t.Fatalf("delivery 2 = (%+v, %v), want OK", res, dlqErr)
		}

		// Rotate client secret without changing subscription revision.
		secretMu.Lock()
		secrets["sec_01ARZ3NDEKTSV4RRFFQ69G5FAW"] = "client-secret-v2"
		secretMu.Unlock()

		// Delivery 3: cache invalidated, exchanges token using client-secret-v2.
		if res, dlqErr := disp.DeliverWithRetries(context.Background(), subID, del, 1); dlqErr != nil || !res.OK {
			t.Fatalf("delivery 3 = (%+v, %v), want OK", res, dlqErr)
		}

		mu.Lock()
		defer mu.Unlock()
		if len(seenSecrets) != 2 || seenSecrets[0] != "client-secret-v1" || seenSecrets[1] != "client-secret-v2" {
			t.Fatalf("token exchange secrets = %v, want [client-secret-v1 client-secret-v2]", seenSecrets)
		}
		if len(gotAuths) != 3 || gotAuths[0] != "Bearer tok-for-client-secret-v1" || gotAuths[1] != "Bearer tok-for-client-secret-v1" || gotAuths[2] != "Bearer tok-for-client-secret-v2" {
			t.Fatalf("Authorization headers = %v", gotAuths)
		}
	})

	t.Run("private_key_jwt_rotation", func(t *testing.T) {
		t.Parallel()
		var tokenCalls atomic.Int32
		tokenSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if err := r.ParseForm(); err != nil || r.FormValue("client_assertion") == "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			n := tokenCalls.Add(1)
			tok := "pkj-tok-v1"
			if n > 1 {
				tok = "pkj-tok-v2"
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
			mu       sync.Mutex
			gotAuths []string
		)
		hookSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			gotAuths = append(gotAuths, r.Header.Get("Authorization"))
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		}))
		defer hookSrv.Close()

		var secretMu sync.Mutex
		secrets := map[string]string{
			"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV": testSecret,
			"sec_01ARZ3NDEKTSV4RRFFQ69G5FAW": generateTestEd25519KeyPEM(t),
		}
		resolve := func(_ context.Context, refs []string) ([]string, error) {
			secretMu.Lock()
			defer secretMu.Unlock()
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

		subID := "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		del := Delivery{
			ID:         "evt_01ARZ3NDEKTSV4RRFFQ69G5FC2",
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
			},
		}

		if res, dlqErr := disp.DeliverWithRetries(context.Background(), subID, del, 1); dlqErr != nil || !res.OK {
			t.Fatalf("delivery 1 = (%+v, %v), want OK", res, dlqErr)
		}
		secretMu.Lock()
		secrets["sec_01ARZ3NDEKTSV4RRFFQ69G5FAW"] = generateTestEd25519KeyPEM(t)
		secretMu.Unlock()
		if res, dlqErr := disp.DeliverWithRetries(context.Background(), subID, del, 1); dlqErr != nil || !res.OK {
			t.Fatalf("delivery 2 = (%+v, %v), want OK", res, dlqErr)
		}
		if tokenCalls.Load() != 2 {
			t.Fatalf("tokenCalls = %d, want 2 after private key rotation", tokenCalls.Load())
		}
		mu.Lock()
		defer mu.Unlock()
		if len(gotAuths) != 2 || gotAuths[0] != "Bearer pkj-tok-v1" || gotAuths[1] != "Bearer pkj-tok-v2" {
			t.Fatalf("Authorization headers = %v", gotAuths)
		}
	})
}

func TestSubscriptionDispatcherResolvedSecretHeadersSizeCap(t *testing.T) {
	t.Parallel()

	var hits atomic.Int32
	hookSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer hookSrv.Close()

	oversizedSecret := "SECRET_OVERFLOW_" + strings.Repeat("x", domain.MaxWebhookHeadersBytes)
	secrets := map[string]string{
		"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV": testSecret,
		"sec_01ARZ3NDEKTSV4RRFFQ69G5FAX": oversizedSecret,
	}
	resolve := func(_ context.Context, refs []string) ([]string, error) {
		out := make([]string, len(refs))
		for i, ref := range refs {
			out[i] = secrets[ref]
		}
		return out, nil
	}
	disp, err := NewSubscriptionDispatcherWithClient(hookSrv.Client(), resolve, &fakeSlotProvider{}, testDLQWritePin, time.Now)
	if err != nil {
		t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
	}

	res, dlqErr := disp.DeliverWithRetries(context.Background(), "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV", Delivery{
		ID:            "evt_01ARZ3NDEKTSV4RRFFQ69G5FD1",
		Endpoint:      hookSrv.URL + "/events",
		EventType:     "job.completed",
		Payload:       []byte(`{"ok":true}`),
		SecretRefs:    []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
		Headers:       map[string]string{"X-Tenant": "groeponline"},
		SecretHeaders: map[string]string{"X-API-Key": "sec_01ARZ3NDEKTSV4RRFFQ69G5FAX"},
	}, 2)
	if dlqErr != nil || res.OK || res.Retryable || res.DeadLettered {
		t.Fatalf("DeliverWithRetries = (%+v, %v), want permanent failure without DLQ", res, dlqErr)
	}
	if hits.Load() != 0 {
		t.Fatalf("expected 0 outbound HTTP calls when resolved secret headers exceed cap, got %d", hits.Load())
	}
	if res.Err == nil || strings.Contains(res.Err.Error(), "SECRET_OVERFLOW_") {
		t.Fatalf("expected non-nil redacted error, got %v", res.Err)
	}
}

func TestReadRedactedResponseSnippetUTF8RuneBoundary(t *testing.T) {
	t.Parallel()

	limit := int(deadLetterSnippetBytes)
	cases := []struct {
		name      string
		prefixLen int
		glyph     string
		wantKeep  bool
	}{
		{name: "2byte_straddles_limit", prefixLen: limit - 1, glyph: "é", wantKeep: false},
		{name: "3byte_straddles_limit_1", prefixLen: limit - 1, glyph: "€", wantKeep: false},
		{name: "3byte_straddles_limit_2", prefixLen: limit - 2, glyph: "€", wantKeep: false},
		{name: "4byte_straddles_limit_1", prefixLen: limit - 1, glyph: "🚀", wantKeep: false},
		{name: "4byte_straddles_limit_2", prefixLen: limit - 2, glyph: "🚀", wantKeep: false},
		{name: "4byte_straddles_limit_3", prefixLen: limit - 3, glyph: "🚀", wantKeep: false},
		{name: "4byte_fits_exact_limit", prefixLen: limit - 4, glyph: "🚀", wantKeep: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			prefix := strings.Repeat("a", tc.prefixLen)
			body := prefix + tc.glyph + "trailing-bytes"
			got := readRedactedResponseSnippet(strings.NewReader(body), nil)
			if !utf8.ValidString(got) {
				t.Fatalf("truncated snippet is not valid UTF-8 (len=%d)", len(got))
			}
			if len(got) > limit {
				t.Fatalf("snippet len = %d, want <= %d", len(got), limit)
			}
			want := prefix
			if tc.wantKeep {
				want += tc.glyph
			}
			if got != want {
				t.Fatalf("snippet mismatch: len(got)=%d, len(want)=%d", len(got), len(want))
			}
		})
	}

	t.Run("redaction_shifts_multibyte_rune_onto_limit", func(t *testing.T) {
		t.Parallel()
		secret := "secret-token-value"
		// "[redacted]" is 10 bytes; pad so the 4-byte emoji starts at limit-2 after redaction.
		padLen := limit - len("[redacted]") - 2
		body := secret + strings.Repeat("x", padLen) + "🚀tail"
		prep := &preparedDeliveryAuth{secretValues: []string{secret}}
		got := readRedactedResponseSnippet(strings.NewReader(body), prep)
		if !utf8.ValidString(got) {
			t.Fatalf("redacted truncated snippet is not valid UTF-8")
		}
		if strings.Contains(got, secret) {
			t.Fatalf("snippet leaked secret")
		}
		want := "[redacted]" + strings.Repeat("x", padLen)
		if got != want {
			t.Fatalf("snippet len = %d, want %d", len(got), len(want))
		}
	})
}

func TestStaticBearerRejectsCRLFAndNUL(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		token string
	}{
		{name: "cr", token: "tok\rinjected"},
		{name: "lf", token: "tok\ninjected"},
		{name: "crlf", token: "tok\r\nX-Injected: 1"},
		{name: "nul", token: "tok\x00injected"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var hits atomic.Int32
			hookSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				hits.Add(1)
				w.WriteHeader(http.StatusOK)
			}))
			defer hookSrv.Close()

			secrets := map[string]string{
				"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV": testSecret,
				"sec_01ARZ3NDEKTSV4RRFFQ69G5FAW": tc.token,
			}
			resolve := func(_ context.Context, refs []string) ([]string, error) {
				out := make([]string, len(refs))
				for i, ref := range refs {
					out[i] = secrets[ref]
				}
				return out, nil
			}
			disp, err := NewSubscriptionDispatcherWithClient(hookSrv.Client(), resolve, &fakeSlotProvider{}, testDLQWritePin, time.Now)
			if err != nil {
				t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
			}
			res, dlqErr := disp.DeliverWithRetries(context.Background(), "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV", Delivery{
				ID:         "evt_01ARZ3NDEKTSV4RRFFQ69G5FE1",
				Revision:   1,
				Endpoint:   hookSrv.URL + "/events",
				EventType:  "job.completed",
				Payload:    []byte(`{"ok":true}`),
				SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
				Auth: &domain.WebhookAuth{
					Mode:     domain.WebhookAuthModeStaticBearer,
					TokenRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW",
				},
			}, 2)
			if dlqErr != nil || res.OK || res.Retryable || res.DeadLettered {
				t.Fatalf("DeliverWithRetries = (%+v, %v), want permanent failure without DLQ", res, dlqErr)
			}
			if hits.Load() != 0 {
				t.Fatalf("expected 0 outbound HTTP calls, got %d", hits.Load())
			}
			if res.Err == nil || strings.Contains(res.Err.Error(), "injected") {
				t.Fatalf("expected redacted non-nil error, got %v", res.Err)
			}
		})
	}
}

func TestOAuthTokenSourceCacheSingleFlightAndEviction(t *testing.T) {
	t.Parallel()

	var tokenCalls atomic.Int32
	tokenSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		tokenCalls.Add(1)
		time.Sleep(25 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "single-flight-tok",
			"token_type":   "Bearer",
			"expires_in":   300,
		})
	}))
	defer tokenSrv.Close()

	hookSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer hookSrv.Close()

	secrets := map[string]string{
		"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV": testSecret,
		"sec_01ARZ3NDEKTSV4RRFFQ69G5FAW": "client-secret-value",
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
		WithTokenSourceCacheSize(2),
	)
	if err != nil {
		t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
	}

	del := Delivery{
		ID:         "evt_01ARZ3NDEKTSV4RRFFQ69G5FF1",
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
	}

	// Concurrent first deliveries for the same subscription share one TokenSource
	// and perform only a single POST /oauth/token exchange.
	const workers = 6
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			res, dlqErr := disp.DeliverWithRetries(context.Background(), "sub_01ARZ3NDEKTSV4RRFFQ69G5FA1", del, 1)
			if dlqErr != nil || !res.OK {
				errs <- errors.New("delivery failed")
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent delivery error: %v", err)
	}
	if got := tokenCalls.Load(); got != 1 {
		t.Fatalf("tokenCalls = %d, want 1 across concurrent first deliveries", got)
	}

	// Inserting a 3rd distinct subscription evicts the least-recently-used entry.
	for _, subID := range []string{"sub_01ARZ3NDEKTSV4RRFFQ69G5FA2", "sub_01ARZ3NDEKTSV4RRFFQ69G5FA3"} {
		res, dlqErr := disp.DeliverWithRetries(context.Background(), subID, del, 1)
		if dlqErr != nil || !res.OK {
			t.Fatalf("DeliverWithRetries(%s) = (%+v, %v), want OK", subID, res, dlqErr)
		}
	}
	disp.tokenMu.Lock()
	cacheLen := len(disp.tokenSources)
	_, hasOldest := disp.tokenSources["sub_01ARZ3NDEKTSV4RRFFQ69G5FA1"]
	disp.tokenMu.Unlock()
	if cacheLen != 2 {
		t.Fatalf("tokenSources len = %d, want 2 (bounded cache)", cacheLen)
	}
	if hasOldest {
		t.Fatalf("expected LRU subscription sub_01ARZ3NDEKTSV4RRFFQ69G5FA1 to be evicted")
	}
}

func TestOAuthAttemptBoundedBySingleTimeout(t *testing.T) {
	t.Parallel()

	tokenSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(60 * time.Millisecond):
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "tok-slow",
			"token_type":   "Bearer",
			"expires_in":   300,
		})
	}))
	defer tokenSrv.Close()

	hookSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(60 * time.Millisecond):
		case <-r.Context().Done():
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer hookSrv.Close()

	secrets := map[string]string{
		"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV": testSecret,
		"sec_01ARZ3NDEKTSV4RRFFQ69G5FAW": "client-secret-value",
	}
	resolve := func(_ context.Context, refs []string) ([]string, error) {
		out := make([]string, len(refs))
		for i, ref := range refs {
			out[i] = secrets[ref]
		}
		return out, nil
	}

	const budget = 100 * time.Millisecond
	disp, err := NewSubscriptionDispatcherWithClient(
		hookSrv.Client(),
		resolve,
		&fakeSlotProvider{},
		testDLQWritePin,
		time.Now,
		WithTokenClient(tokenSrv.Client()),
		WithAttemptTimeout(budget),
	)
	if err != nil {
		t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
	}

	start := time.Now()
	res, dlqErr := disp.DeliverWithRetries(context.Background(), "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV", Delivery{
		ID:         "evt_01ARZ3NDEKTSV4RRFFQ69G5FG1",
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
	}, 1)
	elapsed := time.Since(start)
	if dlqErr != nil || res.OK {
		t.Fatalf("DeliverWithRetries = (%+v, %v), want timeout failure", res, dlqErr)
	}
	if !res.Retryable {
		t.Fatalf("expected retryable timeout failure, got %+v", res)
	}
	// Without a shared attempt deadline, 2 token exchanges + 2 deliveries would take ~240ms.
	if elapsed > 200*time.Millisecond {
		t.Fatalf("attempt took %v, expected single-attempt deadline ~%v", elapsed, budget)
	}
}

func TestReplaySubscriptionUsesLiveDestinationAndFallsBackToSnapshot(t *testing.T) {
	t.Parallel()

	var (
		mu      sync.Mutex
		fail    = true
		gotAuth string
		gotKey  string
	)
	hookSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		shouldFail := fail
		gotAuth = r.Header.Get("Authorization")
		gotKey = r.Header.Get("X-API-Key")
		mu.Unlock()
		if shouldFail {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer hookSrv.Close()

	secrets := map[string]string{
		"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV": testSecret,
		"sec_01ARZ3NDEKTSV4RRFFQ69G5FAW": "old-token",
		"sec_01ARZ3NDEKTSV4RRFFQ69G5FAX": "old-api-key",
	}
	resolve := func(_ context.Context, refs []string) ([]string, error) {
		mu.Lock()
		defer mu.Unlock()
		out := make([]string, len(refs))
		for i, ref := range refs {
			v, ok := secrets[ref]
			if !ok {
				return nil, errors.New("secret deleted: " + ref)
			}
			out[i] = v
		}
		return out, nil
	}

	var liveDest *domain.WebhookDestination
	lookup := func(_ context.Context, _ string) (*domain.WebhookDestination, bool, error) {
		mu.Lock()
		defer mu.Unlock()
		if liveDest == nil {
			return nil, false, nil
		}
		cp := *liveDest
		return &cp, true, nil
	}

	slots := &fakeSlotProvider{}
	disp, err := NewSubscriptionDispatcherWithClient(
		hookSrv.Client(),
		resolve,
		slots,
		testDLQWritePin,
		time.Now,
		WithDestinationLookup(lookup),
	)
	if err != nil {
		t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
	}

	subID := "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	del1 := Delivery{
		ID:         "evt_01ARZ3NDEKTSV4RRFFQ69G5FH1",
		Revision:   1,
		Endpoint:   hookSrv.URL + "/events",
		EventType:  "job.completed",
		Payload:    []byte(`{"n":1}`),
		SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
		Auth: &domain.WebhookAuth{
			Mode:     domain.WebhookAuthModeStaticBearer,
			TokenRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW",
		},
		SecretHeaders: map[string]string{"X-API-Key": "sec_01ARZ3NDEKTSV4RRFFQ69G5FAX"},
	}
	res, dlqErr := disp.DeliverWithRetries(context.Background(), subID, del1, 1)
	if dlqErr != nil || !res.DeadLettered {
		t.Fatalf("DeliverWithRetries = (%+v, %v), want DeadLettered", res, dlqErr)
	}

	// Rotate to a new SecretRef (sec_...FAZ) and delete the old ref (sec_...FAW).
	mu.Lock()
	fail = false
	delete(secrets, "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW")
	secrets["sec_01ARZ3NDEKTSV4RRFFQ69G5FAZ"] = "new-ref-token"
	liveDest = &domain.WebhookDestination{
		Envelope:   domain.Envelope{ID: subID, Revision: 2},
		Endpoint:   hookSrv.URL + "/events",
		SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
		Auth: &domain.WebhookAuth{
			Mode:     domain.WebhookAuthModeStaticBearer,
			TokenRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAZ",
		},
		SecretHeaders: map[string]string{"X-API-Key": "sec_01ARZ3NDEKTSV4RRFFQ69G5FAX"},
	}
	mu.Unlock()

	replayRes := disp.ReplaySubscription(context.Background(), subID, del1.ID)
	if !replayRes.OK {
		t.Fatalf("ReplaySubscription after ref rotation = %+v, want OK", replayRes)
	}
	mu.Lock()
	if gotAuth != "Bearer new-ref-token" || gotKey != "old-api-key" {
		mu.Unlock()
		t.Fatalf("replay headers = (auth=%q, key=%q), want (Bearer new-ref-token, old-api-key)", gotAuth, gotKey)
	}
	// Now dead-letter a second event, delete the live destination, and verify snapshot fallback.
	fail = true
	mu.Unlock()

	del2 := del1
	del2.ID = "evt_01ARZ3NDEKTSV4RRFFQ69G5FH2"
	del2.Auth = &domain.WebhookAuth{
		Mode:     domain.WebhookAuthModeStaticBearer,
		TokenRef: "sec_01ARZ3NDEKTSV4RRFFQ69G5FAZ",
	}
	res2, dlqErr2 := disp.DeliverWithRetries(context.Background(), subID, del2, 1)
	if dlqErr2 != nil || !res2.DeadLettered {
		t.Fatalf("DeliverWithRetries(del2) = (%+v, %v), want DeadLettered", res2, dlqErr2)
	}
	mu.Lock()
	fail = false
	liveDest = nil
	mu.Unlock()

	fallbackRes := disp.ReplaySubscription(context.Background(), subID, del2.ID)
	if !fallbackRes.OK {
		t.Fatalf("ReplaySubscription snapshot fallback = %+v, want OK", fallbackRes)
	}
}
