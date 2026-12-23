package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jwk"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"
)

func TestControlAndTelemetryPlanesShareRevocationList(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	jwkKey, err := jwk.Import[jwk.Key](pub)
	if err != nil {
		t.Fatal(err)
	}
	if err := jwkKey.Set(jwk.KeyIDKey, "shared-key-1"); err != nil {
		t.Fatal(err)
	}
	if err := jwkKey.Set(jwk.AlgorithmKey, jwa.EdDSA()); err != nil {
		t.Fatal(err)
	}
	set := jwk.NewSet()
	if err := set.AddKey(jwkKey); err != nil {
		t.Fatal(err)
	}
	jwksBytes, err := json.Marshal(set)
	if err != nil {
		t.Fatal(err)
	}
	jwksServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(jwksBytes)
	}))
	t.Cleanup(jwksServer.Close)

	secret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("shared-plane-webhook-secret-32by"))
	t.Setenv("CHEF_BOOTSTRAP_OIDC_ISSUER", "https://issuer.test")
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", jwksServer.URL)
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", "")
	t.Setenv("CHEF_IDENTITY_WEBHOOK_SECRETS", secret)
	t.Setenv("CHEF_SECRET_FILE_ROOT", t.TempDir())

	cfgPath := filepath.Join("..", "..", "configs", "control-plane.json")
	schemaDir := filepath.Join("..", "..", "schemas")
	// Test telemetry listed before control to verify plane ordering does not break sharing.
	handlers, err := buildPlaneHandlersWithBootstrap(
		context.Background(),
		[]string{domain.Telemetry, domain.Control},
		cfgPath,
		schemaDir,
		failingControlSlotPin{},
		nil,
		controlPlaneBootstrapOptions{},
	)
	if err != nil {
		t.Fatalf("buildPlaneHandlersWithBootstrap: %v", err)
	}
	t.Cleanup(handlers.Close)

	now := time.Now().UTC()
	tok, err := jwt.NewBuilder().
		Issuer("https://issuer.test").
		Audience([]string{"https://orchestra.chefgroep.online"}).
		Subject("user-shared").
		IssuedAt(now.Add(-time.Minute)).
		Expiration(now.Add(5*time.Minute)).
		Claim("scope", "control:read").
		Build()
	if err != nil {
		t.Fatal(err)
	}
	hdr := jws.NewHeaders()
	if err := hdr.Set("kid", "shared-key-1"); err != nil {
		t.Fatal(err)
	}
	rawJWT, err := jwt.Sign(tok, jwt.WithKey(jwa.EdDSA(), priv, jws.WithProtectedHeaders(hdr)))
	if err != nil {
		t.Fatal(err)
	}

	// Before suspension, telemetry plane accepts the JWT (reaches downstream handler, not 401).
	preReq := httptest.NewRequest(http.MethodGet, "/v1/telemetry/events", nil)
	preReq.Header.Set("Authorization", "Bearer "+string(rawJWT))
	preRec := httptest.NewRecorder()
	handlers.telemetry.ServeHTTP(preRec, preReq)
	if preRec.Code == http.StatusUnauthorized {
		t.Fatalf("expected telemetry plane to authenticate valid JWT before suspension, got 401: %s", preRec.Body.String())
	}

	// Suspend user-shared via the control-plane identity webhook.
	signer, err := webhook.NewSigner([]string{secret})
	if err != nil {
		t.Fatal(err)
	}
	body := []byte(`{"event_type":"account.suspended","subject_id":"user-shared"}`)
	whReq := httptest.NewRequest(http.MethodPost, "/v1/webhooks/identity", bytes.NewReader(body))
	if err := signer.ApplyHeaders(whReq.Header, "msg_shared_suspend", now, body); err != nil {
		t.Fatal(err)
	}
	whRec := httptest.NewRecorder()
	handlers.control.ServeHTTP(whRec, whReq)
	if whRec.Code != http.StatusOK {
		t.Fatalf("control identity webhook status = %d, want 200; body=%s", whRec.Code, whRec.Body.String())
	}

	// After suspension, telemetry plane MUST reject the same JWT with 401.
	postReq := httptest.NewRequest(http.MethodGet, "/v1/telemetry/events", nil)
	postReq.Header.Set("Authorization", "Bearer "+string(rawJWT))
	postRec := httptest.NewRecorder()
	handlers.telemetry.ServeHTTP(postRec, postReq)
	if postRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected telemetry plane to reject suspended user JWT with 401, got %d: %s", postRec.Code, postRec.Body.String())
	}
}

func TestControlIdentityWebhookDedupeTTLCoversReplayWindow(t *testing.T) {
	minReplayTTL := 2 * time.Duration(webhook.StandardWebhookToleranceSec) * time.Second
	if got := identityWebhookDedupeTTL(60); got < minReplayTTL {
		t.Fatalf("identityWebhookDedupeTTL(60) = %s, want >= %s", got, minReplayTTL)
	}
	if got := identityWebhookDedupeTTL(900); got != 900*time.Second {
		t.Fatalf("identityWebhookDedupeTTL(900) = %s, want 15m0s", got)
	}

	secret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("dedupe-ttl-floor-webhook-secret!"))
	t.Setenv("CHEF_IDENTITY_WEBHOOK_SECRETS", secret)

	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	// Set JWTMaxTTLSec smaller than the Standard Webhooks replay tolerance (300s).
	cfg.Auth.JWTMaxTTLSec = 60

	revocations := auth.NewSubjectRevocationList(60*time.Second, nil)
	handler, err := controlIdentityWebhook(cfg, revocations)
	if err != nil {
		t.Fatalf("controlIdentityWebhook: %v", err)
	}
	if handler == nil {
		t.Fatal("expected non-nil identity webhook handler")
	}

	signer, err := webhook.NewSigner([]string{secret})
	if err != nil {
		t.Fatal(err)
	}
	body := []byte(`{"event_type":"account.suspended","subject_id":"user-short-ttl"}`)
	now := time.Now().UTC()

	req1 := httptest.NewRequest(http.MethodPost, "/v1/webhooks/identity", bytes.NewReader(body))
	if err := signer.ApplyHeaders(req1.Header, "msg_short_ttl_1", now, body); err != nil {
		t.Fatal(err)
	}
	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("first delivery status = %d, want 200", rec1.Code)
	}

	// Replay immediately must be deduplicated; and verify DedupeTTL >= 2*StandardWebhookToleranceSec
	// by checking that a second delivery with the same ID returns deduplicated=true.
	req2 := httptest.NewRequest(http.MethodPost, "/v1/webhooks/identity", bytes.NewReader(body))
	if err := signer.ApplyHeaders(req2.Header, "msg_short_ttl_1", now, body); err != nil {
		t.Fatal(err)
	}
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("replay status = %d, want 200", rec2.Code)
	}
	var resp map[string]any
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp["deduplicated"] != true {
		t.Fatalf("expected deduplicated=true, got %+v", resp)
	}
}
