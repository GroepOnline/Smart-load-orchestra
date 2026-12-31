package sdk_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lestrrat-go/jwx/v4/jwk"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"

	"github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/sdk"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/sdk/control"
)

func verifyTestDPoPProof(t *testing.T, r *http.Request, expectedToken, expectedNonce, expectedJKT string) {
	t.Helper()
	proof := strings.TrimSpace(r.Header.Get("DPoP"))
	if proof == "" {
		t.Fatalf("missing DPoP header on %s %s", r.Method, r.URL.Path)
	}
	msg, err := jws.Parse([]byte(proof))
	if err != nil {
		t.Fatalf("parse DPoP JWS: %v", err)
	}
	if len(msg.Signatures()) != 1 {
		t.Fatalf("expected 1 signature, got %d", len(msg.Signatures()))
	}
	hdrs := msg.Signatures()[0].ProtectedHeaders()
	typ, ok := hdrs.Type()
	if !ok || typ != "dpop+jwt" {
		t.Fatalf("DPoP typ = %q; want dpop+jwt", typ)
	}
	alg, ok := hdrs.Algorithm()
	if !ok {
		t.Fatal("DPoP missing alg header")
	}
	pubJWK, ok := hdrs.JWK()
	if !ok {
		t.Fatal("DPoP missing jwk header")
	}
	pubKey, err := jwk.Export[any](pubJWK)
	if err != nil {
		t.Fatalf("export DPoP JWK: %v", err)
	}
	gotJKT, err := auth.JWKThumbprint(pubKey)
	if err != nil {
		t.Fatalf("JWKThumbprint: %v", err)
	}
	if expectedJKT != "" && gotJKT != expectedJKT {
		t.Fatalf("DPoP jkt = %q; want %q", gotJKT, expectedJKT)
	}
	if _, err := jwt.Parse([]byte(proof), jwt.WithKey(alg, pubJWK)); err != nil {
		t.Fatalf("verify DPoP signature: %v", err)
	}
	var claims struct {
		HTM   string `json:"htm"`
		HTU   string `json:"htu"`
		ATH   string `json:"ath"`
		Nonce string `json:"nonce"`
	}
	if err := json.Unmarshal(msg.Payload(), &claims); err != nil {
		t.Fatalf("decode DPoP payload: %v", err)
	}
	if claims.HTM != r.Method {
		t.Fatalf("DPoP htm = %q; want %q", claims.HTM, r.Method)
	}
	wantHTU, err := auth.NormalizeDPoPHTU("http://" + r.Host + r.URL.Path)
	if err != nil {
		t.Fatalf("NormalizeDPoPHTU: %v", err)
	}
	if claims.HTU != wantHTU {
		t.Fatalf("DPoP htu = %q; want %q", claims.HTU, wantHTU)
	}
	if expectedToken != "" && claims.ATH != auth.AccessTokenHash(expectedToken) {
		t.Fatalf("DPoP ath = %q; want %q", claims.ATH, auth.AccessTokenHash(expectedToken))
	}
	if expectedNonce != "" && claims.Nonce != expectedNonce {
		t.Fatalf("DPoP nonce = %q; want %q", claims.Nonce, expectedNonce)
	}
}

func TestSDKDPoPAuthReadWriteAndNonceChallenge(t *testing.T) {
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	_, edKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	dpopJKT, err := auth.JWKThumbprint(edKey.Public())
	if err != nil {
		t.Fatal(err)
	}

	const boundToken = "dpop-bound-access-token-1"
	const resNonce = "resource-nonce-42"

	var tokenCalls atomic.Int32
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := tokenCalls.Add(1)
		if call == 1 {
			w.Header().Set("DPoP-Nonce", "as-nonce-1")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"use_dpop_nonce"}`))
			return
		}
		verifyTestDPoPProof(t, r, "", "as-nonce-1", dpopJKT)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"` + boundToken + `","token_type":"DPoP","expires_in":300}`))
	}))
	defer tokenSrv.Close()

	var challenged atomic.Bool
	var lastWriteBody string
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authHdr := r.Header.Get("Authorization")
		if strings.HasPrefix(authHdr, "Bearer ") {
			w.Header().Set("Content-Type", "application/problem+json")
			w.Header().Set("WWW-Authenticate", `DPoP error="invalid_token", algs="ES256 EdDSA"`)
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"type":"about:blank","title":"Unauthorized","status":401,"code":"dpop_required"}`))
			return
		}
		if authHdr != "DPoP "+boundToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if !challenged.Swap(true) {
			w.Header().Set("WWW-Authenticate", `DPoP error="use_dpop_nonce", algs="ES256 EdDSA"`)
			w.Header().Set("DPoP-Nonce", resNonce)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		verifyTestDPoPProof(t, r, boundToken, resNonce, dpopJKT)
		if r.Method == http.MethodPost {
			raw, _ := io.ReadAll(r.Body)
			lastWriteBody = string(raw)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"id":"job_01J00000000000000000000000","state":"queued"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"items":[]}`))
	}))
	defer apiSrv.Close()

	ts, err := auth.NewOAuthTokenSource(auth.OAuthTokenSourceConfig{
		TokenURL:   tokenSrv.URL + "/oauth/token",
		ClientID:   "svc-external-go",
		PrivateKey: ecKey,
		DPoPKey:    edKey,
		Component:  "sdk-test",
		Version:    "1.0.0",
	})
	if err != nil {
		t.Fatalf("NewOAuthTokenSource: %v", err)
	}

	ctrl, err := sdk.NewControlClient(sdk.Config{
		ServerURL:   apiSrv.URL,
		Component:   "sdk-test",
		Version:     "1.0.0",
		TokenSource: ts,
	})
	if err != nil {
		t.Fatalf("NewControlClient: %v", err)
	}

	// 1. Write call triggers the initial DPoP-Nonce challenge and replays the JSON body.
	writeResp, err := ctrl.CreateJobWithResponse(
		context.Background(),
		&control.CreateJobParams{IdempotencyKey: "idem-job-1"},
		control.CreateJobJSONRequestBody{
			TenantId: "ten_01J00000000000000000000000",
		},
	)
	if err != nil {
		t.Fatalf("CreateJobWithResponse: %v", err)
	}
	if writeResp.StatusCode() != http.StatusAccepted {
		t.Fatalf("CreateJobWithResponse status = %d; want 202 (body=%s)", writeResp.StatusCode(), string(writeResp.Body))
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(lastWriteBody), &decoded); err != nil || decoded["tenant_id"] != "ten_01J00000000000000000000000" {
		t.Fatalf("replayed write body = %q; want tenant_id preserved", lastWriteBody)
	}

	// 2. Subsequent read call reuses the cached resource DPoP-Nonce cleanly.
	readResp, err := ctrl.ListPoolWithResponse(context.Background(), nil)
	if err != nil {
		t.Fatalf("ListPoolWithResponse: %v", err)
	}
	if readResp.StatusCode() != http.StatusOK {
		t.Fatalf("ListPoolWithResponse status = %d; want 200", readResp.StatusCode())
	}

	// 3. Node and Telemetry constructors also accept TokenSource.
	if _, err := sdk.NewNodeClient(sdk.Config{ServerURL: apiSrv.URL, TokenSource: ts}); err != nil {
		t.Fatalf("NewNodeClient(TokenSource): %v", err)
	}
	if _, err := sdk.NewTelemetryClient(sdk.Config{ServerURL: apiSrv.URL, TokenSource: ts}); err != nil {
		t.Fatalf("NewTelemetryClient(TokenSource): %v", err)
	}
}

func TestSDKRejectsBothTokenSourceAndTokenProvider(t *testing.T) {
	cfg := sdk.Config{
		ServerURL:   "https://orchestra.example.invalid",
		TokenSource: auth.NewStaticTokenSource("tok"),
		TokenProvider: func(context.Context) (string, error) {
			return "tok", nil
		},
	}
	if _, err := sdk.NewControlClient(cfg); err == nil {
		t.Fatal("expected error when both TokenSource and TokenProvider are set")
	}
}

type failingRoundTripper struct {
	fn func(*http.Request) (*http.Response, error)
}

func (f failingRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	return f.fn(r)
}

func TestSDKRedactsTokenAndDPoPProofInTransportErrors(t *testing.T) {
	_, edKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	const secretToken = "super-secret-dpop-access-token"
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"` + secretToken + `","token_type":"DPoP","expires_in":300}`))
	}))
	defer tokenSrv.Close()

	ts, err := auth.NewOAuthTokenSource(auth.OAuthTokenSourceConfig{
		TokenURL:     tokenSrv.URL + "/oauth/token",
		ClientID:     "svc-redact",
		ClientSecret: "super-secret-client-secret",
		DPoPKey:      edKey,
	})
	if err != nil {
		t.Fatal(err)
	}

	var capturedProof string
	hc := &http.Client{
		Transport: failingRoundTripper{
			fn: func(r *http.Request) (*http.Response, error) {
				capturedProof = r.Header.Get("DPoP")
				return nil, errors.New("dial failed auth=" + r.Header.Get("Authorization") + " dpop=" + capturedProof)
			},
		},
	}
	ctrl, err := sdk.NewControlClient(sdk.Config{
		ServerURL:   "https://orchestra.example.invalid",
		TokenSource: ts,
		HTTPClient:  hc,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = ctrl.ListPool(context.Background(), nil)
	if err == nil {
		t.Fatal("expected transport error")
	}
	if strings.Contains(err.Error(), secretToken) {
		t.Fatalf("error leaked access token: %v", err)
	}
	if capturedProof == "" || strings.Contains(err.Error(), capturedProof) {
		t.Fatalf("error leaked DPoP proof (proof=%q): %v", capturedProof, err)
	}
}
