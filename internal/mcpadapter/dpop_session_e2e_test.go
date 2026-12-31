package mcpadapter

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

func TestMCPRemoteRequestFuncWithDPoPSessionTokenSourceE2E(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	dpopKey, err := auth.GenerateDPoPKey()
	if err != nil {
		t.Fatal(err)
	}
	jkt, err := pkgauth.JWKThumbprint(dpopKey.Public())
	if err != nil {
		t.Fatal(err)
	}
	encodedKey, err := auth.EncodeDPoPPrivateKey(dpopKey)
	if err != nil {
		t.Fatal(err)
	}

	const (
		issuer      = "https://auth.example.test"
		audience    = "https://orchestra.chefgroep.online"
		accessToken = "mcp-dpop-bound-access-token"
	)

	store, err := auth.NewFileCredentialStore(filepath.Join(t.TempDir(), "creds.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Save(context.Background(), issuer, &auth.SessionCredentials{
		Issuer:         issuer,
		ClientID:       "chef-cli",
		AccessToken:    accessToken,
		TokenType:      "DPoP",
		ExpiresAt:      now.Add(10 * time.Minute),
		Scope:          "control:read",
		Resource:       audience,
		DPoPPrivateKey: encodedKey,
		DPoPThumbprint: jkt,
		DPoPKeySource:  auth.DPoPKeySourceSession,
	}); err != nil {
		t.Fatal(err)
	}
	ts, err := auth.NewSessionTokenSource(auth.SessionTokenSourceConfig{
		Store: store,
		Key:   issuer,
		Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	replayCache, err := auth.NewDPoPReplayCache(32, 5*time.Minute, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	dpopV, err := auth.NewDPoPVerifier(auth.DPoPVerifierConfig{
		ClockSkew:   time.Minute,
		ReplayStore: replayCache,
		Now:         func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	authn := auth.AuthenticatorFunc(func(_ context.Context, r *http.Request, token string) (*auth.Principal, error) {
		if token != accessToken {
			return nil, auth.ErrToken
		}
		proof := r.Header.Get("DPoP")
		if proof == "" {
			return nil, auth.ErrDPoPRequired
		}
		if err := dpopV.VerifyProof(r, proof, token, jkt); err != nil {
			return nil, err
		}
		return &auth.Principal{
			Subject:         "human-operator",
			Scopes:          []string{"control:read"},
			ConfirmationJKT: jkt,
			Method:          auth.MethodLocalJWT,
		}, nil
	})

	var gotScheme string
	apiSrv := httptest.NewServer(auth.RequireAuthentication(authn, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotScheme = strings.SplitN(r.Header.Get("Authorization"), " ", 2)[0]
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})))
	t.Cleanup(apiSrv.Close)

	reqFn := NewRemoteRequestFunc(RemoteRequestConfig{
		Client:            apiSrv.Client(),
		TokenSource:       ts,
		ControlEndpoint:   apiSrv.URL,
		TelemetryEndpoint: apiSrv.URL,
	})
	resp, err := reqFn(context.Background(), APIRequest{
		Plane:  PlaneControl,
		Method: http.MethodGet,
		Path:   "/v1/control/pools",
	})
	if err != nil {
		t.Fatalf("mcp remote request failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK || gotScheme != "DPoP" {
		t.Fatalf("status=%d scheme=%q body=%s; want 200 and DPoP", resp.StatusCode, gotScheme, string(resp.Body))
	}
}

type dpopTokenSourceWithoutSigner struct {
	token string
}

func (s dpopTokenSourceWithoutSigner) Token(context.Context) (string, error) { return s.token, nil }
func (s dpopTokenSourceWithoutSigner) Invalidate(string) bool                { return false }
func (s dpopTokenSourceWithoutSigner) TokenType() string                     { return "DPoP" }

func TestMCPRemoteRequestFuncRejectsDPoPSourceWithoutProofSigner(t *testing.T) {
	var hits atomic.Int32
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(apiSrv.Close)

	var capturedErr error
	reqFn := NewRemoteRequestFunc(RemoteRequestConfig{
		Client:          apiSrv.Client(),
		TokenSource:     dpopTokenSourceWithoutSigner{token: "dpop-access-token"},
		ControlEndpoint: apiSrv.URL,
		WrapTransportErr: func(_ string, _ string, err error) error {
			capturedErr = err
			return err
		},
	})
	_, err := reqFn(context.Background(), APIRequest{
		Plane:  PlaneControl,
		Method: http.MethodGet,
		Path:   "/v1/control/pools",
	})
	if err == nil {
		t.Fatal("expected fail-closed error when DPoP TokenSource lacks DPoPProof signer")
	}
	if !errors.Is(capturedErr, auth.ErrMissingDPoPProof) || !errors.Is(err, auth.ErrMissingDPoPProof) {
		t.Fatalf("error = %v (captured=%v); want errors.Is(_, auth.ErrMissingDPoPProof)", err, capturedErr)
	}
	if got := hits.Load(); got != 0 {
		t.Fatalf("server received %d requests; want 0 (must fail closed before sending)", got)
	}
}
