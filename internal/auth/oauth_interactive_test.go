package auth

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDiscoverAuthorizationServer(t *testing.T) {
	t.Run("happy path", func(t *testing.T) {
		var gotUA string
		var srv *httptest.Server
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != oauthDiscoveryWellKnownPath {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			gotUA = r.Header.Get("User-Agent")
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(AuthorizationServerMetadata{
				Issuer:                        srv.URL,
				AuthorizationEndpoint:         srv.URL + "/authorize",
				TokenEndpoint:                 srv.URL + "/oauth/token",
				RevocationEndpoint:            srv.URL + "/oauth/revoke",
				DeviceAuthorizationEndpoint:   srv.URL + "/oauth/device_authorization",
				CodeChallengeMethodsSupported: []string{"S256"},
			})
		}))
		t.Cleanup(srv.Close)

		meta, err := DiscoverAuthorizationServer(context.Background(), DiscoveryConfig{
			Issuer:    srv.URL + "/",
			Component: "cli",
			Version:   "1.2.3",
		})
		if err != nil {
			t.Fatalf("DiscoverAuthorizationServer failed: %v", err)
		}
		if gotUA != "chefgroep-exec-cli/1.2.3" {
			t.Errorf("User-Agent = %q; want chefgroep-exec-cli/1.2.3", gotUA)
		}
		if meta.Issuer != srv.URL || meta.TokenEndpoint != srv.URL+"/oauth/token" {
			t.Errorf("unexpected metadata: %+v", meta)
		}
	})

	t.Run("path-bearing issuer follows RFC 8414 section 3.1", func(t *testing.T) {
		var gotPath string
		var srv *httptest.Server
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotPath = r.URL.Path
			if r.URL.Path != oauthDiscoveryWellKnownPath+"/realms/chefgroep" {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			issuer := srv.URL + "/realms/chefgroep"
			_ = json.NewEncoder(w).Encode(AuthorizationServerMetadata{
				Issuer:                issuer,
				AuthorizationEndpoint: issuer + "/protocol/openid-connect/auth",
				TokenEndpoint:         issuer + "/protocol/openid-connect/token",
			})
		}))
		t.Cleanup(srv.Close)

		meta, err := DiscoverAuthorizationServer(context.Background(), DiscoveryConfig{
			Issuer: srv.URL + "/realms/chefgroep/",
		})
		if err != nil {
			t.Fatalf("DiscoverAuthorizationServer failed for path-bearing issuer: %v", err)
		}
		if gotPath != oauthDiscoveryWellKnownPath+"/realms/chefgroep" {
			t.Fatalf("discovery path = %q; want %q", gotPath, oauthDiscoveryWellKnownPath+"/realms/chefgroep")
		}
		if meta.Issuer != srv.URL+"/realms/chefgroep" {
			t.Fatalf("meta.Issuer = %q; want %q", meta.Issuer, srv.URL+"/realms/chefgroep")
		}
	})

	t.Run("rejects redirect", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/elsewhere", http.StatusFound)
		}))
		t.Cleanup(srv.Close)

		if _, err := DiscoverAuthorizationServer(context.Background(), DiscoveryConfig{Issuer: srv.URL}); err == nil || !strings.Contains(err.Error(), "redirect") {
			t.Fatalf("expected redirect error, got %v", err)
		}
	})

	t.Run("rejects missing issuer claim", func(t *testing.T) {
		var srv *httptest.Server
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"token_endpoint":%q}`, srv.URL+"/oauth/token")
		}))
		t.Cleanup(srv.Close)

		if _, err := DiscoverAuthorizationServer(context.Background(), DiscoveryConfig{Issuer: srv.URL}); err == nil || !strings.Contains(err.Error(), "missing required issuer") {
			t.Fatalf("expected missing required issuer error, got %v", err)
		}
	})

	t.Run("rejects issuer mismatch", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"issuer":"https://other.example.invalid","token_endpoint":"https://other.example.invalid/oauth/token"}`))
		}))
		t.Cleanup(srv.Close)

		if _, err := DiscoverAuthorizationServer(context.Background(), DiscoveryConfig{Issuer: srv.URL}); err == nil || !strings.Contains(err.Error(), "does not match") {
			t.Fatalf("expected issuer mismatch error, got %v", err)
		}
	})

	t.Run("rejects http non-loopback, query, fragment, private IP, and cross-origin endpoints", func(t *testing.T) {
		for _, badIssuer := range []string{
			"ftp://bad.example",
			"http://auth.example.com",
			"https://auth.example.com?foo=bar",
			"https://auth.example.com#frag",
			"https://10.0.0.1",
			"https://169.254.169.254",
			"https://192.168.1.10",
		} {
			if _, err := DiscoverAuthorizationServer(context.Background(), DiscoveryConfig{Issuer: badIssuer}); err == nil {
				t.Errorf("expected error for issuer %q, got nil", badIssuer)
			}
		}

		// Cross-origin endpoint rejected even on HTTPS issuer.
		issuerURL, err := url.Parse("https://auth.example.com")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := parseDiscoveryMetadata(issuerURL, "https://auth.example.com", []byte(`{
			"issuer":"https://auth.example.com",
			"token_endpoint":"https://evil.example.com/oauth/token"
		}`)); err == nil || !strings.Contains(err.Error(), "does not match issuer origin") {
			t.Fatalf("expected cross-origin rejection, got %v", err)
		}

		// Cleartext HTTP endpoint rejected for HTTPS issuer.
		if _, err := parseDiscoveryMetadata(issuerURL, "https://auth.example.com", []byte(`{
			"issuer":"https://auth.example.com",
			"token_endpoint":"http://auth.example.com/oauth/token"
		}`)); err == nil || !strings.Contains(err.Error(), "must use https") {
			t.Fatalf("expected cleartext http endpoint rejection, got %v", err)
		}

		// Loopback discovery server returning a cross-origin endpoint is rejected.
		var srv *httptest.Server
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"issuer":%q,"token_endpoint":"https://attacker.example.com/oauth/token"}`, srv.URL)
		}))
		t.Cleanup(srv.Close)
		if _, err := DiscoverAuthorizationServer(context.Background(), DiscoveryConfig{Issuer: srv.URL}); err == nil || !strings.Contains(err.Error(), "does not match issuer origin") {
			t.Fatalf("expected cross-origin endpoint rejection, got %v", err)
		}
	})

	t.Run("rejects malformed json", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`not-json`))
		}))
		t.Cleanup(srv.Close)
		if _, err := DiscoverAuthorizationServer(context.Background(), DiscoveryConfig{Issuer: srv.URL}); err == nil {
			t.Fatal("expected malformed json error")
		}
	})

	t.Run("bounds unresponsive discovery and revocation requests", func(t *testing.T) {
		prevTimeout := oauthRequestTimeout
		oauthRequestTimeout = 100 * time.Millisecond
		t.Cleanup(func() { oauthRequestTimeout = prevTimeout })

		unblock := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-unblock:
			}
		}))
		t.Cleanup(func() {
			close(unblock)
			srv.Close()
		})

		// Use an http.Client without Client.Timeout so per-request context.WithTimeout is exercised.
		noTimeoutClient := &http.Client{}

		start := time.Now()
		_, err := DiscoverAuthorizationServer(context.Background(), DiscoveryConfig{Issuer: srv.URL, Client: noTimeoutClient})
		if err == nil || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("DiscoverAuthorizationServer err = %v; want DeadlineExceeded", err)
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("DiscoverAuthorizationServer took %v; expected bounded timeout", elapsed)
		}

		start = time.Now()
		err = RevokeToken(context.Background(), RevokeConfig{
			Endpoint: srv.URL + "/oauth/revoke",
			ClientID: "chef-cli",
			Token:    "stalled-token",
			Client:   noTimeoutClient,
		})
		if err == nil || !strings.Contains(err.Error(), context.DeadlineExceeded.Error()) {
			t.Fatalf("RevokeToken err = %v; want DeadlineExceeded", err)
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("RevokeToken took %v; expected bounded timeout", elapsed)
		}
	})
}

func TestGeneratePKCE(t *testing.T) {
	pkce, err := GeneratePKCE(nil)
	if err != nil {
		t.Fatalf("GeneratePKCE failed: %v", err)
	}
	if pkce.Method != "S256" {
		t.Fatalf("Method = %q; want S256", pkce.Method)
	}
	if len(pkce.Verifier) < 43 || len(pkce.Verifier) > 128 {
		t.Fatalf("Verifier length = %d; want 43..128", len(pkce.Verifier))
	}
	sum := sha256.Sum256([]byte(pkce.Verifier))
	wantChallenge := base64.RawURLEncoding.EncodeToString(sum[:])
	if pkce.Challenge != wantChallenge {
		t.Fatalf("Challenge = %q; want %q", pkce.Challenge, wantChallenge)
	}
}

func TestLoginPKCEHappyPathAndValidation(t *testing.T) {
	const (
		issuedAccess  = "pkce-access-secret-123"
		issuedRefresh = "pkce-refresh-secret-456"
	)
	var seenChallenge string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/oauth/token" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if err := r.ParseForm(); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if r.Form.Get("grant_type") != "authorization_code" {
			t.Errorf("grant_type = %q", r.Form.Get("grant_type"))
		}
		if r.Form.Get("client_id") != "chef-cli" {
			t.Errorf("client_id = %q", r.Form.Get("client_id"))
		}
		if r.Form.Get("resource") != DefaultAuthResource {
			t.Errorf("resource = %q", r.Form.Get("resource"))
		}
		verifier := r.Form.Get("code_verifier")
		sum := sha256.Sum256([]byte(verifier))
		if got := base64.RawURLEncoding.EncodeToString(sum[:]); got != seenChallenge {
			t.Errorf("PKCE verification failed: S256(%q) = %q, want %q", verifier, got, seenChallenge)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":%q,"refresh_token":%q,"token_type":"Bearer","expires_in":600,"scope":"control:read"}`, issuedAccess, issuedRefresh)
	}))
	t.Cleanup(srv.Close)

	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	meta := AuthorizationServerMetadata{
		Issuer:                        srv.URL,
		AuthorizationEndpoint:         srv.URL + "/authorize",
		TokenEndpoint:                 srv.URL + "/oauth/token",
		RevocationEndpoint:            srv.URL + "/oauth/revoke",
		CodeChallengeMethodsSupported: []string{"S256"},
	}

	rec, err := LoginPKCE(context.Background(), PKCELoginConfig{
		Metadata: meta,
		ClientID: "chef-cli",
		Resource: DefaultAuthResource,
		Scope:    "control:read",
		Clock:    func() time.Time { return now },
		OnAuthorizeURL: func(authorizeURL string) error {
			parsed, err := url.Parse(authorizeURL)
			if err != nil {
				return err
			}
			q := parsed.Query()
			seenChallenge = q.Get("code_challenge")
			if q.Get("code_challenge_method") != "S256" {
				return fmt.Errorf("unexpected code_challenge_method %q", q.Get("code_challenge_method"))
			}
			cbURL, err := url.Parse(q.Get("redirect_uri"))
			if err != nil {
				return err
			}
			cbQ := cbURL.Query()
			cbQ.Set("code", "auth-code-xyz")
			cbQ.Set("state", q.Get("state"))
			cbQ.Set("iss", srv.URL)
			cbURL.RawQuery = cbQ.Encode()

			go func() {
				res, reqErr := http.Get(cbURL.String())
				if reqErr == nil {
					_ = res.Body.Close()
				}
			}()
			return nil
		},
	})
	if err != nil {
		t.Fatalf("LoginPKCE failed: %v", err)
	}
	if rec.AccessToken != issuedAccess || rec.RefreshToken != issuedRefresh {
		t.Fatalf("unexpected tokens in session record")
	}
	if rec.Flow != "pkce" || !rec.ExpiresAt.Equal(now.Add(600*time.Second)) {
		t.Fatalf("unexpected metadata in session record: %+v", rec)
	}
}

func TestLoginPKCECallbackErrorsAndRedaction(t *testing.T) {
	cases := []struct {
		name     string
		query    func(state, issuer string) url.Values
		wantErr  string
		wantCode int
		method   string
	}{
		{
			name: "state mismatch",
			query: func(_, issuer string) url.Values {
				return url.Values{"code": {"c1"}, "state": {"wrong-state"}, "iss": {issuer}}
			},
			wantErr:  "state mismatch",
			wantCode: http.StatusBadRequest,
		},
		{
			name: "issuer mismatch",
			query: func(state, _ string) url.Values {
				return url.Values{"code": {"c1"}, "state": {state}, "iss": {"https://evil.example.invalid"}}
			},
			wantErr:  "issuer mismatch",
			wantCode: http.StatusBadRequest,
		},
		{
			name: "oauth error",
			query: func(state, _ string) url.Values {
				return url.Values{"error": {"access_denied"}, "state": {state}}
			},
			wantErr:  "access_denied",
			wantCode: http.StatusBadRequest,
		},
		{
			name: "missing code",
			query: func(state, _ string) url.Values {
				return url.Values{"state": {state}}
			},
			wantErr:  "missing authorization code",
			wantCode: http.StatusBadRequest,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			meta := AuthorizationServerMetadata{
				Issuer:                "https://auth.example.invalid",
				AuthorizationEndpoint: "https://auth.example.invalid/authorize",
				TokenEndpoint:         "https://auth.example.invalid/oauth/token",
			}
			var gotStatus atomic.Int32
			cbDone := make(chan struct{})
			_, err := LoginPKCE(context.Background(), PKCELoginConfig{
				Metadata: meta,
				ClientID: "chef-cli",
				OnAuthorizeURL: func(authorizeURL string) error {
					parsed, _ := url.Parse(authorizeURL)
					q := parsed.Query()
					cbURL, _ := url.Parse(q.Get("redirect_uri"))
					cbURL.RawQuery = tc.query(q.Get("state"), meta.Issuer).Encode()
					go func() {
						defer close(cbDone)
						res, reqErr := http.Get(cbURL.String())
						if reqErr == nil {
							gotStatus.Store(int32(res.StatusCode))
							_ = res.Body.Close()
						}
					}()
					return nil
				},
			})
			<-cbDone
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v; want substring %q", err, tc.wantErr)
			}
			if got := int(gotStatus.Load()); got != tc.wantCode {
				t.Errorf("callback status = %d; want %d", got, tc.wantCode)
			}
		})
	}

	t.Run("rejects unsupported S256", func(t *testing.T) {
		_, err := LoginPKCE(context.Background(), PKCELoginConfig{
			Metadata: AuthorizationServerMetadata{
				Issuer:                        "https://auth.example.invalid",
				AuthorizationEndpoint:         "https://auth.example.invalid/authorize",
				TokenEndpoint:                 "https://auth.example.invalid/oauth/token",
				CodeChallengeMethodsSupported: []string{"plain"},
			},
			ClientID: "chef-cli",
		})
		if err == nil || !strings.Contains(err.Error(), "S256") {
			t.Fatalf("expected S256 error, got %v", err)
		}
	})

	t.Run("redacts verifier and code from token endpoint errors", func(t *testing.T) {
		var capturedVerifier string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = r.ParseForm()
			capturedVerifier = r.Form.Get("code_verifier")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = fmt.Fprintf(w, `{"error":"bad %s %s"}`, capturedVerifier, r.Form.Get("code"))
		}))
		t.Cleanup(srv.Close)

		_, err := LoginPKCE(context.Background(), PKCELoginConfig{
			Metadata: AuthorizationServerMetadata{
				Issuer:                srv.URL,
				AuthorizationEndpoint: srv.URL + "/authorize",
				TokenEndpoint:         srv.URL + "/oauth/token",
			},
			ClientID: "chef-cli",
			OnAuthorizeURL: func(authorizeURL string) error {
				parsed, _ := url.Parse(authorizeURL)
				q := parsed.Query()
				cbURL, _ := url.Parse(q.Get("redirect_uri"))
				cbURL.RawQuery = url.Values{"code": {"secret-auth-code"}, "state": {q.Get("state")}}.Encode()
				go func() {
					res, reqErr := http.Get(cbURL.String())
					if reqErr == nil {
						_ = res.Body.Close()
					}
				}()
				return nil
			},
		})
		if err == nil {
			t.Fatal("expected token error")
		}
		if strings.Contains(err.Error(), capturedVerifier) || strings.Contains(err.Error(), "secret-auth-code") {
			t.Fatalf("error leaked secret: %v", err)
		}
	})
}

func TestLoginDeviceFlow(t *testing.T) {
	t.Run("handles authorization_pending and slow_down", func(t *testing.T) {
		var pollCount atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = r.ParseForm()
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/oauth/device_authorization":
				_, _ = w.Write([]byte(`{"device_code":"dev-secret-code","user_code":"ABCD-1234","verification_uri":"https://auth.example.invalid/device","verification_uri_complete":"https://auth.example.invalid/device?user_code=ABCD-1234","expires_in":300,"interval":2}`))
			case "/oauth/token":
				if r.Form.Get("grant_type") != DeviceGrantType {
					t.Errorf("grant_type = %q", r.Form.Get("grant_type"))
				}
				switch pollCount.Add(1) {
				case 1:
					w.WriteHeader(http.StatusBadRequest)
					_, _ = w.Write([]byte(`{"error":"authorization_pending"}`))
				case 2:
					w.WriteHeader(http.StatusBadRequest)
					_, _ = w.Write([]byte(`{"error":"slow_down"}`))
				default:
					_, _ = w.Write([]byte(`{"access_token":"device-access-tok","token_type":"Bearer","expires_in":300,"scope":"control:read"}`))
				}
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		t.Cleanup(srv.Close)

		now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
		var sleeps []time.Duration
		var prompted DeviceAuthorizationResponse
		rec, err := LoginDevice(context.Background(), DeviceLoginConfig{
			Metadata: AuthorizationServerMetadata{
				Issuer:                      srv.URL,
				DeviceAuthorizationEndpoint: srv.URL + "/oauth/device_authorization",
				TokenEndpoint:               srv.URL + "/oauth/token",
			},
			ClientID: "chef-cli",
			Resource: DefaultAuthResource,
			Clock:    func() time.Time { return now },
			Sleep: func(_ context.Context, d time.Duration) error {
				sleeps = append(sleeps, d)
				now = now.Add(d)
				return nil
			},
			OnDevicePrompt: func(resp DeviceAuthorizationResponse) error {
				prompted = resp
				return nil
			},
		})
		if err != nil {
			t.Fatalf("LoginDevice failed: %v", err)
		}
		if prompted.UserCode != "ABCD-1234" {
			t.Errorf("prompted user_code = %q; want ABCD-1234", prompted.UserCode)
		}
		if len(sleeps) != 3 || sleeps[0] != 2*time.Second || sleeps[1] != 2*time.Second || sleeps[2] != 7*time.Second {
			t.Fatalf("sleeps = %v; want [2s 2s 7s]", sleeps)
		}
		if rec.AccessToken != "device-access-tok" || rec.Flow != "device" {
			t.Fatalf("unexpected session record: %+v", rec)
		}
	})

	for _, tc := range []struct {
		errCode string
		want    string
	}{
		{errCode: "access_denied", want: "denied"},
		{errCode: "expired_token", want: "expired"},
	} {
		t.Run("stops on "+tc.errCode, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path == "/oauth/device_authorization" {
					_, _ = w.Write([]byte(`{"device_code":"dev-secret","user_code":"EFGH-5678","verification_uri":"https://auth.example.invalid/device","expires_in":60,"interval":1}`))
					return
				}
				w.WriteHeader(http.StatusBadRequest)
				_, _ = fmt.Fprintf(w, `{"error":%q}`, tc.errCode)
			}))
			t.Cleanup(srv.Close)

			_, err := LoginDevice(context.Background(), DeviceLoginConfig{
				Metadata: AuthorizationServerMetadata{
					Issuer:                      srv.URL,
					DeviceAuthorizationEndpoint: srv.URL + "/oauth/device_authorization",
					TokenEndpoint:               srv.URL + "/oauth/token",
				},
				ClientID: "chef-cli",
				Sleep:    func(_ context.Context, _ time.Duration) error { return nil },
			})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v; want substring %q", err, tc.want)
			}
			if strings.Contains(err.Error(), "dev-secret") {
				t.Fatalf("error leaked device_code: %v", err)
			}
		})
	}

	t.Run("clamps overflowing expires_in, interval, and slow_down hint", func(t *testing.T) {
		var pollCount atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/oauth/device_authorization":
				_, _ = fmt.Fprintf(w, `{"device_code":"dev-big","user_code":"OVER-FLOW","verification_uri":"https://auth.example.invalid/device","expires_in":%d,"interval":%d}`, math.MaxInt64, math.MaxInt64)
			case "/oauth/token":
				switch pollCount.Add(1) {
				case 1:
					w.WriteHeader(http.StatusBadRequest)
					_, _ = fmt.Fprintf(w, `{"error":"slow_down","interval":%d}`, math.MaxInt64)
				case 2:
					w.WriteHeader(http.StatusBadRequest)
					_, _ = w.Write([]byte(`{"error":"slow_down"}`))
				default:
					_, _ = w.Write([]byte(`{"access_token":"device-access-tok","token_type":"Bearer","expires_in":300}`))
				}
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		t.Cleanup(srv.Close)

		now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
		var sleeps []time.Duration
		rec, err := LoginDevice(context.Background(), DeviceLoginConfig{
			Metadata: AuthorizationServerMetadata{
				Issuer:                      srv.URL,
				DeviceAuthorizationEndpoint: srv.URL + "/oauth/device_authorization",
				TokenEndpoint:               srv.URL + "/oauth/token",
			},
			ClientID: "chef-cli",
			Clock:    func() time.Time { return now },
			Sleep: func(_ context.Context, d time.Duration) error {
				sleeps = append(sleeps, d)
				now = now.Add(time.Second)
				return nil
			},
		})
		if err != nil {
			t.Fatalf("LoginDevice failed: %v", err)
		}
		if rec.AccessToken != "device-access-tok" {
			t.Fatalf("unexpected access token: %q", rec.AccessToken)
		}
		if len(sleeps) != 3 {
			t.Fatalf("sleeps = %v; want 3 polls", sleeps)
		}
		for i, d := range sleeps {
			if d <= 0 {
				t.Fatalf("sleeps[%d] = %v; want strictly positive clamped duration", i, d)
			}
		}
	})
}

func TestDeviceDurationClamping(t *testing.T) {
	if got := clampPositiveSeconds(0); got != 0 {
		t.Fatalf("clampPositiveSeconds(0) = %v; want 0", got)
	}
	if got := clampPositiveSeconds(-10); got != 0 {
		t.Fatalf("clampPositiveSeconds(-10) = %v; want 0", got)
	}
	if got := clampPositiveSeconds(7); got != 7*time.Second {
		t.Fatalf("clampPositiveSeconds(7) = %v; want 7s", got)
	}
	if got := clampPositiveSeconds(math.MaxInt64); got != maxOAuthDuration || got <= 0 {
		t.Fatalf("clampPositiveSeconds(MaxInt64) = %v; want %v", got, maxOAuthDuration)
	}

	if got := addDurationClamped(-5*time.Second, 3*time.Second); got != 3*time.Second {
		t.Fatalf("addDurationClamped(-5s, 3s) = %v; want 3s", got)
	}
	if got := addDurationClamped(time.Duration(math.MaxInt64)-time.Second, deviceSlowDownIncrement); got != time.Duration(math.MaxInt64) {
		t.Fatalf("addDurationClamped near MaxInt64 = %v; want MaxInt64", got)
	}
	if got := addDurationClamped(maxOAuthDuration, deviceSlowDownIncrement); got != time.Duration(math.MaxInt64) {
		t.Fatalf("addDurationClamped(maxOAuthDuration, 5s) = %v; want MaxInt64", got)
	}
}

func TestSessionStoreAtomicPermissionsAndKeys(t *testing.T) {
	path := filepath.Join(t.TempDir(), "chef-cli", "session.json")
	store := &SessionStore{Path: path}

	k1 := SessionKey{Issuer: "https://auth.example.invalid/", Resource: "https://orch-1.example.invalid", ClientID: "chef-cli"}
	k2 := SessionKey{Issuer: "https://auth.example.invalid", Resource: "https://orch-2.example.invalid", ClientID: "chef-cli"}

	if _, err := store.Load(k1); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("Load missing = %v; want ErrSessionNotFound", err)
	}

	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	if err := store.Save(SessionRecord{
		Issuer:        k1.Issuer,
		Resource:      k1.Resource,
		ClientID:      k1.ClientID,
		TokenEndpoint: "https://auth.example.invalid/oauth/token",
		AccessToken:   "tok-1",
		ExpiresAt:     now.Add(5 * time.Minute),
		ObtainedAt:    now,
	}); err != nil {
		t.Fatalf("Save k1 failed: %v", err)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if got := info.Mode().Perm(); got != 0o600 {
			t.Fatalf("session file perm = %04o; want 0600", got)
		}
	}

	if err := store.Save(SessionRecord{
		Issuer:        k2.Issuer,
		Resource:      k2.Resource,
		ClientID:      k2.ClientID,
		TokenEndpoint: "https://auth.example.invalid/oauth/token",
		AccessToken:   "tok-2",
		ExpiresAt:     now.Add(5 * time.Minute),
		ObtainedAt:    now,
	}); err != nil {
		t.Fatalf("Save k2 failed: %v", err)
	}

	got1, err := store.Load(k1)
	if err != nil || got1.AccessToken != "tok-1" {
		t.Fatalf("Load k1 = %+v, %v", got1, err)
	}
	got2, err := store.Load(k2)
	if err != nil || got2.AccessToken != "tok-2" {
		t.Fatalf("Load k2 = %+v, %v", got2, err)
	}

	if err := store.Delete(k1); err != nil {
		t.Fatalf("Delete k1 failed: %v", err)
	}
	if _, err := store.Load(k1); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("expected k1 deleted, got %v", err)
	}
	if _, err := store.Load(k2); err != nil {
		t.Fatalf("expected k2 retained, got %v", err)
	}

	if err := store.Delete(k2); err != nil {
		t.Fatalf("Delete k2 failed: %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected session file removed after last delete, stat err = %v", err)
	}
	if runtime.GOOS != "windows" {
		lockInfo, err := os.Stat(path + ".lock")
		if err != nil {
			t.Fatalf("stat lockfile failed: %v", err)
		}
		if got := lockInfo.Mode().Perm(); got != 0o600 {
			t.Fatalf("lockfile mode = %04o; want 0600", got)
		}
	}
}

func TestSessionStoreConcurrentInstances(t *testing.T) {
	path := filepath.Join(t.TempDir(), "chef-cli", "session.json")
	storeA := &SessionStore{Path: path}
	storeB := &SessionStore{Path: path}
	now := time.Now().UTC().Truncate(time.Second)

	const workers = 16
	var wg sync.WaitGroup
	errCh := make(chan error, workers*2)
	for i := range workers {
		wg.Add(2)
		go func(idx int) {
			defer wg.Done()
			err := storeA.Save(SessionRecord{
				Issuer:        fmt.Sprintf("https://issuer-a-%d.example.invalid", idx),
				Resource:      DefaultAuthResource,
				ClientID:      "chef-cli",
				TokenEndpoint: "https://auth.example.invalid/oauth/token",
				AccessToken:   fmt.Sprintf("tok-a-%d", idx),
				ObtainedAt:    now,
				ExpiresAt:     now.Add(time.Hour),
			})
			if err != nil {
				errCh <- err
			}
		}(i)
		go func(idx int) {
			defer wg.Done()
			err := storeB.Save(SessionRecord{
				Issuer:        fmt.Sprintf("https://issuer-b-%d.example.invalid", idx),
				Resource:      DefaultAuthResource,
				ClientID:      "chef-cli",
				TokenEndpoint: "https://auth.example.invalid/oauth/token",
				AccessToken:   fmt.Sprintf("tok-b-%d", idx),
				ObtainedAt:    now,
				ExpiresAt:     now.Add(time.Hour),
			})
			if err != nil {
				errCh <- err
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent Save failed: %v", err)
	}

	for i := range workers {
		ka := SessionKey{Issuer: fmt.Sprintf("https://issuer-a-%d.example.invalid", i), Resource: DefaultAuthResource, ClientID: "chef-cli"}
		if rec, err := storeA.Load(ka); err != nil || rec.AccessToken != fmt.Sprintf("tok-a-%d", i) {
			t.Fatalf("storeA missing key %d: rec=%+v err=%v", i, rec, err)
		}
		kb := SessionKey{Issuer: fmt.Sprintf("https://issuer-b-%d.example.invalid", i), Resource: DefaultAuthResource, ClientID: "chef-cli"}
		if rec, err := storeB.Load(kb); err != nil || rec.AccessToken != fmt.Sprintf("tok-b-%d", i) {
			t.Fatalf("storeB missing key %d: rec=%+v err=%v", i, rec, err)
		}
	}
}

func TestSessionTokenSourceRefresh401AndRedaction(t *testing.T) {
	var refreshCalls atomic.Int32
	oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if r.Form.Get("grant_type") != "refresh_token" {
			t.Errorf("grant_type = %q; want refresh_token", r.Form.Get("grant_type"))
		}
		n := refreshCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"refreshed-access-%d","refresh_token":"rotated-refresh-%d","token_type":"Bearer","expires_in":300}`, n, n)
	}))
	t.Cleanup(oauthSrv.Close)

	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	store := &SessionStore{Path: filepath.Join(t.TempDir(), "session.json")}
	key := SessionKey{Issuer: oauthSrv.URL, Resource: DefaultAuthResource, ClientID: "chef-cli"}
	if err := store.Save(SessionRecord{
		Issuer:        key.Issuer,
		Resource:      key.Resource,
		ClientID:      key.ClientID,
		TokenEndpoint: oauthSrv.URL + "/oauth/token",
		AccessToken:   "initial-access-tok",
		RefreshToken:  "initial-refresh-tok",
		ObtainedAt:    now.Add(-10 * time.Minute),
		ExpiresAt:     now.Add(-1 * time.Minute),
		Flow:          "pkce",
	}); err != nil {
		t.Fatal(err)
	}

	ts, err := NewSessionTokenSource(SessionTokenSourceConfig{
		Store: store,
		Key:   key,
		Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	tok, err := ts.Token(context.Background())
	if err != nil {
		t.Fatalf("Token failed: %v", err)
	}
	if tok != "refreshed-access-1" {
		t.Fatalf("tok = %q; want refreshed-access-1", tok)
	}

	// Verify persisted rotation.
	saved, err := store.Load(key)
	if err != nil {
		t.Fatal(err)
	}
	if saved.AccessToken != "refreshed-access-1" || saved.RefreshToken != "rotated-refresh-1" {
		t.Fatalf("persisted session not updated: %+v", saved)
	}

	// Verify DoWithAuthRetry on HTTP 401 refreshes once and succeeds.
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer refreshed-access-2" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(apiSrv.Close)

	res, usedTok, err := DoWithAuthRetry(context.Background(), ts, func(bearer string) (*http.Request, error) {
		req, reqErr := http.NewRequestWithContext(context.Background(), http.MethodGet, apiSrv.URL, nil)
		if reqErr != nil {
			return nil, reqErr
		}
		req.Header.Set("Authorization", "Bearer "+bearer)
		return req, nil
	}, http.DefaultClient.Do)
	if err != nil {
		t.Fatalf("DoWithAuthRetry failed: %v", err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusOK || usedTok != "refreshed-access-2" {
		t.Fatalf("status=%d usedTok=%q; want 200 refreshed-access-2", res.StatusCode, usedTok)
	}
	if got := refreshCalls.Load(); got != 2 {
		t.Fatalf("refreshCalls = %d; want 2", got)
	}

	// Verify SecretRedactor hides all known access and refresh tokens.
	leaked := "a=initial-access-tok b=initial-refresh-tok c=refreshed-access-1 d=rotated-refresh-1 e=refreshed-access-2 f=rotated-refresh-2"
	redacted := RedactTokenSource(ts, leaked, usedTok)
	for _, secret := range []string{"initial-access-tok", "initial-refresh-tok", "refreshed-access-1", "rotated-refresh-1", "refreshed-access-2", "rotated-refresh-2"} {
		if strings.Contains(redacted, secret) {
			t.Errorf("redacted output still contains %q: %s", secret, redacted)
		}
	}
}

func TestSessionTokenSourceWithoutRefreshToken(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	store := &SessionStore{Path: filepath.Join(t.TempDir(), "session.json")}
	key := SessionKey{Issuer: "https://auth.example.invalid", Resource: DefaultAuthResource, ClientID: "chef-cli"}
	if err := store.Save(SessionRecord{
		Issuer:        key.Issuer,
		Resource:      key.Resource,
		ClientID:      key.ClientID,
		TokenEndpoint: "https://auth.example.invalid/oauth/token",
		AccessToken:   "device-only-tok",
		ObtainedAt:    now,
		ExpiresAt:     now.Add(5 * time.Minute),
		Flow:          "device",
	}); err != nil {
		t.Fatal(err)
	}

	ts, err := NewSessionTokenSource(SessionTokenSourceConfig{
		Store: store,
		Key:   key,
		Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	tok, err := ts.Token(context.Background())
	if err != nil || tok != "device-only-tok" {
		t.Fatalf("Token = %q, %v; want device-only-tok", tok, err)
	}
	if ts.Invalidate(tok) {
		t.Fatal("Invalidate should return false when no refresh_token is present")
	}

	now = now.Add(6 * time.Minute)
	if _, err := ts.Token(context.Background()); err == nil || !strings.Contains(err.Error(), "chef-cli login") {
		t.Fatalf("expected re-login error after expiry, got %v", err)
	}
}

func TestRevokeToken(t *testing.T) {
	var gotToken, gotHint, gotClient, gotUA string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		gotToken = r.Form.Get("token")
		gotHint = r.Form.Get("token_type_hint")
		gotClient = r.Form.Get("client_id")
		gotUA = r.Header.Get("User-Agent")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	if err := RevokeToken(context.Background(), RevokeConfig{
		Endpoint:      srv.URL + "/oauth/revoke",
		ClientID:      "chef-cli",
		Token:         "secret-rev-tok",
		TokenTypeHint: "refresh_token",
		Component:     "cli",
		Version:       "2.3.4",
	}); err != nil {
		t.Fatalf("RevokeToken failed: %v", err)
	}
	if gotToken != "secret-rev-tok" || gotHint != "refresh_token" || gotClient != "chef-cli" {
		t.Fatalf("unexpected revoke form: token=%q hint=%q client=%q", gotToken, gotHint, gotClient)
	}
	if gotUA != "chefgroep-exec-cli/2.3.4" {
		t.Fatalf("User-Agent = %q; want chefgroep-exec-cli/2.3.4", gotUA)
	}
}

func TestSessionStoreCorruptFileSaveAndDelete(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session.json")
	if err := os.WriteFile(path, []byte("{corrupt-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	store := &SessionStore{Path: path}
	key := SessionKey{Issuer: "https://auth.example.invalid", Resource: DefaultAuthResource, ClientID: "chef-cli"}

	if _, err := store.Load(key); !errors.Is(err, ErrCorruptSessionFile) {
		t.Fatalf("Load on corrupt file = %v; want ErrCorruptSessionFile", err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	rec := SessionRecord{
		Issuer:        key.Issuer,
		Resource:      key.Resource,
		ClientID:      key.ClientID,
		TokenEndpoint: "https://auth.example.invalid/oauth/token",
		AccessToken:   "fresh-token",
		ObtainedAt:    now,
		ExpiresAt:     now.Add(5 * time.Minute),
	}
	if err := store.Save(rec); err != nil {
		t.Fatalf("Save over corrupt file failed: %v", err)
	}
	loaded, err := store.Load(key)
	if err != nil || loaded.AccessToken != "fresh-token" {
		t.Fatalf("Load after Save over corrupt file = %+v, %v; want fresh-token", loaded, err)
	}

	if err := os.WriteFile(path, []byte("{corrupt-again"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(key); err != nil {
		t.Fatalf("Delete on corrupt file failed: %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected corrupt session file removed, stat err = %v", err)
	}
}

func TestSessionStoreDeleteIfMatch(t *testing.T) {
	store := &SessionStore{Path: filepath.Join(t.TempDir(), "session.json")}
	key := SessionKey{Issuer: "https://auth.example.invalid", Resource: DefaultAuthResource, ClientID: "chef-cli"}
	now := time.Now().UTC().Truncate(time.Second)

	oldRec := SessionRecord{
		Issuer:        key.Issuer,
		Resource:      key.Resource,
		ClientID:      key.ClientID,
		TokenEndpoint: "https://auth.example.invalid/oauth/token",
		AccessToken:   "old-access",
		RefreshToken:  "old-refresh",
		ObtainedAt:    now,
		ExpiresAt:     now.Add(5 * time.Minute),
	}
	newRec := SessionRecord{
		Issuer:        key.Issuer,
		Resource:      key.Resource,
		ClientID:      key.ClientID,
		TokenEndpoint: "https://auth.example.invalid/oauth/token",
		AccessToken:   "new-access",
		RefreshToken:  "new-refresh",
		ObtainedAt:    now.Add(10 * time.Second),
		ExpiresAt:     now.Add(10 * time.Minute),
	}

	if err := store.Save(oldRec); err != nil {
		t.Fatal(err)
	}
	if err := store.Save(newRec); err != nil {
		t.Fatal(err)
	}

	// Deleting with the stale record must preserve the newer session.
	if err := store.DeleteIfMatch(key, oldRec); err != nil {
		t.Fatalf("DeleteIfMatch(oldRec) failed: %v", err)
	}
	got, err := store.Load(key)
	if err != nil || got.AccessToken != "new-access" {
		t.Fatalf("Load after stale DeleteIfMatch = %+v, %v; want new-access", got, err)
	}

	// Deleting with the current record removes it and the file.
	if err := store.DeleteIfMatch(key, newRec); err != nil {
		t.Fatalf("DeleteIfMatch(newRec) failed: %v", err)
	}
	if _, err := store.Load(key); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("Load after matching DeleteIfMatch = %v; want ErrSessionNotFound", err)
	}
}

func TestAcquireExclusiveLockFileContentionAndStaleRecovery(t *testing.T) {
	lockPath := filepath.Join(t.TempDir(), "session.json.lock")

	unlock1, err := acquireExclusiveLockFile(lockPath, time.Second, time.Minute)
	if err != nil {
		t.Fatalf("first acquire failed: %v", err)
	}

	acquired := make(chan struct{})
	errCh := make(chan error, 1)
	go func() {
		unlock2, acqErr := acquireExclusiveLockFile(lockPath, time.Second, time.Minute)
		if acqErr != nil {
			errCh <- acqErr
			return
		}
		close(acquired)
		unlock2()
		errCh <- nil
	}()

	select {
	case <-acquired:
		t.Fatal("second acquirer obtained lock while first still held it")
	case <-time.After(35 * time.Millisecond):
	}

	unlock1()
	if err := <-errCh; err != nil {
		t.Fatalf("second acquire failed: %v", err)
	}

	// Stale lock recovery: create an old lockfile and verify acquisition clears it.
	if err := os.WriteFile(lockPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	oldTime := time.Now().Add(-2 * time.Minute)
	if err := os.Chtimes(lockPath, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	unlockStale, err := acquireExclusiveLockFile(lockPath, time.Second, 30*time.Second)
	if err != nil {
		t.Fatalf("stale lock recovery failed: %v", err)
	}
	unlockStale()
}

func TestLoginDeviceRetriesTransientTransportError(t *testing.T) {
	var tokenAttempts atomic.Int32
	client := doerFunc(func(req *http.Request) (*http.Response, error) {
		if strings.HasSuffix(req.URL.Path, "/device_authorization") {
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"device_code":"dev-code-1","user_code":"ABCD-1234","verification_uri":"https://auth.example.invalid/device","expires_in":120,"interval":1}`)),
				Header:     make(http.Header),
			}, nil
		}
		attempt := tokenAttempts.Add(1)
		if attempt == 1 {
			return nil, errors.New("dial tcp: connection reset by peer")
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader(`{"access_token":"recovered-device-tok","token_type":"Bearer","expires_in":300}`)),
			Header:     make(http.Header),
		}, nil
	})

	now := time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC)
	rec, err := LoginDevice(context.Background(), DeviceLoginConfig{
		Metadata: AuthorizationServerMetadata{
			Issuer:                      "https://auth.example.invalid",
			DeviceAuthorizationEndpoint: "https://auth.example.invalid/oauth/device_authorization",
			TokenEndpoint:               "https://auth.example.invalid/oauth/token",
		},
		ClientID: "chef-cli",
		Client:   client,
		Clock:    func() time.Time { return now },
		Sleep: func(_ context.Context, d time.Duration) error {
			now = now.Add(d)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("LoginDevice failed after transient transport error: %v", err)
	}
	if rec.AccessToken != "recovered-device-tok" || tokenAttempts.Load() != 2 {
		t.Fatalf("rec.AccessToken=%q attempts=%d; want recovered-device-tok, 2", rec.AccessToken, tokenAttempts.Load())
	}

	// Cancelled caller context must still abort immediately on transport error.
	ctx, cancel := context.WithCancel(context.Background())
	cancelClient := doerFunc(func(req *http.Request) (*http.Response, error) {
		if strings.HasSuffix(req.URL.Path, "/device_authorization") {
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"device_code":"dev-code-2","user_code":"EFGH-5678","verification_uri":"https://auth.example.invalid/device","expires_in":120,"interval":1}`)),
				Header:     make(http.Header),
			}, nil
		}
		cancel()
		return nil, context.Canceled
	})
	if _, err := LoginDevice(ctx, DeviceLoginConfig{
		Metadata: AuthorizationServerMetadata{
			Issuer:                      "https://auth.example.invalid",
			DeviceAuthorizationEndpoint: "https://auth.example.invalid/oauth/device_authorization",
			TokenEndpoint:               "https://auth.example.invalid/oauth/token",
		},
		ClientID: "chef-cli",
		Client:   cancelClient,
		Clock:    func() time.Time { return now },
		Sleep:    func(_ context.Context, _ time.Duration) error { return nil },
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled LoginDevice err = %v; want context.Canceled", err)
	}
}
