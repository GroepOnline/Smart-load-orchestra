package auth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestDeviceFlowDiscover(t *testing.T) {
	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/.well-known/oauth-authorization-server" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if ua := r.Header.Get("User-Agent"); !strings.HasPrefix(ua, "chefgroep-exec-cli/") {
			t.Errorf("User-Agent = %q; want chefgroep-exec-cli/...", ua)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{
			"issuer": %q,
			"device_authorization_endpoint": "%s/oauth/device_authorization",
			"token_endpoint": "%s/oauth/token",
			"revocation_endpoint": "%s/oauth/revoke"
		}`, srvURL, srvURL, srvURL, srvURL)
	}))
	srvURL = srv.URL
	t.Cleanup(srv.Close)

	client, err := NewDeviceFlowClient(DeviceFlowConfig{Component: "cli", Version: "1.0.0"})
	if err != nil {
		t.Fatal(err)
	}
	meta, err := client.Discover(context.Background(), srv.URL+"/")
	if err != nil {
		t.Fatalf("Discover failed: %v", err)
	}
	if meta.DeviceAuthorizationEndpoint != srv.URL+"/oauth/device_authorization" {
		t.Errorf("device_authorization_endpoint = %q", meta.DeviceAuthorizationEndpoint)
	}
	if meta.TokenEndpoint != srv.URL+"/oauth/token" {
		t.Errorf("token_endpoint = %q", meta.TokenEndpoint)
	}
	if meta.RevocationEndpoint != srv.URL+"/oauth/revoke" {
		t.Errorf("revocation_endpoint = %q", meta.RevocationEndpoint)
	}
}

func TestDeviceFlowDiscoverErrors(t *testing.T) {
	client, err := NewDeviceFlowClient(DeviceFlowConfig{Component: "cli", Version: "1.0.0"})
	if err != nil {
		t.Fatal(err)
	}

	t.Run("invalid issuer URL", func(t *testing.T) {
		if _, err := client.Discover(context.Background(), "ftp://auth.example.invalid"); err == nil {
			t.Fatal("expected error for non-http issuer")
		}
		if _, err := client.Discover(context.Background(), "https://user:pass@auth.example.invalid"); err == nil {
			t.Fatal("expected error for issuer with userinfo")
		}
		if _, err := client.Discover(context.Background(), "https://auth.example.invalid?foo=bar"); err == nil {
			t.Fatal("expected error for issuer with query")
		}
	})

	t.Run("rejects redirect", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "https://evil.example.invalid", http.StatusFound)
		}))
		t.Cleanup(srv.Close)
		_, err := client.Discover(context.Background(), srv.URL)
		if err == nil || !strings.Contains(err.Error(), "redirect") {
			t.Fatalf("err = %v; want redirect error", err)
		}
	})

	t.Run("issuer mismatch", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"issuer":"https://other.example.invalid","device_authorization_endpoint":"https://other.example.invalid/dev","token_endpoint":"https://other.example.invalid/tok"}`))
		}))
		t.Cleanup(srv.Close)
		if _, err := client.Discover(context.Background(), srv.URL); err == nil {
			t.Fatal("expected issuer mismatch error")
		}
	})

	t.Run("missing required endpoints", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"token_endpoint":"https://auth.example.invalid/tok"}`))
		}))
		t.Cleanup(srv.Close)
		if _, err := client.Discover(context.Background(), srv.URL); err == nil {
			t.Fatal("expected missing device_authorization_endpoint error")
		}
	})

	t.Run("http 500", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		}))
		t.Cleanup(srv.Close)
		if _, err := client.Discover(context.Background(), srv.URL); err == nil {
			t.Fatal("expected HTTP 500 error")
		}
	})
}

func TestDeviceFlowAuthorizeAndPollTransitions(t *testing.T) {
	const (
		secretDeviceCode  = "dev-code-super-secret-xyz"
		secretAccessToken = "eyJ.super-secret-jwt.sig"
	)

	var (
		gotClientID string
		gotResource string
		gotScope    string
		pollCalls   atomic.Int32
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Errorf("ParseForm: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/oauth/device_authorization":
			gotClientID = r.FormValue("client_id")
			gotResource = r.FormValue("resource")
			gotScope = r.FormValue("scope")
			_, _ = fmt.Fprintf(w, `{
				"device_code": %q,
				"user_code": "ABCD-1234",
				"verification_uri": "https://auth.example.invalid/device",
				"verification_uri_complete": "https://auth.example.invalid/device?user_code=ABCD-1234",
				"expires_in": 600,
				"interval": 5
			}`, secretDeviceCode)
		case "/oauth/token":
			if r.FormValue("grant_type") != DeviceGrantType {
				t.Errorf("grant_type = %q; want %q", r.FormValue("grant_type"), DeviceGrantType)
			}
			if r.FormValue("device_code") != secretDeviceCode {
				t.Errorf("device_code mismatch")
			}
			if r.FormValue("client_id") != "chef-cli" {
				t.Errorf("client_id = %q", r.FormValue("client_id"))
			}
			switch pollCalls.Add(1) {
			case 1:
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"authorization_pending"}`))
			case 2:
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"slow_down"}`))
			case 3:
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"slow_down","interval":20}`))
			default:
				_, _ = fmt.Fprintf(w, `{"access_token":%q,"token_type":"Bearer","expires_in":300,"scope":"control:read"}`, secretAccessToken)
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	var sleeps []time.Duration
	client, err := NewDeviceFlowClient(DeviceFlowConfig{
		Component: "cli",
		Version:   "1.0.0",
		Clock:     func() time.Time { return now },
		Sleep: func(_ context.Context, d time.Duration) error {
			sleeps = append(sleeps, d)
			now = now.Add(d)
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	authz, err := client.AuthorizeDevice(context.Background(), srv.URL+"/oauth/device_authorization", "chef-cli", DefaultAuthResource, "control:read")
	if err != nil {
		t.Fatalf("AuthorizeDevice failed: %v", err)
	}
	if gotClientID != "chef-cli" || gotResource != DefaultAuthResource || gotScope != "control:read" {
		t.Fatalf("unexpected authorize params: client_id=%q resource=%q scope=%q", gotClientID, gotResource, gotScope)
	}
	if authz.UserCode != "ABCD-1234" || authz.Interval != 5*time.Second || authz.ExpiresIn != 600*time.Second {
		t.Fatalf("unexpected authz: %+v", authz)
	}

	tok, err := client.PollDeviceToken(context.Background(), srv.URL+"/oauth/token", "chef-cli", authz)
	if err != nil {
		t.Fatalf("PollDeviceToken failed: %v", err)
	}
	if tok.AccessToken != secretAccessToken || tok.ExpiresIn != 300*time.Second || tok.Scope != "control:read" {
		t.Fatalf("unexpected token: %+v", tok)
	}
	// Expected wait sequence: 5s (initial), 5s (after authorization_pending),
	// 10s (after slow_down +5s), 20s (after slow_down with server interval 20s).
	wantSleeps := []time.Duration{5 * time.Second, 5 * time.Second, 10 * time.Second, 20 * time.Second}
	if len(sleeps) != len(wantSleeps) {
		t.Fatalf("sleeps = %v; want %v", sleeps, wantSleeps)
	}
	for i := range wantSleeps {
		if sleeps[i] != wantSleeps[i] {
			t.Errorf("sleeps[%d] = %v; want %v", i, sleeps[i], wantSleeps[i])
		}
	}
}

func TestDeviceFlowPollTerminalErrorsAndRedaction(t *testing.T) {
	const secretDeviceCode = "dev-code-do-not-leak"

	cases := []struct {
		name      string
		body      string
		wantErrIs error
	}{
		{name: "access_denied", body: `{"error":"access_denied"}`, wantErrIs: ErrAccessDenied},
		{name: "expired_token", body: `{"error":"expired_token"}`, wantErrIs: ErrDeviceCodeExpired},
		{name: "unknown_echoing_code", body: fmt.Sprintf(`{"error":"invalid_grant %s"}`, secretDeviceCode)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(tc.body))
			}))
			t.Cleanup(srv.Close)

			now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
			client, err := NewDeviceFlowClient(DeviceFlowConfig{
				Component: "cli",
				Version:   "1.0.0",
				Clock:     func() time.Time { return now },
				Sleep: func(_ context.Context, d time.Duration) error {
					now = now.Add(d)
					return nil
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			_, err = client.PollDeviceToken(context.Background(), srv.URL+"/oauth/token", "chef-cli", DeviceAuthorization{
				DeviceCode: secretDeviceCode,
				ExpiresIn:  60 * time.Second,
				Interval:   5 * time.Second,
			})
			if err == nil {
				t.Fatal("expected error")
			}
			if tc.wantErrIs != nil && !errors.Is(err, tc.wantErrIs) {
				t.Fatalf("err = %v; want errors.Is %v", err, tc.wantErrIs)
			}
			if strings.Contains(err.Error(), secretDeviceCode) {
				t.Fatalf("error leaked device_code: %v", err)
			}
		})
	}
}

func TestDeviceFlowPollCancellationAndDeadline(t *testing.T) {
	t.Run("context canceled during sleep", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		client, err := NewDeviceFlowClient(DeviceFlowConfig{
			Component: "cli",
			Version:   "1.0.0",
			Sleep: func(c context.Context, _ time.Duration) error {
				cancel()
				return c.Err()
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = client.PollDeviceToken(ctx, "https://auth.example.invalid/oauth/token", "chef-cli", DeviceAuthorization{
			DeviceCode: "dev-code",
			ExpiresIn:  60 * time.Second,
			Interval:   5 * time.Second,
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v; want context.Canceled", err)
		}
	})

	t.Run("local deadline expires", func(t *testing.T) {
		now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
		client, err := NewDeviceFlowClient(DeviceFlowConfig{
			Component: "cli",
			Version:   "1.0.0",
			Clock:     func() time.Time { return now },
			Sleep: func(_ context.Context, d time.Duration) error {
				now = now.Add(d)
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = client.PollDeviceToken(context.Background(), "https://auth.example.invalid/oauth/token", "chef-cli", DeviceAuthorization{
			DeviceCode: "dev-code",
			ExpiresIn:  5 * time.Second,
			Interval:   10 * time.Second,
		})
		if !errors.Is(err, ErrDeviceCodeExpired) {
			t.Fatalf("err = %v; want ErrDeviceCodeExpired", err)
		}
	})
}

func TestDeviceFlowRevokeToken(t *testing.T) {
	const secretTok = "revoke-me-secret-token"
	var gotToken, gotHint, gotClientID string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		gotToken = r.FormValue("token")
		gotHint = r.FormValue("token_type_hint")
		gotClientID = r.FormValue("client_id")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	client, err := NewDeviceFlowClient(DeviceFlowConfig{Component: "cli", Version: "1.0.0"})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.RevokeToken(context.Background(), srv.URL+"/oauth/revoke", "chef-cli", secretTok); err != nil {
		t.Fatalf("RevokeToken failed: %v", err)
	}
	if gotToken != secretTok || gotHint != "access_token" || gotClientID != "chef-cli" {
		t.Fatalf("unexpected revoke form: token=%q hint=%q client_id=%q", gotToken, gotHint, gotClientID)
	}

	// Non-2xx returns error without leaking token.
	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(errSrv.Close)
	err = client.RevokeToken(context.Background(), errSrv.URL+"/oauth/revoke", "chef-cli", secretTok)
	if err == nil || strings.Contains(err.Error(), secretTok) {
		t.Fatalf("err = %v; want error without token", err)
	}
}
