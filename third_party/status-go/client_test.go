package statussdk

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestClientListProjectsAndRedaction(t *testing.T) {
	const secret = "status-secret-bearer-token-999"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == OpListProjectsPath {
			if r.Header.Get("Authorization") != "Bearer "+secret {
				http.Error(w, "denied "+secret, http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"projects":[]}`))
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("boom " + secret))
	}))
	defer srv.Close()

	c, err := NewClient(srv.URL, WithTokenProvider(func(context.Context) (string, error) {
		return secret, nil
	}))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	res, err := c.ListProjects(context.Background())
	if err != nil {
		t.Fatalf("ListProjects: %v", err)
	}
	if _, ok := res["projects"]; !ok {
		t.Fatalf("expected projects key, got %+v", res)
	}

	err = c.DoJSON(context.Background(), http.MethodGet, "/v1/boom", nil, nil)
	if err == nil || strings.Contains(err.Error(), secret) {
		t.Fatalf("expected redacted error, got %v", err)
	}
}

func TestNewClientRejectsNonLoopbackHTTP(t *testing.T) {
	if _, err := NewClient("http://status.example.com"); err == nil {
		t.Fatal("expected non-loopback http baseURL to be rejected")
	}
	if _, err := NewClient("http://192.168.1.10:8080"); err == nil {
		t.Fatal("expected private non-loopback http baseURL to be rejected")
	}
	for _, valid := range []string{
		"https://status.example.com",
		"http://localhost:8080",
		"http://127.0.0.1:8080",
		"http://[::1]:8080",
	} {
		if _, err := NewClient(valid); err != nil {
			t.Fatalf("expected %q to be accepted, got %v", valid, err)
		}
	}
}

func TestDoJSONSanitizesTokenProviderError(t *testing.T) {
	const leaked = "super-secret-client-credential-abc"
	c, err := NewClient("https://status.example.com", WithTokenProvider(func(context.Context) (string, error) {
		return "", errors.New("oauth failed with " + leaked)
	}))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	err = c.DoJSON(context.Background(), http.MethodGet, OpListProjectsPath, nil, nil)
	if !errors.Is(err, ErrTokenUnavailable) {
		t.Fatalf("expected ErrTokenUnavailable, got %v", err)
	}
	if strings.Contains(err.Error(), leaked) {
		t.Fatalf("expected provider credential to be stripped, got %q", err.Error())
	}
}

func TestWithTimeoutDoesNotMutateCallerHTTPClientAndIsOrderIndependent(t *testing.T) {
	orig := &http.Client{Timeout: 30 * time.Second}
	c1, err := NewClient("https://status.example.com", WithTimeout(2*time.Second), WithHTTPClient(orig))
	if err != nil {
		t.Fatalf("NewClient c1: %v", err)
	}
	c2, err := NewClient("https://status.example.com", WithHTTPClient(orig), WithTimeout(3*time.Second))
	if err != nil {
		t.Fatalf("NewClient c2: %v", err)
	}
	if orig.Timeout != 30*time.Second {
		t.Fatalf("caller http.Client.Timeout mutated to %v", orig.Timeout)
	}
	if c1.httpClient.Timeout != 2*time.Second {
		t.Fatalf("c1 timeout = %v, want 2s", c1.httpClient.Timeout)
	}
	if c2.httpClient.Timeout != 3*time.Second {
		t.Fatalf("c2 timeout = %v, want 3s", c2.httpClient.Timeout)
	}
}

func TestDoJSONPreservesTransportErrorChainAndRedactsToken(t *testing.T) {
	const secret = "transport-secret-token-777"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer srv.Close()

	c, err := NewClient(srv.URL, WithTokenProvider(func(context.Context) (string, error) {
		return secret, nil
	}))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	err = c.DoJSON(ctx, http.MethodGet, OpListProjectsPath, nil, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected errors.Is(err, context.DeadlineExceeded), got %v", err)
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("expected error to redact token, got %q", err.Error())
	}
}

func TestDoJSONOversizedErrorResponseReturnsAPIError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(strings.Repeat("E", 256)))
	}))
	defer srv.Close()

	c, err := NewClient(srv.URL, WithMaxBytes(32))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	err = c.DoJSON(context.Background(), http.MethodGet, OpListProjectsPath, nil, nil)
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *APIError, got %T: %v", err, err)
	}
	if apiErr.StatusCode != http.StatusBadGateway {
		t.Fatalf("StatusCode = %d, want %d", apiErr.StatusCode, http.StatusBadGateway)
	}
	if len(apiErr.Message) > 32 {
		t.Fatalf("expected truncated error message <= 32 bytes, got %d", len(apiErr.Message))
	}
}

func TestDoJSONDoesNotFollowRedirectsOrForwardBearerToken(t *testing.T) {
	const secret = "redirect-secret-token-456"
	targetHit := false
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHit = true
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"projects":[]}`))
	}))
	defer target.Close()

	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/leaked", http.StatusFound)
	}))
	defer source.Close()

	c, err := NewClient(source.URL, WithTokenProvider(func(context.Context) (string, error) {
		return secret, nil
	}))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	err = c.DoJSON(context.Background(), http.MethodGet, OpListProjectsPath, nil, nil)
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *APIError on redirect, got %T: %v", err, err)
	}
	if apiErr.StatusCode != http.StatusFound {
		t.Fatalf("StatusCode = %d, want %d", apiErr.StatusCode, http.StatusFound)
	}
	if targetHit {
		t.Fatal("redirect target must not be contacted or receive Authorization header")
	}
}

func TestDoJSONRedactsTokenStraddlingMaxBytesInErrorBody(t *testing.T) {
	const secret = "super-secret-bearer-token-123456"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte("error prefix 012345 " + secret + " trailing"))
	}))
	defer srv.Close()

	c, err := NewClient(srv.URL, WithMaxBytes(32), WithTokenProvider(func(context.Context) (string, error) {
		return secret, nil
	}))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	err = c.DoJSON(context.Background(), http.MethodGet, OpListProjectsPath, nil, nil)
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *APIError, got %T: %v", err, err)
	}
	if strings.Contains(apiErr.Message, "super-secret") {
		t.Fatalf("partial bearer token leaked into APIError.Message: %q", apiErr.Message)
	}
	if len(apiErr.Message) > 32 {
		t.Fatalf("expected truncated error message <= 32 bytes, got %d", len(apiErr.Message))
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestDoJSONUnwrappedTransportErrorDoesNotRevealBearerToken(t *testing.T) {
	const secret = "unwrap-secret-bearer-token-888"
	hc := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return nil, &url.Error{
				Op:  "Get",
				URL: r.URL.String() + "?leak=" + secret,
				Err: fmt.Errorf("dial failed for %s: %w", secret, context.DeadlineExceeded),
			}
		}),
	}
	c, err := NewClient("https://status.example.com", WithHTTPClient(hc), WithTokenProvider(func(context.Context) (string, error) {
		return secret, nil
	}))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	err = c.DoJSON(context.Background(), http.MethodGet, OpListProjectsPath, nil, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected errors.Is(err, context.DeadlineExceeded), got %v", err)
	}
	if _, ok := errors.AsType[*url.Error](err); !ok {
		t.Fatalf("expected errors.As(err, &urlErr), got %T: %v", err, err)
	}
	for cur := err; cur != nil; cur = errors.Unwrap(cur) {
		if strings.Contains(cur.Error(), secret) {
			t.Fatalf("unwrapped error leaked bearer token: %q", cur.Error())
		}
	}
}
