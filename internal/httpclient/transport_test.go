package httpclient

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestInternalHTTPClientDelegatesToPublicPackage(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("User-Agent"); got != "chefgroep-exec-test/1.0.0" {
			t.Errorf("unexpected User-Agent: %q", got)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	cfg := DefaultBreakerConfig()
	breaker, err := NewBreaker(cfg)
	if err != nil {
		t.Fatalf("NewBreaker: %v", err)
	}
	rt := NewBreakerTransport(breaker, http.DefaultTransport, WithInconclusiveErrors(func(error) bool { return false }))
	if rt == nil {
		t.Fatal("expected non-nil breaker transport")
	}

	c1, err := New("test", "1.0.0", WithCircuitBreaker(cfg))
	if err != nil {
		t.Fatalf("New with breaker: %v", err)
	}
	resp, err := c1.Get(srv.URL)
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	_ = resp.Body.Close()

	c2, err := New("test", "1.0.0", WithoutCircuitBreaker())
	if err != nil {
		t.Fatalf("New without breaker: %v", err)
	}
	resp2, err := c2.Get(srv.URL)
	if err != nil {
		t.Fatalf("GET without breaker: %v", err)
	}
	_ = resp2.Body.Close()

	if _, _, err := Dial(context.Background(), "http://127.0.0.1:1", "bad component", "1.0.0"); err == nil {
		t.Fatal("expected Dial error on invalid component")
	}
	if !errors.Is(&CircuitOpenError{}, ErrCircuitOpen) {
		t.Fatal("expected CircuitOpenError to match ErrCircuitOpen")
	}
}
