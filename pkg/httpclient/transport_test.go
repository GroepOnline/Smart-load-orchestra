package httpclient

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestUserAgent(t *testing.T) {
	const expected = "chefgroep-exec-runner/1.2.3"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("User-Agent"); got != expected {
			t.Errorf("User-Agent = %q; want %q", got, expected)
		}
		if r.Header.Get("Upgrade") == "websocket" {
			conn, err := websocket.Accept(w, r, nil)
			if err != nil {
				t.Error(err)
				return
			}
			if err := conn.CloseNow(); err != nil {
				t.Error(err)
			}
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := New("runner", "1.2.3")
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("User-Agent", "caller")
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if err := res.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if req.Header.Get("User-Agent") != "caller" {
		t.Error("transport modified original request")
	}
	conn, _, err := Dial(t.Context(), server.URL, "runner", "1.2.3")
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.CloseNow(); err != nil {
		t.Fatal(err)
	}
}

func TestInvalidAgent(t *testing.T) {
	if _, err := New("runner", "bad\nvalue"); err == nil {
		t.Error("invalid version accepted")
	}
	if _, _, err := Dial(t.Context(), "", "/", "1.0.0"); err == nil {
		t.Error("invalid component accepted")
	}
}

func TestTransportCloneIsolation(t *testing.T) {
	clientA, err := New("runner", "1.0.0")
	if err != nil {
		t.Fatal(err)
	}
	clientB, err := New("runner", "1.0.0")
	if err != nil {
		t.Fatal(err)
	}
	trA, ok := clientA.Transport.(agentTransport)
	if !ok {
		t.Fatalf("clientA.Transport = %T; want agentTransport", clientA.Transport)
	}
	trB, ok := clientB.Transport.(agentTransport)
	if !ok {
		t.Fatalf("clientB.Transport = %T; want agentTransport", clientB.Transport)
	}
	baseA, ok := trA.base.(*http.Transport)
	if !ok {
		t.Fatalf("clientA base transport = %T; want *http.Transport", trA.base)
	}
	baseB, ok := trB.base.(*http.Transport)
	if !ok {
		t.Fatalf("clientB base transport = %T; want *http.Transport", trB.base)
	}
	if baseA == http.DefaultTransport {
		t.Error("clientA reused global http.DefaultTransport instead of cloning")
	}
	if baseA == baseB {
		t.Error("distinct clients share the same cloned *http.Transport instance")
	}
}

func TestNoHardcodedTimeoutRespectsContext(t *testing.T) {
	client, err := New("runner", "1.0.0")
	if err != nil {
		t.Fatal(err)
	}
	if client.Timeout != 0 {
		t.Fatalf("client.Timeout = %v; want 0 (no hardcoded Class-C timeout)", client.Timeout)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
		w.WriteHeader(http.StatusRequestTimeout)
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := client.Do(req)
	if res != nil {
		_ = res.Body.Close()
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("client.Do error = %v; want context.DeadlineExceeded", err)
	}
}

type stubCloseIdleTransport struct {
	closed int
}

func (s *stubCloseIdleTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("unused")
}

func (s *stubCloseIdleTransport) CloseIdleConnections() {
	s.closed++
}

func TestTransportCloseIdleConnectionsForwarded(t *testing.T) {
	base := &stubCloseIdleTransport{}
	agent := agentTransport{base: base, agent: "chefgroep-exec-test/1.0"}
	agent.CloseIdleConnections()
	if base.closed != 1 {
		t.Fatalf("agentTransport forwarded CloseIdleConnections %d times, want 1", base.closed)
	}
	br, err := NewBreaker(DefaultBreakerConfig())
	if err != nil {
		t.Fatal(err)
	}
	wrapped := NewBreakerTransport(br, base)
	ci, ok := wrapped.(interface{ CloseIdleConnections() })
	if !ok {
		t.Fatalf("NewBreakerTransport(%T) does not implement CloseIdleConnections", wrapped)
	}
	ci.CloseIdleConnections()
	if base.closed != 2 {
		t.Fatalf("breakerTransport forwarded CloseIdleConnections %d times, want 2", base.closed)
	}
}
