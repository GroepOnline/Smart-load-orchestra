package httpclient

import (
	"net/http"
	"net/http/httptest"
	"testing"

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
