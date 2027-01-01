package runnerapp

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestRunNextSIGTERMInterruptsPostOfferClose(t *testing.T) {
	offerSentCh := make(chan struct{}, 1)
	stopServer := make(chan struct{})
	var claimed atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/ws-ticket"):
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ticket":     "test-ticket-close",
				"expires_at": "2099-01-01T00:00:00Z",
			})
		case strings.HasSuffix(r.URL.Path, "/channel"):
			proto := r.Header.Get("Sec-WebSocket-Protocol")
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{proto}})
			if err != nil {
				return
			}
			// Send an offer and intentionally never read client close frames so
			// the post-offer close handshake stalls until SIGTERM interrupts it.
			defer func() { _ = conn.CloseNow() }()
			offer := `{"type":"offer","payload":{"attempt":{"id":"att-close-hang-1"}}}`
			if err := conn.Write(r.Context(), websocket.MessageText, []byte(offer)); err != nil {
				return
			}
			select {
			case offerSentCh <- struct{}{}:
			default:
			}
			select {
			case <-r.Context().Done():
			case <-stopServer:
			}
		case strings.HasSuffix(r.URL.Path, "/leases/claim"):
			claimed.Store(true)
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	defer close(stopServer)

	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("test-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	args := append([]string{"--run-next"}, runnerAttemptArgs(tokenFile, srv.URL)...)
	args = append(args, "/bin/true")

	var out, errOut syncBuffer
	done := make(chan int, 1)
	go func() {
		done <- run(args, strings.NewReader(""), &out, &errOut)
	}()

	select {
	case <-offerSentCh:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for offer delivery; stderr=%q", errOut.String())
	}

	// Wait briefly so runAttemptAction has read the offer and entered the
	// post-offer CloseWebSocketBounded handshake before SIGTERM arrives.
	time.Sleep(50 * time.Millisecond)
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}

	select {
	case code := <-done:
		if code != 1 {
			t.Fatalf("code=%d out=%q err=%q; want 1 on SIGTERM during post-offer close", code, out.String(), errOut.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for --run-next to cancel on SIGTERM during post-offer close; stderr=%q", errOut.String())
	}

	if claimed.Load() {
		t.Fatal("SIGTERM during post-offer close must not proceed to claim a lease")
	}
}
