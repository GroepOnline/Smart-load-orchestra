package runtime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestNodeClientOpenOfferChannelClosesBodyOnHTTPRejection(t *testing.T) {
	var bodyServed atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/ws-ticket"):
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ticket":     "tkt_reject_test",
				"expires_at": time.Now().UTC().Add(time.Minute).Format(time.RFC3339),
			})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/channel"):
			bodyServed.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":"forbidden"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c, err := NewNodeClient(NodeClientConfig{
		Endpoints:        []string{srv.URL},
		SystemID:         "sys_01",
		Token:            "tok",
		Version:          "1.0.0",
		MaxResponseBytes: testNodeResponseBytes,
		RequestTimeout:   2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	_, err = c.OpenOfferChannel(context.Background())
	if err == nil || !strings.Contains(err.Error(), "HTTP 403") {
		t.Fatalf("OpenOfferChannel err = %v; want HTTP 403 rejection", err)
	}
	if bodyServed.Load() != 1 {
		t.Fatalf("expected 1 channel rejection response, got %d", bodyServed.Load())
	}
}

type doerFunc func(*http.Request) (*http.Response, error)

func (f doerFunc) Do(req *http.Request) (*http.Response, error) {
	return f(req)
}

type capturedChannelDeadlines struct {
	mu                sync.Mutex
	ticketDeadline    time.Time
	dialDeadline      time.Time
	ticketHasDeadline bool
	dialHasDeadline   bool
}

func captureTicketAndDialDeadlines(c *NodeClient) *capturedChannelDeadlines {
	rec := &capturedChannelDeadlines{}
	origClient := c.client
	c.client = doerFunc(func(req *http.Request) (*http.Response, error) {
		if strings.HasSuffix(req.URL.Path, "/ws-ticket") {
			d, ok := req.Context().Deadline()
			rec.mu.Lock()
			rec.ticketDeadline, rec.ticketHasDeadline = d, ok
			rec.mu.Unlock()
		}
		return origClient.Do(req)
	})
	origDial := c.dial
	c.dial = func(ctx context.Context, wsURL, component, version string, subprotocols ...string) (*websocket.Conn, *http.Response, error) {
		d, ok := ctx.Deadline()
		rec.mu.Lock()
		rec.dialDeadline, rec.dialHasDeadline = d, ok
		rec.mu.Unlock()
		return origDial(ctx, wsURL, component, version, subprotocols...)
	}
	return rec
}

func (rec *capturedChannelDeadlines) assertShared(t *testing.T, timeout time.Duration) {
	t.Helper()
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if !rec.ticketHasDeadline || !rec.dialHasDeadline {
		t.Fatalf("missing deadline: ticket=%v dial=%v", rec.ticketHasDeadline, rec.dialHasDeadline)
	}
	if !rec.dialDeadline.Equal(rec.ticketDeadline) {
		t.Fatalf("dial deadline %v != ticket deadline %v; expected shared %v timeout",
			rec.dialDeadline, rec.ticketDeadline, timeout)
	}
}
