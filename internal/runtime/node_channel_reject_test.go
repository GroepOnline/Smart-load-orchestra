package runtime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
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
