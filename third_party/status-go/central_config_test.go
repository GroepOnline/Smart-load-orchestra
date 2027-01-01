package statussdk

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestCentralConfigCacheETagInvalidateAndLKG(t *testing.T) {
	var revision atomic.Int32
	revision.Store(1)
	var failMode atomic.Bool
	var calls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/v1/extensions/central-config/apps/spoor/resolved" {
			http.NotFound(w, r)
			return
		}
		if r.URL.Query().Get("environment") != "dev" {
			http.Error(w, "bad env", http.StatusBadRequest)
			return
		}
		if failMode.Load() {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		rev := int(revision.Load())
		etag := `"rev-1-aaa"`
		if rev == 2 {
			etag = `"rev-2-bbb"`
		}
		w.Header().Set("ETag", etag)
		if r.Header.Get("If-None-Match") == etag {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(CentralConfigResolved{
			App:         "spoor",
			DisplayName: "Spoor",
			Environment: "dev",
			Revision:    rev,
			UpdatedAt:   "2026-12-31T16:00:00Z",
			Values: map[string]any{
				"server.port": 49090,
			},
		})
	}))
	defer srv.Close()

	client, err := NewClient(srv.URL, WithTokenProvider(func(context.Context) (string, error) {
		return "status-token-secret-xyz", nil
	}))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	now := time.Date(2026, 12, 31, 16, 0, 0, 0, time.UTC)
	cache, err := NewCentralConfigCache(client, "spoor", "dev",
		WithCacheTTL(30*time.Second),
		WithCacheClock(func() time.Time { return now }),
	)
	if err != nil {
		t.Fatalf("NewCentralConfigCache: %v", err)
	}

	ctx := context.Background()
	snap, err := cache.Get(ctx)
	if err != nil || snap.Revision != 1 {
		t.Fatalf("initial Get = (%+v, %v), want rev 1", snap, err)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected 1 call, got %d", calls.Load())
	}

	// Served from cache within TTL.
	snap, err = cache.Get(ctx)
	if err != nil || snap.Revision != 1 || calls.Load() != 1 {
		t.Fatalf("cached Get = (%+v, %v, calls=%d)", snap, err, calls.Load())
	}

	// After TTL: conditional GET returns 304.
	now = now.Add(31 * time.Second)
	snap, err = cache.Get(ctx)
	if err != nil || snap.Revision != 1 || calls.Load() != 2 {
		t.Fatalf("revalidated Get = (%+v, %v, calls=%d)", snap, err, calls.Load())
	}

	// Webhook invalidation fetches revision 2.
	revision.Store(2)
	cache.Invalidate()
	snap, err = cache.Get(ctx)
	if err != nil || snap.Revision != 2 || calls.Load() != 3 {
		t.Fatalf("invalidated Get = (%+v, %v, calls=%d)", snap, err, calls.Load())
	}

	// Transient outage preserves last-known-good snapshot.
	failMode.Store(true)
	now = now.Add(31 * time.Second)
	snap, err = cache.Get(ctx)
	if err != nil || snap.Revision != 2 {
		t.Fatalf("LKG Get = (%+v, %v), want rev 2", snap, err)
	}
}

func TestCentralConfigCacheColdStartFailsClosed(t *testing.T) {
	const secret = "cold-start-bearer-999"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom "+secret, http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	client, err := NewClient(srv.URL, WithTokenProvider(func(context.Context) (string, error) {
		return secret, nil
	}))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	cache, err := NewCentralConfigCache(client, "spoor", "dev")
	if err != nil {
		t.Fatalf("NewCentralConfigCache: %v", err)
	}
	_, err = cache.Get(context.Background())
	if err == nil {
		t.Fatal("expected cold start outage to fail closed")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("error leaked bearer token: %v", err)
	}
}

func TestVerifyStandardWebhook(t *testing.T) {
	rawKey := []byte("0123456789abcdef0123456789abcdef")
	secret := "whsec_" + base64.StdEncoding.EncodeToString(rawKey)
	msgID := "msg_go_1"
	ts := "1700000000"
	body := []byte(`{"type":"central_config.secret_updated","app":"smart-load-orchestra","environment":"production","revision":4}`)

	mac := hmac.New(sha256.New, rawKey)
	_, _ = mac.Write([]byte(msgID + "." + ts + "."))
	_, _ = mac.Write(body)
	sig := "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil))

	now := time.Unix(1700000010, 0)
	ev, err := VerifyStandardWebhook(secret, msgID, ts, sig, body, now, 300*time.Second)
	if err != nil {
		t.Fatalf("VerifyStandardWebhook: %v", err)
	}
	if ev.App != "smart-load-orchestra" || ev.Environment != "production" || ev.Revision != 4 || ev.Type != "central_config.secret_updated" {
		t.Fatalf("unexpected event: %+v", ev)
	}
	if _, err := VerifyStandardWebhook(secret, msgID, ts, "v1,AAAA", body, now, 300*time.Second); err == nil {
		t.Fatal("expected tampered signature to fail")
	}
	if _, err := VerifyStandardWebhook(secret, msgID, "9223372036854775807", sig, body, now, 300*time.Second); err == nil {
		t.Fatal("expected extreme int64 timestamp to fail skew check without overflow")
	}
}
