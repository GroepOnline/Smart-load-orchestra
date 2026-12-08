package control

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestWAFRateLimiterBoundsMaxEntries(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	limiter := newWAFRateLimiter(WAFConfig{
		MaxBodyBytes:      1024,
		RateLimitRequests: 2,
		RateLimitWindow:   time.Minute,
		MaxEntries:        3,
		Now:               func() time.Time { return now },
	})
	for i := 0; i < 20; i++ {
		now = now.Add(time.Second)
		ip := fmt.Sprintf("198.51.100.%d", i+1)
		if !limiter.allow(ip) {
			t.Fatalf("first request for %s was unexpectedly rejected", ip)
		}
		if len(limiter.entries) > 3 {
			t.Fatalf("entries len=%d exceeded maxEntries=3 after %s", len(limiter.entries), ip)
		}
	}
	if len(limiter.entries) != 3 {
		t.Fatalf("entries len=%d, want 3", len(limiter.entries))
	}
	for _, wantIP := range []string{"198.51.100.18", "198.51.100.19", "198.51.100.20"} {
		if _, ok := limiter.entries[wantIP]; !ok {
			t.Errorf("expected newest entry %s to remain in limiter", wantIP)
		}
	}
}

func TestWAFRateLimiterSweepsExpiredBeforeEvictingActive(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	limiter := newWAFRateLimiter(WAFConfig{
		MaxBodyBytes:      1024,
		RateLimitRequests: 5,
		RateLimitWindow:   10 * time.Second,
		MaxEntries:        3,
		Now:               func() time.Time { return now },
	})
	limiter.allow("10.0.0.1")
	now = now.Add(6 * time.Second)
	limiter.allow("10.0.0.2")
	limiter.allow("10.0.0.3")
	now = now.Add(5 * time.Second)
	limiter.allow("10.0.0.4")
	if len(limiter.entries) != 3 {
		t.Fatalf("entries len=%d, want 3", len(limiter.entries))
	}
	if _, ok := limiter.entries["10.0.0.1"]; ok {
		t.Error("expected expired entry 10.0.0.1 to be swept before evicting active entries")
	}
	for _, active := range []string{"10.0.0.2", "10.0.0.3", "10.0.0.4"} {
		if _, ok := limiter.entries[active]; !ok {
			t.Errorf("expected active entry %s to be preserved", active)
		}
	}
}

func TestWAFRateLimiterDefaultMaxEntriesAndValidation(t *testing.T) {
	limiter := newWAFRateLimiter(WAFConfig{
		MaxBodyBytes:      1024,
		RateLimitRequests: 5,
		RateLimitWindow:   time.Minute,
	})
	if limiter.maxEntries != defaultWAFMaxEntries {
		t.Fatalf("default maxEntries=%d, want %d", limiter.maxEntries, defaultWAFMaxEntries)
	}
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	if _, err := NewWAFMiddleware(WAFConfig{
		MaxBodyBytes:      1024,
		RateLimitRequests: 5,
		RateLimitWindow:   time.Minute,
		MaxEntries:        -1,
	}, next); err == nil {
		t.Fatal("expected error for negative MaxEntries")
	}
	mw, err := NewWAFMiddleware(WAFConfig{
		MaxBodyBytes:      8,
		RateLimitRequests: 1,
		RateLimitWindow:   time.Minute,
		MaxEntries:        2,
	}, next)
	if err != nil {
		t.Fatal(err)
	}
	req1 := httptest.NewRequest(http.MethodPost, "/v1/test", strings.NewReader("ok"))
	req1.RemoteAddr = "203.0.113.10:1234"
	rec1 := httptest.NewRecorder()
	mw.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("first request status=%d, want 200", rec1.Code)
	}
	req2 := httptest.NewRequest(http.MethodPost, "/v1/test", strings.NewReader("ok"))
	req2.RemoteAddr = "203.0.113.10:1234"
	rec2 := httptest.NewRecorder()
	mw.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusTooManyRequests {
		t.Fatalf("second request status=%d, want 429", rec2.Code)
	}
}
