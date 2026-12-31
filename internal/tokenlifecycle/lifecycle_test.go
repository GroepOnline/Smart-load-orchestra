package tokenlifecycle

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestComputeRefreshAt(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	cases := []struct {
		name      string
		expiresAt time.Time
		skew      time.Duration
		want      time.Time
	}{
		{
			name:      "zero expiry returns now",
			expiresAt: time.Time{},
			skew:      0,
			want:      base,
		},
		{
			name:      "expired token returns now",
			expiresAt: base.Add(-10 * time.Second),
			skew:      0,
			want:      base,
		},
		{
			name:      "equal expiry returns now",
			expiresAt: base,
			skew:      0,
			want:      base,
		},
		{
			name:      "default lead uses ttl/5 when below cap",
			expiresAt: base.Add(50 * time.Second),
			skew:      0,
			want:      base.Add(40 * time.Second),
		},
		{
			name:      "default lead caps at 30s",
			expiresAt: base.Add(10 * time.Minute),
			skew:      0,
			want:      base.Add(9*time.Minute + 30*time.Second),
		},
		{
			name:      "explicit skew applied",
			expiresAt: base.Add(5 * time.Minute),
			skew:      45 * time.Second,
			want:      base.Add(4*time.Minute + 15*time.Second),
		},
		{
			name:      "skew equal to ttl returns now",
			expiresAt: base.Add(30 * time.Second),
			skew:      30 * time.Second,
			want:      base,
		},
		{
			name:      "skew exceeding ttl returns now",
			expiresAt: base.Add(30 * time.Second),
			skew:      60 * time.Second,
			want:      base,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ComputeRefreshAt(base, tc.expiresAt, tc.skew)
			if !got.Equal(tc.want) {
				t.Fatalf("ComputeRefreshAt(%v, %v, %v) = %v; want %v", base, tc.expiresAt, tc.skew, got, tc.want)
			}
		})
	}
}

func TestClampExpiresIn(t *testing.T) {
	if got := ClampExpiresIn(-5); got != 0 {
		t.Fatalf("ClampExpiresIn(-5) = %v; want 0", got)
	}
	if got := ClampExpiresIn(0); got != 0 {
		t.Fatalf("ClampExpiresIn(0) = %v; want 0", got)
	}
	if got := ClampExpiresIn(300); got != 300*time.Second {
		t.Fatalf("ClampExpiresIn(300) = %v; want 300s", got)
	}
	wantMax := time.Duration(math.MaxInt64/int64(time.Second)) * time.Second
	if got := ClampExpiresIn(math.MaxInt64); got != wantMax {
		t.Fatalf("ClampExpiresIn(MaxInt64) = %v; want %v", got, wantMax)
	}
}

func TestValidateEndpointURL(t *testing.T) {
	valid := []string{
		"https://auth.example.invalid/oauth/token",
		"http://127.0.0.1:8080/oauth/token",
	}
	for _, raw := range valid {
		if err := ValidateEndpointURL(raw); err != nil {
			t.Fatalf("ValidateEndpointURL(%q) unexpected error: %v", raw, err)
		}
	}

	invalid := []struct {
		raw  string
		want string
	}{
		{"", "required"},
		{"   ", "required"},
		{" https://auth.example.invalid/oauth/token", "valid http(s) URL"},
		{"ftp://auth.example.invalid/oauth/token", "valid http(s) URL"},
		{"https://user:pass@auth.example.invalid/oauth/token", "without userinfo"},
		{"https:///oauth/token", "valid http(s) URL"},
	}
	for _, tc := range invalid {
		err := ValidateEndpointURL(tc.raw)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("ValidateEndpointURL(%q) = %v; want error containing %q", tc.raw, err, tc.want)
		}
	}
}

func TestSingleFlightDeduplicationAndDetachedCancel(t *testing.T) {
	var sf SingleFlight
	var calls atomic.Int32
	var enteredOnce sync.Once
	entered := make(chan struct{})
	release := make(chan struct{})

	fn := func(ctx context.Context) (string, error) {
		calls.Add(1)
		enteredOnce.Do(func() { close(entered) })
		select {
		case <-release:
			return "shared-tok", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}

	ctx1, cancel1 := context.WithCancel(t.Context())
	errCh1 := make(chan error, 1)
	go func() {
		_, err := sf.Do(ctx1, 2*time.Second, fn)
		errCh1 <- err
	}()

	<-entered

	// Cancel caller 1 first; it must unblock with context.Canceled while the
	// detached flight remains in progress on release.
	cancel1()
	if err := <-errCh1; !errors.Is(err, context.Canceled) {
		t.Fatalf("caller 1 err = %v; want context.Canceled", err)
	}

	caller2Started := make(chan struct{})
	tokCh2 := make(chan string, 1)
	errCh2 := make(chan error, 1)
	go func() {
		close(caller2Started)
		tok, err := sf.Do(t.Context(), 2*time.Second, fn)
		tokCh2 <- tok
		errCh2 <- err
	}()

	<-caller2Started
	time.Sleep(15 * time.Millisecond)
	close(release)

	if err := <-errCh2; err != nil {
		t.Fatalf("caller 2 unexpected err: %v", err)
	}
	if tok := <-tokCh2; tok != "shared-tok" {
		t.Fatalf("caller 2 tok = %q; want shared-tok", tok)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("fn calls = %d; want 1", got)
	}
}

func TestSingleFlightTimeout(t *testing.T) {
	var sf SingleFlight
	_, err := sf.Do(t.Context(), 30*time.Millisecond, func(ctx context.Context) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("SingleFlight timeout err = %v; want DeadlineExceeded", err)
	}
}

func TestCacheCompareAndInvalidateConcurrency(t *testing.T) {
	var cache Cache
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	if cache.Invalidate("") {
		t.Fatal("Invalidate empty token must return false")
	}
	cache.Store("tok-1", now.Add(5*time.Minute))
	if tok, ok := cache.Get(now); !ok || tok != "tok-1" {
		t.Fatalf("Get = (%q, %v); want (tok-1, true)", tok, ok)
	}
	if _, ok := cache.Get(now.Add(5 * time.Minute)); ok {
		t.Fatal("Get at refreshAt must miss")
	}

	// Non-matching staleToken must return true but keep cached token intact.
	if !cache.Invalidate("tok-other") {
		t.Fatal("Invalidate non-empty staleToken must return true")
	}
	if tok, ok := cache.Get(now); !ok || tok != "tok-1" {
		t.Fatalf("Get after non-matching Invalidate = (%q, %v); want (tok-1, true)", tok, ok)
	}

	// Concurrent invalidations and stores must be race-free.
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			tok := fmt.Sprintf("tok-%d", i%3)
			cache.Store(tok, now.Add(5*time.Minute))
			_, _ = cache.Get(now)
			_ = cache.Invalidate(tok)
		})
	}
	wg.Wait()

	cache.Store("tok-final", now.Add(5*time.Minute))
	if !cache.Invalidate("tok-final") {
		t.Fatal("Invalidate matching token must return true")
	}
	if _, ok := cache.Get(now); ok {
		t.Fatal("Get after matching Invalidate must miss")
	}
}

func TestSecretRingLRUAndSinglePassRedaction(t *testing.T) {
	ring := NewSecretRing(4, "static-secret", "")
	ring.Record("")
	ring.Record("tok-1")
	ring.Record("tok-2")
	ring.Record("tok-3")
	ring.Record("tok-4")
	// Re-observe tok-1 so it moves to the most-recent slot and tok-2 becomes LRU.
	ring.Record("tok-1")
	// Insert tok-5; tok-2 should be evicted while tok-1 stays retained.
	ring.Record("tok-5")

	got := ring.Redact("static-secret tok-1 tok-2 tok-3 tok-4 tok-5 extra-tok", "extra-tok")
	want := "[redacted] [redacted] tok-2 [redacted] [redacted] [redacted] [redacted]"
	if got != want {
		t.Fatalf("ring.Redact = %q; want %q", got, want)
	}

	// Single-pass guarantee: if an extra secret contains "[redacted]" or matches
	// part of the replacement marker, the marker must not be re-scanned.
	singlePassRing := NewSecretRing(4)
	singlePassRing.Record("secret-a")
	out := singlePassRing.Redact("before secret-a after", "redacted")
	if out != "before [redacted] after" {
		t.Fatalf("single-pass redaction corrupted marker: %q", out)
	}

	// Nil receiver safety.
	var nilRing *SecretRing
	nilRing.Record("ignored")
	if got := nilRing.Redact("hello extra-secret", "extra-secret"); got != "hello [redacted]" {
		t.Fatalf("nilRing.Redact = %q; want %q", got, "hello [redacted]")
	}
}

func TestRedactedErrorUnwrap(t *testing.T) {
	cause := context.DeadlineExceeded
	err := &RedactedError{Msg: "auth: request failed: [redacted]", Cause: cause}
	if err.Error() != "auth: request failed: [redacted]" {
		t.Fatalf("Error() = %q", err.Error())
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("errors.Is did not match wrapped cause")
	}
}
