package auth

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestOAuthTokenSourceLRUSecretRetention(t *testing.T) {
	t.Parallel()

	sequence := []string{"tok-1", "tok-2", "tok-3", "tok-4", "tok-1", "tok-5"}
	var idx atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		i := int(idx.Add(1)) - 1
		tok := sequence[i%len(sequence)]
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":%q,"token_type":"Bearer","expires_in":300}`, tok)
	}))
	t.Cleanup(srv.Close)

	ts, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
		TokenURL:     srv.URL + "/oauth/token",
		ClientID:     "svc-lru",
		ClientSecret: "static-client-secret",
		Clock:        func() time.Time { return time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		t.Fatalf("NewOAuthTokenSource: %v", err)
	}

	for _, want := range sequence {
		tok, err := ts.Token(t.Context())
		if err != nil || tok != want {
			t.Fatalf("Token = (%q, %v); want %q", tok, err, want)
		}
		ts.Invalidate(tok)
	}

	// tok-1 was re-observed before tok-5, so tok-2 must be evicted while tok-1,
	// tok-3, tok-4, tok-5, and static-client-secret remain redacted.
	got := RedactTokenSource(ts, "static-client-secret tok-1 tok-2 tok-3 tok-4 tok-5 used-extra", "used-extra")
	want := "[redacted] [redacted] tok-2 [redacted] [redacted] [redacted] [redacted]"
	if got != want {
		t.Fatalf("RedactTokenSource = %q; want %q", got, want)
	}
}

func TestOAuthTokenSourceSinglePassRedactTokenSource(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"minted-secret-1","token_type":"Bearer","expires_in":300}`))
	}))
	t.Cleanup(srv.Close)

	ts, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
		TokenURL:     srv.URL + "/oauth/token",
		ClientID:     "svc-single-pass",
		ClientSecret: "client-secret-1",
		Clock:        func() time.Time { return time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		t.Fatalf("NewOAuthTokenSource: %v", err)
	}
	if _, err := ts.Token(t.Context()); err != nil {
		t.Fatalf("Token: %v", err)
	}

	// If RedactTokenSource ran two passes, usedToken="redacted" would re-scan
	// "[redacted]" produced by the first pass into "[[redacted]]".
	got := RedactTokenSource(ts, "tok=minted-secret-1 sec=client-secret-1", "redacted")
	want := "tok=[redacted] sec=[redacted]"
	if got != want {
		t.Fatalf("single-pass RedactTokenSource = %q; want %q", got, want)
	}

	staticTS := NewStaticTokenSource("static-tok")
	gotStatic := RedactTokenSource(staticTS, "tok=static-tok", "redacted")
	if gotStatic != "tok=[redacted]" {
		t.Fatalf("single-pass StaticTokenSource RedactTokenSource = %q; want %q", gotStatic, "tok=[redacted]")
	}
}

func TestOAuthTokenSourceConcurrentInvalidateAndRefresh(t *testing.T) {
	t.Parallel()

	var counter atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := counter.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"conc-tok-%d","token_type":"Bearer","expires_in":300}`, n)
	}))
	t.Cleanup(srv.Close)

	ts, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
		TokenURL:     srv.URL + "/oauth/token",
		ClientID:     "svc-conc",
		ClientSecret: "conc-secret",
		Clock:        func() time.Time { return time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		t.Fatalf("NewOAuthTokenSource: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	for range 16 {
		wg.Go(func() {
			for range 5 {
				tok, err := ts.Token(t.Context())
				if err != nil {
					errCh <- err
					return
				}
				if !strings.HasPrefix(tok, "conc-tok-") {
					errCh <- fmt.Errorf("unexpected token %q", tok)
					return
				}
				ts.Invalidate(tok)
			}
		})
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent Token/Invalidate error: %v", err)
	}
}
