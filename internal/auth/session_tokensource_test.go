package auth

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

func TestSessionTokenSourceLRUSecretRetention(t *testing.T) {
	store, err := NewFileCredentialStore(filepath.Join(t.TempDir(), "creds.json"))
	if err != nil {
		t.Fatal(err)
	}
	ts, err := NewSessionTokenSource(SessionTokenSourceConfig{
		Store: store,
		Key:   DefaultAuthIssuer,
	})
	if err != nil {
		t.Fatal(err)
	}

	for i := range maxRecentSessionSecrets {
		ts.secrets.Record(fmt.Sprintf("sess-secret-%03d", i))
	}
	// Re-observe secret 000 so it moves to the most-recent slot and 001 becomes LRU.
	ts.secrets.Record("sess-secret-000")
	// Recording one more secret must evict 001 while keeping 000.
	ts.secrets.Record("sess-secret-new")

	got := ts.Redact("a=sess-secret-000 b=sess-secret-001 c=sess-secret-new")
	want := "a=[redacted] b=sess-secret-001 c=[redacted]"
	if got != want {
		t.Fatalf("SessionTokenSource LRU Redact = %q; want %q", got, want)
	}
}

func TestSessionTokenSourceSinglePassRedactTokenSource(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"sess-access-1","refresh_token":"sess-refresh-1","token_type":"Bearer","expires_in":600}`))
	}))
	t.Cleanup(authSrv.Close)

	store, err := NewFileCredentialStore(filepath.Join(t.TempDir(), "creds.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Save(t.Context(), authSrv.URL, &SessionCredentials{
		Issuer:       authSrv.URL,
		ClientID:     "chef-cli",
		AccessToken:  "sess-access-1",
		RefreshToken: "sess-refresh-1",
		TokenType:    "Bearer",
		ExpiresAt:    now.Add(10 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}

	ts, err := NewSessionTokenSource(SessionTokenSourceConfig{
		Store: store,
		Key:   authSrv.URL,
		Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ts.Token(t.Context()); err != nil {
		t.Fatalf("Token: %v", err)
	}

	// If RedactTokenSource used two passes, usedToken="redacted" would re-scan
	// "[redacted]" from the first pass into "[[redacted]]".
	got := pkgauth.RedactTokenSource(ts, "a=sess-access-1 r=sess-refresh-1", "redacted")
	want := "a=[redacted] r=[redacted]"
	if got != want {
		t.Fatalf("single-pass SessionTokenSource RedactTokenSource = %q; want %q", got, want)
	}
}
