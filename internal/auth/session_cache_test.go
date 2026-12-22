package auth

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestSessionSaveLoadDeleteAndPermissions(t *testing.T) {
	cfgDir := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", cfgDir)

	path, err := DefaultSessionPath()
	if err != nil {
		t.Fatalf("DefaultSessionPath failed: %v", err)
	}
	if !strings.HasSuffix(filepath.ToSlash(path), "/chef-cli/session.json") {
		t.Fatalf("DefaultSessionPath = %q; want .../chef-cli/session.json", path)
	}

	exp := time.Date(2026, 6, 1, 12, 5, 0, 0, time.UTC)
	want := Session{
		AccessToken:        "cached-jwt-token-value",
		TokenType:          "Bearer",
		ExpiresAt:          exp,
		Issuer:             DefaultAuthIssuer,
		ClientID:           DefaultDeviceClientID,
		Resource:           DefaultAuthResource,
		Scope:              "control:read",
		RevocationEndpoint: DefaultAuthIssuer + "/oauth/revoke",
	}
	if err := SaveSession(path, want); err != nil {
		t.Fatalf("SaveSession failed: %v", err)
	}

	if runtime.GOOS != "windows" {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("Stat session file: %v", err)
		}
		if got := info.Mode().Perm(); got != 0o600 {
			t.Errorf("session file mode = %04o; want 0600", got)
		}
		dirInfo, err := os.Stat(filepath.Dir(path))
		if err != nil {
			t.Fatalf("Stat session dir: %v", err)
		}
		if got := dirInfo.Mode().Perm(); got != 0o700 {
			t.Errorf("session dir mode = %04o; want 0700", got)
		}
	}

	got, err := LoadSession(path)
	if err != nil {
		t.Fatalf("LoadSession failed: %v", err)
	}
	if got.AccessToken != want.AccessToken || !got.ExpiresAt.Equal(want.ExpiresAt) || got.RevocationEndpoint != want.RevocationEndpoint {
		t.Fatalf("LoadSession = %+v; want %+v", got, want)
	}

	if err := DeleteSession(path); err != nil {
		t.Fatalf("DeleteSession failed: %v", err)
	}
	if err := DeleteSession(path); err != nil {
		t.Fatalf("DeleteSession idempotent call failed: %v", err)
	}
	if _, err := LoadSession(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("LoadSession after delete err = %v; want os.ErrNotExist", err)
	}
}

func TestSaveSessionValidation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session.json")
	if err := SaveSession("", Session{AccessToken: "tok", ExpiresAt: time.Now().Add(time.Minute)}); err == nil {
		t.Fatal("expected error for empty path")
	}
	if err := SaveSession(path, Session{ExpiresAt: time.Now().Add(time.Minute)}); err == nil {
		t.Fatal("expected error for empty access token")
	}
	if err := SaveSession(path, Session{AccessToken: "bad\ntoken", ExpiresAt: time.Now().Add(time.Minute)}); err == nil {
		t.Fatal("expected error for control char in token")
	}
	if err := SaveSession(path, Session{AccessToken: "tok"}); err == nil {
		t.Fatal("expected error for zero expires_at")
	}
}

func TestCachedTokenSourceLifecycleAndRedaction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "chef-cli", "session.json")
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	ts := NewCachedTokenSource(path, func() time.Time { return now })

	// Verify SecretRedactor interface satisfaction.
	var _ SecretRedactor = ts

	// Missing session file returns empty token without error.
	tok, err := ts.Token(context.Background())
	if err != nil || tok != "" {
		t.Fatalf("missing session: tok=%q err=%v; want empty, nil", tok, err)
	}

	const secretTok = "device-jwt-secret-12345"
	if err := SaveSession(path, Session{
		AccessToken: secretTok,
		TokenType:   "Bearer",
		ExpiresAt:   now.Add(5 * time.Minute),
	}); err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	// Valid unexpired session returns token.
	tok, err = ts.Token(context.Background())
	if err != nil || tok != secretTok {
		t.Fatalf("valid session: tok=%q err=%v; want %q, nil", tok, err, secretTok)
	}

	// Invalidate is false for device flow without refresh tokens.
	if ts.Invalidate(tok) {
		t.Fatal("Invalidate returned true; want false")
	}

	// Redact and RedactTokenSource hide the cached token.
	leaked := "request failed with Bearer " + secretTok
	if got := ts.Redact(leaked); got != "request failed with Bearer [redacted]" {
		t.Fatalf("Redact = %q", got)
	}
	if got := RedactTokenSource(ts, leaked, ""); got != "request failed with Bearer [redacted]" {
		t.Fatalf("RedactTokenSource = %q", got)
	}

	// Expired session fails closed with actionable error.
	now = now.Add(5 * time.Minute)
	_, err = ts.Token(context.Background())
	if !errors.Is(err, ErrSessionExpired) {
		t.Fatalf("expired session err = %v; want ErrSessionExpired", err)
	}
	if !strings.Contains(err.Error(), "chef-cli login") {
		t.Fatalf("expired session error %q should instruct operator to run chef-cli login", err.Error())
	}

	// Malformed session file fails closed without leaking raw bytes.
	if err := os.WriteFile(path, []byte(`{"access_token": "broken`), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = ts.Token(context.Background())
	if err == nil || strings.Contains(err.Error(), "broken") {
		t.Fatalf("malformed session err = %v; want sanitized error", err)
	}
}
