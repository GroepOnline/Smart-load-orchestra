package main

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

func TestAuthStatusModesAndRedaction(t *testing.T) {
	t.Run("help and missing subcommand", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		if err := run([]string{"auth"}, strings.NewReader(""), &out, &errBuf); err == nil {
			t.Fatal("expected error for missing auth subcommand")
		}
		out.Reset()
		errBuf.Reset()
		if err := run([]string{"auth", "--help"}, strings.NewReader(""), &out, &errBuf); err != nil {
			t.Fatalf("auth --help: %v", err)
		}
		if !strings.Contains(errBuf.String(), "auth status") {
			t.Fatalf("expected usage to mention auth status, got %q", errBuf.String())
		}
		if err := run([]string{"auth", "unknown"}, strings.NewReader(""), &out, &errBuf); err == nil {
			t.Fatal("expected error for unknown auth subcommand")
		}
	})

	t.Run("static token env", func(t *testing.T) {
		t.Setenv(auth.EnvAuthTokenURL, "")
		t.Setenv(auth.EnvAuthCredentialHelper, "")
		t.Setenv(envAuthToken, "super-secret-static-bearer")
		var out, errBuf bytes.Buffer
		if err := run([]string{"auth", "status", "--json"}, strings.NewReader(""), &out, &errBuf); err != nil {
			t.Fatalf("auth status: %v", err)
		}
		if strings.Contains(out.String(), "super-secret-static-bearer") {
			t.Fatal("auth status leaked static token")
		}
		var rep authStatusReport
		if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
			t.Fatalf("decode json: %v", err)
		}
		if rep.Source != "static_token_env" || !rep.Authenticated {
			t.Fatalf("unexpected report: %+v", rep)
		}
	})

	t.Run("cached session in file store", func(t *testing.T) {
		t.Setenv(auth.EnvAuthTokenURL, "")
		t.Setenv(auth.EnvAuthCredentialHelper, "")
		t.Setenv(envAuthToken, "")
		credPath := filepath.Join(t.TempDir(), "creds.json")
		store, err := auth.OpenCredentialStore(auth.CredentialStoreOptions{
			Mode:              auth.CredentialStoreModeFile,
			AllowFileFallback: true,
			FilePath:          credPath,
		})
		if err != nil {
			t.Fatalf("open store: %v", err)
		}
		issuer := "https://auth.example.test"
		if err := store.Save(t.Context(), issuer, &auth.SessionCredentials{
			Issuer:       issuer,
			ClientID:     "chef-cli",
			AccessToken:  "secret-access-token-value",
			RefreshToken: "secret-refresh-token-value",
			ExpiresAt:    time.Now().Add(time.Hour).UTC(),
			Scope:        "control:read",
		}); err != nil {
			t.Fatalf("save creds: %v", err)
		}
		var out, errBuf bytes.Buffer
		args := []string{
			"auth", "status",
			"--issuer", issuer,
			"--credential-store", auth.CredentialStoreModeFile,
			"--allow-file-store",
			"--credential-file", credPath,
		}
		if err := run(args, strings.NewReader(""), &out, &errBuf); err != nil {
			t.Fatalf("auth status: %v", err)
		}
		text := out.String()
		if strings.Contains(text, "secret-access-token-value") || strings.Contains(text, "secret-refresh-token-value") {
			t.Fatal("auth status leaked session tokens")
		}
		if !strings.Contains(text, "source: cached_session") || !strings.Contains(text, "authenticated: true") {
			t.Fatalf("unexpected status text:\n%s", text)
		}
	})
}
