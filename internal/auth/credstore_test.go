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

func TestFileCredentialStoreRoundTripAndPermissions(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "nested", "credentials.json")
	store, err := NewFileCredentialStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if store.Backend() != "file" || store.Path() != path {
		t.Fatalf("Backend=%q Path=%q", store.Backend(), store.Path())
	}

	ctx := context.Background()
	if _, err := store.Load(ctx, DefaultAuthIssuer); !errors.Is(err, ErrCredentialsNotFound) {
		t.Fatalf("Load empty = %v; want ErrCredentialsNotFound", err)
	}

	want := &SessionCredentials{
		Issuer:       DefaultAuthIssuer,
		ClientID:     "chef-cli",
		AccessToken:  "access-abc",
		RefreshToken: "refresh-xyz",
		TokenType:    "Bearer",
		ExpiresAt:    time.Date(2026, 6, 1, 13, 0, 0, 0, time.UTC),
		Scope:        "control:read",
		Resource:     DefaultAuthResource,
	}
	if err := store.Save(ctx, DefaultAuthIssuer+"/", want); err != nil {
		t.Fatalf("Save failed: %v", err)
	}

	if runtime.GOOS != "windows" {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("file perm = %o; want 0600", perm)
		}
	}

	got, err := store.Load(ctx, DefaultAuthIssuer)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if got.AccessToken != want.AccessToken || got.RefreshToken != want.RefreshToken || !got.ExpiresAt.Equal(want.ExpiresAt) {
		t.Fatalf("loaded = %+v; want %+v", got, want)
	}

	if err := store.Delete(ctx, DefaultAuthIssuer); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected credential file to be removed when last session deleted, stat err=%v", err)
	}
	if err := store.Delete(ctx, DefaultAuthIssuer); !errors.Is(err, ErrCredentialsNotFound) {
		t.Fatalf("second Delete = %v; want ErrCredentialsNotFound", err)
	}
}

func TestFileCredentialStoreRejectsSymlinkAndInvalidInput(t *testing.T) {
	dir := t.TempDir()
	realFile := filepath.Join(dir, "real.json")
	if err := os.WriteFile(realFile, []byte(`{"version":1,"sessions":{}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	linkPath := filepath.Join(dir, "link.json")
	if err := os.Symlink(realFile, linkPath); err != nil {
		t.Skip("symlinks not supported:", err)
	}
	store, err := NewFileCredentialStore(linkPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Load(context.Background(), DefaultAuthIssuer); err == nil || !strings.Contains(err.Error(), "non-symlink") {
		t.Fatalf("Load symlink err = %v; want non-symlink error", err)
	}

	// Malformed JSON
	badPath := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(badPath, []byte("{broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	badStore, err := NewFileCredentialStore(badPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := badStore.Load(context.Background(), DefaultAuthIssuer); err == nil || !strings.Contains(err.Error(), "malformed") {
		t.Fatalf("Load malformed err = %v; want malformed error", err)
	}

	// Validate error paths
	if err := (*SessionCredentials)(nil).Validate(); err == nil {
		t.Fatal("nil creds should fail Validate")
	}
	if err := (&SessionCredentials{Issuer: "x", ClientID: "c", AccessToken: "a\nb"}).Validate(); err == nil {
		t.Fatal("control char access token should fail Validate")
	}
	if _, err := NormalizeCredentialKey("  "); err == nil {
		t.Fatal("empty key should fail")
	}
	if _, err := NormalizeCredentialKey("https://auth.example\n"); err == nil {
		t.Fatal("control char key should fail")
	}
}

func TestOpenCredentialStoreModes(t *testing.T) {
	t.Setenv(EnvAuthCredentialStore, "")
	t.Setenv(EnvAuthCredentialFile, "")
	filePath := filepath.Join(t.TempDir(), "creds.json")

	// Explicit file mode
	st, err := OpenCredentialStore(CredentialStoreOptions{Mode: CredentialStoreModeFile, FilePath: filePath})
	if err != nil || st.Backend() != "file" {
		t.Fatalf("file mode = %v, %v; want file backend", st, err)
	}

	// Unsupported mode
	if _, err := OpenCredentialStore(CredentialStoreOptions{Mode: "bogus"}); err == nil {
		t.Fatal("expected error for unsupported store mode")
	}

	if runtime.GOOS == "linux" {
		t.Setenv("DBUS_SESSION_BUS_ADDRESS", "")
		// Auto mode without AllowFileFallback must not silently fall back to plaintext file.
		if _, err := OpenCredentialStore(CredentialStoreOptions{Mode: CredentialStoreModeAuto}); !errors.Is(err, ErrKeychainUnavailable) {
			t.Fatalf("auto without DBUS = %v; want ErrKeychainUnavailable", err)
		}
		// Auto mode with explicit AllowFileFallback falls back cleanly.
		st, err := OpenCredentialStore(CredentialStoreOptions{
			Mode:              CredentialStoreModeAuto,
			AllowFileFallback: true,
			FilePath:          filePath,
		})
		if err != nil || st.Backend() != "file" {
			t.Fatalf("auto with fallback = %v, %v; want file backend", st, err)
		}
	}
}
