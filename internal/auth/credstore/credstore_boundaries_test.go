package credstore

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFileCredentialStoreFailClosedBoundaries(t *testing.T) {
	const issuer = "https://issuer.example.invalid"
	creds := &SessionCredentials{Issuer: issuer, ClientID: "fixture-client", AccessToken: "fixture-token"}
	t.Run("invalid path and invalid session", func(t *testing.T) {
		if _, err := NewFileCredentialStore("bad\x00path"); err == nil {
			t.Fatal("expected NUL path rejection")
		}
		path := filepath.Join(t.TempDir(), "credentials.json")
		store, err := NewFileCredentialStore(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Save(t.Context(), issuer, nil); err == nil {
			t.Fatal("expected nil credentials rejection")
		}
		invalid := `{"version":1,"sessions":{"https://issuer.example.invalid":{"client_id":"fixture-client","access_token":"fixture-token"}}}`
		if err := os.WriteFile(path, []byte(invalid), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := store.Load(t.Context(), issuer); err == nil || !strings.Contains(err.Error(), "missing issuer") {
			t.Fatalf("Load invalid stored session = %v; want missing issuer", err)
		}
	})
	t.Run("missing session does not erase existing session", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "credentials.json")
		store, err := NewFileCredentialStore(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Save(t.Context(), issuer, creds); err != nil {
			t.Fatal(err)
		}
		if err := store.Delete(t.Context(), "https://absent.example.invalid"); !errors.Is(err, ErrCredentialsNotFound) {
			t.Fatalf("Delete absent session = %v; want ErrCredentialsNotFound", err)
		}
		got, err := store.Load(t.Context(), issuer)
		if err != nil || got == nil || got.AccessToken != creds.AccessToken {
			t.Fatalf("valid session not preserved after absent Delete: %v", err)
		}
	})
	t.Run("absent sessions map", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "credentials.json")
		if err := os.WriteFile(path, []byte(`{"version":1}`), 0o600); err != nil {
			t.Fatal(err)
		}
		store, err := NewFileCredentialStore(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.Load(t.Context(), issuer); !errors.Is(err, ErrCredentialsNotFound) {
			t.Fatalf("Load absent sessions = %v; want ErrCredentialsNotFound", err)
		}
	})
	t.Run("non-directory parent and non-regular lock", func(t *testing.T) {
		parent := filepath.Join(t.TempDir(), "not-a-directory")
		if err := os.WriteFile(parent, []byte("fixture"), 0o600); err != nil {
			t.Fatal(err)
		}
		store, err := NewFileCredentialStore(filepath.Join(parent, "credentials.json"))
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Save(t.Context(), issuer, creds); err == nil || !strings.Contains(err.Error(), "create credential directory") {
			t.Fatalf("Save with non-directory parent = %v", err)
		}
		path := filepath.Join(t.TempDir(), "credentials.json")
		store, err = NewFileCredentialStore(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(path+".lock", 0o700); err != nil {
			t.Fatal(err)
		}
		if err := store.Save(t.Context(), issuer, creds); err == nil || !strings.Contains(err.Error(), "regular non-symlink file") {
			t.Fatalf("Save with non-regular lock = %v", err)
		}
	})
}
