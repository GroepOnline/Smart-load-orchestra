package credstore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func TestOpenExistingFileCredentialStore(t *testing.T) {
	dir := t.TempDir()
	credPath := filepath.Join(dir, "creds.json")

	// Missing file returns (nil, false, nil) without creating it.
	store, found, err := OpenExistingFileCredentialStore(credPath)
	if err != nil || found || store != nil {
		t.Fatalf("missing file = (%v, %t, %v); want (nil, false, nil)", store, found, err)
	}
	if _, statErr := os.Stat(credPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("missing check created file: %v", statErr)
	}

	// Create and save a valid file, then open existing.
	created, err := NewFileCredentialStore(credPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := created.Save(t.Context(), DefaultAuthIssuer, &SessionCredentials{
		Issuer:      DefaultAuthIssuer,
		ClientID:    "chef-cli",
		AccessToken: "tok-1",
		ExpiresAt:   time.Now().Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	existing, found, err := OpenExistingFileCredentialStore(credPath)
	if err != nil || !found || existing == nil {
		t.Fatalf("existing file = (%v, %t, %v); want (non-nil, true, nil)", existing, found, err)
	}

	// Directory path is rejected as non-regular.
	if _, found, err := OpenExistingFileCredentialStore(dir); err == nil || !found {
		t.Fatalf("directory = (found=%t, err=%v); want (true, error)", found, err)
	}

	// Symlink file is rejected.
	if runtime.GOOS != "windows" {
		linkPath := filepath.Join(dir, "creds-link.json")
		if err := os.Symlink(credPath, linkPath); err != nil {
			t.Fatal(err)
		}
		if _, found, err := OpenExistingFileCredentialStore(linkPath); err == nil || !found {
			t.Fatalf("symlink file = (found=%t, err=%v); want (true, error)", found, err)
		}

		// Symlink parent directory is rejected.
		realSub := filepath.Join(dir, "real-sub")
		if err := os.MkdirAll(realSub, 0o700); err != nil {
			t.Fatal(err)
		}
		linkSub := filepath.Join(dir, "link-sub")
		if err := os.Symlink(realSub, linkSub); err != nil {
			t.Fatal(err)
		}
		if _, found, err := OpenExistingFileCredentialStore(filepath.Join(linkSub, "creds.json")); err == nil || !found {
			t.Fatalf("symlink dir = (found=%t, err=%v); want (true, error)", found, err)
		}
	}

	// Non-directory intermediate path returns not found.
	if _, found, err := OpenExistingFileCredentialStore(filepath.Join(credPath, "child.json")); err != nil || found {
		t.Fatalf("file-as-dir = (found=%t, err=%v); want (false, nil)", found, err)
	}
}

func TestSessionCredentialsValidateErrors(t *testing.T) {
	var nilCreds *SessionCredentials
	if err := nilCreds.Validate(); err == nil {
		t.Fatal("expected error for nil SessionCredentials")
	}
	for _, tc := range []struct {
		name  string
		creds SessionCredentials
	}{
		{"missing issuer", SessionCredentials{ClientID: "c", AccessToken: "t"}},
		{"missing client", SessionCredentials{Issuer: "https://a", AccessToken: "t"}},
		{"missing access token", SessionCredentials{Issuer: "https://a", ClientID: "c"}},
		{"control char in token", SessionCredentials{Issuer: "https://a", ClientID: "c", AccessToken: "bad\ntok"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.creds.Validate(); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestFileCredentialStoreErrorsAndDefaults(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv(EnvAuthCredentialFile, "")

	defaultStore, err := NewFileCredentialStore("")
	if err != nil {
		t.Fatalf("NewFileCredentialStore default: %v", err)
	}
	if defaultStore.Path() == "" {
		t.Fatal("expected non-empty default path")
	}

	// Canceled context fails Load/Save/Delete.
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := defaultStore.Load(canceled, DefaultAuthIssuer); err == nil {
		t.Fatal("expected error on canceled Load")
	}
	if err := defaultStore.Save(canceled, DefaultAuthIssuer, &SessionCredentials{
		Issuer: DefaultAuthIssuer, ClientID: "c", AccessToken: "t",
	}); err == nil {
		t.Fatal("expected error on canceled Save")
	}
	if err := defaultStore.Delete(canceled, DefaultAuthIssuer); err == nil {
		t.Fatal("expected error on canceled Delete")
	}

	// Empty/control-char key fails Load/Save/Delete.
	if _, err := defaultStore.Load(t.Context(), "   "); err == nil {
		t.Fatal("expected error on empty key Load")
	}
	if err := defaultStore.Save(t.Context(), "   ", &SessionCredentials{
		Issuer: DefaultAuthIssuer, ClientID: "c", AccessToken: "t",
	}); err == nil {
		t.Fatal("expected error on empty key Save")
	}
	if err := defaultStore.Delete(t.Context(), "   "); err == nil {
		t.Fatal("expected error on empty key Delete")
	}
	if _, err := decodeSessionPayload([]byte("{not-json")); err == nil {
		t.Fatal("expected error on invalid JSON payload")
	}
	if _, err := encodeSessionPayload(nil); err == nil {
		t.Fatal("expected error on nil session payload")
	}
	if err := sleepWithContext(canceled, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("sleepWithContext canceled = %v; want context.Canceled", err)
	}
	if err := sleepWithContext(t.Context(), time.Millisecond); err != nil {
		t.Fatalf("sleepWithContext completed = %v; want nil", err)
	}
	if _, err := OpenCredentialStore(CredentialStoreOptions{Mode: "bogus"}); err == nil {
		t.Fatal("expected error for unknown credential store mode")
	}
	if _, err := OpenCredentialStore(CredentialStoreOptions{Mode: CredentialStoreModeFile, FilePath: filepath.Join(t.TempDir(), "c.json")}); err != nil {
		t.Fatalf("OpenCredentialStore file mode = %v; want nil", err)
	}

	// Corrupt JSON bundle file fails Load.
	corruptPath := filepath.Join(t.TempDir(), "corrupt.json")
	if err := os.WriteFile(corruptPath, []byte("{corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	corruptStore, err := NewFileCredentialStore(corruptPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := corruptStore.Load(t.Context(), DefaultAuthIssuer); err == nil {
		t.Fatal("expected error loading corrupt bundle")
	}

	// Oversized bundle file fails Load.
	bigPath := filepath.Join(t.TempDir(), "big.json")
	if err := os.WriteFile(bigPath, make([]byte, defaultCredentialFileBytes+10), 0o600); err != nil {
		t.Fatal(err)
	}
	bigStore, err := NewFileCredentialStore(bigPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bigStore.Load(t.Context(), DefaultAuthIssuer); err == nil {
		t.Fatal("expected error loading oversized bundle")
	}
}

func TestLinuxKeychainCommandAndHelpers(t *testing.T) {
	if runtime.GOOS != "linux" {
		return
	}
	stdout, stderr, code, err := runKeychainCommand(t.Context(), "/bin/sh", []string{"-c", "cat"}, []byte("hello"))
	if err != nil || code != 0 || string(stdout) != "hello" || len(stderr) != 0 {
		t.Fatalf("runKeychainCommand echo = (%q, %q, %d, %v)", stdout, stderr, code, err)
	}
	_, stderr, code, err = runKeychainCommand(t.Context(), "/bin/sh", []string{"-c", "echo boom >&2; exit 7"}, nil)
	if err == nil || code != 7 || string(stderr) != "boom\n" {
		t.Fatalf("runKeychainCommand fail = (%q, %d, %v)", stderr, code, err)
	}
	if _, _, _, err := runKeychainCommand(t.Context(), "/bin/sh", []string{"-c", "dd if=/dev/zero bs=1024 count=70 2>/dev/null"}, nil); err == nil {
		t.Fatal("expected overflow error from runKeychainCommand")
	}
	if got := firstTrimmed("  ", ""); got != "" {
		t.Fatalf("firstTrimmed empty = %q; want empty", got)
	}
	if err := classifyLinuxSecretErr([]byte("generic failure"), errors.New("exit 1")); errors.Is(err, ErrKeychainUnavailable) {
		t.Fatalf("expected non-keychain-unavailable error, got %v", err)
	}
}
