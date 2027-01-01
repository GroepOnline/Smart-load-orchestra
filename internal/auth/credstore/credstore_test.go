package credstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	DefaultAuthIssuer   = "https://auth.chefgroep.online"
	DefaultAuthResource = "https://orchestra.chefgroep.online"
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

func TestFileCredentialStoreEnforcesMaxBytesOnWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "creds.json")
	store, err := NewFileCredentialStore(path)
	if err != nil {
		t.Fatal(err)
	}
	store.maxBytes = 512

	ctx := context.Background()
	small := &SessionCredentials{
		Issuer:      DefaultAuthIssuer,
		ClientID:    "chef-cli",
		AccessToken: "small-tok",
		ExpiresAt:   time.Date(2026, 6, 1, 13, 0, 0, 0, time.UTC),
	}
	if err := store.Save(ctx, DefaultAuthIssuer, small); err != nil {
		t.Fatalf("Save small failed: %v", err)
	}

	oversized := &SessionCredentials{
		Issuer:      "https://oversized.example.invalid",
		ClientID:    "chef-cli",
		AccessToken: strings.Repeat("x", 600),
		ExpiresAt:   time.Date(2026, 6, 1, 13, 0, 0, 0, time.UTC),
	}
	if err := store.Save(ctx, oversized.Issuer, oversized); err == nil || !strings.Contains(err.Error(), "exceeds maximum size") {
		t.Fatalf("Save oversized err = %v; want exceeds maximum size error", err)
	}

	// Existing session must remain readable and deletable.
	got, err := store.Load(ctx, DefaultAuthIssuer)
	if err != nil || got.AccessToken != "small-tok" {
		t.Fatalf("Load after rejected oversized save = %+v, %v; want small-tok", got, err)
	}
	if err := store.Delete(ctx, DefaultAuthIssuer); err != nil {
		t.Fatalf("Delete after rejected oversized save failed: %v", err)
	}
}

func TestFileCredentialStoreConcurrentSavesPreserveAllIssuers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "creds.json")
	const workers = 16

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			// Separate store instances per goroutine simulate separate processes
			// racing on the same credential file.
			st, err := NewFileCredentialStore(path)
			if err != nil {
				errCh <- err
				return
			}
			issuer := fmt.Sprintf("https://issuer-%02d.example.invalid", idx)
			creds := &SessionCredentials{
				Issuer:      issuer,
				ClientID:    "chef-cli",
				AccessToken: fmt.Sprintf("tok-%02d", idx),
				ExpiresAt:   time.Date(2026, 6, 1, 13, 0, 0, 0, time.UTC),
			}
			if err := st.Save(context.Background(), issuer, creds); err != nil {
				errCh <- err
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent Save failed: %v", err)
	}

	reader, err := NewFileCredentialStore(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := range workers {
		issuer := fmt.Sprintf("https://issuer-%02d.example.invalid", i)
		got, err := reader.Load(context.Background(), issuer)
		if err != nil {
			t.Fatalf("missing issuer %s after concurrent saves: %v", issuer, err)
		}
		wantTok := fmt.Sprintf("tok-%02d", i)
		if got.AccessToken != wantTok {
			t.Fatalf("issuer %s token = %q; want %q", issuer, got.AccessToken, wantTok)
		}
	}
}

func TestFormatKeychainCmdErrorRedactsSecrets(t *testing.T) {
	errBase := errors.New("exit status 36")
	err := formatKeychainCmdError(
		"macOS keychain save failed",
		errBase,
		"security: SecKeychainItemCreateFromContent: User interaction is not allowed (secret-tok-1)\n",
		"secret-tok-1",
	)
	if !errors.Is(err, errBase) {
		t.Fatalf("formatted error does not wrap errBase: %v", err)
	}
	msg := err.Error()
	if !strings.Contains(msg, "User interaction is not allowed") {
		t.Fatalf("expected stderr detail in %q", msg)
	}
	if strings.Contains(msg, "secret-tok-1") {
		t.Fatalf("secret leaked in formatted error: %q", msg)
	}

	plain := formatKeychainCmdError("macOS keychain save failed", errBase, "   ")
	if plain.Error() != "auth: macOS keychain save failed: exit status 36" {
		t.Fatalf("plain formatted error = %q", plain.Error())
	}
}

func TestAcquireExclusiveFileLockSerializesAndPreservesAgedLock(t *testing.T) {
	lockPath := filepath.Join(t.TempDir(), "creds.lock.excl")

	// Acquire lock and confirm a second caller respects context cancellation.
	unlock, err := acquireExclusiveFileLock(context.Background(), lockPath)
	if err != nil {
		t.Fatalf("acquireExclusiveFileLock failed: %v", err)
	}
	cancelCtx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	if _, err := acquireExclusiveFileLock(cancelCtx, lockPath); !errors.Is(err, context.DeadlineExceeded) {
		unlock()
		t.Fatalf("expected DeadlineExceeded while lock held, got %v", err)
	}
	unlock()

	// Concurrent callers must serialize without overlapping critical sections.
	var inCritical int
	var maxOverlap int
	var mu sync.Mutex
	var wg sync.WaitGroup
	const workers = 8
	errCh := make(chan error, workers)
	for range workers {
		wg.Go(func() {
			rel, err := acquireExclusiveFileLock(context.Background(), lockPath)
			if err != nil {
				errCh <- err
				return
			}
			mu.Lock()
			inCritical++
			if inCritical > maxOverlap {
				maxOverlap = inCritical
			}
			mu.Unlock()
			time.Sleep(2 * time.Millisecond)
			mu.Lock()
			inCritical--
			mu.Unlock()
			rel()
		})
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent acquireExclusiveFileLock failed: %v", err)
	}
	if maxOverlap != 1 {
		t.Fatalf("maxOverlap = %d; want 1", maxOverlap)
	}

	// An aged lockfile held by a slow/paused writer must NOT be removed solely by age.
	relAged, err := acquireExclusiveFileLock(context.Background(), lockPath)
	if err != nil {
		t.Fatalf("acquireExclusiveFileLock failed: %v", err)
	}
	agedTime := time.Now().Add(-2 * time.Minute)
	if err := os.Chtimes(lockPath, agedTime, agedTime); err != nil {
		relAged()
		t.Fatal(err)
	}
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer waitCancel()
	if _, err := acquireExclusiveFileLock(waitCtx, lockPath); !errors.Is(err, context.DeadlineExceeded) {
		relAged()
		t.Fatalf("expected competing caller to wait on aged live lock, got %v", err)
	}
	if _, err := os.Lstat(lockPath); err != nil {
		relAged()
		t.Fatalf("aged live lockfile should still exist while held: %v", err)
	}
	relAged()

	// Once released by the holder, the next caller acquires immediately.
	relNext, err := acquireExclusiveFileLock(context.Background(), lockPath)
	if err != nil {
		t.Fatalf("acquireExclusiveFileLock after release failed: %v", err)
	}
	relNext()
}
