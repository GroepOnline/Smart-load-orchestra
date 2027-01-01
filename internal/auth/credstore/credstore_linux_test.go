//go:build linux

package credstore

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLinuxSecretServiceStoreMockedRunner(t *testing.T) {
	stored := map[string][]byte{}
	store := &linuxSecretServiceStore{
		service: defaultKeychainService,
		binPath: "/usr/bin/secret-tool",
		run: func(_ context.Context, _ string, args []string, stdin []byte) ([]byte, []byte, int, error) {
			if len(args) == 0 {
				return nil, []byte("no args"), 1, errors.New("exit status 1")
			}
			account := args[len(args)-1]
			switch args[0] {
			case "store":
				stored[account] = append([]byte(nil), stdin...)
				return nil, nil, 0, nil
			case "lookup":
				val, ok := stored[account]
				if !ok {
					return nil, nil, 1, errors.New("exit status 1")
				}
				return val, nil, 0, nil
			case "clear":
				delete(stored, account)
				return nil, nil, 0, nil
			default:
				return nil, []byte("dbus cannot autolaunch"), 1, errors.New("exit status 1")
			}
		},
	}

	if store.Backend() != "linux-secret-service" {
		t.Fatalf("Backend() = %q", store.Backend())
	}

	ctx := context.Background()
	if _, err := store.Load(ctx, DefaultAuthIssuer); !errors.Is(err, ErrCredentialsNotFound) {
		t.Fatalf("Load missing = %v; want ErrCredentialsNotFound", err)
	}

	creds := &SessionCredentials{
		Issuer:       DefaultAuthIssuer,
		ClientID:     "chef-cli",
		AccessToken:  "kc-access",
		RefreshToken: "kc-refresh",
		ExpiresAt:    time.Date(2026, 6, 1, 13, 0, 0, 0, time.UTC),
	}
	if err := store.Save(ctx, DefaultAuthIssuer, creds); err != nil {
		t.Fatalf("Save failed: %v", err)
	}
	raw, ok := stored[DefaultAuthIssuer]
	if !ok {
		t.Fatal("expected payload stored under normalized issuer key")
	}
	var decoded SessionCredentials
	if err := json.Unmarshal(raw, &decoded); err != nil || decoded.AccessToken != "kc-access" {
		t.Fatalf("unexpected stored payload: %s (%v)", raw, err)
	}

	loaded, err := store.Load(ctx, DefaultAuthIssuer)
	if err != nil || loaded.AccessToken != "kc-access" || loaded.RefreshToken != "kc-refresh" {
		t.Fatalf("Load = %+v, %v", loaded, err)
	}

	if err := store.Delete(ctx, DefaultAuthIssuer); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	if err := store.Delete(ctx, DefaultAuthIssuer); !errors.Is(err, ErrCredentialsNotFound) {
		t.Fatalf("second Delete = %v; want ErrCredentialsNotFound", err)
	}

	if err := classifyLinuxSecretErr([]byte("Cannot autolaunch D-Bus without X11"), errors.New("exit 1")); !errors.Is(err, ErrKeychainUnavailable) {
		t.Fatalf("classifyLinuxSecretErr = %v; want ErrKeychainUnavailable", err)
	}

	var lb limitedBuffer
	lb.limit = 5
	_, _ = lb.Write([]byte("1234"))
	_, _ = lb.Write([]byte("5678"))
	_, _ = lb.Write([]byte("90"))
	if !lb.overflow || string(lb.Bytes()) != "12345" {
		t.Fatalf("limitedBuffer overflow=%v bytes=%q", lb.overflow, string(lb.Bytes()))
	}
}

func TestNewOSKeychainStoreLinux(t *testing.T) {
	t.Setenv("DBUS_SESSION_BUS_ADDRESS", "")
	if _, err := newOSKeychainStore(defaultKeychainService); !errors.Is(err, ErrKeychainUnavailable) {
		t.Fatalf("missing DBUS = %v; want ErrKeychainUnavailable", err)
	}

	t.Setenv("DBUS_SESSION_BUS_ADDRESS", "unix:path=/tmp/fake-dbus")
	t.Setenv("PATH", t.TempDir())
	if _, err := newOSKeychainStore(defaultKeychainService); !errors.Is(err, ErrKeychainUnavailable) {
		t.Fatalf("missing secret-tool = %v; want ErrKeychainUnavailable", err)
	}
	if _, err := OpenCredentialStore(CredentialStoreOptions{Mode: CredentialStoreModeAuto}); !errors.Is(err, ErrKeychainUnavailable) {
		t.Fatalf("OpenCredentialStore auto without fallback = %v; want ErrKeychainUnavailable", err)
	}

	binDir := t.TempDir()
	fakeTool := filepath.Join(binDir, "secret-tool")
	if err := os.WriteFile(fakeTool, []byte("#!/bin/sh\nexit 0\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir)
	store, err := OpenCredentialStore(CredentialStoreOptions{Mode: CredentialStoreModeKeychain})
	if err != nil || store == nil || store.Backend() != "linux-secret-service" {
		t.Fatalf("OpenCredentialStore keychain = (%v, %v); want linux-secret-service", store, err)
	}
	autoStore, err := OpenCredentialStore(CredentialStoreOptions{Mode: CredentialStoreModeAuto})
	if err != nil || autoStore == nil || autoStore.Backend() != "linux-secret-service" {
		t.Fatalf("OpenCredentialStore auto = (%v, %v); want linux-secret-service", autoStore, err)
	}
}

func TestLinuxSecretServiceStoreErrorPaths(t *testing.T) {
	ctx := t.Context()
	errBoom := errors.New("exit status 1")
	validCreds := &SessionCredentials{
		Issuer:      DefaultAuthIssuer,
		ClientID:    "chef-cli",
		AccessToken: "tok",
		ExpiresAt:   time.Date(2026, 6, 1, 13, 0, 0, 0, time.UTC),
	}

	emptyStore := &linuxSecretServiceStore{
		service: defaultKeychainService,
		binPath: "/usr/bin/secret-tool",
		run: func(_ context.Context, _ string, _ []string, _ []byte) ([]byte, []byte, int, error) {
			return []byte("   "), nil, 0, nil
		},
	}
	if _, err := emptyStore.Load(ctx, DefaultAuthIssuer); !errors.Is(err, ErrCredentialsNotFound) {
		t.Fatalf("Load empty stdout = %v; want ErrCredentialsNotFound", err)
	}
	if _, err := emptyStore.Load(ctx, "   "); err == nil {
		t.Fatal("expected error for blank Load key")
	}
	if err := emptyStore.Save(ctx, "   ", validCreds); err == nil {
		t.Fatal("expected error for blank Save key")
	}
	if err := emptyStore.Save(ctx, DefaultAuthIssuer, nil); err == nil {
		t.Fatal("expected error for nil Save creds")
	}
	if err := emptyStore.Delete(ctx, "   "); err == nil {
		t.Fatal("expected error for blank Delete key")
	}

	failStore := &linuxSecretServiceStore{
		service: defaultKeychainService,
		binPath: "/usr/bin/secret-tool",
		run: func(_ context.Context, _ string, args []string, _ []byte) ([]byte, []byte, int, error) {
			if len(args) > 0 && args[0] == "lookup" {
				raw, _ := encodeSessionPayload(validCreds)
				return raw, nil, 0, nil
			}
			return nil, []byte("secret service locked"), 1, errBoom
		},
	}
	if err := failStore.Save(ctx, DefaultAuthIssuer, validCreds); !errors.Is(err, ErrKeychainUnavailable) {
		t.Fatalf("Save error = %v; want ErrKeychainUnavailable", err)
	}
	if err := failStore.Delete(ctx, DefaultAuthIssuer); !errors.Is(err, ErrKeychainUnavailable) {
		t.Fatalf("Delete clear error = %v; want ErrKeychainUnavailable", err)
	}

	lookupFailStore := &linuxSecretServiceStore{
		service: defaultKeychainService,
		binPath: "/usr/bin/secret-tool",
		run: func(_ context.Context, _ string, _ []string, _ []byte) ([]byte, []byte, int, error) {
			return nil, []byte("unexpected failure"), 2, errBoom
		},
	}
	if _, err := lookupFailStore.Load(ctx, DefaultAuthIssuer); err == nil || errors.Is(err, ErrCredentialsNotFound) {
		t.Fatalf("Load command error = %v; want non-not-found error", err)
	}
}
