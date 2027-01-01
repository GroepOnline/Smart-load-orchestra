//go:build linux

package credstore

import (
	"context"
	"encoding/json"
	"errors"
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
	if !lb.overflow || string(lb.Bytes()) != "12345" {
		t.Fatalf("limitedBuffer overflow=%v bytes=%q", lb.overflow, string(lb.Bytes()))
	}
}
