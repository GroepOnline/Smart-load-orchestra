//go:build darwin

package credstore

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestMacOSKeychainStoreSaveIncludesRedactedStderr(t *testing.T) {
	scriptPath := filepath.Join(t.TempDir(), "fake-security")
	script := "#!/bin/sh\necho 'security: User interaction is not allowed for secret-access-tok' >&2\nexit 36\n"
	if err := os.WriteFile(scriptPath, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	store := &macOSKeychainStore{
		service: defaultKeychainService,
		binPath: scriptPath,
	}
	err := store.Save(context.Background(), DefaultAuthIssuer, &SessionCredentials{
		Issuer:       DefaultAuthIssuer,
		ClientID:     "chef-cli",
		AccessToken:  "secret-access-tok",
		RefreshToken: "secret-refresh-tok",
		ExpiresAt:    time.Date(2026, 6, 1, 13, 0, 0, 0, time.UTC),
	})
	if err == nil {
		t.Fatal("expected Save to fail")
	}
	msg := err.Error()
	if !strings.Contains(msg, "User interaction is not allowed") {
		t.Fatalf("expected stderr reason in error, got %q", msg)
	}
	if strings.Contains(msg, "secret-access-tok") {
		t.Fatalf("access token leaked in error: %q", msg)
	}
}
