// Package credstore persists interactive OAuth 2.1 session credentials using
// OS keychains (macOS Keychain, Linux Secret Service, Windows Credential
// Manager) or an explicit opt-in 0600 file store for headless hosts.
package credstore

import (
	"context"
	"strings"
	"time"
)

func firstTrimmed(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
