package inbound

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strings"
	"testing"
)

func FuzzCanonicalEventTypeParity(f *testing.F) {
	f.Add("github", "github.push")
	f.Add("GitHub", "Pull_Request")
	f.Add("", "issue.created")
	f.Add("linear", "")
	f.Add("  Spoor  ", "  SPOOR.Alert  ")

	f.Fuzz(func(t *testing.T, source, eventType string) {
		got := CanonicalEventType(source, eventType)
		src := strings.ToLower(strings.TrimSpace(source))
		typ := strings.ToLower(strings.TrimSpace(eventType))
		want := typ
		if src != "" && typ != "" && !strings.HasPrefix(typ, src+".") {
			want = src + "." + typ
		}
		if got != want {
			t.Fatalf("CanonicalEventType(%q, %q) = %q; want %q", source, eventType, got, want)
		}
	})
}

func FuzzVerifyGitHubSignatureParity(f *testing.F) {
	f.Add([]byte(`{"action":"opened"}`), "k1")
	f.Add([]byte{}, "k2")

	f.Fuzz(func(t *testing.T, body []byte, seed string) {
		if seed == "" {
			return
		}
		secret := strings.Join([]string{"fuzz", "gh", seed}, "_")
		mac := hmac.New(sha256.New, []byte(secret))
		_, _ = mac.Write(body)
		h := http.Header{}
		h.Set(HeaderGitHubSignature256, "sha256="+hex.EncodeToString(mac.Sum(nil)))
		if err := verifyGitHubSignature([]string{secret}, body, h); err != nil {
			t.Fatalf("valid GitHub signature rejected: %v", err)
		}
	})
}
