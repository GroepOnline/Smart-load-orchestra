package inbound_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"net/http"
	"strconv"
	"testing"
	"time"

	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook/inbound"
)

func hmacHex(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func stdWebhookHeaders(t *testing.T, secret, msgID string, ts time.Time, body []byte) http.Header {
	t.Helper()
	signer, err := webhook.NewSigner([]string{secret})
	if err != nil {
		t.Fatal(err)
	}
	sig, err := signer.Sign(msgID, ts, body)
	if err != nil {
		t.Fatal(err)
	}
	hdr := make(http.Header)
	hdr.Set(standardwebhooks.HeaderWebhookID, msgID)
	hdr.Set(standardwebhooks.HeaderWebhookTimestamp, strconv.FormatInt(ts.Unix(), 10))
	hdr.Set(standardwebhooks.HeaderWebhookSignature, sig)
	return hdr
}

func TestVerifyRequestSignatureAllSchemes(t *testing.T) {
	t.Parallel()
	now := time.Date(2027, 1, 1, 15, 0, 0, 0, time.UTC)
	secPrimary := "whsec_" + base64.StdEncoding.EncodeToString([]byte("primary-signing-secret-32-bytes!"))
	secSecondary := "whsec_" + base64.StdEncoding.EncodeToString([]byte("secondary-rotation-secret-bytes!"))
	body := []byte(`{"action":"create","type":"Issue","webhookTimestamp":1798815600000}`)

	t.Run("standard webhooks v1 primary and dual-secret rotation", func(t *testing.T) {
		t.Parallel()
		hdr := stdWebhookHeaders(t, secSecondary, "msg_rot_1", now, body)
		if err := inbound.VerifyRequestSignature(domain.WebhookSignatureStandardWebhooks, []string{secPrimary, secSecondary}, body, hdr, now, 5*time.Minute); err != nil {
			t.Fatalf("expected rotation secret to verify: %v", err)
		}
		if err := inbound.VerifyRequestSignature(domain.WebhookSignatureStandardWebhooks, []string{secPrimary}, body, hdr, now, 5*time.Minute); err == nil {
			t.Fatal("expected failure when only wrong secret is configured")
		}
	})

	t.Run("standard webhooks expired timestamp fails", func(t *testing.T) {
		t.Parallel()
		old := now.Add(-10 * time.Minute)
		hdr := stdWebhookHeaders(t, secPrimary, "msg_old", old, body)
		if err := inbound.VerifyRequestSignature(domain.WebhookSignatureStandardWebhooks, []string{secPrimary}, body, hdr, now, 5*time.Minute); err == nil {
			t.Fatal("expected replay error for expired timestamp")
		}
	})

	t.Run("linear hmac-sha256 with replay tolerance", func(t *testing.T) {
		t.Parallel()
		hdr := make(http.Header)
		hdr.Set(inbound.HeaderLinearSignature, hmacHex(secPrimary, body))
		if err := inbound.VerifyRequestSignature(domain.WebhookSignatureLinear, []string{secPrimary}, body, hdr, now, 5*time.Minute); err != nil {
			t.Fatalf("linear verify failed: %v", err)
		}
		staleBody := []byte(`{"action":"create","webhookTimestamp":1700000000000}`)
		hdr.Set(inbound.HeaderLinearSignature, hmacHex(secPrimary, staleBody))
		if err := inbound.VerifyRequestSignature(domain.WebhookSignatureLinear, []string{secPrimary}, staleBody, hdr, now, 5*time.Minute); err == nil {
			t.Fatal("expected replay error for stale Linear webhookTimestamp")
		}
	})

	t.Run("github hmac-sha256", func(t *testing.T) {
		t.Parallel()
		hdr := make(http.Header)
		hdr.Set(inbound.HeaderGitHubSignature256, "sha256="+hmacHex(secSecondary, body))
		if err := inbound.VerifyRequestSignature(domain.WebhookSignatureGitHub, []string{secPrimary, secSecondary}, body, hdr, now, 0); err != nil {
			t.Fatalf("github verify failed: %v", err)
		}
		hdr.Set(inbound.HeaderGitHubSignature256, "sha256=deadbeef")
		if err := inbound.VerifyRequestSignature(domain.WebhookSignatureGitHub, []string{secPrimary, secSecondary}, body, hdr, now, 0); err == nil {
			t.Fatal("expected tampered github signature to fail")
		}
	})

	t.Run("composio webhook-signature and raw v1 fallback", func(t *testing.T) {
		t.Parallel()
		hdr := stdWebhookHeaders(t, secPrimary, "comp_1", now, body)
		if err := inbound.VerifyRequestSignature(domain.WebhookSignatureComposio, []string{secPrimary}, body, hdr, now, 5*time.Minute); err != nil {
			t.Fatalf("composio standard webhooks verify failed: %v", err)
		}
		mac := hmac.New(sha256.New, []byte(secPrimary))
		_, _ = mac.Write(body)
		rawHdr := make(http.Header)
		rawHdr.Set(standardwebhooks.HeaderWebhookSignature, "v1,"+base64.StdEncoding.EncodeToString(mac.Sum(nil)))
		rawHdr.Set(standardwebhooks.HeaderWebhookTimestamp, strconv.FormatInt(now.Unix(), 10))
		if err := inbound.VerifyRequestSignature(domain.WebhookSignatureComposio, []string{secPrimary}, body, rawHdr, now, 5*time.Minute); err != nil {
			t.Fatalf("composio raw v1 verify failed: %v", err)
		}
	})

	t.Run("bearer token scheme", func(t *testing.T) {
		t.Parallel()
		hdr := make(http.Header)
		hdr.Set("Authorization", "Bearer "+secPrimary)
		if err := inbound.VerifyRequestSignature(domain.WebhookSignatureBearer, []string{secPrimary}, body, hdr, now, 0); err != nil {
			t.Fatalf("bearer verify failed: %v", err)
		}
		hdr.Set("Authorization", "Bearer wrong-token")
		if err := inbound.VerifyRequestSignature(domain.WebhookSignatureBearer, []string{secPrimary}, body, hdr, now, 0); err == nil {
			t.Fatal("expected wrong bearer token to fail")
		}
	})

	t.Run("fail closed on empty secrets or unsupported scheme", func(t *testing.T) {
		t.Parallel()
		if err := inbound.VerifyRequestSignature(domain.WebhookSignatureGitHub, nil, body, make(http.Header), now, 0); err == nil {
			t.Fatal("expected failure for empty secrets")
		}
		if err := inbound.VerifyRequestSignature("invalid-scheme", []string{secPrimary}, body, make(http.Header), now, 0); err == nil {
			t.Fatal("expected failure for unsupported scheme")
		}
	})
}

func TestDeriveInboundDeliveryID(t *testing.T) {
	t.Parallel()
	body := []byte(`{"hello":"world"}`)
	hdr := make(http.Header)
	hdr.Set(inbound.HeaderGitHubDelivery, "gh-deliv-123")
	if got := inbound.DeriveInboundDeliveryID(hdr, body); got != "gh-deliv-123" {
		t.Fatalf("got %q, want gh-deliv-123", got)
	}

	hdr = make(http.Header)
	hdr.Set(standardwebhooks.HeaderWebhookID, "wh-id-456")
	if got := inbound.DeriveInboundDeliveryID(hdr, body); got != "wh-id-456" {
		t.Fatalf("got %q, want wh-id-456", got)
	}

	hdr = make(http.Header)
	hdr.Set(inbound.HeaderLinearDelivery, "lin-deliv-789")
	if got := inbound.DeriveInboundDeliveryID(hdr, body); got != "lin-deliv-789" {
		t.Fatalf("got %q, want lin-deliv-789", got)
	}

	d1 := inbound.DeriveInboundDeliveryID(make(http.Header), body)
	d2 := inbound.DeriveInboundDeliveryID(make(http.Header), body)
	if d1 == "" || d1 != d2 {
		t.Fatalf("expected deterministic sha256 fallback, got %q vs %q", d1, d2)
	}
}
