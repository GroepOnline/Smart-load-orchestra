package inbound

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"net/http"
	"strconv"
	"testing"
	"time"

	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

func testWhsecSecret(raw string) string {
	return "whsec_" + base64.StdEncoding.EncodeToString([]byte(raw))
}

func hmacSHA256Hex(secret string, payload []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil))
}

func signStandardWebhookHeaders(t *testing.T, secret, msgID string, body []byte, now time.Time) http.Header {
	t.Helper()
	signer, err := webhook.NewSigner([]string{secret})
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	sig, err := signer.Sign(msgID, now, body)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	hdr := http.Header{}
	hdr.Set(standardwebhooks.HeaderWebhookID, msgID)
	hdr.Set(standardwebhooks.HeaderWebhookTimestamp, strconv.FormatInt(now.Unix(), 10))
	hdr.Set(standardwebhooks.HeaderWebhookSignature, sig)
	return hdr
}

func TestVerifySourceRequest_StandardWebhooksAndChefGroepStatus(t *testing.T) {
	t.Parallel()
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	secOld := testWhsecSecret("old-standard-webhook-secret-key-01")
	secNew := testWhsecSecret("new-standard-webhook-secret-key-02")
	body := []byte(`{"source":"chefgroep_status","type":"incident.created"}`)

	hdrOld := signStandardWebhookHeaders(t, secOld, "msg_1", body, now)
	hdrNew := signStandardWebhookHeaders(t, secNew, "msg_2", body, now)

	for _, scheme := range []domain.WebhookSignatureScheme{
		domain.WebhookSignatureStandardWebhooks,
		domain.WebhookSignatureChefGroepStatus,
	} {
		if err := VerifySourceRequest(scheme, []string{secOld, secNew}, body, hdrOld, now, 5*time.Minute); err != nil {
			t.Fatalf("%s old secret during dual rotation failed: %v", scheme, err)
		}
		if err := VerifySourceRequest(scheme, []string{secOld, secNew}, body, hdrNew, now, 5*time.Minute); err != nil {
			t.Fatalf("%s new secret during dual rotation failed: %v", scheme, err)
		}
		if err := VerifySourceRequest(scheme, []string{secNew}, body, hdrOld, now, 5*time.Minute); err == nil {
			t.Fatalf("%s accepted removed old secret", scheme)
		}
		if err := VerifySourceRequest(scheme, []string{secNew}, []byte(`{"tampered":true}`), hdrNew, now, 5*time.Minute); err == nil {
			t.Fatalf("%s accepted tampered body", scheme)
		}
		if err := VerifySourceRequest(scheme, []string{secNew}, body, hdrNew, now.Add(10*time.Minute), 5*time.Minute); err == nil {
			t.Fatalf("%s accepted expired timestamp", scheme)
		}
	}
}

func TestVerifySourceRequest_Linear(t *testing.T) {
	t.Parallel()
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	secOld := "lin_wh_old_secret"
	secNew := "lin_wh_new_secret"
	body := []byte(fmt.Sprintf(`{"action":"create","type":"Issue","webhookTimestamp":%d}`, now.UnixMilli()))

	hdrOld := http.Header{HeaderLinearSignature: []string{hmacSHA256Hex(secOld, body)}}
	hdrNew := http.Header{HeaderLinearSignature: []string{hmacSHA256Hex(secNew, body)}}

	if err := VerifySourceRequest(domain.WebhookSignatureLinear, []string{secOld, secNew}, body, hdrOld, now, 5*time.Minute); err != nil {
		t.Fatalf("linear old secret failed: %v", err)
	}
	if err := VerifySourceRequest(domain.WebhookSignatureLinear, []string{secOld, secNew}, body, hdrNew, now, 5*time.Minute); err != nil {
		t.Fatalf("linear new secret failed: %v", err)
	}
	if err := VerifySourceRequest(domain.WebhookSignatureLinear, []string{secNew}, body, hdrOld, now, 5*time.Minute); err == nil {
		t.Fatal("linear accepted removed secret")
	}
	if err := VerifySourceRequest(domain.WebhookSignatureLinear, []string{secNew}, body, http.Header{}, now, 5*time.Minute); err == nil {
		t.Fatal("linear accepted missing signature header")
	}
	if err := VerifySourceRequest(domain.WebhookSignatureLinear, []string{secNew}, body, http.Header{HeaderLinearSignature: []string{"not-hex"}}, now, 5*time.Minute); err == nil {
		t.Fatal("linear accepted malformed hex signature")
	}
	staleBody := []byte(fmt.Sprintf(`{"action":"create","type":"Issue","webhookTimestamp":%d}`, now.Add(-10*time.Minute).UnixMilli()))
	staleHdr := http.Header{HeaderLinearSignature: []string{hmacSHA256Hex(secNew, staleBody)}}
	if err := VerifySourceRequest(domain.WebhookSignatureLinear, []string{secNew}, staleBody, staleHdr, now, 5*time.Minute); err == nil {
		t.Fatal("linear accepted stale webhookTimestamp")
	}
	futureBody := []byte(fmt.Sprintf(`{"action":"create","type":"Issue","webhookTimestamp":%d}`, now.Add(10*time.Minute).UnixMilli()))
	futureHdr := http.Header{HeaderLinearSignature: []string{hmacSHA256Hex(secNew, futureBody)}}
	if err := VerifySourceRequest(domain.WebhookSignatureLinear, []string{secNew}, futureBody, futureHdr, now, 5*time.Minute); err == nil {
		t.Fatal("linear accepted far-future webhookTimestamp")
	}
}

func TestVerifySourceRequest_GitHub(t *testing.T) {
	t.Parallel()
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	secOld := "gh_secret_old"
	secNew := "gh_secret_new"
	body := []byte(`{"action":"opened","repository":{"full_name":"GroepOnline/Smart-load-orchestra"}}`)

	hdrOld := http.Header{HeaderGitHubSignature256: []string{"sha256=" + hmacSHA256Hex(secOld, body)}}
	hdrNew := http.Header{HeaderGitHubSignature256: []string{"sha256=" + hmacSHA256Hex(secNew, body)}}

	if err := VerifySourceRequest(domain.WebhookSignatureGitHub, []string{secOld, secNew}, body, hdrOld, now, 0); err != nil {
		t.Fatalf("github old secret failed: %v", err)
	}
	if err := VerifySourceRequest(domain.WebhookSignatureGitHub, []string{secOld, secNew}, body, hdrNew, now, 0); err != nil {
		t.Fatalf("github new secret failed: %v", err)
	}
	if err := VerifySourceRequest(domain.WebhookSignatureGitHub, []string{secNew}, body, hdrOld, now, 0); err == nil {
		t.Fatal("github accepted removed secret")
	}
	if err := VerifySourceRequest(domain.WebhookSignatureGitHub, []string{secNew}, body, http.Header{HeaderGitHubSignature256: []string{hmacSHA256Hex(secNew, body)}}, now, 0); err == nil {
		t.Fatal("github accepted signature missing sha256= prefix")
	}
}

func TestVerifySourceRequest_Composio(t *testing.T) {
	t.Parallel()
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	body := []byte(`{"type":"GITHUB_COMMIT_EVENT","data":{"repo":"org/repo"}}`)
	tsStr := strconv.FormatInt(now.Unix(), 10)
	msgID := "msg_comp_1"

	// Raw secret variant
	rawSec := "composio_raw_secret"
	signedContent := fmt.Sprintf("%s.%s.%s", msgID, tsStr, string(body))
	mac := hmac.New(sha256.New, []byte(rawSec))
	_, _ = mac.Write([]byte(signedContent))
	rawSig := "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil))
	hdrRaw := http.Header{}
	hdrRaw.Set(standardwebhooks.HeaderWebhookID, msgID)
	hdrRaw.Set(standardwebhooks.HeaderWebhookTimestamp, tsStr)
	hdrRaw.Set(standardwebhooks.HeaderWebhookSignature, rawSig)
	if err := VerifySourceRequest(domain.WebhookSignatureComposio, []string{rawSec}, body, hdrRaw, now, 5*time.Minute); err != nil {
		t.Fatalf("composio raw secret failed: %v", err)
	}

	// Standard Webhooks whsec_ variant
	whsec := testWhsecSecret("composio-whsec-secret-key-012345")
	hdrWhsec := signStandardWebhookHeaders(t, whsec, "msg_comp_2", body, now)
	if err := VerifySourceRequest(domain.WebhookSignatureComposio, []string{rawSec, whsec}, body, hdrWhsec, now, 5*time.Minute); err != nil {
		t.Fatalf("composio whsec secret failed: %v", err)
	}
	if err := VerifySourceRequest(domain.WebhookSignatureComposio, []string{rawSec}, body, hdrRaw, now.Add(10*time.Minute), 5*time.Minute); err == nil {
		t.Fatal("composio accepted expired timestamp")
	}
}

func TestVerifySourceRequest_BearerAndFailClosed(t *testing.T) {
	t.Parallel()
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	body := []byte(`{"source":"custom","type":"ping"}`)

	hdr := http.Header{"Authorization": []string{"Bearer tok_new"}}
	if err := VerifySourceRequest(domain.WebhookSignatureBearer, []string{"tok_old", "tok_new"}, body, hdr, now, 0); err != nil {
		t.Fatalf("bearer valid token failed: %v", err)
	}
	if err := VerifySourceRequest(domain.WebhookSignatureBearer, []string{"tok_old"}, body, hdr, now, 0); err == nil {
		t.Fatal("bearer accepted mismatched token")
	}
	if err := VerifySourceRequest(domain.WebhookSignatureBearer, []string{"tok_new"}, body, http.Header{}, now, 0); err == nil {
		t.Fatal("bearer accepted missing Authorization header")
	}
	if err := VerifySourceRequest(domain.WebhookSignatureGitHub, nil, body, hdr, now, 0); err == nil {
		t.Fatal("accepted empty secrets")
	}
	if err := VerifySourceRequest("", []string{"tok_new"}, body, hdr, now, 0); err == nil {
		t.Fatal("accepted empty signature scheme")
	}
}

func TestDeriveWebhookDeliveryID(t *testing.T) {
	t.Parallel()
	body := []byte(`{"hello":"world"}`)

	h1 := http.Header{}
	h1.Set(HeaderGitHubDelivery, "gh-uuid-1")
	h1.Set(standardwebhooks.HeaderWebhookID, "msg_1")
	if got := DeriveWebhookDeliveryID("src_1", h1, body); got != "gh-uuid-1" {
		t.Fatalf("github delivery id = %q", got)
	}
	h2 := http.Header{}
	h2.Set(standardwebhooks.HeaderWebhookID, "msg_2")
	if got := DeriveWebhookDeliveryID("src_1", h2, body); got != "msg_2" {
		t.Fatalf("standard webhook id = %q", got)
	}
	h3 := http.Header{}
	h3.Set(HeaderLinearDelivery, "lin-del-3")
	if got := DeriveWebhookDeliveryID("src_1", h3, body); got != "lin-del-3" {
		t.Fatalf("linear delivery id = %q", got)
	}
	fb1 := DeriveWebhookDeliveryID("src_1", http.Header{}, body)
	fb2 := DeriveWebhookDeliveryID("src_1", http.Header{}, body)
	fbOther := DeriveWebhookDeliveryID("src_2", http.Header{}, body)
	if fb1 != fb2 || fb1 == fbOther || fb1 == "" {
		t.Fatalf("fallback delivery id mismatch: fb1=%q fb2=%q other=%q", fb1, fb2, fbOther)
	}
}
