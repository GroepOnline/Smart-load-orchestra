package inbound

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func parityInboundSecret(tag string) string {
	return strings.Join([]string{"parity", "inbound", "secret", tag}, "_")
}

func TestVerifySchemesParity(t *testing.T) {
	now := time.Unix(1735700000, 0).UTC()
	body := []byte(`{"action":"update","webhookTimestamp":1735700000000}`)
	secret := parityInboundSecret("multi")
	secrets := []string{parityInboundSecret("other"), secret}

	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	digest := mac.Sum(nil)
	hexSig := hex.EncodeToString(digest)

	// GitHub valid + malformed hex length.
	ghHeader := http.Header{}
	ghHeader.Set(HeaderGitHubSignature256, "sha256="+hexSig)
	if err := VerifyRequestSignature(domain.WebhookSignatureGitHub, secrets, body, ghHeader, now, time.Minute); err != nil {
		t.Fatalf("GitHub verify failed: %v", err)
	}
	ghHeader.Set(HeaderGitHubSignature256, "sha256=abcd")
	if err := VerifyRequestSignature(domain.WebhookSignatureGitHub, secrets, body, ghHeader, now, time.Minute); err == nil {
		t.Fatal("expected GitHub short hex rejection")
	}

	// Linear valid + bad hex.
	linHeader := http.Header{}
	linHeader.Set(HeaderLinearSignature, hexSig)
	if err := VerifyRequestSignature(domain.WebhookSignatureLinear, secrets, body, linHeader, now, time.Minute); err != nil {
		t.Fatalf("Linear verify failed: %v", err)
	}
	linHeader.Set(HeaderLinearSignature, strings.Repeat("z", 64))
	if err := VerifyRequestSignature(domain.WebhookSignatureLinear, secrets, body, linHeader, now, time.Minute); err == nil {
		t.Fatal("expected Linear invalid hex rejection")
	}

	// Composio: all three token formats (v1,<b64>, <hex>, sha256=<hex>) with raw and prefixed payload.
	msgID := "msg_c_1"
	msgTS := strconv.FormatInt(now.Unix(), 10)
	prefixedMAC := hmac.New(sha256.New, []byte(secret))
	_, _ = prefixedMAC.Write([]byte(msgID + "." + msgTS + "."))
	_, _ = prefixedMAC.Write(body)
	pDigest := prefixedMAC.Sum(nil)
	pHex := hex.EncodeToString(pDigest)

	tokens := []string{
		"v1," + base64.StdEncoding.EncodeToString(pDigest),
		pHex,
		"sha256=" + pHex,
		"v1," + base64.StdEncoding.EncodeToString(digest),
	}
	for _, tok := range tokens {
		h := http.Header{}
		h.Set(standardwebhooks.HeaderWebhookID, msgID)
		h.Set(standardwebhooks.HeaderWebhookTimestamp, msgTS)
		h.Set(standardwebhooks.HeaderWebhookSignature, "badtok "+tok)
		if err := VerifyRequestSignature(domain.WebhookSignatureComposio, secrets, body, h, now, time.Minute); err != nil {
			t.Fatalf("Composio verify failed for token %q: %v", tok, err)
		}
	}

	// Bearer token parity.
	bearerTok := parityInboundSecret("bearer")
	bHeader := http.Header{}
	bHeader.Set("Authorization", strings.Join([]string{"Bearer", bearerTok}, " "))
	if err := VerifyRequestSignature(domain.WebhookSignatureBearer, []string{bearerTok}, body, bHeader, now, time.Minute); err != nil {
		t.Fatalf("Bearer verify failed: %v", err)
	}

	// DeriveInboundDeliveryID fallback parity.
	sum := sha256.Sum256(body)
	wantID := "sha256:" + hex.EncodeToString(sum[:])
	if gotID := DeriveInboundDeliveryID(http.Header{}, body); gotID != wantID {
		t.Fatalf("DeriveInboundDeliveryID = %q; want %q", gotID, wantID)
	}
}

func refIsReservedInternalEventNamespace(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	for _, ns := range []string{
		"job", "attempt", "system", "approval", "ilb", "dlq",
		"platform_policy", "registration", "event_trigger", "internal",
	} {
		if lower == ns || strings.HasPrefix(lower, ns+".") {
			return true
		}
	}
	return false
}

func TestNormalizeHelpersParity(t *testing.T) {
	doc := map[string]any{
		"a": map[string]any{
			"b": "val",
			"n": float64(42.5),
			"t": true,
			"f": false,
		},
	}
	if v, ok := lookupJSONPathScalar(doc, "a.b"); !ok || v != "val" {
		t.Fatalf("lookup a.b = (%q, %v)", v, ok)
	}
	if v, ok := lookupJSONPathScalar(doc, "a.n"); !ok || v != "42.5" {
		t.Fatalf("lookup a.n = (%q, %v)", v, ok)
	}
	if v, ok := lookupJSONPathScalar(doc, "a.t"); !ok || v != "true" {
		t.Fatalf("lookup a.t = (%q, %v)", v, ok)
	}
	if v, ok := lookupJSONPathScalar(doc, "a.f"); !ok || v != "false" {
		t.Fatalf("lookup a.f = (%q, %v)", v, ok)
	}
	if _, ok := lookupJSONPathScalar(doc, "a..b"); ok {
		t.Fatal("expected empty path segment failure")
	}

	for _, ns := range []string{"job", "JOB.x", "attempt", "system.y", "approval", "ilb", "dlq", "platform_policy", "registration", "event_trigger", "internal", "SyStEm", "İLB", "İnternal"} {
		if !isReservedInternalEventNamespace(ns) {
			t.Errorf("expected reserved namespace %q", ns)
		}
	}
	for _, ns := range []string{"github", "linear.issue", "jobs.run", "", "ſystem", "ſystem.x"} {
		if isReservedInternalEventNamespace(ns) {
			t.Errorf("unexpected reserved namespace %q", ns)
		}
	}
	for _, ns := range []string{"job", "JOB.x", "system.y", "ſystem", "ſystem.x", "İLB", "İnternal", "SyStEm", "github"} {
		if got, want := isReservedInternalEventNamespace(ns), refIsReservedInternalEventNamespace(ns); got != want {
			t.Errorf("reserved namespace parity mismatch for %q: got %v; reference %v", ns, got, want)
		}
	}

	if got := CanonicalEventType("GitHub", "github.push"); got != "github.push" {
		t.Errorf("CanonicalEventType = %q", got)
	}
	if got := CanonicalEventType("GitHub", "Push"); got != "github.push" {
		t.Errorf("CanonicalEventType = %q", got)
	}
}
