package inbound

import (
	"bytes"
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

func benchInboundSecret(label string) string {
	return strings.Join([]string{"inbound", "bench", "key", label}, "-")
}

func BenchmarkVerifyGitHubSignature(b *testing.B) {
	secret := benchInboundSecret("github")
	body := bytes.Repeat([]byte(`{"action":"opened","pull_request":{"number":652}}`), 16)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	h := http.Header{}
	h.Set(HeaderGitHubSignature256, "sha256="+hex.EncodeToString(mac.Sum(nil)))
	secrets := []string{secret}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := verifyGitHubSignature(secrets, body, h); err != nil {
			b.Fatalf("verifyGitHubSignature: %v", err)
		}
	}
}

func BenchmarkVerifyLinearSignature(b *testing.B) {
	secret := benchInboundSecret("linear")
	now := time.Unix(1735700000, 0).UTC()
	body := []byte(`{"action":"create","type":"Issue","webhookTimestamp":1735700000000,"data":{"id":"iss_1","identifier":"1GR-3012"}}`)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	h := http.Header{}
	h.Set(HeaderLinearSignature, hex.EncodeToString(mac.Sum(nil)))
	secrets := []string{secret}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := verifyLinearSignature(secrets, body, h, now.Add(5*time.Second), 5*time.Minute); err != nil {
			b.Fatalf("verifyLinearSignature: %v", err)
		}
	}
}

func BenchmarkVerifyComposioSignature(b *testing.B) {
	secret := benchInboundSecret("composio")
	now := time.Unix(1735700000, 0).UTC()
	msgID := "msg_composio_01"
	msgTS := strconv.FormatInt(now.Unix(), 10)
	body := bytes.Repeat([]byte(`{"type":"GITHUB_COMMIT_EVENT","data":{"repo":"Smart-load-orchestra"}}`), 16)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(msgID + "." + msgTS + "."))
	_, _ = mac.Write(body)
	h := http.Header{}
	h.Set(standardwebhooks.HeaderWebhookID, msgID)
	h.Set(standardwebhooks.HeaderWebhookTimestamp, msgTS)
	h.Set(standardwebhooks.HeaderWebhookSignature, "v1,"+base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	secrets := []string{secret}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := verifyComposioSignature(secrets, body, h, now.Add(5*time.Second), 5*time.Minute); err != nil {
			b.Fatalf("verifyComposioSignature: %v", err)
		}
	}
}

func BenchmarkDeriveInboundDeliveryIDFallback(b *testing.B) {
	body := bytes.Repeat([]byte(`{"event":"ping"}`), 32)
	h := http.Header{}
	b.ReportAllocs()
	b.ResetTimer()
	var sink string
	for b.Loop() {
		sink = DeriveInboundDeliveryID(h, body)
	}
	if !strings.HasPrefix(sink, "sha256:") {
		b.Fatalf("unexpected delivery id: %q", sink)
	}
}

func BenchmarkNormalizeInboundWebhook(b *testing.B) {
	src := domain.Source{
		ID:              "src_01JXYZ",
		TenantID:        "tenant-prod",
		SignatureScheme: domain.WebhookSignatureGitHub,
		IngestMapping: &domain.SourceIngestMapping{
			Vendor:      domain.WebhookVendorGitHub,
			SubjectPath: "repository.full_name",
			LabelPath:   "action",
			DetailFields: map[string]string{
				"sender": "sender.login",
				"branch": "pull_request.head.ref",
			},
		},
	}
	h := http.Header{}
	h.Set(HeaderGitHubEvent, "pull_request")
	body := []byte(`{"action":"opened","repository":{"full_name":"GroepOnline/Smart-load-orchestra"},"sender":{"login":"octocat"},"pull_request":{"number":652,"head":{"ref":"main"}}}`)

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		ev, typ, err := NormalizeInboundWebhook(src, h, body)
		if err != nil || typ == "" || ev.Source == "" {
			b.Fatalf("NormalizeInboundWebhook: %v", err)
		}
	}
}

func BenchmarkCanonicalEventType(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()
	var sink string
	for b.Loop() {
		sink = CanonicalEventType("github", "github.pull_request.opened")
	}
	if sink != "github.pull_request.opened" {
		b.Fatalf("unexpected type: %q", sink)
	}
}
