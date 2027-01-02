package webhookin

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook/inbound"
)

func signHex(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func TestCheckPriorityCap(t *testing.T) {
	t.Parallel()
	if msg := CheckPriorityCap(5, 3); msg != "" {
		t.Fatalf("unexpected error: %s", msg)
	}
	if msg := CheckPriorityCap(5, 6); msg == "" {
		t.Fatal("expected cap error for priority 6 > 5")
	}
	if msg := CheckPriorityCap(5, 1.5); msg == "" {
		t.Fatal("expected non-integer error")
	}
}

func TestPrepareSignedDeliveryAndBuildOutboxEvent(t *testing.T) {
	t.Parallel()
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	sec := "test-webhook-secret-32-bytes-long"
	resolver := func(_ context.Context, _ []string) ([]string, error) {
		return []string{sec}, nil
	}
	src := domain.Source{
		ID:                 "src_01H2XCEJQTF2NBREXX3VQJHP41",
		TenantID:           "ten_alpha",
		SecretRefs:         []string{"sec_01H2XCEJQTF2NBREXX3VQJHP41"},
		SignatureScheme:    domain.WebhookSignatureGitHub,
		ReplayToleranceSec: 300,
		CronPriorityCap:    5,
	}
	body := []byte(`{"action":"opened","repository":{"full_name":"org/repo"}}`)
	hdr := http.Header{}
	hdr.Set(inbound.HeaderGitHubEvent, "pull_request")
	hdr.Set(inbound.HeaderGitHubDelivery, "gh-del-1")
	hdr.Set(inbound.HeaderGitHubSignature256, "sha256="+signHex(sec, body))

	prep, kind, msg, err := PrepareSignedDelivery(context.Background(), resolver, src, body, hdr, now)
	if kind != ErrNone || err != nil || msg != "" {
		t.Fatalf("PrepareSignedDelivery failed: kind=%v msg=%q err=%v", kind, msg, err)
	}
	if prep.CanonicalEventType != "github.pull_request.opened" || prep.RawDeliveryID != "gh-del-1" {
		t.Fatalf("unexpected prep: %+v", prep)
	}
	ev := BuildOutboxEvent(prep, "evt_1", now, func(string) int64 { return 2 })
	if ev.ID != "evt_1" || ev.Shard != 2 || ev.Type != "github.pull_request.opened" {
		t.Fatalf("unexpected outbox event: %+v", ev)
	}
}

func TestPrepareSignedDeliveryErrors(t *testing.T) {
	t.Parallel()
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	sec := "test-webhook-secret-32-bytes-long"
	okResolver := func(_ context.Context, _ []string) ([]string, error) { return []string{sec}, nil }
	errResolver := func(_ context.Context, _ []string) ([]string, error) { return nil, errors.New("boom") }
	src := domain.Source{
		ID:              "src_01H2XCEJQTF2NBREXX3VQJHP41",
		TenantID:        "ten_alpha",
		SecretRefs:      []string{"sec_01H2XCEJQTF2NBREXX3VQJHP41"},
		SignatureScheme: domain.WebhookSignatureGitHub,
		CronPriorityCap: 2,
	}

	if _, kind, _, _ := PrepareSignedDelivery(context.Background(), okResolver, src, nil, nil, now); kind != ErrBadRequest {
		t.Fatalf("empty body kind=%v, want ErrBadRequest", kind)
	}
	noScheme := src
	noScheme.SignatureScheme = ""
	if _, kind, _, _ := PrepareSignedDelivery(context.Background(), okResolver, noScheme, []byte(`{}`), nil, now); kind != ErrForbidden {
		t.Fatalf("missing scheme kind=%v, want ErrForbidden", kind)
	}
	if _, kind, _, _ := PrepareSignedDelivery(context.Background(), nil, src, []byte(`{}`), nil, now); kind != ErrForbidden {
		t.Fatalf("nil resolver kind=%v, want ErrForbidden", kind)
	}
	if _, kind, _, _ := PrepareSignedDelivery(context.Background(), errResolver, src, []byte(`{}`), nil, now); kind != ErrUnauthorized {
		t.Fatalf("resolver error kind=%v, want ErrUnauthorized", kind)
	}
	if _, kind, _, _ := PrepareSignedDelivery(context.Background(), okResolver, src, []byte(`{}`), http.Header{}, now); kind != ErrUnauthorized {
		t.Fatalf("bad sig kind=%v, want ErrUnauthorized", kind)
	}

	crossTenant := []byte(`{"tenant_id":"ten_beta"}`)
	hdr := http.Header{}
	hdr.Set(inbound.HeaderGitHubEvent, "push")
	hdr.Set(inbound.HeaderGitHubSignature256, "sha256="+signHex(sec, crossTenant))
	if _, kind, _, _ := PrepareSignedDelivery(context.Background(), okResolver, src, crossTenant, hdr, now); kind != ErrForbidden {
		t.Fatalf("cross tenant kind=%v, want ErrForbidden", kind)
	}

	overPrio := []byte(`{"priority":9}`)
	hdr.Set(inbound.HeaderGitHubSignature256, "sha256="+signHex(sec, overPrio))
	if _, kind, _, _ := PrepareSignedDelivery(context.Background(), okResolver, src, overPrio, hdr, now); kind != ErrUnprocessable {
		t.Fatalf("over priority kind=%v, want ErrUnprocessable", kind)
	}
}

func TestPreviewSourceAndPreviewDestination(t *testing.T) {
	t.Parallel()
	src := domain.Source{
		ID:              "src_01H2XCEJQTF2NBREXX3VQJHP41",
		TenantID:        "ten_alpha",
		SignatureScheme: domain.WebhookSignatureGitHub,
	}
	res, kind, _, err := PreviewSource(src, SourceIngestPreviewInput{
		Headers: map[string]string{inbound.HeaderGitHubEvent: "issues"},
		Payload: map[string]any{"action": "opened"},
	})
	if kind != ErrNone || err != nil || res.CanonicalEventType != "github.issues.opened" {
		t.Fatalf("PreviewSource failed: kind=%v err=%v res=%+v", kind, err, res)
	}
	if _, kind, _, _ := PreviewSource(src, SourceIngestPreviewInput{
		Payload: map[string]any{"tenant_id": "ten_other"},
	}); kind != ErrForbidden {
		t.Fatalf("cross-tenant PreviewSource kind=%v, want ErrForbidden", kind)
	}

	sub := domain.WebhookDestination{
		ID:         "whk_01H2XCEJQTF2NBREXX3VQJHP41",
		Endpoint:   "https://hooks.example.test/inbound",
		EventTypes: []string{"job.*"},
	}
	dest, kind, _, err := PreviewDestination(sub, WebhookPreviewInput{EventType: "job.completed"})
	if kind != ErrNone || err != nil || !dest.EventTypeMatched || dest.EventID != defaultPreviewEventID {
		t.Fatalf("PreviewDestination failed: kind=%v err=%v dest=%+v", kind, err, dest)
	}
	dest2, kind, _, err := PreviewDestination(domain.WebhookDestination{
		ID:         "whk_01H2XCEJQTF2NBREXX3VQJHP42",
		Endpoint:   "https://hooks.example.test/inbound",
		EventTypes: []string{"*"},
	}, WebhookPreviewInput{})
	if kind != ErrNone || err != nil || dest2.EventType != webhookPingEventType || !dest2.EventTypeMatched {
		t.Fatalf("PreviewDestination wildcard failed: kind=%v err=%v dest=%+v", kind, err, dest2)
	}
}
