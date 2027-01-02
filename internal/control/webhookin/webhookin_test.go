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
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook/inbound"
)

func TestVerifyAndNormalize_ErrorsAndSuccess(t *testing.T) {
	t.Parallel()
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	body := []byte(`{"action":"opened","repository":{"full_name":"GroepOnline/spoor"}}`)
	mac := hmac.New(sha256.New, []byte("sec-1"))
	_, _ = mac.Write(body)
	sig := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	hdr := http.Header{}
	hdr.Set(inbound.HeaderGitHubSignature256, sig)
	hdr.Set(inbound.HeaderGitHubEvent, "pull_request")
	hdr.Set(inbound.HeaderGitHubDelivery, "del-1")
	src := domain.Source{
		ID:              "src_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		TenantID:        "tenant-a",
		SecretRef:       "sec_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		SignatureScheme: domain.WebhookSignatureGitHub,
		CronPriorityCap: 5,
	}
	resolver := func(_ context.Context, _ []string) ([]string, error) { return []string{"sec-1"}, nil }

	// Unconfigured source -> ErrForbidden
	_, err := VerifyAndNormalize(context.Background(), domain.Source{ID: src.ID}, resolver, now, Request{SourceID: src.ID, RawBody: body, Headers: hdr})
	var we *Error
	if !errors.As(err, &we) || we.Kind != ErrForbidden {
		t.Fatalf("unconfigured err = %v; want ErrForbidden", err)
	}

	// Nil resolver -> ErrServiceUnavailable
	_, err = VerifyAndNormalize(context.Background(), src, nil, now, Request{SourceID: src.ID, RawBody: body, Headers: hdr})
	if !errors.As(err, &we) || we.Kind != ErrServiceUnavailable {
		t.Fatalf("nil resolver err = %v; want ErrServiceUnavailable", err)
	}

	// Failing resolver -> ErrUnauthorized
	failResolver := func(_ context.Context, _ []string) ([]string, error) { return nil, errors.New("boom") }
	_, err = VerifyAndNormalize(context.Background(), src, failResolver, now, Request{SourceID: src.ID, RawBody: body, Headers: hdr})
	if !errors.As(err, &we) || we.Kind != ErrUnauthorized {
		t.Fatalf("failing resolver err = %v; want ErrUnauthorized", err)
	}

	// Priority cap exceeded -> ErrUnprocessable
	prioBody := []byte(`{"action":"opened","priority":99,"repository":{"full_name":"GroepOnline/spoor"}}`)
	pmac := hmac.New(sha256.New, []byte("sec-1"))
	_, _ = pmac.Write(prioBody)
	phdr := http.Header{}
	phdr.Set(inbound.HeaderGitHubSignature256, "sha256="+hex.EncodeToString(pmac.Sum(nil)))
	phdr.Set(inbound.HeaderGitHubEvent, "pull_request")
	_, err = VerifyAndNormalize(context.Background(), src, resolver, now, Request{SourceID: src.ID, RawBody: prioBody, Headers: phdr})
	if !errors.As(err, &we) || we.Kind != ErrUnprocessable || we.Error() == "" {
		t.Fatalf("priority cap err = %v; want ErrUnprocessable", err)
	}
	_ = we.Unwrap()

	// Success + AttachTriggerMetadata
	prep, err := VerifyAndNormalize(context.Background(), src, resolver, now, Request{SourceID: src.ID, RawBody: body, Headers: hdr})
	if err != nil {
		t.Fatalf("VerifyAndNormalize: %v", err)
	}
	if prep.IdempotencyKey != "del-1" || prep.CanonicalType != "github.pull_request.opened" {
		t.Fatalf("unexpected prepared delivery: %+v", prep)
	}
	data := AttachTriggerMetadata(src, prep)
	meta, ok := data[webhook.OutboxTriggerMetaKey].(webhook.OutboxTriggerMetadata)
	if !ok || meta.AuthorizedTenantID != "tenant-a" {
		t.Fatalf("unexpected trigger metadata: %+v", data[webhook.OutboxTriggerMetaKey])
	}
}

func TestPreviewAndOutboundPreview(t *testing.T) {
	t.Parallel()
	src := domain.Source{
		ID:              "src_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		TenantID:        "tenant-a",
		SecretRef:       "sec_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		SignatureScheme: domain.WebhookSignatureStandardWebhooks,
	}
	prev, err := Preview(src, PreviewInput{Headers: map[string]string{"X-Test": "1"}})
	if err != nil || !prev.TriggerReady || prev.CanonicalType != "preview.webhook.sample" {
		t.Fatalf("Preview default = %+v err=%v", prev, err)
	}
	if _, err := Preview(src, PreviewInput{Payload: map[string]any{"source": "x", "type": "y", "tenant_id": "other"}}); err == nil {
		t.Fatal("expected cross-tenant preview error")
	}

	if got := BoundProbeDiagnostic("  abcdef  ", 4); got != "abcd..." {
		t.Fatalf("BoundProbeDiagnostic = %q; want abcd...", got)
	}
	if got := BoundProbeDiagnostic("ok", 4); got != "ok" {
		t.Fatalf("BoundProbeDiagnostic = %q; want ok", got)
	}

	sub := domain.WebhookDestination{
		ID:         "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Endpoint:   "https://hooks.example.test/out",
		EventTypes: []string{"job.*"},
	}
	outPrev, err := RenderOutboundPreview(sub, OutboundPreviewInput{})
	if err != nil || outPrev.EventType != "webhook.ping" || outPrev.EventTypeMatched {
		t.Fatalf("RenderOutboundPreview = %+v err=%v", outPrev, err)
	}
	outMatched, err := RenderOutboundPreview(sub, OutboundPreviewInput{EventType: "job.succeeded"})
	if err != nil || !outMatched.EventTypeMatched {
		t.Fatalf("RenderOutboundPreview matched = %+v err=%v", outMatched, err)
	}
}
