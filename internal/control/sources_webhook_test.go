package control

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook/inbound"
)

func signHex(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func seedSignedSource(t *testing.T, h *testControlHarness, key string, src domain.Source) domain.Source {
	t.Helper()
	if src.TrustTier == "" {
		src.TrustTier = "trusted"
	}
	if src.LabelMapping == nil {
		src.LabelMapping = map[string]string{}
	}
	created, _, err := h.svc.CreateSource(context.Background(), MutateOptions{IdempotencyKey: key}, src)
	if err != nil {
		t.Fatalf("CreateSource: %v", err)
	}
	return created
}

func TestReceiveSignedWebhookVerificationAndRotation(t *testing.T) {
	t.Parallel()
	sec1 := "primary-secret-key-for-linear-32!"
	sec2 := "rotated-secret-key-for-linear-32!"
	h := newTestControlHarness(t, func(_ *Config, deps *Dependencies) {
		deps.SecretResolver = func(_ context.Context, refs []string) ([]string, error) {
			var out []string
			for _, ref := range refs {
				switch ref {
				case "sec_01H2XCEJQTF2NBREXX3VQJHP41":
					out = append(out, sec1)
				case "sec_01H2XCEJQTF2NBREXX3VQJHP42":
					out = append(out, sec2)
				}
			}
			return out, nil
		}
	})

	src := seedSignedSource(t, h, "seed-linear-rot", domain.Source{
		CronPriorityCap:    5,
		TenantID:           "ten_01H2XCEJQTF2NBREXX3VQJHP41",
		SecretRefs:         []string{"sec_01H2XCEJQTF2NBREXX3VQJHP41", "sec_01H2XCEJQTF2NBREXX3VQJHP42"},
		SignatureScheme:    domain.WebhookSignatureLinear,
		ReplayToleranceSec: 300,
	})

	rawBody := []byte(`{"action":"create","type":"Issue","data":{"identifier":"CHE-101","team":{"key":"CHE"}}}`)
	hdr := make(http.Header)
	hdr.Set(inbound.HeaderLinearSignature, signHex(sec2, rawBody))
	hdr.Set(inbound.HeaderLinearDelivery, "lin-delivery-101")

	res, err := h.svc.ReceiveSignedWebhook(context.Background(), MutateOptions{}, src.ID, rawBody, hdr)
	if err != nil {
		t.Fatalf("ReceiveSignedWebhook with rotated secret failed: %v", err)
	}
	if res.State != "accepted" || res.ID == "" {
		t.Fatalf("unexpected accepted result: %+v", res)
	}

	// Deterministic delivery ID deduplication without explicit Idempotency-Key.
	res2, err := h.svc.ReceiveSignedWebhook(context.Background(), MutateOptions{}, src.ID, rawBody, hdr)
	if err != nil {
		t.Fatalf("duplicate ReceiveSignedWebhook failed: %v", err)
	}
	if res2.ID != res.ID {
		t.Fatalf("duplicate delivery ID = %q, want %q", res2.ID, res.ID)
	}

	// Verify outbox event carries tenant-bound _chef_webhook_trigger metadata.
	if len(h.store.outbox) != 2 {
		t.Fatalf("outbox events = %d, want 2 (source.created + webhook)", len(h.store.outbox))
	}
	ev := h.store.outbox[1]
	if ev.Type != "linear.issue.create" {
		t.Fatalf("outbox event type = %q, want linear.issue.create", ev.Type)
	}
	meta, ok := ev.Data[webhook.OutboxTriggerMetaKey].(webhook.OutboxTriggerMetadata)
	if !ok || meta.AuthorizedTenantID != src.TenantID || meta.RawType != "issue.create" {
		t.Fatalf("unexpected _chef_webhook_trigger metadata: %#v", ev.Data[webhook.OutboxTriggerMetaKey])
	}
}

func TestReceiveSignedWebhookFailClosedCases(t *testing.T) {
	t.Parallel()
	sec := "github-secret-key-for-testing-32!"
	h := newTestControlHarness(t, func(_ *Config, deps *Dependencies) {
		deps.SecretResolver = func(_ context.Context, refs []string) ([]string, error) {
			if len(refs) == 0 {
				return nil, nil
			}
			return []string{sec}, nil
		}
	})

	signedSrc := seedSignedSource(t, h, "seed-gh", domain.Source{
		CronPriorityCap: 3,
		TenantID:        "ten_01H2XCEJQTF2NBREXX3VQJHP41",
		SecretRefs:      []string{"sec_01H2XCEJQTF2NBREXX3VQJHP41"},
		SignatureScheme: domain.WebhookSignatureGitHub,
	})
	legacySrc := seedSignedSource(t, h, "seed-legacy", domain.Source{
		CronPriorityCap: 3,
		SecretRef:       "sec_01H2XCEJQTF2NBREXX3VQJHP41",
	})

	t.Run("tampered signature returns 401", func(t *testing.T) {
		hdr := make(http.Header)
		hdr.Set(inbound.HeaderGitHubSignature256, "sha256=badhex")
		_, err := h.svc.ReceiveSignedWebhook(context.Background(), MutateOptions{}, signedSrc.ID, []byte(`{"action":"opened"}`), hdr)
		assertStatusError(t, err, http.StatusUnauthorized)
	})

	t.Run("source without signature_scheme returns 403", func(t *testing.T) {
		_, err := h.svc.ReceiveSignedWebhook(context.Background(), MutateOptions{}, legacySrc.ID, []byte(`{"action":"opened"}`), make(http.Header))
		assertStatusError(t, err, http.StatusForbidden)
	})

	t.Run("unknown source returns 404", func(t *testing.T) {
		_, err := h.svc.ReceiveSignedWebhook(context.Background(), MutateOptions{}, "src_01H2XCEJQTF2NBREXX3VQJHP99", []byte(`{"action":"opened"}`), make(http.Header))
		assertStatusError(t, err, http.StatusNotFound)
	})

	t.Run("cross-tenant payload returns 403", func(t *testing.T) {
		body := []byte(`{"action":"opened","tenant_id":"ten_other"}`)
		hdr := make(http.Header)
		hdr.Set(inbound.HeaderGitHubEvent, "pull_request")
		hdr.Set(inbound.HeaderGitHubSignature256, "sha256="+signHex(sec, body))
		_, err := h.svc.ReceiveSignedWebhook(context.Background(), MutateOptions{}, signedSrc.ID, body, hdr)
		assertStatusError(t, err, http.StatusForbidden)
	})

	t.Run("priority exceeding cron_priority_cap returns 422", func(t *testing.T) {
		body := []byte(`{"action":"opened","priority":9}`)
		hdr := make(http.Header)
		hdr.Set(inbound.HeaderGitHubEvent, "issues")
		hdr.Set(inbound.HeaderGitHubSignature256, "sha256="+signHex(sec, body))
		_, err := h.svc.ReceiveSignedWebhook(context.Background(), MutateOptions{}, signedSrc.ID, body, hdr)
		assertStatusError(t, err, http.StatusUnprocessableEntity)
	})
}

func TestPreviewSourceIngestDryRun(t *testing.T) {
	t.Parallel()
	h := newTestControlHarness(t)
	src := seedSignedSource(t, h, "seed-preview", domain.Source{
		CronPriorityCap: 5,
		TenantID:        "ten_01H2XCEJQTF2NBREXX3VQJHP41",
		SecretRefs:      []string{"sec_01H2XCEJQTF2NBREXX3VQJHP41"},
		SignatureScheme: domain.WebhookSignatureGitHub,
	})

	beforeOutbox := len(h.store.outbox)
	preview, err := h.svc.PreviewSourceIngest(context.Background(), src.ID, SourceIngestPreviewInput{
		Headers: map[string]string{inbound.HeaderGitHubEvent: "workflow_run"},
		Payload: map[string]any{
			"action":     "completed",
			"repository": map[string]any{"full_name": "GroepOnline/Smart-load-orchestra"},
		},
	})
	if err != nil {
		t.Fatalf("PreviewSourceIngest: %v", err)
	}
	if preview.CanonicalEventType != "github.workflow_run.completed" {
		t.Fatalf("canonical = %q", preview.CanonicalEventType)
	}
	if preview.TriggerMetadata == nil || preview.TriggerMetadata.AuthorizedTenantID != src.TenantID {
		t.Fatalf("unexpected trigger metadata: %+v", preview.TriggerMetadata)
	}
	if len(h.store.outbox) != beforeOutbox {
		t.Fatalf("preview must not write to outbox, got %d events (before=%d)", len(h.store.outbox), beforeOutbox)
	}
}

func assertStatusError(t *testing.T, err error, wantStatus int) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected status %d error, got nil", wantStatus)
	}
	var svcErr *ControlError
	if !errors.As(err, &svcErr) {
		t.Fatalf("expected *control.ControlError, got %T: %v", err, err)
	}
	if svcErr.StatusHint != wantStatus {
		t.Fatalf("status = %d, want %d (err=%v)", svcErr.StatusHint, wantStatus, err)
	}
}
