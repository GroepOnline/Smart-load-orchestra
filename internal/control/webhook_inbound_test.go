package control

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook/inbound"
)

func signGitHub(secret string, body []byte) http.Header {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	hdr := http.Header{}
	hdr.Set(inbound.HeaderGitHubSignature256, "sha256="+hex.EncodeToString(mac.Sum(nil)))
	hdr.Set(inbound.HeaderGitHubEvent, "pull_request")
	hdr.Set(inbound.HeaderGitHubDelivery, "gh-delivery-001")
	return hdr
}

func TestReceiveSignedWebhook_VerifyNormalizeTriggerAndRotation(t *testing.T) {
	t.Parallel()
	secretsByRef := map[string]string{
		"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV": "gh-secret-v1",
		"sec_01ARZ3NDEKTSV4RRFFQ69G5FAW": "gh-secret-v2",
	}
	h := newTestControlHarness(t, func(_ *Config, deps *Dependencies) {
		deps.WebhookSecretResolver = func(_ context.Context, refs []string) ([]string, error) {
			out := make([]string, 0, len(refs))
			for _, ref := range refs {
				val, ok := secretsByRef[ref]
				if !ok {
					return nil, errors.New("unknown secret ref")
				}
				out = append(out, val)
			}
			return out, nil
		}
	})
	ctx := context.Background()
	poolID, _, profileID := seedSchedulePrereqs(t, h, 50)

	src, rev, err := h.svc.CreateSource(ctx, MutateOptions{IdempotencyKey: "src-gh-1"}, domain.Source{
		TrustTier:       "trusted",
		SecretRef:       "sec_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		SecretRefs:      []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
		TenantID:        "tenant-acme",
		SignatureScheme: domain.WebhookSignatureGitHub,
		CronPriorityCap: 20,
		LabelMapping:    map[string]string{"main": "release-main"},
	})
	if err != nil {
		t.Fatalf("CreateSource: %v", err)
	}

	_, _, err = h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "trg-gh-1"}, domain.EventTrigger{
		Name:        "gh-pr-dispatch",
		TenantID:    "tenant-acme",
		Enabled:     true,
		EventSource: domain.EventTriggerSourceWebhook,
		EventTypes:  []string{"github.pull_request.opened"},
		Filter:      &domain.EventTriggerFilter{Subject: "GroepOnline/Smart-load-orchestra"},
		JobTemplate: domain.ScheduleJobTemplate{
			TenantID:       "tenant-acme",
			PoolID:         poolID,
			SourceID:       src.ID,
			ProfileID:      profileID,
			Priority:       10,
			TrustTier:      "trusted",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
		},
	})
	if err != nil {
		t.Fatalf("CreateEventTrigger: %v", err)
	}

	body := []byte(`{"action":"opened","repository":{"full_name":"GroepOnline/Smart-load-orchestra"},"pull_request":{"number":77,"title":"Dynamic ingest","base":{"ref":"main"}}}`)
	hdrV1 := signGitHub("gh-secret-v1", body)

	// Signed delivery without Idempotency-Key succeeds and deduplicates via X-GitHub-Delivery.
	res1, err := h.svc.ReceiveSignedWebhook(ctx, InboundWebhookRequest{
		SourceID: src.ID,
		RawBody:  body,
		Headers:  hdrV1,
	})
	if err != nil {
		t.Fatalf("ReceiveSignedWebhook(v1): %v", err)
	}
	resDup, err := h.svc.ReceiveSignedWebhook(ctx, InboundWebhookRequest{
		SourceID: src.ID,
		RawBody:  body,
		Headers:  hdrV1,
	})
	if err != nil {
		t.Fatalf("ReceiveSignedWebhook(dup): %v", err)
	}
	if res1.ID != resDup.ID {
		t.Fatalf("redelivery produced different event IDs: %q vs %q", res1.ID, resDup.ID)
	}

	// Verify outbox event carries _chef_webhook_trigger bound to Source.TenantID and fires trigger.
	ev := findOutboxEvent(t, h, res1.ID)
	if ev.Provenance != domain.EventProvenanceWebhook || ev.Type != "github.pull_request.opened" {
		t.Fatalf("unexpected outbox event: %+v", ev)
	}
	raw, _ := json.Marshal(ev)
	var roundTripped domain.Event
	if err := json.Unmarshal(raw, &roundTripped); err != nil {
		t.Fatalf("roundtrip event: %v", err)
	}
	h.svc.evaluateWebhookOutboxEvent(ctx, roundTripped)
	jobs, err := h.svc.ListJobs(ctx, JobListFilter{}, "", 10)
	if err != nil || len(jobs.Items) != 1 || jobs.Items[0].TenantID != "tenant-acme" {
		t.Fatalf("expected 1 triggered job in tenant-acme, got %+v err=%v", jobs.Items, err)
	}

	// Zero-downtime dual-secret rotation via PutSource If-Match CAS.
	src.SecretRefs = []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV", "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW"}
	etag1 := fmt.Sprintf(`"rev-%d"`, rev)
	src, rev, err = h.svc.PutSource(ctx, src.ID, MutateOptions{IdempotencyKey: "rot-1", Precondition: Precondition{IfMatch: &etag1}}, src)
	if err != nil {
		t.Fatalf("PutSource dual secret: %v", err)
	}
	hdrV2 := signGitHub("gh-secret-v2", body)
	hdrV2.Set(inbound.HeaderGitHubDelivery, "gh-delivery-002")
	if _, err := h.svc.ReceiveSignedWebhook(ctx, InboundWebhookRequest{SourceID: src.ID, RawBody: body, Headers: hdrV2}); err != nil {
		t.Fatalf("ReceiveSignedWebhook(v2 during dual): %v", err)
	}

	// Complete rotation: drop v1 secret; v1 must now fail with 401.
	src.SecretRefs = []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAW"}
	etag2 := fmt.Sprintf(`"rev-%d"`, rev)
	if _, _, err := h.svc.PutSource(ctx, src.ID, MutateOptions{IdempotencyKey: "rot-2", Precondition: Precondition{IfMatch: &etag2}}, src); err != nil {
		t.Fatalf("PutSource final secret: %v", err)
	}
	hdrV1Again := signGitHub("gh-secret-v1", body)
	hdrV1Again.Set(inbound.HeaderGitHubDelivery, "gh-delivery-003")
	_, err = h.svc.ReceiveSignedWebhook(ctx, InboundWebhookRequest{SourceID: src.ID, RawBody: body, Headers: hdrV1Again})
	var ce *ControlError
	if !errors.As(err, &ce) || ce.StatusHint != http.StatusUnauthorized {
		t.Fatalf("expected 401 after revoking v1 secret, got %v", err)
	}
}

func TestReceiveSignedWebhook_FailClosedAndPreview(t *testing.T) {
	t.Parallel()
	h := newTestControlHarness(t, func(_ *Config, deps *Dependencies) {
		deps.WebhookSecretResolver = func(_ context.Context, refs []string) ([]string, error) {
			return []string{"gh-secret"}, nil
		}
	})
	ctx := context.Background()

	unconfigured, _, err := h.svc.CreateSource(ctx, MutateOptions{IdempotencyKey: "src-unconf"}, domain.Source{
		TrustTier:       "trusted",
		SecretRef:       "sec_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		CronPriorityCap: 5,
		LabelMapping:    map[string]string{},
	})
	if err != nil {
		t.Fatalf("CreateSource(unconfigured): %v", err)
	}
	_, err = h.svc.ReceiveSignedWebhook(ctx, InboundWebhookRequest{
		SourceID: unconfigured.ID,
		RawBody:  []byte(`{"source":"custom","type":"ping"}`),
		Headers:  http.Header{},
	})
	var ce *ControlError
	if !errors.As(err, &ce) || ce.StatusHint != http.StatusForbidden {
		t.Fatalf("unconfigured source err = %v; want 403", err)
	}

	configured, _, err := h.svc.CreateSource(ctx, MutateOptions{IdempotencyKey: "src-conf"}, domain.Source{
		TrustTier:       "trusted",
		SecretRef:       "sec_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		SecretRefs:      []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
		TenantID:        "tenant-a",
		SignatureScheme: domain.WebhookSignatureGitHub,
		CronPriorityCap: 5,
		LabelMapping:    map[string]string{},
	})
	if err != nil {
		t.Fatalf("CreateSource(configured): %v", err)
	}

	// Cross-tenant payload rejected with 403 before outbox persistence.
	crossBody := []byte(`{"action":"opened","tenant_id":"tenant-b","repository":{"full_name":"org/repo"}}`)
	_, err = h.svc.ReceiveSignedWebhook(ctx, InboundWebhookRequest{
		SourceID: configured.ID,
		RawBody:  crossBody,
		Headers:  signGitHub("gh-secret", crossBody),
	})
	if !errors.As(err, &ce) || ce.StatusHint != http.StatusForbidden {
		t.Fatalf("cross-tenant payload err = %v; want 403", err)
	}

	// PreviewSourceIngest normalizes dry-run without persisting outbox events.
	preview, err := h.svc.PreviewSourceIngest(ctx, configured.ID, SourceIngestPreviewInput{
		Headers: map[string]string{inbound.HeaderGitHubEvent: "push"},
		Payload: map[string]any{"repository": map[string]any{"full_name": "org/repo"}, "ref": "refs/heads/main"},
	})
	if err != nil {
		t.Fatalf("PreviewSourceIngest: %v", err)
	}
	if !preview.TriggerReady || preview.TenantID != "tenant-a" || preview.CanonicalType != "github.push" || preview.Event.Subject != "org/repo" {
		t.Fatalf("unexpected preview result: %+v", preview)
	}
}

func findOutboxEvent(t *testing.T, h *testControlHarness, eventID string) domain.Event {
	t.Helper()
	for _, ev := range h.store.outbox {
		if ev.ID == eventID {
			if _, ok := ev.Data[webhook.OutboxTriggerMetaKey]; !ok {
				t.Fatalf("outbox event %q missing %s", eventID, webhook.OutboxTriggerMetaKey)
			}
			return ev
		}
	}
	t.Fatalf("outbox event %q not found", eventID)
	return domain.Event{}
}
