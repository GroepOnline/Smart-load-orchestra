package control

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type stubWebhookProber struct {
	calls     int
	lastSub   domain.WebhookDestination
	lastDelID string
	lastBody  []byte
	result    WebhookProbeResult
	err       error
}

func (p *stubWebhookProber) ProbeWebhook(_ context.Context, sub domain.WebhookDestination, deliveryID string, payload []byte) (WebhookProbeResult, error) {
	p.calls++
	p.lastSub = sub
	p.lastDelID = deliveryID
	p.lastBody = append([]byte(nil), payload...)
	return p.result, p.err
}

func TestWebhookDestinationProbeSuccessAndReplay(t *testing.T) {
	t.Parallel()
	prober := &stubWebhookProber{
		result: WebhookProbeResult{
			OK:              true,
			StatusCode:      204,
			LatencyMS:       17,
			Retryable:       false,
			ResponseSnippet: "ok",
		},
	}
	h := newTestControlHarness(t, func(_ *Config, deps *Dependencies) {
		deps.WebhookProber = prober
	})
	ctx := context.Background()

	sub, _, err := h.svc.CreateWebhookDestination(ctx, MutateOptions{IdempotencyKey: "sub-create-1"}, domain.WebhookDestination{
		Endpoint:   "https://hooks.example.test/events",
		SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
		EventTypes: []string{"job.completed"},
	})
	if err != nil {
		t.Fatalf("CreateWebhookDestination: %v", err)
	}

	opts := MutateOptions{IdempotencyKey: "probe-key-1"}
	got, err := h.svc.TestWebhookDestination(ctx, opts, sub.ID)
	if err != nil {
		t.Fatalf("TestWebhookDestination: %v", err)
	}
	if !got.OK || got.StatusCode != 204 || got.EventType != "webhook.ping" || got.LatencyMS != 17 || got.DeliveryID == "" {
		t.Fatalf("unexpected probe result: %+v", got)
	}
	if prober.calls != 1 || prober.lastSub.ID != sub.ID || prober.lastDelID != got.DeliveryID {
		t.Fatalf("unexpected prober invocation: calls=%d sub=%q del=%q", prober.calls, prober.lastSub.ID, prober.lastDelID)
	}

	var ping map[string]any
	if err := json.Unmarshal(prober.lastBody, &ping); err != nil {
		t.Fatalf("unmarshal ping payload: %v", err)
	}
	if ping["event_type"] != "webhook.ping" || ping["subscription_id"] != sub.ID || ping["delivery_id"] != got.DeliveryID {
		t.Fatalf("unexpected ping payload: %+v", ping)
	}

	// Replaying with the same Idempotency-Key returns cached outcome without re-probing.
	replayed, err := h.svc.TestWebhookDestination(ctx, opts, sub.ID)
	if err != nil {
		t.Fatalf("replay TestWebhookDestination: %v", err)
	}
	if replayed != got || prober.calls != 1 {
		t.Fatalf("expected idempotent replay without second probe: got=%+v calls=%d", replayed, prober.calls)
	}
}

func TestWebhookDestinationProbeFailureAndGuardrails(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("unwired prober fails closed with 503", func(t *testing.T) {
		t.Parallel()
		h := newTestControlHarness(t)
		sub, _, err := h.svc.CreateWebhookDestination(ctx, MutateOptions{IdempotencyKey: "sub-create-nil"}, domain.WebhookDestination{
			Endpoint:   "https://hooks.example.test/events",
			SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
			EventTypes: []string{"job.completed"},
		})
		if err != nil {
			t.Fatalf("CreateWebhookDestination: %v", err)
		}
		_, err = h.svc.TestWebhookDestination(ctx, MutateOptions{IdempotencyKey: "probe-nil-1"}, sub.ID)
		ce, ok := AsControlError(err)
		if !ok || ce.StatusHint != 503 || ce.Code != ErrCodeServiceUnavailable {
			t.Fatalf("expected 503 ERR_SERVICE_UNAVAILABLE, got %v", err)
		}
	})

	t.Run("unknown subscription returns 404 and invalid id returns 400", func(t *testing.T) {
		t.Parallel()
		h := newTestControlHarness(t, func(_ *Config, deps *Dependencies) {
			deps.WebhookProber = &stubWebhookProber{}
		})
		_, err := h.svc.TestWebhookDestination(ctx, MutateOptions{IdempotencyKey: "probe-404"}, "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV")
		ce, ok := AsControlError(err)
		if !ok || ce.StatusHint != 404 || ce.Code != ErrCodeNotFound {
			t.Fatalf("expected 404 ERR_NOT_FOUND, got %v", err)
		}

		_, err = h.svc.TestWebhookDestination(ctx, MutateOptions{IdempotencyKey: "probe-400"}, "not-a-sub-id")
		ce, ok = AsControlError(err)
		if !ok || ce.StatusHint != 400 || ce.Code != ErrCodeBadRequest {
			t.Fatalf("expected 400 ERR_BAD_REQUEST, got %v", err)
		}
	})

	t.Run("bounds error and response snippet diagnostics", func(t *testing.T) {
		t.Parallel()
		prober := &stubWebhookProber{
			result: WebhookProbeResult{
				OK:              false,
				StatusCode:      500,
				LatencyMS:       42,
				Retryable:       true,
				Error:           strings.Repeat("e", webhookProbeMaxErrorBytes+50),
				ResponseSnippet: strings.Repeat("s", webhookProbeMaxSnipBytes+50),
			},
		}
		h := newTestControlHarness(t, func(_ *Config, deps *Dependencies) {
			deps.WebhookProber = prober
		})
		sub, _, err := h.svc.CreateWebhookDestination(ctx, MutateOptions{IdempotencyKey: "sub-create-fail"}, domain.WebhookDestination{
			Endpoint:   "https://hooks.example.test/events",
			SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
			EventTypes: []string{"job.completed"},
		})
		if err != nil {
			t.Fatalf("CreateWebhookDestination: %v", err)
		}
		got, err := h.svc.TestWebhookDestination(ctx, MutateOptions{IdempotencyKey: "probe-fail-1"}, sub.ID)
		if err != nil {
			t.Fatalf("TestWebhookDestination: %v", err)
		}
		if got.OK || got.StatusCode != 500 || !got.Retryable {
			t.Fatalf("unexpected failure result: %+v", got)
		}
		if len(got.Error) != webhookProbeMaxErrorBytes+3 || !strings.HasSuffix(got.Error, "...") {
			t.Fatalf("expected bounded error, got len %d", len(got.Error))
		}
		if len(got.ResponseSnippet) != webhookProbeMaxSnipBytes+3 || !strings.HasSuffix(got.ResponseSnippet, "...") {
			t.Fatalf("expected bounded response snippet, got len %d", len(got.ResponseSnippet))
		}
	})
}
