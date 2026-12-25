package control

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type stubWebhookProber struct {
	calls   int
	lastReq WebhookProbeRequest
	fn      func(ctx context.Context, req WebhookProbeRequest) WebhookProbeResult
}

func (p *stubWebhookProber) ProbeWebhook(ctx context.Context, req WebhookProbeRequest) WebhookProbeResult {
	p.calls++
	p.lastReq = req
	if p.fn != nil {
		return p.fn(ctx, req)
	}
	return WebhookProbeResult{
		DeliveryID: req.DeliveryID,
		StatusCode: http.StatusOK,
		OK:         true,
	}
}

func seedTestWebhookDestination(t *testing.T, h *testControlHarness) domain.WebhookDestination {
	t.Helper()
	sub, _, err := h.svc.CreateWebhookDestination(context.Background(), MutateOptions{IdempotencyKey: "seed-sub-1"}, domain.WebhookDestination{
		Endpoint:   "https://hooks.example.com/chef",
		SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV", "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW"},
		EventTypes: []string{"job.completed"},
	})
	if err != nil {
		t.Fatalf("CreateWebhookDestination: %v", err)
	}
	return sub
}

func TestServiceTestWebhookDestinationSuccessAndIdempotentReplay(t *testing.T) {
	var prober *stubWebhookProber
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		prober = &stubWebhookProber{}
		d.WebhookProber = prober
	})
	prober.fn = func(_ context.Context, req WebhookProbeRequest) WebhookProbeResult {
		h.clock.Advance(42 * time.Millisecond)
		return WebhookProbeResult{
			DeliveryID:      req.DeliveryID,
			StatusCode:      http.StatusNoContent,
			OK:              true,
			ResponseSnippet: "accepted",
		}
	}
	sub := seedTestWebhookDestination(t, h)

	res, err := h.svc.TestWebhookDestination(context.Background(), MutateOptions{IdempotencyKey: "ping-1"}, sub.ID)
	if err != nil {
		t.Fatalf("TestWebhookDestination: %v", err)
	}
	if !res.OK || res.StatusCode != http.StatusNoContent || res.EventType != WebhookPingEventType || res.Retryable || res.LatencyMS != 42 {
		t.Fatalf("unexpected WebhookTestResult: %+v", res)
	}
	if res.Error != "" || res.ResponseSnippet != "accepted" {
		t.Fatalf("unexpected error/snippet: %+v", res)
	}
	if !strings.HasPrefix(res.DeliveryID, "evt_") {
		t.Fatalf("DeliveryID = %q; want evt_ prefix", res.DeliveryID)
	}
	if prober.calls != 1 {
		t.Fatalf("prober.calls = %d; want 1", prober.calls)
	}
	if prober.lastReq.Endpoint != sub.Endpoint || prober.lastReq.EventType != WebhookPingEventType {
		t.Fatalf("unexpected probe request: %+v", prober.lastReq)
	}
	if len(prober.lastReq.SecretRefs) != 2 {
		t.Fatalf("SecretRefs = %v; want 2 refs", prober.lastReq.SecretRefs)
	}
	var payload map[string]any
	if err := json.Unmarshal(prober.lastReq.Payload, &payload); err != nil {
		t.Fatalf("unmarshal ping payload: %v", err)
	}
	if payload["type"] != WebhookPingEventType || payload["subscription_id"] != sub.ID || payload["ping"] != true {
		t.Fatalf("unexpected ping payload: %+v", payload)
	}

	// Idempotent replay with same key must return cached result without re-probing.
	replay, err := h.svc.TestWebhookDestination(context.Background(), MutateOptions{IdempotencyKey: "ping-1"}, sub.ID)
	if err != nil {
		t.Fatalf("replay TestWebhookDestination: %v", err)
	}
	if replay != res {
		t.Fatalf("replay = %+v; want %+v", replay, res)
	}
	if prober.calls != 1 {
		t.Fatalf("prober.calls after replay = %d; want 1", prober.calls)
	}
}

func TestServiceTestWebhookDestinationFailureDiagnosticsBounded(t *testing.T) {
	prober := &stubWebhookProber{
		fn: func(_ context.Context, req WebhookProbeRequest) WebhookProbeResult {
			return WebhookProbeResult{
				DeliveryID:      req.DeliveryID,
				StatusCode:      http.StatusBadGateway,
				OK:              false,
				Retryable:       true,
				Error:           strings.Repeat("e", 1024),
				ResponseSnippet: strings.Repeat("b", 1024),
			}
		},
	}
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		d.WebhookProber = prober
	})
	sub := seedTestWebhookDestination(t, h)

	res, err := h.svc.TestWebhookDestination(context.Background(), MutateOptions{IdempotencyKey: "ping-fail"}, sub.ID)
	if err != nil {
		t.Fatalf("TestWebhookDestination should return structured failure diagnostics, got error: %v", err)
	}
	if res.OK || res.StatusCode != http.StatusBadGateway || !res.Retryable {
		t.Fatalf("unexpected failure result: %+v", res)
	}
	if len(res.Error) != maxWebhookProbeErrorBytes || len(res.ResponseSnippet) != maxWebhookProbeSnippetBytes {
		t.Fatalf("bounds not enforced: err=%d snippet=%d", len(res.Error), len(res.ResponseSnippet))
	}
}

func TestServiceTestWebhookDestinationErrorsAndUnwiredProber(t *testing.T) {
	t.Run("unwired prober fails closed with 503", func(t *testing.T) {
		h := newTestControlHarness(t)
		sub := seedTestWebhookDestination(t, h)

		_, err := h.svc.TestWebhookDestination(context.Background(), MutateOptions{IdempotencyKey: "ping-unwired"}, sub.ID)
		ce, ok := AsControlError(err)
		if !ok || ce.StatusHint != http.StatusServiceUnavailable || ce.Code != ErrCodeServiceUnavailable {
			t.Fatalf("got err=%v; want 503 ERR_SERVICE_UNAVAILABLE", err)
		}
	})

	t.Run("unknown subscription returns 404", func(t *testing.T) {
		h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
			d.WebhookProber = &stubWebhookProber{}
		})
		_, err := h.svc.TestWebhookDestination(context.Background(), MutateOptions{IdempotencyKey: "ping-404"}, "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV")
		ce, ok := AsControlError(err)
		if !ok || ce.StatusHint != http.StatusNotFound || ce.Code != ErrCodeNotFound {
			t.Fatalf("got err=%v; want 404 ERR_NOT_FOUND", err)
		}
	})

	t.Run("invalid id returns 400", func(t *testing.T) {
		h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
			d.WebhookProber = &stubWebhookProber{}
		})
		_, err := h.svc.TestWebhookDestination(context.Background(), MutateOptions{IdempotencyKey: "ping-bad-id"}, "not-a-sub-id")
		ce, ok := AsControlError(err)
		if !ok || ce.StatusHint != http.StatusBadRequest || ce.Code != ErrCodeBadRequest {
			t.Fatalf("got err=%v; want 400 ERR_BAD_REQUEST", err)
		}
	})

	t.Run("missing idempotency key returns 400", func(t *testing.T) {
		h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
			d.WebhookProber = &stubWebhookProber{}
		})
		sub := seedTestWebhookDestination(t, h)
		_, err := h.svc.TestWebhookDestination(context.Background(), MutateOptions{}, sub.ID)
		ce, ok := AsControlError(err)
		if !ok || ce.StatusHint != http.StatusBadRequest || ce.Code != ErrCodeBadRequest {
			t.Fatalf("got err=%v; want 400 ERR_BAD_REQUEST", err)
		}
	})
}
