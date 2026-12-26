package main

import (
	"context"
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

type noopSlotProvider struct {
	redisstore.SlotClientProvider
	runs int
}

func (p *noopSlotProvider) Run(context.Context, *redisstore.Script, []string, []any, redisstore.Pin) (any, error) {
	p.runs++
	return nil, nil
}

func TestDispatcherWebhookProberEndToEnd(t *testing.T) {
	t.Parallel()
	secretA := "whsec_" + base64.StdEncoding.EncodeToString([]byte("test-secret-for-probe-aaaaaaaaaa"))
	secretB := "whsec_" + base64.StdEncoding.EncodeToString([]byte("test-secret-for-probe-bbbbbbbbbb"))
	now := time.Date(2026, 12, 25, 14, 0, 0, 0, time.UTC)

	var gotHeaders http.Header
	var gotBody []byte
	statusCode := http.StatusOK
	respBody := "accepted"

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeaders = r.Header.Clone()
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(statusCode)
		_, _ = io.WriteString(w, respBody)
	}))
	defer srv.Close()

	slots := &noopSlotProvider{}
	disp, err := webhook.NewSubscriptionDispatcherWithClient(
		srv.Client(),
		func(_ context.Context, _ []string) ([]string, error) {
			return []string{secretA, secretB}, nil
		},
		slots,
		redisstore.Pin{Local: 1, Timeout: time.Second},
		func() time.Time { return now },
	)
	if err != nil {
		t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
	}

	prober := &dispatcherWebhookProber{dispatcher: disp}
	sub := domain.WebhookDestination{
		Envelope:   domain.Envelope{ID: "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
		Endpoint:   srv.URL + "/ping",
		SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV", "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW"},
	}
	payload := []byte(`{"event_type":"webhook.ping","delivery_id":"evt_01PING","subscription_id":"sub_01ARZ3NDEKTSV4RRFFQ69G5FAV"}`)

	res, err := prober.ProbeWebhook(context.Background(), sub, "evt_01PING", payload)
	if err != nil {
		t.Fatalf("ProbeWebhook: %v", err)
	}
	if !res.OK || res.StatusCode != http.StatusOK || res.EventType != webhook.PingEventType || res.Error != "" || res.ResponseSnippet != "accepted" {
		t.Fatalf("unexpected success probe result: %+v", res)
	}
	if slots.runs != 0 {
		t.Fatalf("expected 0 DLQ writes, got %d", slots.runs)
	}
	for _, secret := range []string{secretA, secretB} {
		signer, err := webhook.NewSigner([]string{secret})
		if err != nil {
			t.Fatalf("NewSigner: %v", err)
		}
		if err := signer.Verify(gotBody, gotHeaders, now); err != nil {
			t.Fatalf("dual signature verification failed: %v", err)
		}
	}

	// Non-2xx response reports failure diagnostics without secret leakage or DLQ writes.
	statusCode = http.StatusInternalServerError
	respBody = "receiver crashed"
	failRes, err := prober.ProbeWebhook(context.Background(), sub, "evt_01PING2", payload)
	if err != nil {
		t.Fatalf("ProbeWebhook failure case: %v", err)
	}
	if failRes.OK || failRes.StatusCode != http.StatusInternalServerError || !failRes.Retryable || failRes.Error == "" || failRes.ResponseSnippet != "receiver crashed" {
		t.Fatalf("unexpected failure probe result: %+v", failRes)
	}
	if strings.Contains(failRes.Error, secretA) || strings.Contains(failRes.Error, secretB) {
		t.Fatalf("probe error leaked signing secret: %q", failRes.Error)
	}
	if slots.runs != 0 {
		t.Fatalf("expected 0 DLQ writes on failure, got %d", slots.runs)
	}
}
